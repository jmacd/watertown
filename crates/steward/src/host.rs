// SPDX-FileCopyrightText: 2025 Caspar Water Company
//
// SPDX-License-Identifier: Apache-2.0

//! Host filesystem steward -- lightweight, no transactions or control table
//!
//! `HostSteward` wraps a host directory via `tinyfs::hostmount`, providing
//! a `HostTransaction` that gives `FS` + `ProviderContext` access.
//! There are no real transactions -- the host filesystem is always
//! immediately consistent.
//!
//! When mount specs are provided (via `--hostmount`), the steward creates
//! an `OverlayPersistence` that merges factory-mounted nodes with the host
//! filesystem, enabling dynamic-dir and other factories without a pond.

use crate::StewardError;
use datafusion::execution::context::SessionContext;
use provider::FactoryRegistry;
use std::collections::HashMap;
use std::ops::Deref;
use std::path::PathBuf;
use std::sync::Arc;
use tinyfs::hostmount::MountSpec;
use tinyfs::{FS, PersistenceLayer, ProviderContext};
use tlogfs::PondUserMetadata;

/// Lightweight steward for the host filesystem.
///
/// No control table, no audit log, no Delta Lake transactions.
/// Each "transaction" simply creates an `FS` from the hostmount
/// persistence layer and a standalone DataFusion session.
///
/// When mount specs are present, the host filesystem is wrapped with
/// an `OverlayPersistence` that injects factory nodes at mount points.
pub struct HostSteward {
    /// Root directory for the hostmount
    root_path: PathBuf,
    /// Overlay mount specifications (from --hostmount flags)
    mount_specs: Vec<MountSpec>,
}

impl HostSteward {
    /// Create a new host steward rooted at the given directory.
    ///
    /// The directory must exist and be accessible.
    #[must_use]
    pub fn new(root_path: PathBuf, mount_specs: Vec<MountSpec>) -> Self {
        Self {
            root_path,
            mount_specs,
        }
    }

    /// Get the root path of this host steward.
    #[must_use]
    pub fn root_path(&self) -> &std::path::Path {
        &self.root_path
    }

    /// Begin a host "transaction" (creates FS + session).
    ///
    /// There is no distinction between read and write transactions
    /// on the host filesystem -- both return the same `HostTransaction`.
    /// The `meta` is carried for debugging/logging, not for audit.
    ///
    /// If mount specs are present, the persistence layer is wrapped with
    /// `OverlayPersistence` to inject factory nodes at mount points.
    pub async fn begin(
        &mut self,
        meta: &PondUserMetadata,
    ) -> Result<HostTransaction, StewardError> {
        let hostmount = tinyfs::hostmount::HostmountPersistence::new(self.root_path.clone())?;

        let session = Arc::new(utilities::query_session::pond_session()?);
        let persistence_arc: Arc<dyn PersistenceLayer> = if self.mount_specs.is_empty() {
            Arc::new(hostmount)
        } else {
            // Process mount specs into overlay entries
            let root_overlays =
                Self::process_mount_specs(&hostmount, &self.mount_specs, &session).await?;

            log::debug!("[HOST] Created {} overlay mounts", root_overlays.len());

            Arc::new(tinyfs::hostmount::OverlayPersistence::new(
                hostmount,
                root_overlays,
            ))
        };

        let fs = FS::from_arc(persistence_arc.clone());

        log::debug!(
            "[HOST] Begin transaction: root={:?}, mounts={}, meta={:?}",
            self.root_path,
            self.mount_specs.len(),
            meta.args
        );

        Ok(HostTransaction {
            fs,
            session,
            persistence: persistence_arc,
            meta: meta.clone(),
        })
    }

    /// Process mount specs by reading config files and creating factory nodes.
    ///
    /// Uses two-phase construction so that factories see sibling overlays:
    ///   Phase 1: Create factory nodes with temporary (bare host) context.
    ///   Phase 2: Build OverlayPersistence from Phase 1 results, then
    ///            recreate all factory nodes with the full overlay context.
    ///
    /// This enables cross-overlay references (e.g., an analysis factory
    /// reading from a sibling reduce factory via series:///reduced/...).
    async fn process_mount_specs(
        hostmount: &tinyfs::hostmount::HostmountPersistence,
        specs: &[MountSpec],
        session: &SessionContext,
    ) -> Result<HashMap<String, tinyfs::Node>, StewardError> {
        // We need a temporary FS + ProviderContext to read config files.
        let temp_persistence: Arc<dyn PersistenceLayer> = Arc::new(
            tinyfs::hostmount::HostmountPersistence::new(hostmount.root_path().to_path_buf())?,
        );
        let temp_fs = FS::from_arc(temp_persistence.clone());
        let temp_session = Arc::new(utilities::query_session::isolated(session));
        let temp_provider_context = ProviderContext::new(temp_session, temp_persistence);

        // Read all config files from host filesystem (only needs temp context)
        let mut spec_configs: Vec<(String, String, Vec<u8>)> = Vec::new();
        let mut dir_overlays: HashMap<String, tinyfs::Node> = HashMap::new();
        for spec in specs {
            if spec.remaining_path().is_some() {
                return Err(StewardError::ControlTable(format!(
                    "Nested mount paths not yet supported: '{}'. Only depth-1 mounts (e.g., /reduced) are currently implemented.",
                    spec.mount_path
                )));
            }

            let mount_name = spec.root_component().to_string();
            let factory_name = resolve_factory_alias(&spec.factory_name);

            // "dir" pseudo-factory: bind-mount a host directory directly.
            // No config file needed — config_path IS the host directory path.
            if factory_name == "dir" {
                let dir_path = hostmount.root_path().join(&spec.config_path);
                if !dir_path.is_dir() {
                    return Err(StewardError::ControlTable(format!(
                        "Host directory '{}' does not exist (mount '{}')",
                        dir_path.display(),
                        spec.mount_path
                    )));
                }

                let mount_id_bytes = format!("hostmount:{}:dir", mount_name);
                let parent_part_id = tinyfs::PartID::from_node_id(tinyfs::FileID::root().node_id());
                let child_file_id = tinyfs::FileID::from_content(
                    parent_part_id,
                    tinyfs::EntryType::DirectoryPhysical,
                    mount_id_bytes.as_bytes(),
                    tinyfs::local_pond_uuid(),
                );

                let dir_handle =
                    tinyfs::hostmount::HostDirectory::new_handle(dir_path.clone(), child_file_id);
                let node =
                    tinyfs::Node::new(child_file_id, tinyfs::NodeType::Directory(dir_handle));
                _ = dir_overlays.insert(mount_name.clone(), node);

                log::info!(
                    "[HOST] Mounted directory '{}' at '/{}'",
                    dir_path.display(),
                    mount_name
                );
                continue;
            }

            log::debug!(
                "[HOST] Processing mount: {} -> factory={}, config={}",
                spec.mount_path,
                factory_name,
                spec.config_path
            );

            let config_path = format!("/{}", spec.config_path);
            let config_bytes = {
                let root = temp_fs.root().await.map_err(|e| {
                    StewardError::ControlTable(format!("Failed to open hostmount root: {}", e))
                })?;
                let mut reader = root.async_reader_path(&config_path).await.map_err(|e| {
                    StewardError::ControlTable(format!(
                        "Failed to open config file '{}': {}",
                        spec.config_path, e
                    ))
                })?;

                let mut buffer = Vec::new();
                use tokio::io::AsyncReadExt;
                _ = reader.read_to_end(&mut buffer).await.map_err(|e| {
                    StewardError::ControlTable(format!(
                        "Failed to read config file '{}': {}",
                        spec.config_path, e
                    ))
                })?;
                buffer
            };

            log::debug!(
                "[HOST] Read {} bytes from config '{}'",
                config_bytes.len(),
                spec.config_path
            );

            spec_configs.push((mount_name, factory_name, config_bytes));
        }

        // If there are only dir bind-mounts and no factory specs, skip
        // the two-phase factory construction.
        if spec_configs.is_empty() {
            return Ok(dir_overlays);
        }

        // Phase 1: Create factory nodes with temporary context.
        // These nodes let us build the OverlayPersistence structure.
        let mut phase1_overlays =
            Self::create_overlay_nodes(&spec_configs, &temp_provider_context).await?;
        // Include dir mounts so factories can see them in phase 1
        phase1_overlays.extend(dir_overlays.clone());

        // Build the OverlayPersistence with Phase 1 nodes so we can
        // create a ProviderContext that sees ALL mounts.
        let overlay_hostmount =
            tinyfs::hostmount::HostmountPersistence::new(hostmount.root_path().to_path_buf())?;
        let overlay_persistence: Arc<dyn PersistenceLayer> = Arc::new(
            tinyfs::hostmount::OverlayPersistence::new(overlay_hostmount, phase1_overlays),
        );
        let overlay_session = Arc::new(utilities::query_session::isolated(session));
        let overlay_provider_context = ProviderContext::new(overlay_session, overlay_persistence);

        // Phase 2: Recreate factory nodes with the full overlay context.
        // Now each factory can resolve paths to sibling overlays.
        let mut final_overlays =
            Self::create_overlay_nodes(&spec_configs, &overlay_provider_context).await?;

        // Merge in dir bind-mounts (these don't need factory context)
        final_overlays.extend(dir_overlays);

        Ok(final_overlays)
    }

    /// Create overlay nodes from spec configs using the given provider context.
    async fn create_overlay_nodes(
        spec_configs: &[(String, String, Vec<u8>)],
        provider_context: &ProviderContext,
    ) -> Result<HashMap<String, tinyfs::Node>, StewardError> {
        let mut root_overlays: HashMap<String, tinyfs::Node> = HashMap::new();

        for (mount_name, factory_name, config_bytes) in spec_configs {
            let mount_id_bytes = format!("hostmount:{}:{}", mount_name, factory_name);
            let parent_part_id = tinyfs::PartID::from_node_id(tinyfs::FileID::root().node_id());

            let creates_directory = FactoryRegistry::factory_creates_directory(factory_name)
                .map_err(|e| {
                    StewardError::ControlTable(format!(
                        "Factory '{}' not found: {}",
                        factory_name, e
                    ))
                })?;

            if creates_directory {
                let entry_type = tinyfs::EntryType::DirectoryDynamic;
                let child_file_id = tinyfs::FileID::from_content(
                    parent_part_id,
                    entry_type,
                    mount_id_bytes.as_bytes(),
                    tinyfs::local_pond_uuid(),
                );
                let factory_context =
                    tinyfs::FactoryContext::new(provider_context.clone(), child_file_id);
                let dir_handle =
                    FactoryRegistry::create_directory(factory_name, config_bytes, factory_context)
                        .map_err(|e| {
                            StewardError::ControlTable(format!(
                                "Failed to create factory directory for mount '/{}': {}",
                                mount_name, e
                            ))
                        })?;

                let node =
                    tinyfs::Node::new(child_file_id, tinyfs::NodeType::Directory(dir_handle));
                _ = root_overlays.insert(mount_name.clone(), node);
            } else {
                let entry_type = tinyfs::EntryType::TableDynamic;
                let child_file_id = tinyfs::FileID::from_content(
                    parent_part_id,
                    entry_type,
                    mount_id_bytes.as_bytes(),
                    tinyfs::local_pond_uuid(),
                );
                let factory_context =
                    tinyfs::FactoryContext::new(provider_context.clone(), child_file_id);
                let file_handle =
                    FactoryRegistry::create_file(factory_name, config_bytes, factory_context)
                        .await
                        .map_err(|e| {
                            StewardError::ControlTable(format!(
                                "Failed to create factory file for mount '/{}': {}",
                                mount_name, e
                            ))
                        })?;

                let node = tinyfs::Node::new(child_file_id, tinyfs::NodeType::File(file_handle));
                _ = root_overlays.insert(mount_name.clone(), node);
            }

            log::info!(
                "[HOST] Mounted factory '{}' at '/{}'",
                factory_name,
                mount_name
            );
        }

        Ok(root_overlays)
    }
}

/// Resolve factory name aliases.
///
/// `dyndir` is a short alias for `dynamic-dir`.
fn resolve_factory_alias(name: &str) -> String {
    match name {
        "dyndir" => "dynamic-dir".to_string(),
        other => other.to_string(),
    }
}

/// A host filesystem "transaction".
///
/// Not a real transaction -- the host filesystem has no commit/rollback.
/// Provides `FS` access (via `Deref`) and `ProviderContext` /
/// `SessionContext` for DataFusion queries against host files.
pub struct HostTransaction {
    /// The hostmount-backed filesystem
    fs: FS,
    /// Standalone DataFusion session
    session: Arc<SessionContext>,
    /// Persistence layer (shared with fs, used for ProviderContext)
    persistence: Arc<dyn PersistenceLayer>,
    /// Command metadata for debugging (not persisted -- host has no control table)
    meta: PondUserMetadata,
}

impl HostTransaction {
    /// Get a `ProviderContext` for this host transaction.
    #[must_use]
    pub fn provider_context(&self) -> ProviderContext {
        ProviderContext::new(self.session.clone(), self.persistence.clone())
    }

    /// Get the DataFusion `SessionContext`.
    #[must_use]
    pub fn session_context(&self) -> Arc<SessionContext> {
        self.session.clone()
    }

    /// Look up the factory name for a filesystem node.
    ///
    /// On the host filesystem, factory names will eventually come from
    /// the URL scheme (e.g., `host+sitegen://site.yaml`). For now,
    /// returns `None` -- factory support is wired in Phase 5.
    pub async fn get_factory_for_node(
        &self,
        _id: tinyfs::FileID,
    ) -> Result<Option<String>, tinyfs::Error> {
        Ok(None)
    }

    /// Get the factory name and config bytes for a dynamic node.
    /// Host transactions don't have dynamic nodes, so this always returns None.
    pub async fn get_dynamic_node_config(
        &self,
        _id: tinyfs::FileID,
    ) -> Result<Option<(String, Vec<u8>)>, tinyfs::Error> {
        Ok(None)
    }

    /// Get the debug metadata for this transaction.
    #[must_use]
    pub fn meta(&self) -> &PondUserMetadata {
        &self.meta
    }
}

impl Deref for HostTransaction {
    type Target = FS;

    fn deref(&self) -> &Self::Target {
        &self.fs
    }
}
