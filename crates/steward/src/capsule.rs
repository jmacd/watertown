// SPDX-License-Identifier: Apache-2.0

//! Build a format-independent recovery capsule from the current live pond.

mod payloads;
mod physical;

pub use payloads::CapsulePayloads;
use physical::build_physical_node;
use std::collections::{HashMap, HashSet};

use sync_store::{
    CapsuleDynamicMetadata, CapsuleEntry, CapsuleManifest, CapsuleNode, CapsuleSource,
    ManifestEntry, ObjectHash, decode_recipe,
};
use tinyfs::EntryType;

use crate::{LimiterSet, Ship, StewardError};

/// A verified capsule manifest and the plain payload objects it references.
#[derive(Debug)]
pub struct CapsuleBuild {
    /// Canonical logical snapshot.
    pub manifest: CapsuleManifest,
    /// Distinct payloads staged on disk by BLAKE3 content address.
    pub payloads: CapsulePayloads,
    reused_payloads: HashSet<ObjectHash>,
}

impl CapsuleBuild {
    /// Number of payload objects inherited from the prior capsule generation.
    #[must_use]
    pub fn reused_payload_count(&self) -> usize {
        self.reused_payloads.len()
    }
}

/// Build a recovery capsule from the pond's current immutable content tip.
///
/// Payloads are staged on disk. File leaves are hashed in chunks; table leaves
/// are read in batches, first to measure canonical rows and then to hash them.
///
/// # Errors
///
/// Returns an error when the source content graph is inconsistent, a payload
/// is missing or corrupt, a table uses an unsupported logical schema, or the
/// resulting capsule violates its format contract.
pub async fn build_recovery_capsule(ship: &Ship) -> Result<CapsuleBuild, StewardError> {
    build_recovery_capsule_with_prior(ship, None).await
}

/// Build a capsule while reusing unchanged logical leaves from `prior`.
///
/// Reused payloads are not restaged; publication must use the matching
/// incremental publisher so their presence in the current remote generation
/// is checked before advancing the reference.
pub async fn build_recovery_capsule_incremental(
    ship: &Ship,
    prior: &CapsuleManifest,
) -> Result<CapsuleBuild, StewardError> {
    build_recovery_capsule_with_prior(ship, Some(prior)).await
}

async fn build_recovery_capsule_with_prior(
    ship: &Ship,
    prior: Option<&CapsuleManifest>,
) -> Result<CapsuleBuild, StewardError> {
    let materialized = crate::content_tree::materialize_content_objects(ship).await?;
    build_recovery_capsule_from_materialized(ship, &materialized, prior).await
}

pub(crate) async fn build_recovery_capsule_from_materialized(
    ship: &Ship,
    materialized: &crate::content_tree::MaterializedObjects,
    prior: Option<&CapsuleManifest>,
) -> Result<CapsuleBuild, StewardError> {
    let manifest_root = materialized.manifest_root.ok_or_else(|| {
        StewardError::Content("materialized pond has no manifest root".to_string())
    })?;
    let native_entries = materialized
        .manifest_records
        .iter()
        .map(|record| record.entry.clone())
        .collect::<Vec<_>>();
    let paths = resolve_paths(&native_entries)?;

    let pond_id = ship.control_table().pond_id_uuid().to_string();
    let commits = crate::content_tree::read_log_leaves(
        ship.data_persistence().table().clone(),
        ship.data_persistence().store_path(),
        &pond_id,
    )
    .await?;
    let tip_bytes = commits
        .last()
        .ok_or_else(|| StewardError::Content("pond has no content tip".to_string()))?;
    let source_commit = sync_store::Commit::decode(tip_bytes)
        .map_err(|error| StewardError::Content(format!("decode content tip: {error}")))?;
    if source_commit.manifest_root != manifest_root {
        return Err(StewardError::Content(format!(
            "manifest map roots to {} but the content tip names {}",
            manifest_root.to_hex(),
            source_commit.manifest_root.to_hex()
        )));
    }
    let source_tip = source_commit.hash();

    let mut payloads = CapsulePayloads::new()?;
    let mut reused_payloads = HashSet::new();
    let mut entries = Vec::with_capacity(native_entries.len());
    for native in &native_entries {
        let path = paths
            .get(&native.node_id)
            .cloned()
            .ok_or_else(|| StewardError::Content(format!("no path for node {}", native.node_id)))?;
        let prior_node = prior
            .and_then(|manifest| manifest.entries.iter().find(|entry| entry.path == path))
            .map(|entry| &entry.node);
        let node = match native.entry_type {
            EntryType::DirectoryPhysical => CapsuleNode::Directory,
            EntryType::Symlink => {
                let target = match prior_node {
                    Some(CapsuleNode::Symlink { target }) if target.hash == native.child_hash => {
                        let _ = reused_payloads.insert(target.hash);
                        target.clone()
                    }
                    _ => {
                        payloads
                            .stage(ship, materialized, native.child_hash)
                            .await?
                    }
                };
                CapsuleNode::Symlink { target }
            }

            EntryType::DirectoryDynamic | EntryType::FileDynamic | EntryType::TableDynamic => {
                let metadata = dynamic_metadata(native, &path)?;
                let recipe = match prior_node {
                    Some(CapsuleNode::Dynamic { recipe, .. })
                        if recipe.hash == native.child_hash =>
                    {
                        let _ = reused_payloads.insert(recipe.hash);
                        recipe.clone()
                    }
                    _ => {
                        let recipe = payloads
                            .stage(ship, materialized, native.child_hash)
                            .await?;
                        let bytes = std::fs::read(payloads.path(recipe.hash)).map_err(|error| {
                            StewardError::Content(format!("read staged recipe for {path}: {error}"))
                        })?;
                        let _ = decode_recipe(&bytes).map_err(|error| {
                            StewardError::Content(format!("decode recipe for {path}: {error}"))
                        })?;
                        recipe
                    }
                };
                CapsuleNode::Dynamic { recipe, metadata }
            }
            EntryType::FilePhysicalVersion
            | EntryType::FilePhysicalSeries
            | EntryType::TablePhysicalVersion
            | EntryType::TablePhysicalSeries => {
                build_physical_node(
                    ship,
                    materialized,
                    native,
                    &path,
                    prior_node,
                    &mut payloads,
                    &mut reused_payloads,
                )
                .await?
            }
        };
        entries.push(CapsuleEntry {
            path,
            entry_type: native.entry_type,
            source_node_id: native.node_id.clone(),
            node,
        });
    }

    let metadata = ship.control_table().pond_metadata();
    let source = CapsuleSource {
        pond_id,
        birthplace: metadata.birthplace.clone(),
        source_tip,
        // Derive generation time from the immutable source tip so retrying an
        // unchanged push produces the same manifest root.
        exported_at_micros: source_commit.provenance.time_micros,
        tool_version: env!("CARGO_PKG_VERSION").to_string(),
    };
    let manifest = CapsuleManifest::new(source, entries).map_err(StewardError::Content)?;
    let declared: HashSet<ObjectHash> = manifest
        .payload_objects()
        .map_err(StewardError::Content)?
        .into_iter()
        .map(|object| object.hash)
        .collect();
    let actual: HashSet<ObjectHash> = payloads
        .objects()
        .map(|object| object.hash)
        .chain(reused_payloads.iter().copied())
        .collect();
    if declared != actual {
        return Err(StewardError::Content(
            "capsule payload closure differs from materialized payloads".to_string(),
        ));
    }
    Ok(CapsuleBuild {
        manifest,
        payloads,
        reused_payloads,
    })
}

fn dynamic_metadata(
    native: &ManifestEntry,
    path: &str,
) -> Result<Option<CapsuleDynamicMetadata>, StewardError> {
    match native.versions.as_slice() {
        [] => Ok(None),
        [metadata]
            if metadata.min_event_time.is_none()
                && metadata.max_event_time.is_none()
                && metadata.extended_attributes.is_none() =>
        {
            let timestamp = metadata.timestamp.ok_or_else(|| {
                StewardError::Content(format!(
                    "dynamic node {path:?} has a metadata record without a timestamp"
                ))
            })?;
            Ok(Some(CapsuleDynamicMetadata { timestamp }))
        }
        [metadata] => Err(StewardError::Content(format!(
            "dynamic node {path:?} has unsupported metadata: timestamp={:?}, \
             min_event_time={:?}, max_event_time={:?}, extended_attributes={:?}",
            metadata.timestamp,
            metadata.min_event_time,
            metadata.max_event_time,
            metadata.extended_attributes
        ))),
        metadata => Err(StewardError::Content(format!(
            "dynamic node {path:?} has {} metadata records; expected at most one",
            metadata.len()
        ))),
    }
}

/// Install the current static recovery recipe under a remote's budget.
pub async fn open_and_publish_recovery_recipe_limited(
    url: &str,
    storage_options: HashMap<String, String>,
    limits: &mut LimiterSet,
) -> Result<sync_store::RecoveryRecipePublishOutcome, StewardError> {
    crate::storage_meter::metered_op(
        url,
        limits,
        Box::pin(async move {
            let remote = sync_store::ContentRemote::open_at_url(url, storage_options)
                .await
                .map_err(|error| StewardError::Aborted(format!("open remote {url}: {error}")))?;
            remote
                .publish_recovery_recipe_watertown_commit_v1()
                .await
                .map_err(|error| StewardError::Content(format!("publish recovery recipe: {error}")))
        }),
    )
    .await
}

/// Verify the current static recovery recipe under a remote's budget.
pub async fn open_and_inspect_recovery_recipe_limited(
    url: &str,
    storage_options: HashMap<String, String>,
    limits: &mut LimiterSet,
) -> Result<ObjectHash, StewardError> {
    crate::storage_meter::metered_op(
        url,
        limits,
        Box::pin(async move {
            let remote = sync_store::ContentRemote::open_at_url(url, storage_options)
                .await
                .map_err(|error| StewardError::Aborted(format!("open remote {url}: {error}")))?;
            remote
                .inspect_recovery_recipe_watertown_commit_v1()
                .await
                .map_err(|error| StewardError::Content(format!("inspect recovery recipe: {error}")))
        }),
    )
    .await
}

fn resolve_paths(entries: &[ManifestEntry]) -> Result<HashMap<String, String>, StewardError> {
    let by_id: HashMap<&str, &ManifestEntry> = entries
        .iter()
        .map(|entry| (entry.node_id.as_str(), entry))
        .collect();
    let root = entries
        .iter()
        .find(|entry| entry.parent_node_id.is_empty() && entry.name.is_empty())
        .ok_or_else(|| StewardError::Content("native manifest has no root".to_string()))?;
    let mut paths = HashMap::new();
    let _ = paths.insert(root.node_id.clone(), "/".to_string());
    let mut visiting = HashSet::new();
    for entry in entries {
        let _ = resolve_path(&entry.node_id, &by_id, &mut paths, &mut visiting)?;
    }
    Ok(paths)
}

fn resolve_path(
    node_id: &str,
    entries: &HashMap<&str, &ManifestEntry>,
    paths: &mut HashMap<String, String>,
    visiting: &mut HashSet<String>,
) -> Result<String, StewardError> {
    if let Some(path) = paths.get(node_id) {
        return Ok(path.clone());
    }
    if !visiting.insert(node_id.to_string()) {
        return Err(StewardError::Content(format!(
            "cycle in native manifest at node {node_id}"
        )));
    }
    let entry = entries.get(node_id).ok_or_else(|| {
        StewardError::Content(format!("native manifest references missing node {node_id}"))
    })?;
    let parent = resolve_path(&entry.parent_node_id, entries, paths, visiting)?;
    let path = if parent == "/" {
        format!("/{}", entry.name)
    } else {
        format!("{parent}/{}", entry.name)
    };
    let _ = visiting.remove(node_id);
    let _ = paths.insert(node_id.to_string(), path.clone());
    Ok(path)
}
