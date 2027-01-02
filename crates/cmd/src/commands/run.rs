// SPDX-FileCopyrightText: 2025 Caspar Water Company
//
// SPDX-License-Identifier: Apache-2.0

//! Run command - executes factory configurations from pond nodes or host files

use crate::common::{ShipContext, TargetContext, classify_target};
use anyhow::{Context, Result, anyhow};
use futures::TryFutureExt;
use log::{debug, error};
use provider::FactoryRegistry;
use provider::registry::{ExecutionContext, FactoryError};
use sprintr_prototype::{because, reason};
use tokio::io::AsyncReadExt;
use utilities::{
    env_substitution,
    recording::{Diagnostic, file_path},
};

use super::run_summary::recording::factory;
use super::run_summary::{self, RunPhases, RunWork};

/// Execute a run configuration
pub async fn run_command(
    ship_context: &ShipContext,
    config_path: &str,
    extra_args: Vec<String>,
    read_only: bool,
) -> Result<()> {
    let work = run_target(ship_context, config_path, extra_args, read_only);
    run_summary::observe(work).await
}

async fn run_target(
    ship_context: &ShipContext,
    config_path: &str,
    extra_args: Vec<String>,
    read_only: bool,
) -> Result<()> {
    log::debug!(
        "Running configuration: {} with args: {:?}",
        config_path,
        utilities::recording::recorded_args(&extra_args)
    );

    match classify_target(config_path)? {
        TargetContext::Host(_) if read_only => Err(anyhow!("--read-only requires a pond node")),
        TargetContext::Host(_) => run_host_command(ship_context, config_path, extra_args).await,
        TargetContext::Pond(path) => {
            let resolved = if path.starts_with('/') {
                path
            } else {
                super::control::resolve_short_factory_name(ship_context, &path)
                    .in_span("resolve short name")
                    .await?
            };
            let mut phases = RunPhases::new();
            let result =
                run_pond_command(ship_context, &resolved, extra_args, read_only, &mut phases).await;
            phases.report(&resolved, result.is_ok());
            result
        }
    }
}

/// Execute a factory from a host filesystem config file.
///
/// The factory name comes from the URL scheme (e.g., `host+sitegen://site.yaml`
/// means factory=`sitegen`). The config bytes come from reading the host file.
/// No pond is required.
async fn run_host_command(
    ship_context: &ShipContext,
    config_path: &str,
    extra_args: Vec<String>,
) -> Result<()> {
    // Parse the URL to extract factory name from the scheme
    let url = provider::Url::parse(config_path)
        .map_err(|e| anyhow!("Failed to parse URL '{}': {}", config_path, e))?;

    let factory_name = url.scheme().to_string();
    run_summary::record_factory(&factory_name);

    // Validate that the scheme is actually a factory (not a format provider or builtin)
    match provider::SchemeRegistry::classify(&factory_name) {
        Some(provider::SchemeKind::Factory) => {}
        Some(provider::SchemeKind::Format) => {
            return Err(anyhow!(
                "'{}' is a format provider, not a factory. Use 'pond cat' for format providers.",
                factory_name
            ));
        }
        Some(provider::SchemeKind::Builtin) => {
            return Err(anyhow!(
                "'{}' is a builtin scheme, not a factory.",
                factory_name
            ));
        }
        None => {
            return Err(anyhow!(
                "Unknown scheme '{}'. Not a registered factory or format provider.",
                factory_name
            ));
        }
    }

    // Open host steward
    let mut ship = ship_context.open_host()?;
    let tx = ship.begin_write(&ship_context.command_metadata()).await?;

    // Read config bytes from host filesystem
    let host_path = url.path();
    let config_bytes = {
        let mut reader = tx
            .root()
            .await?
            .async_reader_path(host_path)
            .await
            .map_err(because!(
                "Failed to open host file: {}",
                file_path = host_path
            ))?;

        let mut buffer = Vec::new();
        _ = reader.read_to_end(&mut buffer).await.map_err(because!(
            "Failed to read host file: {}",
            file_path = host_path
        ))?;
        buffer
    };

    log::debug!(
        "Executing host factory '{}' with {} bytes from '{}'",
        factory_name,
        config_bytes.len(),
        host_path
    );

    // Expand env references (${env:VAR}) at runtime so that
    // config files can reference environment variables for secrets.
    // Use lenient expansion so multi-doc pond configs (where only the
    // factory section's vars need to resolve) don't fail on unrelated
    // env refs in other documents.
    let config_str = std::str::from_utf8(&config_bytes)
        .with_context(|| format!("Config file is not valid UTF-8: {}", host_path))?;
    let config_bytes = if env_substitution::has_env_refs(config_str) {
        env_substitution::substitute_env_vars_lenient(config_str).into_bytes()
    } else {
        config_bytes
    };

    // Resolve the config node's FileID for the factory context.
    // On the host filesystem the FileID is deterministic from the path.
    let root = tx.root().await?;
    let (_parent_wd, lookup_result) = root.resolve_path(host_path).await.map_err(because!(
        "Failed to resolve host path: {}",
        file_path = host_path
    ))?;

    let node_id = match lookup_result {
        tinyfs::Lookup::Found(node) => node.id(),
        _ => return Err(anyhow!("Host file not found: {}", host_path)),
    };

    // Build the factory context -- no pond metadata for host execution
    let provider_context = tx.provider_context()?;
    let factory_context = provider::FactoryContext::new(provider_context, node_id);

    let mut execution_context = ExecutionContext::pond_readwriter(extra_args);
    if let Some(host_root) = ship_context.explicit_host_root()? {
        execution_context = execution_context.with_host_root(host_root);
    }
    let invocation = Invocation {
        factory_name,
        config_bytes,
        factory_context,
        execution_context,
    };
    invocation.execute(None).await?;

    _ = tx.commit().await?;
    debug!("[OK] Host factory execution complete");
    Ok(())
}

/// Execute a pond factory and finish its transaction exactly once.
async fn run_pond_command(
    ship_context: &ShipContext,
    config_path: &str,
    extra_args: Vec<String>,
    read_only: bool,
    phases: &mut RunPhases,
) -> Result<()> {
    let mut ship = ship_context.open_pond().in_span("open pond").await?;
    phases.enter("begin");

    // Beginning the transaction borrows the ship.
    let all_factory_modes = ship.control_table().factory_modes().clone();
    let pond_metadata = ship.control_table().get_pond_metadata().clone();

    log::debug!("Loaded factory modes: {:?}", all_factory_modes);

    let meta = ship_context.command_metadata();
    let mut tx = if read_only {
        ship.begin_read(&meta).in_span("begin read").await?
    } else {
        ship.begin_write(&meta).in_span("begin write").await?
    };
    phases.enter("setup");

    let begin = tx
        .as_pond()
        .and_then(steward::StewardTransactionGuard::recorded_begin);
    let result = prepare_factory(
        &mut tx,
        config_path,
        extra_args,
        all_factory_modes,
        pond_metadata,
        ship_context.explicit_host_root()?,
    )
    .in_span("prepare factory")
    .and_then(|invocation| {
        phases.enter("factory");
        invocation.execute(begin)
    })
    .await;
    if let Err(error) = result {
        return Err(phases.abort(tx, error).await);
    }

    phases.enter("local_commit");
    _ = tx
        .commit_reporting_local_completion(|| phases.local_complete())
        .in_span("finish transaction")
        .await?;
    debug!("Configuration executed successfully");
    debug!("[OK] Execution complete");
    Ok(())
}

/// The inputs to one factory call, whether loaded from a host file or a pond.
struct Invocation {
    factory_name: String,
    config_bytes: Vec<u8>,
    factory_context: provider::FactoryContext,
    execution_context: ExecutionContext,
}

impl Invocation {
    async fn execute(self, begin: Option<sprintr_prototype::GlobalRecordRef>) -> Result<()> {
        let name = &self.factory_name;
        FactoryRegistry::execute::<FactoryError>(
            name,
            &self.config_bytes,
            self.factory_context,
            self.execution_context,
        )
        .in_factory(name, begin)
        .await
        .inspect_err(|error| {
            error!("Factory '{name}' execution error: {error}");
            if let Some(source) = error.source() {
                error!("Caused by: {source}");
            }
        })
        .map_err(|error| {
            let wrap = because!("Execution failed for factory '{}'", factory = name);
            if let Some(failure) = error.downcast_ref::<Diagnostic>() {
                let report = wrap(Box::new(failure.reason.clone()) as FactoryError);
                anyhow::Error::new(Diagnostic::new(wrap(error), report))
            } else {
                anyhow::Error::new(wrap(error))
            }
        })?;
        Ok(())
    }
}

async fn prepare_factory(
    tx: &mut steward::Transaction<'_>,
    config_path: &str,
    extra_args: Vec<String>,
    all_factory_modes: std::collections::HashMap<String, String>,
    pond_metadata: tlogfs::PondMetadata,
    host_root: Option<std::path::PathBuf>,
) -> Result<Invocation> {
    // Get filesystem root (guard derefs to FS)
    let root = tx.root().await?;

    // Get the node ID for the config file
    let (parent_wd, lookup_result) = root.resolve_path(config_path).await.map_err(because!(
        "Failed to resolve path: {}",
        file_path = config_path
    ))?;

    let config_node = match lookup_result {
        tinyfs::Lookup::Found(node) => node,
        tinyfs::Lookup::NotFound(_, _) => {
            return Err(
                reason!("Configuration file not found: {}", file_path = config_path).into(),
            );
        }
        tinyfs::Lookup::Empty(_) => {
            return Err(reason!("Invalid path: {}", file_path = config_path).into());
        }
    };

    // Get node ID for querying the factory
    let node_id = config_node.id();

    // Get the factory name from the oplog
    let factory_name = tx
        .get_factory_for_node(node_id)
        .await
        .with_context(|| format!("Failed to get factory for: {}", config_path))?
        .ok_or_else(|| {
            anyhow!(
                "Configuration file has no associated factory: {}",
                config_path
            )
        })?;
    run_summary::record_factory(&factory_name);

    let snapshot_seq = tx
        .as_pond()
        .filter(|guard| guard.is_read_transaction())
        .map(|guard| guard.txn_meta().txn_seq);
    if snapshot_seq.is_some()
        && FactoryRegistry::post_commit_access(&factory_name)
            != Some(provider::PostCommitAccess::ReadOnly)
    {
        return Err(anyhow!(
            "Factory '{factory_name}' does not support read-only execution"
        ));
    }

    // Read the configuration.
    // For file-based dynamic nodes, read via async_reader_path.
    // For directory-based dynamic nodes (e.g., git-ingest), retrieve
    // config from the oplog via get_dynamic_node_config.
    let config_bytes = if config_node.entry_type().is_directory() {
        let (_factory, config) = tx
            .get_dynamic_node_config(node_id)
            .await
            .with_context(|| format!("Failed to get dynamic config for: {}", config_path))?
            .ok_or_else(|| anyhow!("Directory node has no dynamic config: {}", config_path))?;
        config
    } else {
        let mut reader = root
            .async_reader_path(config_path)
            .await
            .map_err(because!("Failed to open file: {}", file_path = config_path))?;

        let mut buffer = Vec::new();
        _ = reader
            .read_to_end(&mut buffer)
            .await
            .map_err(because!("Failed to read file: {}", file_path = config_path))?;
        buffer
    };

    log::debug!(
        "Executing configuration with factory '{}' ({} bytes)",
        factory_name,
        config_bytes.len()
    );

    // Expand env references (${env:VAR}) at runtime so that
    // secrets are never persisted in the oplog.
    // Raw references are stored by mknod; expansion happens here.
    let config_bytes = expand_config_templates(&config_bytes, config_path)?;

    // Build args: if extra_args provided, use those; otherwise use factory mode from control table
    let args = if !extra_args.is_empty() {
        log::debug!(
            "Factory '{}' using explicit args: {:?}",
            factory_name,
            utilities::recording::recorded_args(&extra_args)
        );
        extra_args
    } else {
        all_factory_modes
            .get(&factory_name)
            .map(|mode| {
                log::debug!("Factory '{}' has mode: {}", factory_name, mode);
                vec![mode.clone()]
            })
            .unwrap_or_else(|| {
                if snapshot_seq.is_some() {
                    return vec!["push".to_string()];
                }
                log::debug!(
                    "Factory '{}' has no mode set, using empty args (will default to 'push')",
                    factory_name
                );
                vec![]
            })
    };

    // Create factory context with pond metadata (pre-loaded above)
    let provider_context = tx.provider_context()?;
    let mut factory_context =
        provider::FactoryContext::with_metadata(provider_context, node_id, pond_metadata);

    // If the factory config lives inside a foreign mount (detected by
    // resolve_path crossing a pond boundary), chroot the factory so
    // context.root() resolves paths within the mount point.
    if !parent_wd.effective_root().id().has_root_ids() {
        log::info!(
            "Factory at '{}' is inside a foreign mount, setting effective root",
            config_path
        );
        factory_context = factory_context.with_effective_root(parent_wd.effective_root().clone());
    }

    let mut execution_context = if let Some(seq) = snapshot_seq {
        factory_context = factory_context.with_txn_seq(seq);
        ExecutionContext::control_reader(args)
    } else {
        ExecutionContext::pond_readwriter(args)
    };
    if let Some(host_root) = host_root {
        execution_context = execution_context.with_host_root(host_root);
    }
    Ok(Invocation {
        factory_name,
        config_bytes,
        factory_context,
        execution_context,
    })
}

/// Expand `${env:VAR}` references in config bytes.
///
/// Supports `${env:VAR}` and `${env:VAR:-default}` for reading environment
/// variables at runtime.  Config files stored in the pond contain raw
/// references; this function resolves them just before factory execution
/// so that secrets are never persisted in the oplog.
fn expand_config_templates(config_bytes: &[u8], source_path: &str) -> Result<Vec<u8>> {
    let content = std::str::from_utf8(config_bytes)
        .with_context(|| format!("Config file is not valid UTF-8: {}", source_path))?;

    // If there are no env references, skip expansion for efficiency
    if !env_substitution::has_env_refs(content) {
        return Ok(config_bytes.to_vec());
    }

    let expanded =
        env_substitution::substitute_env_vars(content)
            .map_err(|e| {
                anyhow!(
                    "Failed to expand environment variables in config '{}':\n  {}\n  \
                Tip: Use ${{env:VAR}} to read environment variables, ${{env:VAR:-default}} for defaults",
                    source_path,
                    e
                )
            })?;

    Ok(expanded.into_bytes())
}

#[cfg(test)]
mod tests {
    use provider::{SchemeKind, SchemeRegistry};

    #[test]
    fn test_no_scheme_conflicts() {
        let conflicts = SchemeRegistry::find_conflicts();
        assert!(
            conflicts.is_empty(),
            "Scheme name conflicts detected: {:?}",
            conflicts
        );
    }

    #[test]
    fn test_executable_factories_classified() {
        // External executable factories (linked via cmd)
        assert_eq!(
            SchemeRegistry::classify("sitegen"),
            Some(SchemeKind::Factory)
        );
        assert_eq!(
            SchemeRegistry::classify("hydrovu"),
            Some(SchemeKind::Factory)
        );
    }

    #[test]
    fn test_factory_scheme_url_parsing() {
        // Verify that host+factory URLs parse correctly and the
        // scheme is the factory name
        let url = provider::Url::parse("host+sitegen:///site.yaml").unwrap();
        assert!(url.is_host());
        assert_eq!(url.scheme(), "sitegen");
        assert_eq!(url.path(), "/site.yaml");

        // Factory name is recognized in the unified registry
        assert_eq!(
            SchemeRegistry::classify(url.scheme()),
            Some(SchemeKind::Factory)
        );
    }

    #[test]
    fn test_format_not_accepted_as_factory() {
        // csv is a format provider, not a factory
        assert_eq!(SchemeRegistry::classify("csv"), Some(SchemeKind::Format));
        assert_ne!(SchemeRegistry::classify("csv"), Some(SchemeKind::Factory));
    }
}
