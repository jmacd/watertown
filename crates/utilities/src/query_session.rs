// SPDX-FileCopyrightText: 2026 Caspar Water Company
//
// SPDX-License-Identifier: Apache-2.0

//! DataFusion execution policy shared by pond queries and standalone Delta scans.

use datafusion::error::{DataFusionError, Result};
use datafusion::execution::{
    cache::cache_manager::CacheManagerConfig, memory_pool::FairSpillPool,
    runtime_env::RuntimeEnvBuilder,
};
use datafusion::prelude::{SessionConfig, SessionContext};
use std::sync::Arc;

fn pond_config() -> SessionConfig {
    let mut config = SessionConfig::default()
        .with_target_partitions(2)
        .with_information_schema(true);
    let options = &mut config.options_mut().execution;
    options.parquet.pushdown_filters = true;
    options.parquet.reorder_filters = true;
    options.parquet.metadata_size_hint = Some(64 * 1024);
    options.split_file_groups_by_statistics = true;
    config
}

pub fn pond_session() -> Result<SessionContext> {
    with_config(pond_config())
}

pub fn pond_session_with_batch_size(batch_size: usize) -> Result<SessionContext> {
    with_config(pond_config().with_batch_size(batch_size))
}

fn with_config(config: SessionConfig) -> Result<SessionContext> {
    let limit_mb = match std::env::var("POND_MEMORY_LIMIT_MB") {
        Err(std::env::VarError::NotPresent) => 512,
        Ok(raw) => raw
            .parse::<usize>()
            .ok()
            .filter(|n| *n >= 64)
            .unwrap_or_else(|| {
                log::warn!("invalid POND_MEMORY_LIMIT_MB={raw:?}; using 512 MiB");
                512
            }),
        Err(e) => {
            return Err(DataFusionError::Configuration(format!(
                "POND_MEMORY_LIMIT_MB: {e}"
            )));
        }
    };
    let bytes = limit_mb.checked_mul(1024 * 1024).ok_or_else(|| {
        DataFusionError::Configuration(format!(
            "POND_MEMORY_LIMIT_MB={limit_mb} exceeds the addressable memory size"
        ))
    })?;
    let cache = CacheManagerConfig::default()
        .with_file_statistics_cache_limit(32 * 1024 * 1024)
        .with_list_files_cache_limit(32 * 1024 * 1024);
    #[cfg(feature = "sprintr")]
    let cache = crate::recording_cache::observe(cache)?;
    let runtime = RuntimeEnvBuilder::new()
        .with_cache_manager(cache)
        .with_memory_pool(Arc::new(FairSpillPool::new(bytes)))
        .build_arc()?;
    log::debug!(
        "DataFusion session: FairSpillPool {limit_mb} MiB, {} target partitions",
        config.target_partitions()
    );
    Ok(session(config, runtime))
}

#[allow(
    clippy::disallowed_methods,
    reason = "construct root and isolated sessions with their designated config and runtime"
)]
fn session(
    config: SessionConfig,
    runtime: Arc<datafusion::execution::runtime_env::RuntimeEnv>,
) -> SessionContext {
    #[cfg(feature = "sprintr")]
    if sprintr_prototype::Context::current().span().is_some() {
        let state = datafusion::execution::SessionStateBuilder::new()
            .with_config(config)
            .with_runtime_env(runtime)
            .with_default_features()
            .with_physical_optimizer_rule(Arc::new(crate::recording_plan::ObservePlan))
            .build();
        return SessionContext::new_with_state(state);
    }
    SessionContext::new_with_config_rt(config, runtime)
}

/// Fresh catalog for temporary names, with the parent's planner options,
/// memory pool, caches and object-store registrations.
#[must_use]
pub fn isolated(parent: &SessionContext) -> SessionContext {
    session(parent.state().config().clone(), parent.runtime_env())
}
