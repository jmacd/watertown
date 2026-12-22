// SPDX-FileCopyrightText: 2026 Caspar Water Company
//
// SPDX-License-Identifier: Apache-2.0

#[cfg(feature = "sprintr")]
sprintr_prototype::attributes! {
    /// Resolution of the output time bucket, in seconds
    pub resolution: u64 = "watertown.rollup.resolution_seconds";
    /// Plan selected from the current source map and the persisted manifest
    pub decision: str = "watertown.rollup.decision";
    /// Number of entries in the current source map
    pub current_sources: u64 = "watertown.rollup.current_sources";
    /// Number of entries in the previous source map
    pub previous_sources: u64 = "watertown.rollup.previous_sources";
    /// TinyFS file identity, including its partition and originating pond
    pub file: str = "watertown.file.id";
    /// Path of the resolved file
    pub file_path: str = "watertown.file.path";
    /// TinyFS entry type of the resolved node
    pub file_type: str = "watertown.file.entry_type";
    /// Original command-line argument vector, including the executable
    pub command_args: [String] = "process.command_args";
    /// Oplog version requested by a committed lookup
    pub file_version: u64 = "watertown.file.version";
    /// The accepted lookup span that requested this work
    pub requested_by: entity(sprintr_prototype::schema::span) = "watertown.requested_by";
    /// Watertown operation active when this work was created
    pub operation: entity(sprintr_prototype::schema::span) = "watertown.operation";
    /// DataFusion operator partition active when this work was created
    pub operator_context: entity(sprintr_prototype::schema::span) = "datafusion.operator_context";
    /// Name supplied by the physical ExecutionPlan
    pub operator_name: str = "datafusion.operator.name";
    /// Child position from the root of the optimized physical plan
    pub node_path: str = "datafusion.node.path";
    /// Definition record for this physical plan node
    pub plan_node: entity(sprintr_prototype::schema::log_record) = "datafusion.plan_node";
    /// Definition record for the parent node in the optimized plan
    pub parent_node: entity(sprintr_prototype::schema::log_record) = "datafusion.parent_node";
    /// The table provider instance being resolved, registered or scanned
    pub provider_instance: entity(table_provider) = "datafusion.provider";
    /// Member provider used to construct a composite logical table
    pub input_provider: entity(table_provider) = "datafusion.input_provider";
    /// Catalog name used to register a provider
    pub table_alias: str = "datafusion.table.alias";
    /// Requested projection indices, in order (asterisk means all columns)
    pub scan_projection: [String] = "datafusion.scan.projection";
    /// Predicates supplied to the provider by DataFusion
    pub scan_filters: [String] = "datafusion.scan.filters";
    /// Maximum rows requested by this scan
    pub scan_limit: u64 = "datafusion.scan.limit";
    /// Output partition passed to ExecutionPlan::execute
    pub partition: u64 = "datafusion.partition";
    /// Tokio's task ID observed on the executing worker, not on the submitting task
    pub tokio_task_id: str = "tokio.task.id";
    /// DataFusion's metric or pruning counter name
    pub metric_name: str = "datafusion.metric.name";
    /// Sum of reported counter values for this plan node's output partition at close
    pub metric_value: u64 = "datafusion.metric.value";
    /// Whether the stream reached a clean end, failed, or was dropped early
    pub stream_outcome: str = "datafusion.stream.outcome";
    /// Candidate nonempty versions after version selection
    pub candidates: u64 = "watertown.scan.candidate_versions";
    /// Version inputs retained for the scan
    pub retained: u64 = "watertown.scan.retained_versions";
    /// Versioned TinyFS object store location
    pub object: str = "watertown.io.object";
    /// Number of bytes returned by a range read or streamed body chunk
    pub bytes_read: u64 = "watertown.io.bytes_read";
    /// Inclusive start of a returned byte interval
    pub byte_offset: u64 = "watertown.io.offset";
    /// Size of the object addressed by the request
    pub object_size: u64 = "watertown.io.size";
    /// TinyFS request whose resolution triggered this work
    pub io_request: entity(sprintr_prototype::schema::span) = "watertown.io.request";
    /// File metadata cache instance serving a lookup
    pub metadata_cache: entity(file_metadata_cache) = "datafusion.metadata_cache";
    /// Outcome reported by the file metadata cache
    pub cache_status: str = "datafusion.cache.status";
    /// Modification time on the cached object metadata
    pub cached_modified: str = "datafusion.cache.last_modified";
    /// Modification time returned by the store or supplied for cache insertion
    pub object_modified: str = "watertown.io.last_modified";
}

#[cfg(feature = "sprintr")]
sprintr_prototype::entities! {
    /// One DataFusion TableProvider instance, independent of its catalog aliases
    #[anonymous]
    pub table_provider = "datafusion.table_provider";
    /// Shared DataFusion file metadata cache
    #[anonymous]
    pub file_metadata_cache = "datafusion.file_metadata_cache";
}

use datafusion::catalog::TableProvider;
use std::sync::Arc;

// One process recording per pond invocation. A failed observation disables
// new instrumentation, never the operation being observed.
#[cfg(feature = "sprintr")]
static INCOMPLETE: std::sync::OnceLock<String> = std::sync::OnceLock::new();

#[cfg(feature = "sprintr")]
pub fn incomplete(error: impl std::fmt::Display) {
    _ = INCOMPLETE.get_or_init(|| error.to_string());
}

#[cfg(feature = "sprintr")]
#[must_use]
pub fn failure() -> Option<&'static str> {
    INCOMPLETE.get().map(String::as_str)
}

#[cfg(feature = "sprintr")]
#[must_use]
pub fn active() -> bool {
    failure().is_none() && sprintr_prototype::Context::current().span().is_some()
}

/// Only for recorder operations. Application results must pass through unchanged.
#[cfg(feature = "sprintr")]
pub fn best_effort<T>(observation: Result<T, impl std::fmt::Display>) -> Option<T> {
    match observation {
        Ok(value) => Some(value),
        Err(error) => {
            incomplete(error);
            None
        }
    }
}

#[cfg(feature = "sprintr")]
static RESTRICTED: std::sync::atomic::AtomicBool = std::sync::atomic::AtomicBool::new(false);

/// Select the unattended profile before starting the process recorder.
#[cfg(feature = "sprintr")]
pub fn restrict_details() {
    RESTRICTED.store(true, std::sync::atomic::Ordering::Relaxed);
}

#[cfg(feature = "sprintr")]
pub(crate) fn restricted() -> bool {
    RESTRICTED.load(std::sync::atomic::Ordering::Relaxed)
}

/// Paths, expressions and error messages may contain user input.
#[cfg(feature = "sprintr")]
#[must_use]
pub fn detail(text: &str) -> &str {
    if restricted() { "[omitted]" } else { text }
}

pub fn resolved_provider(
    provider: Arc<dyn TableProvider>,
    url: &impl std::fmt::Display,
    inputs: impl Iterator<Item = (String, String)>,
    event_time_lo: Option<i64>,
    version_gt: Option<i64>,
) -> Arc<dyn TableProvider> {
    #[cfg(feature = "sprintr")]
    if active() {
        return best_effort(crate::recording_provider::resolved(
            Arc::clone(&provider),
            url,
            inputs,
            event_time_lo,
            version_gt,
        ))
        .unwrap_or(provider);
    }
    let _ = (url, inputs, event_time_lo, version_gt);
    provider
}

#[cfg(feature = "sprintr")]
pub fn provider_role(
    provider: &Arc<dyn TableProvider>,
) -> Option<sprintr_prototype::EntityContext> {
    crate::recording_provider::role(provider)
}

pub fn provider_inputs(
    composite: &Arc<dyn TableProvider>,
    inputs: &[(String, Arc<dyn TableProvider>)],
) {
    #[cfg(feature = "sprintr")]
    if active()
        && let Some(role) = crate::recording_provider::role(composite)
    {
        _ = best_effort(role.in_scope(|| -> std::io::Result<()> {
            for (path, input) in inputs {
                let target = crate::recording_provider::target(input)
                    .ok_or_else(|| std::io::Error::other("missing observed composite input"))?;
                input_provider.context(target)?.in_scope(|| {
                    sprintr_prototype::info!("combined input {}", file_path = detail(path))
                });
            }
            Ok(())
        }));
    }
    let _ = (composite, inputs);
}

#[cfg(feature = "sprintr")]
#[must_use]
pub fn span_role(
    span: &sprintr_prototype::Span,
    role: &'static sprintr_prototype::Attribute<sprintr_prototype::EntityHandle>,
) -> Option<sprintr_prototype::EntityContext> {
    best_effort(
        span.export(execution_guid())
            .ok_or_else(|| std::io::Error::other("operation span start was not accepted"))
            .and_then(|target| role.context(&target)),
    )
}

/// Within a recorded file operation, bind the resolved TinyFS identity rather
/// than re-resolving a path (which may be a glob or name a different version).
#[macro_export]
macro_rules! pond_file_trace_await {
    ($future:expr, $node:expr, $message:literal) => {
        $crate::pond_trace_await!(
            $future,
            attributes = [
                $crate::recording::file.bind($node.id().to_string()),
                $crate::recording::file_path
                    .bind($crate::recording::detail(&$node.path.to_string_lossy())),
                $crate::recording::file_type.bind($node.entry_type().as_str()),
            ],
            $message
        )
    };
}

#[cfg(feature = "sprintr")]
pub fn execution_guid() -> std::num::NonZeroU128 {
    static GUID: std::sync::OnceLock<std::num::NonZeroU128> = std::sync::OnceLock::new();
    *GUID.get_or_init(|| {
        uuid::Uuid::new_v4()
            .as_u128()
            .try_into()
            .expect("UUIDv4 has nonzero version bits")
    })
}

/// Scope the committed query to its own lookup; pending reads never call this.
pub async fn oplog_lookup<T, E>(
    id: impl std::fmt::Display,
    version: u64,
    query: impl Future<Output = Result<T, E>>,
) -> Result<T, E> {
    #[cfg(feature = "sprintr")]
    if active() {
        use sprintr_prototype::{Instrument, span};
        let lookup = span!(
            "oplog lookup: version {} of {}",
            file_version = version,
            file = id.to_string().as_str()
        );
        // The binding applies to the work, not to the start or end of its requester.
        if let Some(role) = span_role(&lookup, &requested_by) {
            return query.instrument(role).instrument(lookup).await;
        }
    }
    #[cfg(not(feature = "sprintr"))]
    let _ = (id, version);
    query.await
}

/// A missing operation link leaves the original future and its output intact.
#[cfg(feature = "sprintr")]
#[macro_export]
macro_rules! pond_trace_await {
    ($future:expr, $($message:tt)*) => {{
        let work = $future;
        if $crate::recording::active() {
            let owner = $crate::sprintr::span!($($message)*);
            match $crate::recording::span_role(&owner, &$crate::recording::operation) {
                Some(role) => $crate::sprintr::Instrument::instrument(
                    $crate::sprintr::Instrument::instrument(work, role), owner).await,
                None => work.await,
            }
        } else {
            work.await
        }
    }};
}

#[cfg(not(feature = "sprintr"))]
#[macro_export]
macro_rules! pond_trace_await {
    ($future:expr, $($message:tt)*) => {
        $future.await
    };
}

#[cfg(feature = "sprintr")]
#[macro_export]
macro_rules! pond_trace_event {
    ($($message:tt)*) => {
        if $crate::recording::active() {
            $crate::sprintr::info!($($message)*);
        }
    };
}

#[cfg(not(feature = "sprintr"))]
#[macro_export]
macro_rules! pond_trace_event {
    ($($message:tt)*) => {};
}
