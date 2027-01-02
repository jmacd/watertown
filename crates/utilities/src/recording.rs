// SPDX-FileCopyrightText: 2026 Caspar Water Company
//
// SPDX-License-Identifier: Apache-2.0

sprintr_prototype::attributes! {
    /// Registered factory implementation
    pub run_factory: str = "watertown.run.factory";
    /// Begin record of the transaction responsible for this work
    pub transaction: entity(sprintr_prototype::schema::log_record) = "watertown.transaction";
    /// Resolution of the output time bucket, in seconds
    pub resolution: u64 = "watertown.rollup.resolution_seconds";
    /// Input to this level: original sources or the next-finer level
    pub rollup_input: str = "watertown.rollup.input";
    /// Resolution folded into this level, absent for direct source aggregation
    pub finer_resolution: u64 = "watertown.rollup.finer_resolution_seconds";
    /// Plan selected for this resolution
    pub decision: str = "watertown.rollup.decision";
    /// Observation that determined this level's plan
    pub decision_reason: str = "watertown.rollup.reason";
    /// Number of entries in the current source map
    pub current_sources: u64 = "watertown.rollup.current_sources";
    /// Number of entries in the previous source map
    pub previous_sources: u64 = "watertown.rollup.previous_sources";
    /// TinyFS file identity, including its partition and originating pond
    pub file: str = "watertown.file.id";
    /// Path of the resolved file
    pub file_path: str = "watertown.file.path";
    /// Local attachment name, independent of the remote URL and credentials
    pub remote_name: str = "watertown.replication.remote";
    /// TinyFS entry type of the resolved node
    pub file_type: str = "watertown.file.entry_type";
    /// Command-line argument vector, including the executable, with credentials masked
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

// DataFusion exposes accumulated partition totals, including earlier executions
// when the plan reuses its metrics set.
sprintr_prototype::instruments! {
    /// Rows produced by the operator partition
    pub output_rows: counter<u64> = "datafusion.output_rows", unit = "{row}", temporality = cumulative;
    /// Time spent computing in the operator partition
    pub elapsed_compute: counter<u64> = "datafusion.elapsed_compute", unit = "ns", temporality = cumulative;
    /// Spills by the operator partition
    pub spill_count: counter<u64> = "datafusion.spill_count", unit = "{spill}", temporality = cumulative;
    /// Bytes spilled by the operator partition
    pub spilled_bytes: counter<u64> = "datafusion.spilled_bytes", unit = "By", temporality = cumulative;
    /// Bytes scanned across files in the partition
    pub bytes_scanned: counter<u64> = "datafusion.bytes_scanned", unit = "By", temporality = cumulative;
    /// Row groups pruned by Bloom filters
    pub pruned_bloom: counter<u64> = "datafusion.row_groups_pruned_bloom_filter", unit = "{row_group}", temporality = cumulative;
    /// Row groups pruned by statistics
    pub pruned_statistics: counter<u64> = "datafusion.row_groups_pruned_statistics", unit = "{row_group}", temporality = cumulative;
    /// Row groups pruned by dynamic filters
    pub pruned_dynamic: counter<u64> = "datafusion.row_groups_pruned_dynamic_filter", unit = "{row_group}", temporality = cumulative;
}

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
static INCOMPLETE: std::sync::OnceLock<String> = std::sync::OnceLock::new();

pub fn incomplete(error: impl std::fmt::Display) {
    _ = INCOMPLETE.get_or_init(|| error.to_string());
}

#[must_use]
pub fn failure() -> Option<&'static str> {
    INCOMPLETE.get().map(String::as_str)
}

#[must_use]
pub fn active() -> bool {
    failure().is_none() && sprintr_prototype::Context::has_current_span()
}

/// A CLI diagnostic can contain arbitrary input. Keep its display and source
/// separate from the typed facts a recorder can safely publish.
#[derive(Debug)]
pub struct Diagnostic {
    original: Box<dyn std::error::Error + Send + Sync>,
    pub reason: sprintr_prototype::Reason,
}

impl Diagnostic {
    pub fn new(
        original: impl Into<Box<dyn std::error::Error + Send + Sync>>,
        reason: sprintr_prototype::Reason,
    ) -> Self {
        Self {
            original: original.into(),
            reason,
        }
    }
}

impl std::fmt::Display for Diagnostic {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        self.original.fmt(f)
    }
}

impl std::error::Error for Diagnostic {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        self.original.source()
    }
}

/// Only for recorder operations. Application results must pass through unchanged.
pub fn best_effort<T>(observation: Result<T, impl std::fmt::Display>) -> Option<T> {
    match observation {
        Ok(value) => Some(value),
        Err(error) => {
            incomplete(error);
            None
        }
    }
}

const CREDENTIAL_KEY: &str = concat!(
    r"(?:access[-_]key(?:[-_]id)?|secret[-_](?:access[-_])?key|",
    r"client[-_]secret|account[-_]key|api[-_]key|password|(?:access[-_]|sas[-_]|session[-_])?token|",
    r"sig|x-amz-(?:signature|credential|security-token))",
);

/// Also used for rejected invocations, before Clap has produced a typed command.
#[must_use]
pub fn recorded_args(args: &[String]) -> Vec<String> {
    static OPTION: std::sync::LazyLock<regex::Regex> = std::sync::LazyLock::new(|| {
        regex::Regex::new(&format!("(?i)^--{CREDENTIAL_KEY}$")).expect("credential options")
    });
    let mut mask_next = false;
    args.iter()
        .map(|arg| {
            let mask_value = mask_next;
            let key = arg.split_once('=').map_or(arg.as_str(), |(key, _)| key);
            let credential = OPTION.is_match(key);
            mask_next = credential && key == arg;
            if mask_value {
                "<redacted>".into()
            } else if credential && !mask_next {
                format!("{key}=<redacted>")
            } else {
                redact_credentials(arg).into_owned()
            }
        })
        .collect()
}

/// Mask credentials in URLs and diagnostic text without discarding the resource or query.
#[must_use]
pub fn redact_credentials(text: &str) -> std::borrow::Cow<'_, str> {
    use std::sync::LazyLock;
    static CREDENTIAL: LazyLock<regex::Regex> = LazyLock::new(|| {
        regex::Regex::new(&format!(
            r#"(?ix)
            (://)[^/?\#\s]*@ |
            (\b{CREDENTIAL_KEY}\s*=\s*)(?:"[^"]*"|'[^']*'|[^&\s\#]+) |
            (\bauthorization:\s*(?:basic|bearer)\s+)\S+"#
        ))
        .expect("credential fields")
    });
    CREDENTIAL.replace_all(text, |m: &regex::Captures<'_>| {
        if m.get(1).is_some() {
            "://<redacted>@".to_owned()
        } else {
            let key = m.get(2).or_else(|| m.get(3)).expect("credential key");
            format!("{}<redacted>", key.as_str())
        }
    })
}

pub fn resolved_provider(
    provider: Arc<dyn TableProvider>,
    url: &impl std::fmt::Display,
    inputs: impl Iterator<Item = (String, String)>,
    event_time_lo: Option<i64>,
    version_gt: Option<i64>,
) -> Arc<dyn TableProvider> {
    if !active() {
        return provider;
    }
    best_effort(crate::recording_provider::resolved(
        Arc::clone(&provider),
        url,
        inputs,
        event_time_lo,
        version_gt,
    ))
    .unwrap_or(provider)
}

pub fn provider_role(
    provider: &Arc<dyn TableProvider>,
) -> Option<sprintr_prototype::EntityContext> {
    if !active() {
        return None;
    }
    crate::recording_provider::role(provider)
}

pub fn provider_inputs(
    composite: &Arc<dyn TableProvider>,
    inputs: &[(String, Arc<dyn TableProvider>)],
) {
    let Some(role) = provider_role(composite) else {
        return;
    };
    let _composite = role.enter();
    for (path, input) in inputs {
        let Some(target) = crate::recording_provider::target(input) else {
            incomplete("missing observed composite input");
            return;
        };
        let Some(binding) = best_effort(input_provider.context(target)) else {
            return;
        };
        let _input = binding.enter();
        sprintr_prototype::info!("combined input {}", file_path = path);
    }
}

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
                $crate::recording::file_path.bind($node.path.to_string_lossy().as_ref()),
                $crate::recording::file_type.bind($node.entry_type().as_str()),
            ],
            $message
        )
    };
}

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
    trace_work(query, &requested_by, || {
        sprintr_prototype::span!(
            "oplog lookup: version {} of {}",
            file_version = version,
            file = id.to_string().as_str()
        )
    })
    .await
}

/// Choose the scope before awaiting. Separate await sites reserve multiple
/// large temporaries in debug poll frames, even when recording is off.
pub fn trace_work<F: Future>(
    work: F,
    role: &'static sprintr_prototype::Attribute<sprintr_prototype::EntityHandle>,
    start: impl FnOnce() -> sprintr_prototype::Span,
) -> impl Future<Output = F::Output> {
    use futures::future::Either;
    use sprintr_prototype::Instrument;

    if active() {
        let owner = start();
        if let Some(binding) = span_role(&owner, role) {
            return Either::Left(work.instrument(owner.with_binding(binding)));
        }
    }
    Either::Right(work)
}

/// A missing operation link leaves the original future and its output intact.
#[macro_export]
macro_rules! pond_trace_await {
    ($future:expr, $($message:tt)*) => {
        $crate::recording::trace_work($future, &$crate::recording::operation, || {
            $crate::sprintr::span!($($message)*)
        })
        .await
    };
}

#[macro_export]
macro_rules! pond_trace_event {
    ($($message:tt)*) => {
        if $crate::recording::active() {
            $crate::sprintr::info!($($message)*);
        }
    };
}
