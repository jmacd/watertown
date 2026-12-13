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
    /// Number of bytes returned by a successful range read
    pub bytes_read: u64 = "watertown.io.bytes_read";
}

#[cfg(feature = "sprintr")]
pub fn span_role(
    span: &sprintr_prototype::Span,
    role: &'static sprintr_prototype::Attribute<sprintr_prototype::EntityHandle>,
) -> std::io::Result<sprintr_prototype::EntityContext> {
    let target = span
        .export(execution_guid())
        .ok_or_else(|| std::io::Error::other("operation span start was not accepted"))?;
    role.context(&target)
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
                $crate::recording::file_path.bind($node.path.to_string_lossy()),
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
pub async fn oplog_lookup<T, E: From<std::io::Error>>(
    id: impl std::fmt::Display,
    version: u64,
    query: impl Future<Output = Result<T, E>>,
) -> Result<T, E> {
    #[cfg(feature = "sprintr")]
    if sprintr_prototype::Context::current().span().is_some() {
        use sprintr_prototype::{Instrument, span};
        let lookup = span!(
            "oplog lookup: version {} of {}",
            file_version = version,
            file = id.to_string().as_str()
        );
        // The binding applies to the work, not to the start or end of its requester.
        return query
            .instrument(span_role(&lookup, &requested_by)?)
            .instrument(lookup)
            .await;
    }
    #[cfg(not(feature = "sprintr"))]
    let _ = (id, version);
    query.await
}

/// Await work in an explicitly named operation. The outer I/O result covers
/// establishing its role; the inner output belongs to the wrapped future.
#[cfg(feature = "sprintr")]
#[macro_export]
macro_rules! pond_trace_await {
    ($future:expr, $($message:tt)*) => {{
        let work = $future;
        if $crate::sprintr::Context::current().span().is_some() {
            let owner = $crate::sprintr::span!($($message)*);
            match $crate::recording::span_role(&owner, &$crate::recording::operation) {
                Ok(role) => Ok($crate::sprintr::Instrument::instrument(
                    $crate::sprintr::Instrument::instrument(work, role), owner).await),
                Err(e) => Err(e),
            }
        } else {
            Ok(work.await)
        }
    }};
}

#[cfg(not(feature = "sprintr"))]
#[macro_export]
macro_rules! pond_trace_await {
    ($future:expr, $($message:tt)*) => {
        ::std::io::Result::Ok($future.await)
    };
}

#[cfg(feature = "sprintr")]
#[macro_export]
macro_rules! pond_trace_event {
    ($($message:tt)*) => {
        if $crate::sprintr::Context::current().span().is_some() {
            $crate::sprintr::info!($($message)*);
        }
    };
}

#[cfg(not(feature = "sprintr"))]
#[macro_export]
macro_rules! pond_trace_event {
    ($($message:tt)*) => {};
}
