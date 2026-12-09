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
    /// Oplog version requested by a committed lookup
    pub file_version: u64 = "watertown.file.version";
    /// The accepted lookup span that requested this work
    pub requested_by: entity(sprintr_prototype::schema::span) = "watertown.requested_by";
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
        let target = lookup
            .export(execution_guid())
            .ok_or_else(|| std::io::Error::other("oplog lookup span start was not accepted"))?;
        // The binding applies to the work, not to the start or end of its requester.
        return query
            .instrument(requested_by.context(&target)?)
            .instrument(lookup)
            .await;
    }
    #[cfg(not(feature = "sprintr"))]
    let _ = (id, version);
    query.await
}

/// Await actual work inside a child span when a recording is active.
#[cfg(feature = "sprintr")]
#[macro_export]
macro_rules! pond_trace_await {
    ($future:expr, $($message:tt)*) => {{
        let work = $future;
        if $crate::sprintr::Context::current().span().is_some() {
            let owner = $crate::sprintr::span!($($message)*);
            $crate::sprintr::Instrument::instrument(work, owner).await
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
