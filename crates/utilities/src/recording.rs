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
    /// Candidate nonempty versions after version selection
    pub candidates: u64 = "watertown.scan.candidate_versions";
    /// Version inputs retained for the scan
    pub retained: u64 = "watertown.scan.retained_versions";
    /// Versioned TinyFS object store location
    pub object: str = "watertown.io.object";
    /// Number of bytes returned by a successful range read
    pub bytes_read: u64 = "watertown.io.bytes_read";
}

/// Await actual work inside a child span when a recording is active.
#[cfg(feature = "sprintr")]
#[macro_export]
macro_rules! pond_trace_await {
    ($future:expr, $($message:tt)*) => {{
        let work = $future;
        if $crate::sprintr::Context::current().span().is_some() {
            let owner = $crate::sprintr::span!($($message)*).into_owner();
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
