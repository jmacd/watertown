// SPDX-FileCopyrightText: 2025 Caspar Water Company
//
// SPDX-License-Identifier: Apache-2.0

//! Watertown Utilities
//!
//! Shared utilities used across Watertown crates

pub mod banner;
pub mod bao_outboard;
pub mod chunked_files;
pub mod env_substitution;
pub mod glob;
pub mod parquet_policy;
pub mod perf_trace;
pub mod query_session;
pub mod recording;
#[cfg(feature = "sprintr")]
mod recording_cache;
#[cfg(feature = "sprintr")]
mod recording_plan;
#[cfg(feature = "sprintr")]
mod recording_provider;
pub mod test_helpers;

#[cfg(feature = "sprintr")]
#[doc(hidden)]
pub use sprintr_prototype as sprintr;
