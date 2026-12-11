// SPDX-FileCopyrightText: 2025 Caspar Water Company
//
// SPDX-License-Identifier: Apache-2.0

//! Temporal reduce dynamic factory for TLogFS
//!
//! This factory creates temporal downsampling views from existing data sources,
//! providing time-bucketed aggregations similar to the original reduce module but
//! using the modern TLogFS dynamic factory system.
//!
//! ## Factory Type: `temporal-reduce`
//!
//! Creates a dynamic directory with resolution-based files, where each resolution
//! represents a different temporal downsampling level (e.g., 1h, 6h, 1d).
//!
//! ## Configuration
//!
//! ```yaml
//! entries:
//!   - name: "single_site"
//!     factory: "temporal-reduce"
//!     config:
//!       in_pattern: "series:///combined/*"  # URL pattern to match source files
//!       out_pattern: "$0"           # Output basename pattern using captured groups
//!       time_column: "timestamp"    # Column containing timestamp
//!       resolutions: [1h, 2h, 4h, 12h, 24h]
//!       aggregations:
//!         - type: "avg"
//!           # Glob patterns supported: * matches any characters
//!           # "Vulink*.Temperature.C" matches "Vulink1.Temperature.C", "Vulink2.Temperature.C", etc.
//!           columns: ["Vulink*.Temperature.C", "AT500_Surface.Temperature.C"]
//!         - type: "min"
//!           columns: ["Vulink*.Temperature.C", "AT500_Surface.Temperature.C"]
//!         - type: "max"  # columns optional - applies to all numeric columns
//! ```
//!
//! ## Generated Structure
//!
//! The factory creates a directory with files named by resolution:
//! - `res=1h.series` - 1 hour aggregated data
//! - `res=6h.series` - 6 hour aggregated data  
//! - `res=1d.series` - 1 day aggregated data
//!
//! Each file contains time-bucketed aggregations built as typed logical plans.
//!
//! ## Multi-file glob patterns
//!
//! When `in_pattern` contains a glob (e.g., `oteljson:///ingest/casparwater*.json`)
//! that matches multiple files all mapping to the same `out_pattern`, the factory
//! combines the files belonging to each output, then applies the typed
//! reduction recipe. This allows temporal-reduce
//! to aggregate across many rotated log files or ingested data fragments in a
//! single pass.
//!
//! **Caveat -- schema inference shortcut:** The column schema is discovered from
//! the lexicographically last matching file (the newest for timestamped names),
//! skipping proven zero-point OTLP files. When all matches are proven empty,
//! explicit aggregation columns supply the empty output schema.
//! This works well when columns are only added over time (the newest file has
//! the most complete schema).  If files have **incompatible schemas** (e.g.,
//! columns renamed or removed), schema discovery may be incorrect.
//! Use `timeseries-join` for heterogeneous-schema merging, which performs proper
//! per-file schema discovery and alignment.

mod config;
mod directory;
mod membership;
mod plan;
mod rollup;
mod sql;

pub use config::{
    AggregationConfig, AggregationType, TemporalReduceConfig, TemporalReduceSeriesConfig,
};
pub use directory::{TemporalReduceDirectory, TemporalReduceSiteDirectory};
pub use plan::TemporalReduceSqlFile;

use crate::register_dynamic_factory;
use config::{validate_temporal_reduce_config, validate_temporal_reduce_series_config};
use serde_json::Value;
use std::sync::Arc;
use tinyfs::{DirHandle, Result as TinyFSResult, ResultExt};

/// Create a temporal reduce directory from configuration and context
fn create_temporal_reduce_directory(
    config: Value,
    context: crate::FactoryContext,
) -> TinyFSResult<DirHandle> {
    let temporal_config: TemporalReduceConfig =
        crate::factory::config_util::config_from_value(config, "Invalid temporal-reduce config")?;

    let directory = TemporalReduceDirectory::new(temporal_config, context)?;
    Ok(directory.create_handle())
}

fn create_temporal_reduce_series_handle(
    config: Value,
    context: crate::FactoryContext,
) -> TinyFSResult<tinyfs::FileHandle> {
    let series_config: TemporalReduceSeriesConfig = crate::factory::config_util::config_from_value(
        config,
        "Invalid temporal-reduce-series config",
    )?;
    let duration = humantime::parse_duration(&series_config.resolution)
        .map_other_context("Invalid temporal-reduce-series resolution")?;
    let source_path = series_config.in_pattern.path().to_owned();
    let pattern_url = series_config.in_pattern.to_string();
    let file = TemporalReduceSqlFile::new_direct(
        series_config.into_temporal_config(),
        duration,
        source_path,
        pattern_url,
        context,
    );
    Ok(tinyfs::FileHandle::new(Arc::new(tokio::sync::Mutex::new(
        Box::new(file),
    ))))
}

// Register the temporal-reduce factory
register_dynamic_factory!(
    name: "temporal-reduce",
    description: "Create temporal downsampling views with configurable resolutions and aggregations",
    directory: create_temporal_reduce_directory,
    validate: validate_temporal_reduce_config
);

register_dynamic_factory!(
    name: "temporal-reduce-series",
    description: "Create one directly addressable incrementally reduced time series",
    file: create_temporal_reduce_series_handle,
    validate: validate_temporal_reduce_series_config
);

#[cfg(test)]
mod tests;
