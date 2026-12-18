// SPDX-FileCopyrightText: 2025 Caspar Water Company
//
// SPDX-License-Identifier: Apache-2.0

use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::collections::HashMap;
use std::time::Duration;
use tinyfs::{Result as TinyFSResult, ResultExt};

/// Aggregation types supported by the temporal reduce factory
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
#[cfg_attr(feature = "documentation", derive(schemars::JsonSchema))]
pub enum AggregationType {
    Avg,
    Min,
    Max,
    Count,
    Sum,
}

impl AggregationType {
    /// Convert to SQL function name
    pub(super) fn to_sql(&self) -> &'static str {
        match self {
            AggregationType::Avg => "AVG",
            AggregationType::Min => "MIN",
            AggregationType::Max => "MAX",
            AggregationType::Count => "COUNT",
            AggregationType::Sum => "SUM",
        }
    }
}

/// Configuration for a single aggregation operation
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
#[cfg_attr(feature = "documentation", derive(schemars::JsonSchema))]
pub struct AggregationConfig {
    /// Type of aggregation (avg, min, max, count, sum)
    #[serde(rename = "type")]
    pub agg_type: AggregationType,

    /// Columns to apply the aggregation to
    /// If not specified, applies to all numeric columns
    /// Use ["*"] for count operations
    #[serde(default)]
    pub columns: Option<Vec<String>>,
}

/// Configuration for a direct single-resolution temporal-reduce series.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
#[cfg_attr(feature = "documentation", derive(schemars::JsonSchema))]
pub struct TemporalReduceSeriesConfig {
    pub in_pattern: crate::Url,
    pub time_column: String,
    /// Exact source columns retained as grouping keys alongside the time bucket.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub group_by: Vec<String>,
    pub resolution: String,
    pub aggregations: Vec<AggregationConfig>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub output_aliases: Option<HashMap<String, String>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub transforms: Option<Vec<String>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub allowed_lateness: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub seal_target_bytes: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_live_segments: Option<usize>,
}

impl TemporalReduceSeriesConfig {
    pub(super) fn into_temporal_config(self) -> TemporalReduceConfig {
        TemporalReduceConfig {
            in_pattern: self.in_pattern,
            out_pattern: String::new(),
            time_column: self.time_column,
            group_by: self.group_by,
            resolutions: vec![self.resolution],
            aggregations: self.aggregations,
            output_aliases: self.output_aliases,
            transforms: self.transforms,
            allowed_lateness: self.allowed_lateness,
            seal_target_bytes: self.seal_target_bytes,
            max_live_segments: self.max_live_segments,
        }
    }
}

/// Configuration for the temporal-reduce factory
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
#[cfg_attr(feature = "documentation", derive(schemars::JsonSchema))]
pub struct TemporalReduceConfig {
    /// Input URL pattern to match source files (supports glob patterns)
    pub in_pattern: crate::Url,

    /// Output basename pattern using captured groups (e.g., "$0", "$1") - no URL scheme
    pub out_pattern: String,

    /// Name of the timestamp column
    pub time_column: String,

    /// Exact source columns retained as grouping keys alongside the time bucket.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub group_by: Vec<String>,

    /// List of temporal resolutions (e.g., "1h", "6h", "1d")
    /// Parsed using humantime::parse_duration
    pub resolutions: Vec<String>,

    /// Aggregation operations to perform
    pub aggregations: Vec<AggregationConfig>,

    /// Optional final output aliases keyed by the default `<column>.<aggregate>` name.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub output_aliases: Option<HashMap<String, String>>,

    /// Optional list of table transform factory paths to apply to input TableProvider.
    /// Transforms are applied in order before SQL execution.
    /// Each transform is a path like "/etc/hydro_rename"
    #[serde(skip_serializing_if = "Option::is_none")]
    pub transforms: Option<Vec<String>>,

    /// Maximum allowed lateness for the segment partial-aggregate cache: how far behind
    /// the newest bucket a late/backfilled sample may still land before its
    /// output bucket is treated as sealed. Buckets older than
    /// `newest_bucket - allowed_lateness` are frozen into immutable segment files and
    /// never recomputed, which bounds the rollup's working set to this window
    /// instead of all history. Parsed with `humantime::parse_duration`; defaults
    /// to one day. Data arriving older than the sealed watermark is not an
    /// error: the segments covering it are unsealed and recomputed from source.
    /// Changing this value invalidates the merged (segment) cache, which is
    /// rebuilt from the cached source versions.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub allowed_lateness: Option<String>,

    /// Minimum accumulated size before frozen buckets are sealed into an
    /// immutable segment file. Accepts a byte count; defaults to
    /// [`crate::partial_aggregate_cache::SEAL_TARGET_BYTES`].
    ///
    /// Unlike `allowed_lateness`, changing this does NOT invalidate the cache:
    /// a segment already sealed is correct at any target, so the new value simply
    /// governs the next seal. Exposed mainly so the tradeoff can be measured
    /// against real data -- larger means fewer files but a heavier hot-window
    /// recompute each build. The fixed sealable-backlog span backstop still
    /// applies when output remains below this byte target.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub seal_target_bytes: Option<u64>,

    /// Maximum number of segment files to leave live per resolution before
    /// compaction merges them regardless of size class. Defaults to
    /// [`crate::partial_aggregate_cache::MAX_LIVE_SEGMENTS`]. Like `seal_target_bytes`, changing
    /// it invalidates nothing.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_live_segments: Option<usize>,
}

/// Default maximum allowed lateness when `allowed_lateness` is unset: one day.
const DEFAULT_ALLOWED_LATENESS: Duration = Duration::from_secs(24 * 60 * 60);

impl TemporalReduceConfig {
    pub(super) fn validate_group_by(&self) -> TinyFSResult<()> {
        let mut unique = std::collections::HashSet::new();
        for group in &self.group_by {
            if group.is_empty()
                || group == &self.time_column
                || group == "time_bucket"
                || group.starts_with("__p_")
            {
                return Err(tinyfs::Error::Other(format!(
                    "invalid or reserved temporal-reduce group column '{group}'"
                )));
            }
            if !unique.insert(group) {
                return Err(tinyfs::Error::Other(format!(
                    "duplicate temporal-reduce group column '{group}'"
                )));
            }
            if self
                .output_aliases
                .as_ref()
                .is_some_and(|aliases| aliases.values().any(|output| output == group))
            {
                return Err(tinyfs::Error::Other(format!(
                    "temporal-reduce group column '{group}' conflicts with an output alias"
                )));
            }
        }
        Ok(())
    }

    /// Resolve the configured maximum allowed lateness as whole seconds,
    /// defaulting to [`DEFAULT_ALLOWED_LATENESS`]. Parsing failures are a hard
    /// error so a malformed duration surfaces instead of silently defaulting.
    pub(super) fn allowed_lateness_secs(&self) -> TinyFSResult<i64> {
        let dur = match &self.allowed_lateness {
            Some(s) => humantime::parse_duration(s).map_err(|e| {
                tinyfs::Error::Other(format!(
                    "temporal-reduce: invalid allowed_lateness '{}': {}",
                    s, e
                ))
            })?,
            None => DEFAULT_ALLOWED_LATENESS,
        };
        Ok(dur.as_secs() as i64)
    }

    /// Resolve the seal threshold in bytes, defaulting to
    /// [`crate::partial_aggregate_cache::SEAL_TARGET_BYTES`].
    pub(super) fn seal_target_bytes(&self) -> u64 {
        self.seal_target_bytes
            .unwrap_or(crate::partial_aggregate_cache::SEAL_TARGET_BYTES)
    }

    /// Resolve the compaction backstop, defaulting to
    /// [`crate::partial_aggregate_cache::MAX_LIVE_SEGMENTS`]. Clamped to at least 1 so a
    /// nonsense setting cannot make compaction spin.
    pub(super) fn max_live_segments(&self) -> usize {
        self.max_live_segments
            .unwrap_or(crate::partial_aggregate_cache::MAX_LIVE_SEGMENTS)
            .max(1)
    }
}

/// Canonical string over the parts of a temporal-reduce config that change the
/// meaning of the cached partials: the source pattern, the finest resolution at
/// which partials are stored, the time column, and the schema-filled
/// aggregation set. Feeds [`crate::partial_aggregate_cache::cfg_hash`].
///
/// The output resolution is deliberately excluded: partials are stored once at
/// the finest resolution and shared across every coarser resolution of the same
/// site, which re-bin them at merge time.
pub(super) fn partial_aggregate_cfg_canonical(
    filled: &TemporalReduceConfig,
    finest_interval: Duration,
    pattern_url: &str,
) -> String {
    use std::fmt::Write;
    let mut s = String::new();
    let _ = write!(
        s,
        "src={};finest={}s;ts={};",
        pattern_url,
        finest_interval.as_secs(),
        filled.time_column
    );
    if let Some(row_recipe) = crate::FormatRegistry::row_recipe(filled.in_pattern.scheme()) {
        let _ = write!(s, "format={row_recipe};");
    }
    for agg in &filled.aggregations {
        let _ = write!(s, "agg={}:", agg.agg_type.to_sql());
        if let Some(cols) = &agg.columns {
            for col in cols {
                let _ = write!(s, "{},", col);
            }
        }
        s.push(';');
    }
    if let Some(aliases) = &filled.output_aliases {
        let mut aliases = aliases.iter().collect::<Vec<_>>();
        aliases.sort_unstable();
        for (source, output) in aliases {
            let _ = write!(s, "alias={source}:{output};");
        }
    }
    if !filled.group_by.is_empty() {
        let _ = write!(s, "groups={:?};", filled.group_by);
    }
    s
}

/// Parse the resolution list and validate that it nests: sorted ascending, each
/// coarser interval is an exact integer multiple of the next-finer one. Returns
/// the durations sorted finest-first.
///
/// Nesting guarantees a finer bucket never splits across a coarser boundary, so
/// every coarser resolution can be derived by re-binning the finest partials
/// rather than rescanning raw history.
pub(super) fn parse_nesting_resolutions(resolutions: &[String]) -> TinyFSResult<Vec<Duration>> {
    let mut durations = Vec::with_capacity(resolutions.len());
    for res_str in resolutions {
        let d = humantime::parse_duration(res_str)
            .map_other_context(format!("Invalid resolution '{}'", res_str))?;
        if d.as_nanos() == 0 {
            return Err(tinyfs::Error::Other(format!(
                "Invalid resolution '{}': must be non-zero",
                res_str
            )));
        }
        durations.push(d);
    }
    durations.sort();
    for win in durations.windows(2) {
        let finer = win[0].as_nanos();
        let coarser = win[1].as_nanos();
        if coarser % finer != 0 {
            return Err(tinyfs::Error::Other(format!(
                "Non-nesting resolutions: {:?} is not an integer multiple of {:?}; \
                 each coarser resolution must be an integer multiple of the next finer one \
                 so cascaded rollups stay exact",
                win[1], win[0]
            )));
        }
    }
    Ok(durations)
}

/// Match a column name against a glob pattern using tinyfs glob matching logic
///
/// Supports simple patterns with a single `*` wildcard:
/// - `"Vulink*.Temperature.C"` matches `"Vulink1.Temperature.C"`, `"Vulink2.Temperature.C"`, etc.
/// - `"Vulink*"` matches any column starting with "Vulink"
/// - `"*.Temperature.C"` matches any column ending with ".Temperature.C"
/// - `"*"` matches any column name
///
/// # Design
/// This reuses the same wildcard matching logic from `tinyfs::glob::WildcardComponent::Wildcard`
/// without requiring the full path parsing infrastructure. Column names aren't paths, so we
/// apply the pattern matching directly to the string.
///
/// # Limitations
/// - Only supports a single `*` wildcard per pattern (no `**` or multiple `*`)
/// - Multiple wildcards fall back to exact string matching
/// - No bracket expressions or other advanced glob features
pub(super) fn match_column_pattern(column: &str, pattern: &str) -> bool {
    // If no wildcard, do exact match
    if !pattern.contains('*') {
        return column == pattern;
    }

    // Parse the pattern as a single component (not a path)
    // We can reuse the Wildcard variant logic directly
    let asterisk_count = pattern.chars().filter(|&c| c == '*').count();

    // Only support single wildcard patterns for simplicity
    if asterisk_count != 1 {
        return column == pattern; // Fall back to exact match
    }

    let wildcard_idx = pattern.find('*').expect("wildcard checked");
    let prefix = if wildcard_idx > 0 {
        Some(&pattern[..wildcard_idx])
    } else {
        None
    };

    let suffix = if wildcard_idx < pattern.len() - 1 {
        Some(&pattern[wildcard_idx + 1..])
    } else {
        None
    };

    // Match logic from WildcardComponent::Wildcard
    let prefix_str = prefix.unwrap_or("");
    let suffix_str = suffix.unwrap_or("");

    column.starts_with(prefix_str)
        && column.ends_with(suffix_str)
        && column.len() >= prefix_str.len() + suffix_str.len()
}

/// Validate temporal reduce configuration
pub(super) fn validate_temporal_reduce_config(config: &[u8]) -> TinyFSResult<Value> {
    let (config_value, temporal_config) = crate::factory::config_util::parse_yaml_config::<
        TemporalReduceConfig,
    >(config, "Invalid temporal-reduce config")?;

    // Additional validation: resolutions must parse and nest (each coarser
    // interval an integer multiple of the next finer) so cascaded rollups stay
    // exact.
    _ = parse_nesting_resolutions(&temporal_config.resolutions)?;

    // Surface a malformed allowed_lateness at config time, not mid-build.
    _ = temporal_config.allowed_lateness_secs()?;
    temporal_config.validate_group_by()?;

    Ok(config_value)
}

pub(super) fn validate_temporal_reduce_series_config(config: &[u8]) -> TinyFSResult<Value> {
    let (config_value, series_config) = crate::factory::config_util::parse_yaml_config::<
        TemporalReduceSeriesConfig,
    >(config, "Invalid temporal-reduce-series config")?;
    if series_config.in_pattern.path().contains(['*', '?']) {
        return Err(tinyfs::Error::Other(
            "temporal-reduce-series requires one exact logical source URL; use temporal-reduce for glob patterns".to_owned(),
        ));
    }
    if series_config.aggregations.is_empty() {
        return Err(tinyfs::Error::Other(
            "temporal-reduce-series requires at least one aggregation".to_owned(),
        ));
    }
    _ = parse_nesting_resolutions(std::slice::from_ref(&series_config.resolution))?;
    let temporal_config = series_config.into_temporal_config();
    _ = temporal_config.allowed_lateness_secs()?;
    temporal_config.validate_group_by()?;
    if let Some(aliases) = &temporal_config.output_aliases {
        let mut outputs = std::collections::HashSet::new();
        for (source, output) in aliases {
            if source.is_empty() || output.is_empty() {
                return Err(tinyfs::Error::Other(
                    "temporal-reduce-series output aliases must not be empty".to_owned(),
                ));
            }
            if !outputs.insert(output) {
                return Err(tinyfs::Error::Other(format!(
                    "duplicate temporal-reduce-series output alias '{output}'"
                )));
            }
            if output == &temporal_config.time_column {
                return Err(tinyfs::Error::Other(format!(
                    "temporal-reduce-series output alias '{output}' conflicts with the time column"
                )));
            }
        }
    }
    Ok(config_value)
}
