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

use crate::factory::sql_derived::{SqlDerivedConfig, SqlDerivedFile};
use crate::register_dynamic_factory;
use async_trait::async_trait;
use datafusion::common::Column;
use datafusion::functions::core::expr_fn::{coalesce, nullif};
use datafusion::logical_expr::{cast, col, lit};
use futures::StreamExt;
use futures::stream::{self, Stream};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::collections::HashMap;
use std::pin::Pin;
use std::sync::Arc;
#[cfg(test)]
use std::sync::atomic::AtomicU64 as TestAtomicU64;
use std::time::Duration;
use tinyfs::ResultExt;
use tinyfs::{
    DirHandle, Directory, EntryType, Node, NodeMetadata, NodeType, Result as TinyFSResult,
};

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
    fn to_sql(&self) -> &'static str {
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
    fn into_temporal_config(self) -> TemporalReduceConfig {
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

/// Layout policy: lateness decides which buckets may freeze, the byte target
/// and fixed span backstop decide when to seal, and compaction bounds fan-out.
#[derive(Debug, Clone, Copy)]
pub(crate) struct SealPolicy {
    /// Maximum allowed lateness in seconds; recorded in the manifest because a
    /// change to it invalidates the cache.
    pub lateness_secs: i64,
    /// Seal threshold in bytes; deliberately NOT recorded, because a change to
    /// it invalidates nothing.
    pub target_bytes: u64,
    /// Compaction backstop: how many segments may stay live before adjacent
    /// segments are merged regardless of size class. Also not recorded, for the same
    /// reason.
    pub max_segments: usize,
}

/// Default maximum allowed lateness when `allowed_lateness` is unset: one day.
const DEFAULT_ALLOWED_LATENESS: Duration = Duration::from_secs(24 * 60 * 60);

impl TemporalReduceConfig {
    fn validate_group_by(&self) -> TinyFSResult<()> {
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
    fn allowed_lateness_secs(&self) -> TinyFSResult<i64> {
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
    fn seal_target_bytes(&self) -> u64 {
        self.seal_target_bytes
            .unwrap_or(crate::partial_aggregate_cache::SEAL_TARGET_BYTES)
    }

    /// Resolve the compaction backstop, defaulting to
    /// [`crate::partial_aggregate_cache::MAX_LIVE_SEGMENTS`]. Clamped to at least 1 so a
    /// nonsense setting cannot make compaction spin.
    fn max_live_segments(&self) -> usize {
        self.max_live_segments
            .unwrap_or(crate::partial_aggregate_cache::MAX_LIVE_SEGMENTS)
            .max(1)
    }
}

/// Convert Duration to SQL interval string compatible with DuckDB
/// Deferred SQL file that generates temporal reduction SQL when schema is discovered
/// This avoids the marker-based approach by deferring SQL generation until
/// the source schema can be properly discovered
/// Result of building one resolution level of the segment cache. The
/// `provider` is the `ListingTable` over that level's segments + hot (in
/// mergeable-partials form), which the next-coarser level folds and which the
/// final level wraps in a read-time reconstruction view. `digest` identifies
/// the level's output artifacts (the coarser level records it as its
/// `source_digest`);
/// `changed` feeds the export hint and the coarser level's unsealing;
/// `rebuilt` is true when this level was
/// wiped and rebuilt from scratch (a non-append change), which forces the next
/// coarser level to rebuild too.
struct LevelBuild {
    provider: Arc<dyn datafusion::catalog::TableProvider>,
    digest: String,
    changed: LevelChange,
    rebuilt: bool,
}

/// Which output buckets a level changed this build.
///
/// This used to be a bare `Option<i64>` carrying three different meanings on
/// the same `None`: "nothing changed" (reuse), "everything changed" (rebuild),
/// and "the dirty range is unbounded" (a source version with no recorded event
/// range). That conflation is harmless for the export hint, which treats every
/// `None` as "rewrite all", but it is not harmless for the coarser level, which
/// must unseal EVERYTHING in the last two cases and NOTHING in the first.
/// Spelling the three out keeps a reader of one from silently behaving like a
/// reader of another.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum LevelChange {
    /// Nothing changed; the level was served from cache untouched.
    Nothing,
    /// Every bucket at or after this one (epoch seconds, bucket-aligned).
    Since(i64),
    /// The whole axis: a rebuild, or a dirty range with no lower bound.
    Everything,
}

impl LevelChange {
    /// The dirty point to hand `unseal_from`, whose `None` means "the whole
    /// axis". Returns `None` for [`LevelChange::Nothing`] too, so callers must
    /// check that case before calling.
    fn dirty_lo(self) -> Option<i64> {
        match self {
            LevelChange::Since(s) => Some(s),
            LevelChange::Nothing | LevelChange::Everything => None,
        }
    }

    fn export_change(self) -> tinyfs::ExportChange {
        match self {
            LevelChange::Nothing => tinyfs::ExportChange::Unchanged,
            LevelChange::Since(s) => tinyfs::ExportChange::Since(s),
            LevelChange::Everything => tinyfs::ExportChange::Everything,
        }
    }

    /// The lower -- i.e. more inclusive -- of two dirty ranges.
    ///
    /// [`LevelChange::Everything`] absorbs anything, [`LevelChange::Nothing`] is
    /// the identity, and two bounded ranges keep the earlier point. Used where a
    /// level has more than one independent reason to believe its sealed history
    /// is stale and must honour all of them at once.
    fn min(self, other: LevelChange) -> LevelChange {
        match (self, other) {
            (LevelChange::Everything, _) | (_, LevelChange::Everything) => LevelChange::Everything,
            (LevelChange::Nothing, o) => o,
            (s, LevelChange::Nothing) => s,
            (LevelChange::Since(a), LevelChange::Since(b)) => LevelChange::Since(a.min(b)),
        }
    }
}

struct CapturedPartition {
    key: String,
    name: String,
}

type CapturedSites = std::collections::BTreeMap<String, Result<Vec<tinyfs::NodePath>, String>>;

impl TemporalReduceConfig {
    async fn captured_sites(
        &self,
        context: &crate::FactoryContext,
    ) -> TinyFSResult<Arc<CapturedSites>> {
        let root = context.root().await?.as_root();
        let pattern = self.in_pattern.path();
        let key = format!(
            "temporal-reduce:sites:{}:{:?}",
            root.node_path().id(),
            (self.in_pattern.full_scheme(), pattern, &self.out_pattern)
        );
        if let Some(sites) = context.context.get_transaction_memo::<CapturedSites>(&key) {
            return Ok(sites);
        }
        let mut sites = CapturedSites::new();
        let mut seen = std::collections::HashSet::new();
        let mut types =
            SqlDerivedFile::lookup_entry_types(&self.in_pattern, EntryType::TablePhysicalSeries)?;
        types.extend(SqlDerivedFile::lookup_entry_types(
            &self.in_pattern,
            EntryType::TableDynamic,
        )?);
        if self.in_pattern.entry_type() == Some("table") || self.in_pattern.full_scheme() == "file"
        {
            types.extend(SqlDerivedFile::lookup_entry_types(
                &self.in_pattern,
                EntryType::TablePhysicalVersion,
            )?);
        }
        for (node, captures) in root
            .collect_matches(pattern)
            .await
            .map_other_context(format!("failed to resolve source pattern '{pattern}'"))?
        {
            let mut site = self.out_pattern.clone();
            for (i, capture) in captures.iter().enumerate() {
                site = site.replace(&format!("${i}"), capture);
            }
            // The partition name comes from the matched link; membership and
            // deduplication use the file the link actually reads.
            let node = if node.id().entry_type() == EntryType::Symlink {
                match root.get_node_path(&node.path).await {
                    Ok(target) => target,
                    Err(error) => {
                        _ = sites.insert(
                            site,
                            Err(format!(
                                "failed to resolve captured source link '{}': {error}",
                                node.path.display()
                            )),
                        );
                        continue;
                    }
                }
            } else {
                node
            };
            if !types.contains(&node.id().entry_type()) {
                continue;
            }
            if seen.insert((site.clone(), node.id()))
                && let Ok(files) = sites.entry(site).or_insert_with(|| Ok(Vec::new()))
            {
                files.push(node);
            }
        }
        let sites = Arc::new(sites);
        context
            .context
            .set_transaction_memo(key, Arc::clone(&sites))?;
        Ok(sites)
    }
}

pub struct TemporalReduceSqlFile {
    config: TemporalReduceConfig,
    duration: Duration,
    source_path: String,
    pattern_url: String,
    partition: Option<Arc<CapturedPartition>>,
    context: crate::FactoryContext,
    // Lazy-initialized actual SQL file
    inner: Arc<tokio::sync::Mutex<Option<SqlDerivedFile>>>,
    // CACHE: Discovered columns to avoid repeated schema discovery
    // This prevents the O(N) cascade where discover_source_columns() triggers
    // as_table_provider() on each layer for every export operation
    discovered_columns: Arc<tokio::sync::Mutex<Option<Vec<String>>>>,
}

#[derive(Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct LineageSchemaCache {
    format: String,
    leaves: Vec<tinyfs::QuerySourceLeaf>,
    columns: Vec<String>,
}

#[derive(Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct SourceSchemaCache {
    format: String,
    snapshot: String,
    columns: Vec<String>,
}

#[derive(Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct SourceIdentityCache {
    format: String,
    snapshot: String,
    sources: std::collections::BTreeMap<String, crate::partial_aggregate_cache::SourceRange>,
}

fn update_schema_hash(hasher: &mut blake3::Hasher, value: &[u8]) {
    _ = hasher.update(&(value.len() as u64).to_le_bytes());
    _ = hasher.update(value);
}

fn sorted_lineage_leaves(mut leaves: Vec<tinyfs::QuerySourceLeaf>) -> Vec<tinyfs::QuerySourceLeaf> {
    leaves.sort_by(|left, right| {
        (&left.identity, left.min_event_time, left.max_event_time).cmp(&(
            &right.identity,
            right.min_event_time,
            right.max_event_time,
        ))
    });
    leaves
}

impl TemporalReduceSqlFile {
    fn pattern_name(&self) -> String {
        let sanitized: String = self
            .source_path
            .chars()
            .map(|c| if c.is_ascii_alphanumeric() { c } else { '_' })
            .collect();
        format!("source_{sanitized}").to_lowercase()
    }

    #[must_use]
    pub fn new(
        config: TemporalReduceConfig,
        duration: Duration,
        _source_node: Node,
        source_path: String,
        pattern_url: String,
        context: crate::FactoryContext,
    ) -> Self {
        Self::new_direct(config, duration, source_path, pattern_url, context)
    }

    #[must_use]
    fn new_direct(
        config: TemporalReduceConfig,
        duration: Duration,
        source_path: String,
        pattern_url: String,
        context: crate::FactoryContext,
    ) -> Self {
        Self {
            config,
            duration,
            source_path,
            pattern_url,
            partition: None,
            context,
            inner: Arc::new(tokio::sync::Mutex::new(None)),
            discovered_columns: Arc::new(tokio::sync::Mutex::new(None)),
        }
    }

    /// Build the full source URL string, preserving the in_pattern's URL scheme.
    ///
    /// For format providers (oteljson://, csv://, etc.) this returns the original URL.
    /// For builtin schemes (series://, table://, file://) it re-applies the scheme to
    /// the source_path. This ensures that schema discovery and SQL execution both use
    /// the correct format provider for the source data.
    fn source_url(&self) -> String {
        self.source_url_for_path(&self.source_path)
    }

    fn source_key(&self) -> &str {
        self.partition
            .as_ref()
            .map_or(&self.pattern_url, |p| &p.key)
    }

    async fn source_lineage(
        &self,
        provider: &crate::Provider,
    ) -> TinyFSResult<Option<tinyfs::QueryLineage>> {
        match &self.partition {
            Some(_) => {
                provider
                    .query_lineage_for_nodes(
                        &self.config.in_pattern,
                        self.resolve_source_files().await?,
                        true,
                    )
                    .await
            }
            None => provider.query_lineage_for_url(&self.pattern_url).await,
        }
        .map_other_context("temporal-reduce lineage source")
    }

    async fn read_source(
        &self,
        context: &tinyfs::ProviderContext,
        session: &datafusion::prelude::SessionContext,
        bounds: tinyfs::SeriesReadBounds,
    ) -> TinyFSResult<Arc<dyn datafusion::catalog::TableProvider>> {
        let provider = crate::Provider::with_context(
            Arc::new(context.filesystem()),
            Arc::new(context.clone()),
        )
        .with_root(self.context.root().await?);
        match &self.partition {
            Some(_) => {
                provider
                    .create_provider_for_nodes_bounded(
                        &self.config.in_pattern,
                        &self.resolve_source_files().await?,
                        session,
                        bounds,
                    )
                    .await
            }
            None => {
                provider
                    .create_provider_for_url_bounded(&self.pattern_url, session, bounds)
                    .await
            }
        }
        .map_other()
    }

    fn source_url_for_path(&self, source_path: &str) -> String {
        // Use full_scheme() to preserve compression and entry type suffixes
        // (e.g., "csv+gzip", "file+series", "file+table").
        let scheme = self.config.in_pattern.full_scheme();
        if source_path.starts_with('/') {
            format!("{scheme}://{source_path}")
        } else {
            format!("{scheme}:///{source_path}")
        }
    }

    fn lineage_schema_cache_path(
        &self,
        cache_dir: &std::path::Path,
        lineage: &tinyfs::QueryLineage,
    ) -> std::path::PathBuf {
        let mut hasher = blake3::Hasher::new();
        _ = hasher.update(b"watertown:temporal-reduce-schema:v1");
        update_schema_hash(&mut hasher, self.source_url().as_bytes());
        if let Some(partition) = &self.partition {
            update_schema_hash(&mut hasher, partition.key.as_bytes());
        }
        update_schema_hash(&mut hasher, self.config.time_column.as_bytes());
        update_schema_hash(&mut hasher, lineage.recipe_identity.as_bytes());
        cache_dir
            .join("temporal-reduce-schema")
            .join(format!("{}.json", hasher.finalize().to_hex()))
    }

    fn source_schema_cache_path(&self, cache_dir: &std::path::Path) -> std::path::PathBuf {
        let mut hasher = blake3::Hasher::new();
        _ = hasher.update(b"watertown:temporal-reduce-source-schema:v1");
        if self.config.in_pattern.scheme() == "oteljson" {
            update_schema_hash(&mut hasher, crate::format::oteljson::ROW_RECIPE.as_bytes());
        }
        update_schema_hash(&mut hasher, self.source_key().as_bytes());
        update_schema_hash(&mut hasher, self.config.time_column.as_bytes());
        cache_dir
            .join("temporal-reduce-schema")
            .join(format!("{}.json", hasher.finalize().to_hex()))
    }

    fn source_identity_cache_path(&self, cache_dir: &std::path::Path) -> std::path::PathBuf {
        let mut hasher = blake3::Hasher::new();
        _ = hasher.update(b"watertown:temporal-reduce-source-identity:v1");
        update_schema_hash(&mut hasher, self.source_key().as_bytes());
        cache_dir
            .join("temporal-reduce-sources")
            .join(format!("{}.json", hasher.finalize().to_hex()))
    }

    async fn load_source_identity_cache(
        &self,
        path: &std::path::Path,
        snapshot: &str,
    ) -> TinyFSResult<
        Option<std::collections::BTreeMap<String, crate::partial_aggregate_cache::SourceRange>>,
    > {
        if !tokio::fs::try_exists(path)
            .await
            .map_other_context(format!("check source identity cache '{}'", path.display()))?
        {
            return Ok(None);
        }
        let bytes = tokio::fs::read(path)
            .await
            .map_other_context(format!("read source identity cache '{}'", path.display()))?;
        let record: SourceIdentityCache = serde_json::from_slice(&bytes)
            .map_other_context(format!("parse source identity cache '{}'", path.display()))?;
        if record.format != "source-identity-v1" {
            return Err(tinyfs::Error::Other(format!(
                "unsupported source identity cache format '{}' in '{}'",
                record.format,
                path.display()
            )));
        }
        Ok((record.snapshot == snapshot).then_some(record.sources))
    }

    async fn write_source_identity_cache(
        &self,
        path: &std::path::Path,
        snapshot: &str,
        sources: &std::collections::BTreeMap<String, crate::partial_aggregate_cache::SourceRange>,
    ) -> TinyFSResult<()> {
        let record = SourceIdentityCache {
            format: "source-identity-v1".to_owned(),
            snapshot: snapshot.to_owned(),
            sources: sources.clone(),
        };
        let bytes = serde_json::to_vec_pretty(&record)
            .map_other_context("serialize source identity cache")?;
        let parent = path.parent().ok_or_else(|| {
            tinyfs::Error::Other(format!(
                "source identity cache path '{}' has no parent",
                path.display()
            ))
        })?;
        tokio::fs::create_dir_all(parent)
            .await
            .map_other_context(format!(
                "create source identity cache directory '{}'",
                parent.display()
            ))?;
        let tmp = std::path::PathBuf::from(format!("{}.tmp-{}", path.display(), uuid7::uuid7()));
        tokio::fs::write(&tmp, bytes)
            .await
            .map_other_context(format!(
                "write source identity cache temporary file '{}'",
                tmp.display()
            ))?;
        tokio::fs::rename(&tmp, path)
            .await
            .map_other_context(format!(
                "publish source identity cache '{}'",
                path.display()
            ))?;
        Ok(())
    }

    async fn load_source_schema_cache(
        &self,
        path: &std::path::Path,
        snapshot: &str,
    ) -> TinyFSResult<Option<Vec<String>>> {
        if !tokio::fs::try_exists(path)
            .await
            .map_other_context(format!("check source schema cache '{}'", path.display()))?
        {
            return Ok(None);
        }
        let bytes = tokio::fs::read(path)
            .await
            .map_other_context(format!("read source schema cache '{}'", path.display()))?;
        let record: SourceSchemaCache = serde_json::from_slice(&bytes)
            .map_other_context(format!("parse source schema cache '{}'", path.display()))?;
        if record.format != "source-schema-v1" {
            return Err(tinyfs::Error::Other(format!(
                "unsupported source schema cache format '{}' in '{}'",
                record.format,
                path.display()
            )));
        }
        if record.columns.is_empty() {
            return Err(tinyfs::Error::Other(format!(
                "source schema cache '{}' contains no columns",
                path.display()
            )));
        }
        Ok((record.snapshot == snapshot).then_some(record.columns))
    }

    async fn write_source_schema_cache(
        &self,
        path: &std::path::Path,
        snapshot: &str,
        columns: &[String],
    ) -> TinyFSResult<()> {
        let record = SourceSchemaCache {
            format: "source-schema-v1".to_owned(),
            snapshot: snapshot.to_owned(),
            columns: columns.to_vec(),
        };
        let bytes = serde_json::to_vec_pretty(&record)
            .map_other_context("serialize source schema cache")?;
        let parent = path.parent().ok_or_else(|| {
            tinyfs::Error::Other(format!(
                "source schema cache path '{}' has no parent",
                path.display()
            ))
        })?;
        tokio::fs::create_dir_all(parent)
            .await
            .map_other_context(format!(
                "create source schema cache directory '{}'",
                parent.display()
            ))?;
        let tmp = std::path::PathBuf::from(format!("{}.tmp-{}", path.display(), uuid7::uuid7()));
        tokio::fs::write(&tmp, bytes)
            .await
            .map_other_context(format!(
                "write source schema cache temporary file '{}'",
                tmp.display()
            ))?;
        tokio::fs::rename(&tmp, path)
            .await
            .map_other_context(format!("publish source schema cache '{}'", path.display()))?;
        Ok(())
    }

    async fn cached_source_columns(&self) -> TinyFSResult<Option<Vec<String>>> {
        let Some(snapshot) = self.context.context.persistence.snapshot_identity().await? else {
            return Ok(None);
        };
        let Some(cache_dir) = self.context.context.cache_dir() else {
            return Ok(None);
        };
        self.load_source_schema_cache(&self.source_schema_cache_path(cache_dir), &snapshot)
            .await
    }

    async fn load_lineage_schema_cache(
        &self,
        path: &std::path::Path,
        lineage: &tinyfs::QueryLineage,
    ) -> TinyFSResult<bool> {
        if !tokio::fs::try_exists(path)
            .await
            .map_other_context(format!("check lineage schema cache '{}'", path.display()))?
        {
            return Ok(false);
        }
        let bytes = tokio::fs::read(path)
            .await
            .map_other_context(format!("read lineage schema cache '{}'", path.display()))?;
        let record: LineageSchemaCache = serde_json::from_slice(&bytes)
            .map_other_context(format!("parse lineage schema cache '{}'", path.display()))?;
        if record.format != "lineage-schema-v1" {
            return Err(tinyfs::Error::Other(format!(
                "unsupported lineage schema cache format '{}' in '{}'",
                record.format,
                path.display()
            )));
        }
        if record.columns.is_empty() {
            return Err(tinyfs::Error::Other(format!(
                "lineage schema cache '{}' contains no columns",
                path.display()
            )));
        }
        if sorted_lineage_leaves(record.leaves) != sorted_lineage_leaves(lineage.leaves.clone()) {
            return Ok(false);
        }
        *self.discovered_columns.lock().await = Some(record.columns);
        log::debug!(
            "temporal-reduce lineage schema cache hit for '{}'",
            self.source_path
        );
        Ok(true)
    }

    async fn write_lineage_schema_cache(
        &self,
        path: &std::path::Path,
        lineage: &tinyfs::QueryLineage,
    ) -> TinyFSResult<()> {
        let columns = self
            .discovered_columns
            .lock()
            .await
            .clone()
            .ok_or_else(|| {
                tinyfs::Error::Other(
                    "cannot persist lineage schema before column discovery".to_owned(),
                )
            })?;
        let record = LineageSchemaCache {
            format: "lineage-schema-v1".to_owned(),
            leaves: sorted_lineage_leaves(lineage.leaves.clone()),
            columns,
        };
        let bytes = serde_json::to_vec_pretty(&record)
            .map_other_context("serialize lineage schema cache")?;
        let parent = path.parent().ok_or_else(|| {
            tinyfs::Error::Other(format!(
                "lineage schema cache path '{}' has no parent",
                path.display()
            ))
        })?;
        tokio::fs::create_dir_all(parent)
            .await
            .map_other_context(format!(
                "create lineage schema cache directory '{}'",
                parent.display()
            ))?;
        let tmp = std::path::PathBuf::from(format!("{}.tmp-{}", path.display(), uuid7::uuid7()));
        tokio::fs::write(&tmp, bytes)
            .await
            .map_other_context(format!(
                "write lineage schema cache temporary file '{}'",
                tmp.display()
            ))?;
        tokio::fs::rename(&tmp, path)
            .await
            .map_other_context(format!("publish lineage schema cache '{}'", path.display()))?;
        Ok(())
    }

    /// Discover source columns by accessing the source node directly
    /// CACHED: Only performs discovery once per TemporalReduceSqlFile instance
    async fn discover_source_columns(&self) -> TinyFSResult<Vec<String>> {
        // Check cache first - avoid repeated schema discovery cascade
        let mut columns_guard = self.discovered_columns.lock().await;

        if let Some(columns) = self.cached_source_columns().await? {
            log::debug!(
                "temporal-reduce source schema cache hit for '{}'",
                self.source_path
            );
            *columns_guard = Some(columns.clone());
            return Ok(columns);
        }
        let Some(representative) = self.schema_source().await? else {
            // These columns belong to the aggregation config, not the shared
            // source schema cache for this input.
            return self.configured_empty_source_columns();
        };
        if let Some(cached_columns) = &*columns_guard {
            return Ok(cached_columns.clone());
        }
        let snapshot = self.context.context.persistence.snapshot_identity().await?;
        let source_schema_cache = self
            .context
            .context
            .cache_dir()
            .zip(snapshot.as_deref())
            .map(|(cache_dir, snapshot)| {
                (
                    self.source_schema_cache_path(cache_dir),
                    snapshot.to_owned(),
                )
            });

        // Use the Provider API to create a table provider, respecting the in_pattern URL scheme.
        // This is critical for format providers like oteljson://, csv://, excelhtml:// where the
        // raw file bytes need format-specific parsing to produce a queryable table.
        // Previously this went directly through as_queryable() on the raw file node, which
        // assumes Parquet format and fails for non-Parquet data files.
        let source_url = self.source_url_for_path(&representative.path.to_string_lossy());
        log::debug!(
            "TemporalReduceFile: discovering columns via Provider API with URL '{}'",
            source_url
        );

        let fs = self.context.context.filesystem();
        let datafusion_ctx = Arc::new(datafusion::prelude::SessionContext::new_with_config_rt(
            datafusion::prelude::SessionConfig::new(),
            Arc::clone(&self.context.context.datafusion_session.runtime_env()),
        ));
        crate::register_datafusion_functions(&datafusion_ctx)
            .map_other_context("register functions for temporal-reduce schema discovery")?;
        let mut discovery_context = tinyfs::ProviderContext::new(
            Arc::clone(&datafusion_ctx),
            Arc::clone(&self.context.context.persistence),
        );
        if let Some(cache_dir) = self
            .context
            .context
            .cache_dir()
            .map(std::path::Path::to_path_buf)
        {
            discovery_context = discovery_context.with_cache_dir(cache_dir);
        }
        if let Some(pond_path) = self.context.context.pond_path.clone() {
            discovery_context = discovery_context.with_pond_path(pond_path);
        }
        let mut provider = crate::Provider::with_context(Arc::new(fs), Arc::new(discovery_context));
        if let Ok(root) = self.context.root().await {
            provider = provider.with_root(root);
        }

        let table_provider = provider
            .create_table_provider(&source_url, &datafusion_ctx)
            .await
            .map_other_context(format!(
                "Failed to create table provider for source '{}'",
                source_url
            ))?;

        // Get schema and extract all column names, filtering out only the timestamp column
        // We include all columns (numeric and non-numeric) and let the aggregation functions
        // handle what they can aggregate - SQL will naturally ignore non-aggregatable columns
        let schema = table_provider.schema();
        let columns: Vec<String> = schema
            .fields()
            .iter()
            .map(|field| field.name().clone())
            .filter(|name| name != &self.config.time_column)
            .collect();

        // Fail fast if no columns are discovered (following Watertown's fail-fast architectural principles)
        if columns.is_empty() {
            return Err(tinyfs::Error::Other(format!(
                "Schema discovery failed: no columns found in source file '{}'. \
                Table provider returned schema with {} total fields. \
                This indicates a problem with the table provider configuration or the source URL scheme.",
                self.source_path,
                schema.fields().len()
            )));
        }

        if let Some((path, snapshot)) = &source_schema_cache {
            self.write_source_schema_cache(path, snapshot, &columns)
                .await?;
        }

        // Cache the discovered columns for future calls
        *columns_guard = Some(columns.clone());
        log::debug!(
            "[SAVE] CACHED: Stored {} discovered columns for temporal reduce source '{}'",
            columns.len(),
            self.source_path
        );

        Ok(columns)
    }

    /// Resolve the config's aggregation column patterns against the discovered
    /// source schema, returning a config whose every aggregation has concrete
    /// column lists. This is the shared input to both the single-pass SQL and
    /// the rollup partial/merge SQL.
    async fn filled_config(&self) -> TinyFSResult<TemporalReduceConfig> {
        // Consult the snapshot-bound schema cache before resolving source
        // membership. On a warm literal-output rollup, resolving the glob is
        // exactly the history-sized work the cache is intended to avoid.
        let discovered_columns = self.discover_source_columns().await?;
        log::debug!(
            "TemporalReduceFile: discovered {} columns: {:?}",
            discovered_columns.len(),
            discovered_columns
        );

        // Create a modified config with discovered columns filled in
        let mut modified_config = self.config.clone();

        for agg in &mut modified_config.aggregations {
            match agg.columns.take() {
                None => {
                    // Use all discovered columns for this aggregation
                    agg.columns = Some(
                        discovered_columns
                            .iter()
                            .filter(|name| !self.config.group_by.contains(name))
                            .cloned()
                            .collect(),
                    );
                    log::debug!(
                        "TemporalReduceFile: filled {} aggregation with {} columns",
                        agg.agg_type.to_sql(),
                        discovered_columns.len()
                    );
                }
                Some(patterns) => {
                    // Special case: COUNT with ["*"] means COUNT(*), not glob expansion
                    if matches!(agg.agg_type, AggregationType::Count)
                        && patterns.len() == 1
                        && patterns[0] == "*"
                    {
                        agg.columns = Some(vec!["*".to_string()]);
                        log::debug!("TemporalReduceFile: COUNT aggregation preserved as COUNT(*)");
                        continue;
                    }

                    // Apply glob matching to filter discovered columns
                    let mut matched_columns = Vec::new();
                    for pattern in &patterns {
                        for column in &discovered_columns {
                            if match_column_pattern(column, pattern) {
                                // Avoid duplicates
                                if !matched_columns.contains(column) {
                                    matched_columns.push(column.clone());
                                }
                            }
                        }
                    }

                    // Replace the patterns with the matched columns
                    agg.columns = Some(matched_columns.clone());
                    log::debug!(
                        "TemporalReduceFile: {} aggregation matched {} patterns to {} columns",
                        agg.agg_type.to_sql(),
                        patterns.len(),
                        matched_columns.len()
                    );
                }
            }
        }

        Ok(modified_config)
    }

    fn configured_empty_source_columns(&self) -> TinyFSResult<Vec<String>> {
        if !self.config.group_by.is_empty() {
            return Err(tinyfs::Error::Other(format!(
                "temporal-reduce source '{}' matched no files; group column types cannot be inferred",
                self.pattern_url
            )));
        }
        let mut columns = std::collections::BTreeSet::new();
        for aggregation in &self.config.aggregations {
            let configured = aggregation.columns.as_ref().ok_or_else(|| {
                tinyfs::Error::Other(format!(
                    "temporal-reduce source '{}' matched no files and aggregation {} \
                     does not declare columns; an empty output schema cannot be inferred",
                    self.pattern_url,
                    aggregation.agg_type.to_sql()
                ))
            })?;
            for column in configured {
                if column == "*" {
                    continue;
                }
                if column.contains(['*', '?', '[']) {
                    return Err(tinyfs::Error::Other(format!(
                        "temporal-reduce source '{}' matched no files and configured column \
                         pattern '{}' cannot be resolved without a source schema",
                        self.pattern_url, column
                    )));
                }
                _ = columns.insert(column.clone());
            }
        }
        Ok(columns.into_iter().collect())
    }

    /// Attempt to serve this resolution from the incremental partial-aggregate
    /// cache, returning `Ok(None)` to fall back to the single-pass delegate
    /// when the rollup preconditions are not met.
    ///
    /// The rollup computes decomposable partials once per immutable source
    /// version, caches them on disk, and merges them by time bucket. A new
    /// ingest version therefore costs O(new rows) instead of O(history).
    ///
    /// Preconditions for the rollup path:
    /// - a pond cache directory is configured;
    /// - the input has no transforms, so partials can be computed directly from
    ///   the parsed source rows;
    /// - the input's parsed rows are reachable per version -- either the scheme
    ///   is a format provider whose leaves the format cache memoizes, or the
    ///   source is already pond-native Parquet (`series:///`, `table:///`),
    ///   which needs no parse and therefore no cache.
    async fn try_partial_aggregate_provider(
        &self,
        id: tinyfs::FileID,
        context: &tinyfs::ProviderContext,
    ) -> TinyFSResult<Option<Arc<dyn datafusion::catalog::TableProvider>>> {
        let Some(cache_dir) = context.cache_dir().map(std::path::Path::to_path_buf) else {
            return Ok(None);
        };

        if self
            .config
            .transforms
            .as_ref()
            .is_some_and(|t| !t.is_empty())
        {
            return Ok(None);
        }

        let scheme = self.config.in_pattern.scheme();

        // A format provider memoizes its parse in the format cache, and the
        // partials are computed from those cached leaves. A pond-native Parquet
        // source has no parse to memoize: it is already columnar, so its own
        // version files ARE the leaves. Both reach the same place; only the
        // route differs.
        let format_provider = crate::FormatRegistry::get_provider(scheme);
        let builtin_scheme = matches!(scheme, "file" | "series" | "table" | "data");
        if format_provider.is_none() && !builtin_scheme {
            return Ok(None);
        }

        // Format-backed sources can prove an unchanged complete source map
        // from the persistence snapshot without resolving the input glob.
        // Builtin sources still need their entry types before eligibility and
        // lineage can be classified.
        let mut source_files = if format_provider.is_some() {
            None
        } else {
            let source_files = self.resolve_source_files().await?;
            if source_files.is_empty() {
                return Ok(None);
            }
            Some(source_files)
        };

        let fs = self.context.context.filesystem();
        let mut provider_api =
            crate::Provider::with_context(Arc::new(fs), Arc::new(self.context.context.clone()));
        if let Ok(root) = self.context.root().await {
            provider_api = provider_api.with_root(root);
        }

        // A builtin source must actually be Parquet to be read without a format
        // provider. A dynamic query is eligible only when it declares recursive
        // immutable lineage and bounded execution; otherwise there is no stable
        // freshness key and the conservative single-pass delegate remains the
        // only correct option.
        let builtin_sources = source_files.as_ref().is_some_and(|source_files| {
            format_provider.is_none()
                && source_files.iter().all(|np| {
                    let et = np.id().entry_type();
                    et.is_parquet_file() && !et.is_dynamic()
                })
        });
        let derived_lineage = if format_provider.is_none() && !builtin_sources {
            self.source_lineage(&provider_api).await?
        } else {
            None
        };
        if format_provider.is_none() && !builtin_sources && derived_lineage.is_none() {
            return Ok(None);
        }

        // Non-`None` selects the pond-native route: these nodes' own version
        // files are the leaves the partials are computed from.
        let builtin_source_ids: Option<Vec<tinyfs::FileID>> = if builtin_sources {
            Some(
                source_files
                    .as_ref()
                    .expect("builtin source classification requires resolved files")
                    .iter()
                    .map(tinyfs::NodePath::id)
                    .collect(),
            )
        } else {
            None
        };

        // The finest resolution aggregates the sources directly; every coarser
        // resolution folds the next-finer resolution's segments, so no level
        // rescans raw history more than once. The cache namespace is therefore
        // shared across all resolutions of the same site.
        let resolution_durations = parse_nesting_resolutions(&self.config.resolutions)?;
        let Some(finest_interval) = resolution_durations.first().copied() else {
            return Ok(None);
        };

        let lineage_schema_path = derived_lineage
            .as_ref()
            .map(|lineage| self.lineage_schema_cache_path(&cache_dir, lineage));
        let lineage_schema_hit = match (&lineage_schema_path, &derived_lineage) {
            (Some(path), Some(lineage)) => self.load_lineage_schema_cache(path, lineage).await?,
            _ => false,
        };
        let filled = self.filled_config().await?;
        if !lineage_schema_hit
            && let (Some(path), Some(lineage)) = (&lineage_schema_path, &derived_lineage)
        {
            self.write_lineage_schema_cache(path, lineage).await?;
        }
        let pieces = AggSqlPieces::build(&filled)?;
        let cfg_hash = crate::partial_aggregate_cache::cfg_hash(&partial_aggregate_cfg_canonical(
            &filled,
            finest_interval,
            self.source_key(),
        ));

        // Key the cache by the parent site partition, which is shared by every
        // resolution file of this site, so all resolutions share one namespace.
        let site_node_id = id.part_id().to_node_id();
        let policy = SealPolicy {
            lateness_secs: filled.allowed_lateness_secs()?,
            target_bytes: filled.seal_target_bytes(),
            max_segments: filled.max_live_segments(),
        };
        let merged_dir =
            crate::partial_aggregate_cache::merged_dir(&cache_dir, &cfg_hash, &site_node_id);

        // A series contributes once per append, even when two chunks are byte-identical.
        let mut source_nodes: Vec<(tinyfs::NodeID, Vec<tinyfs::FileVersionInfo>)> =
            Vec::with_capacity(source_files.as_ref().map_or(0, Vec::len));
        let mut now: std::collections::BTreeMap<
            String,
            crate::partial_aggregate_cache::SourceRange,
        > = std::collections::BTreeMap::new();
        let finest_res_dir =
            crate::partial_aggregate_cache::segment_res_dir(&merged_dir, finest_interval.as_secs());
        let finest_manifest =
            crate::partial_aggregate_cache::read_verified_segment_manifest(&finest_res_dir)
                .map_other()?;
        // A pre-upgrade snapshot hit could reuse an old map that lost repeated chunks.
        let source_snapshot = context
            .persistence
            .snapshot_identity()
            .await?
            .map(|snapshot| format!("series-versions-v2:{snapshot}"));

        // A stable persistence-snapshot identity covers both source membership
        // and every retained version. If it still matches the finest compatible
        // manifest, reuse that complete source-content map instead of issuing
        // one history query per matched file. Backends without this contract,
        // old manifests, and changed snapshots fall through to full discovery.
        let source_identity_cache = if derived_lineage.is_none() {
            source_snapshot.as_ref().map(|snapshot| {
                (
                    self.source_identity_cache_path(&cache_dir),
                    snapshot.clone(),
                )
            })
        } else {
            None
        };
        let mut cached_sources = if derived_lineage.is_none()
            && let Some(snapshot) = source_snapshot.as_ref()
        {
            finest_manifest
                .clone()
                .filter(|manifest| {
                    crate::partial_aggregate_cache::segment_manifest_is_compatible(
                        manifest,
                        policy.lateness_secs,
                    )
                })
                .filter(|manifest| manifest.source_snapshot.as_ref() == Some(snapshot))
                .map(|manifest| manifest.sources)
        } else {
            None
        };
        if cached_sources.is_none()
            && let Some((path, snapshot)) = &source_identity_cache
            && let Some(shared_sources) = self.load_source_identity_cache(path, snapshot).await?
        {
            let manifest = finest_manifest.clone().filter(|manifest| {
                crate::partial_aggregate_cache::segment_manifest_is_compatible(
                    manifest,
                    policy.lateness_secs,
                )
            });
            if manifest.is_some_and(|manifest| manifest.sources == shared_sources) {
                cached_sources = Some(shared_sources);
            }
        }
        let source_snapshot_hit = cached_sources.is_some();

        if let Some(cached_sources) = cached_sources {
            log::debug!(
                "temporal-reduce source snapshot hit: node={id} sources={}",
                cached_sources.len()
            );
            now = cached_sources;
        } else if let Some(lineage) = &derived_lineage {
            let _ = now.insert(
                format!("recipe:{}", lineage.recipe_identity),
                crate::partial_aggregate_cache::SourceRange::UNKNOWN,
            );
            for leaf in &lineage.leaves {
                let range = match (leaf.min_event_time, leaf.max_event_time) {
                    (Some(min_us), Some(max_us)) => {
                        crate::partial_aggregate_cache::SourceRange { min_us, max_us }
                    }
                    _ => crate::partial_aggregate_cache::SourceRange::UNKNOWN,
                };
                let _ = now.insert(leaf.identity.clone(), range);
            }
        } else {
            // Every reduce sharing this source pattern discovers the same
            // sources, so one transaction discovers them once.
            let memo_key = format!(
                "temporal-reduce:discover:{}:{}:{}",
                self.root_identity().await?,
                cache_dir.display(),
                self.source_key()
            );
            let discovered = match context.get_transaction_memo::<DiscoveredSources>(&memo_key) {
                Some(discovered) => discovered,
                None => {
                    if source_files.is_none() {
                        let resolved = self.resolve_source_files().await?;
                        if resolved.is_empty() {
                            return Ok(None);
                        }
                        source_files = Some(resolved);
                    }
                    let discovered = Arc::new(
                        self.discover_sources(
                            &provider_api,
                            source_files
                                .as_ref()
                                .expect("source files resolved for exact discovery"),
                            format_provider.as_deref(),
                            &cache_dir,
                        )
                        .await?,
                    );
                    context.set_transaction_memo(memo_key, discovered.clone())?;
                    discovered
                }
            };
            // Version-keyed sidecars and freshness maps cannot distinguish
            // all live records in imported histories with repeated versions.
            if discovered.source_nodes.is_empty()
                || discovered.source_nodes.iter().any(|(_, versions)| {
                    crate::format::oteljson::ambiguous_versions(scheme, versions)
                })
            {
                return Ok(None);
            }
            source_nodes.clone_from(&discovered.source_nodes);
            now.clone_from(&discovered.identities);
        }
        if !source_snapshot_hit && let Some((path, snapshot)) = &source_identity_cache {
            self.write_source_identity_cache(path, snapshot, &now)
                .await?;
        }

        let ctx = &context.datafusion_session;

        // Let a consumer's full-history `ORDER BY {ts}` over the reduced series
        // stream via a k-way `SortPreservingMergeExec` of the segments + hot
        // file (each declared pre-sorted in `listing_table_for_res_dir`) instead
        // of a `SortExec` that buffers the whole series in memory. DataFusion only
        // splits a ListingTable's files into per-partition, statistics-ordered
        // groups (a prerequisite for that merge) when this execution option is
        // set; it is off by default. The rollup provider is built and later
        // queried on this same shared session, so enabling it here reaches the
        // export/sitegen read path (design §3 O(1)-memory read).
        ctx.state_ref()
            .write()
            .config_mut()
            .options_mut()
            .execution
            .split_file_groups_by_statistics = true;

        let sanitized_id: String = site_node_id
            .to_string()
            .chars()
            .map(|c| if c.is_ascii_alphanumeric() { c } else { '_' })
            .collect();
        let source_table = format!("__rollup_source_{}_{}", cfg_hash, sanitized_id);

        let ts = filled.time_column.clone();

        // Segment cache (Phase 2) + hierarchical rollup (Phase 3
        // step 2). Each output resolution freezes buckets below a watermark into
        // immutable append-only segments and recomputes only the open hot window, so
        // per-build cost is bounded to ~allowed_lateness instead of all history.
        //
        // Resolutions form a nesting chain (finest .. coarsest). The finest
        // resolution aggregates the SOURCE directly; every coarser resolution is
        // built by folding the *next-finer resolution's* segments + hot
        // (exponentially less input than rescanning the source), which is exact
        // because the stored partials are associative and the intervals nest. We build the chain finest-first up to this file's
        // resolution, so a consumer of any resolution transparently materializes
        // the finer levels it depends on. Each level reuses its cache when
        // unchanged, so this is cheap after the first cold build.
        // Levels to build: finest .. this file's resolution (inclusive).
        let levels: Vec<Duration> = resolution_durations
            .iter()
            .copied()
            .filter(|d| *d <= self.duration)
            .collect();

        let mut finer: Option<(String, Arc<dyn datafusion::catalog::TableProvider>)> = None;
        let mut finer_rebuilt = false;
        // The finer level's dirty point, so a backfill propagates up the chain
        // instead of stopping at the finest resolution.
        let mut finer_changed: LevelChange = LevelChange::Nothing;
        let mut final_level: Option<LevelBuild> = None;

        for (idx, level) in levels.iter().copied().enumerate() {
            let res_dir =
                crate::partial_aggregate_cache::segment_res_dir(&merged_dir, level.as_secs());
            let built = if idx == 0 {
                // Finest resolution: aggregate the sources directly.
                self.build_level_from_source(
                    ctx,
                    &pieces,
                    &ts,
                    level,
                    &res_dir,
                    finest_manifest.clone(),
                    &cache_dir,
                    scheme,
                    &source_nodes,
                    builtin_source_ids.as_deref(),
                    derived_lineage.is_some(),
                    context,
                    &now,
                    source_snapshot.as_deref(),
                    source_snapshot_hit,
                    &source_table,
                    policy,
                )
                .await?
            } else {
                // Coarser resolution: fold the next-finer resolution's segments+hot.
                let (finer_digest, finer_provider) =
                    finer.take().expect("non-finest level has a finer level");
                let finer_table = format!(
                    "__rollup_finer_{}_{}_{}",
                    cfg_hash,
                    sanitized_id,
                    level.as_secs()
                );
                let _ = ctx
                    .register_table(finer_table.as_str(), finer_provider)
                    .map_other()?;
                let out = self
                    .build_level_from_finer(
                        ctx,
                        &pieces,
                        &ts,
                        level,
                        &res_dir,
                        &finer_table,
                        &finer_digest,
                        finer_rebuilt,
                        finer_changed,
                        &now,
                        source_snapshot.as_deref(),
                        policy,
                    )
                    .await;
                let _ = ctx.deregister_table(finer_table.as_str()).map_other()?;
                out?
            };
            finer_rebuilt = built.rebuilt;
            finer_changed = built.changed;
            finer = Some((built.digest.clone(), built.provider.clone()));
            final_level = Some(built);
        }

        let final_level = final_level.expect("at least the finest level is always built");
        let (table_provider, digest, export_change) = (
            final_level.provider,
            final_level.digest,
            final_level.changed.export_change(),
        );

        // The segments + hot file store mergeable partials
        // (see partial_aggregate_cache::SEALED_FORMAT); reconstruct the output columns at read
        // time so consumers see identical output (same names, order, values,
        // including Avg = Sum / Count) while the on-disk segments stay associatively
        // foldable for the coarser-from-finer rollup (design §3 / Phase 3). The
        // reconstruction is a passthrough typed projection over the partials
        // listing table: the timestamp column flows through unchanged so the
        // scan's declared ordering (the streaming, O(1)-memory read path) is
        // preserved. Embedding the provider directly also avoids transient
        // session table names and generated built-in SQL.
        let partials = ctx.read_table(table_provider).map_other()?;
        let recon_plan = pieces
            .reconstruct_frame(partials, &ts)
            .map_other_context("rollup reconstruction planning failed")?
            .logical_plan()
            .clone();
        let table_provider: Arc<dyn datafusion::catalog::TableProvider> =
            Arc::new(datafusion::catalog::view::ViewTable::new(
                recon_plan,
                Some("typed temporal-reduce partial reconstruction".to_owned()),
            ));

        let cache_key = crate::TableProviderKey::new(id, crate::VersionSelection::LatestVersion)
            .to_cache_string();
        context.set_table_provider_cache(cache_key, table_provider.clone())?;

        // Publish an export hint so the sitegen export layer can skip rewriting
        // output partitions whose buckets did not change this build. The digest
        // is the manifest digest (stable when content is unchanged); the export
        // reuses partitions strictly before a bounded dirty watermark, skips a
        // recipe-only change, or rewrites all after a full rebuild.
        log::debug!(
            "temporal-reduce export hint: node={id} digest={digest} change={export_change:?}"
        );
        context.set_export_hint(
            &id,
            tinyfs::ExportHint {
                digest,
                change: export_change,
            },
        )?;

        Ok(Some(table_provider))
    }

    /// Oldest and newest output-bucket starts (epoch seconds) over `table`.
    ///
    /// The newest drives the watermark; the oldest bounds how much history is
    /// still active before the first seal. A single aggregate scan computes
    /// both without a per-bucket accumulator.
    async fn output_bucket_bounds_secs(
        &self,
        ctx: &datafusion::prelude::SessionContext,
        table: &str,
        bucket_col: &str,
        output_interval: Duration,
    ) -> TinyFSResult<Option<(i64, i64)>> {
        let frame = query_foundation::plans::reduce::timestamp_bucket_bounds(
            ctx.table(table).await.map_other()?,
            bucket_col,
            output_interval,
        )
        .map_other_context("max-output-bucket planning failed")?;
        let batches = frame
            .collect()
            .await
            .map_other_context("max-output-bucket execution failed")?;
        for batch in &batches {
            if batch.num_rows() == 0 {
                continue;
            }
            let lo = timestamp_scalar_secs(
                datafusion::common::ScalarValue::try_from_array(batch.column(0), 0).map_other()?,
            )?;
            let hi = timestamp_scalar_secs(
                datafusion::common::ScalarValue::try_from_array(batch.column(1), 0).map_other()?,
            )?;
            return Ok(lo.zip(hi));
        }
        Ok(None)
    }

    /// Advance the sealed layout in `res_dir` by folding `input_table` (its
    /// bucket-timestamp column is `in_bucket_col`) into `output_interval`: seal
    /// buckets that have crossed the watermark into a new immutable segment, then
    /// recompute the open hot window. Mutates and persists nothing but the segment /
    /// hot files; updates `m.sealed_hi_secs`, `m.segments`, `m.next_seq`,
    /// `m.hot_digest`. Bounded to the newly-frozen span + the hot window. Shared
    /// by the finest fold (input = shared partials, `time_bucket`) and every
    /// coarser fold (input = the next-finer segments+hot, `ts`).
    async fn seal_and_recompute(
        &self,
        ctx: &datafusion::prelude::SessionContext,
        pieces: &AggSqlPieces,
        ts: &str,
        output_interval: Duration,
        res_dir: &std::path::Path,
        input_table: &str,
        in_bucket_col: &str,
        m: &mut crate::partial_aggregate_cache::SegmentManifest,
        policy: SealPolicy,
    ) -> TinyFSResult<Vec<std::path::PathBuf>> {
        // Event-time frontier: newest output bucket over the input (epoch
        // seconds). Bounded MAX scan, no per-bucket state.
        let data_bounds = self
            .output_bucket_bounds_secs(ctx, input_table, in_bucket_col, output_interval)
            .await?;
        let interval_secs = output_interval.as_secs() as i64;
        let watermark = data_bounds
            .map(|(_, hi)| hi)
            .map(|hi| (hi - m.allowed_lateness_secs).div_euclid(interval_secs) * interval_secs);

        // Seal buckets [sealed_hi, watermark) into a new immutable segment once
        // enough has accumulated to be worth freezing. Bounded to the
        // newly-frozen span.
        //
        // The size gate keeps the segment count proportional to data rather
        // than build frequency. `hot` currently spans [sealed_hi, inf), which
        // contains the frozen span [sealed_hi, wm) a seal would write, so
        // `hot_bytes` from the previous build is an upper bound on the seal's
        // size. Sparse derived output can remain below that target while its
        // upstream graph grows expensive to recreate, so event-time span is a
        // second trigger. Only the sealable backlog counts toward this limit;
        // the allowed-lateness tail remains in hot independently.
        let unsealed_lo_secs = match (m.sealed_hi_secs, data_bounds) {
            (Some(sealed_hi), _) => Some(sealed_hi),
            (None, Some((data_lo, _))) => Some(data_lo),
            (None, None) => None,
        };
        let sealable_backlog_large = match (unsealed_lo_secs, watermark) {
            (Some(unsealed_lo), Some(wm)) => {
                wm.saturating_sub(unsealed_lo)
                    >= crate::partial_aggregate_cache::MAX_ACTIVE_SPAN_SECS
            }
            _ => false,
        };
        if let Some(wm) = watermark
            && m.sealed_hi_secs.is_none_or(|sh| wm > sh)
            && (m.hot_bytes >= policy.target_bytes || sealable_backlog_large)
        {
            let seal = pieces
                .merge_partials_frame(
                    ctx.table(input_table).await.map_other()?,
                    output_interval,
                    ts,
                    in_bucket_col,
                    m.sealed_hi_secs,
                    Some(wm),
                )
                .map_other_context("rollup sealed segment planning failed")?;
            let name = format!("seg-{:08}.parquet", m.next_seq);
            let seg_file = crate::partial_aggregate_cache::segment_path(res_dir, &name);
            let (seg_digest, rows) = self.write_merge_to(seal, &seg_file).await?;
            if rows > 0 {
                let bytes = tokio::fs::metadata(&seg_file).await.map_other()?.len();
                m.segments.push(crate::partial_aggregate_cache::Segment {
                    name,
                    lo_secs: m.sealed_hi_secs,
                    hi_secs: wm,
                    digest: seg_digest,
                    bytes,
                });
                m.next_seq += 1;
            } else {
                // Empty span (a gap with no data): advance the watermark without
                // recording an empty segment file.
                tokio::fs::remove_file(&seg_file).await.map_other()?;
            }
            m.sealed_hi_secs = Some(wm);
        }

        // Recompute the open hot window [sealed_hi, inf) from the current input --
        // where new appends and within-window late data land. It includes the
        // allowed-lateness tail plus any backlog remaining below the seal gates.
        let hot = pieces
            .merge_partials_frame(
                ctx.table(input_table).await.map_other()?,
                output_interval,
                ts,
                in_bucket_col,
                m.sealed_hi_secs,
                None,
            )
            .map_other_context("rollup hot-window planning failed")?;
        let hot_file = crate::partial_aggregate_cache::hot_path(res_dir);
        let (hot_digest, _rows) = self.write_merge_to(hot, &hot_file).await?;
        m.hot_digest = Some(hot_digest);
        // Fatal, like the identical stat on a just-sealed segment above.
        // `write_merge_to` has just written this path atomically and a zero-row
        // result still produces a file, so there is no benign way for this to
        // fail -- and the value is not a passing hint: it is PERSISTED, and the
        // seal gate reads it. Defaulting to 0 would record "nothing worth
        // freezing" in the manifest, which disables sealing on the next build
        // and lets the hot window grow unbounded, silently undoing the bound
        // that sealing exists to provide.
        m.hot_bytes = tokio::fs::metadata(&hot_file).await.map_other()?.len();

        self.compact_segments(ctx, pieces, ts, output_interval, res_dir, m, policy)
            .await
    }

    /// Merge adjacent segments until the size-tiered policy is satisfied,
    /// returning the segment files the merges superseded.
    ///
    /// Sealing alone only stops the count growing per build; without compaction
    /// it still grows without bound as data accumulates, and every query opens
    /// every live segment. This is what actually bounds read fan-out.
    ///
    /// The window is chosen by [`crate::size_tier::choose_merge_window`] -- the
    /// same function tlogfs uses to collapse series versions, not a second
    /// implementation of the same idea. Its two properties are what make this
    /// affordable: only same-size-class neighbours merge, so a large accumulated
    /// segment is not rewritten to absorb a few kilobytes; and the ragged-input
    /// backstop merges the CHEAPEST window rather than the oldest, because after
    /// any previous merge the oldest segment IS the large one.
    ///
    /// Superseded files are NOT deleted here. They are returned so the caller can
    /// delete them only after the manifest naming their replacement is durable;
    /// see [`crate::partial_aggregate_cache::remove_superseded`].
    #[allow(clippy::too_many_arguments)]
    async fn compact_segments(
        &self,
        ctx: &datafusion::prelude::SessionContext,
        pieces: &AggSqlPieces,
        ts: &str,
        output_interval: Duration,
        res_dir: &std::path::Path,
        m: &mut crate::partial_aggregate_cache::SegmentManifest,
        policy: SealPolicy,
    ) -> TinyFSResult<Vec<std::path::PathBuf>> {
        let mut superseded: Vec<std::path::PathBuf> = Vec::new();
        loop {
            let sizes: Vec<u64> = m.segments.iter().map(|r| r.bytes).collect();
            let Some(window) = crate::size_tier::choose_merge_window(&sizes, policy.max_segments)
            else {
                break;
            };

            let inputs: Vec<std::path::PathBuf> = m.segments[window.clone()]
                .iter()
                .map(|r| crate::partial_aggregate_cache::segment_path(res_dir, &r.name))
                .collect();
            let table =
                crate::partial_aggregate_cache::listing_table_for_files(&inputs, res_dir, ts)
                    .await
                    .map_other()?;

            // Re-merge the partials of just these segments. Merging partials is
            // associative, so folding a window of segments into one gives exactly
            // what folding the original inputs would have; this is the same
            // property that lets a coarser resolution be built from a finer one.
            let merged_frame = pieces
                .merge_partials_frame(
                    ctx.read_table(table).map_other()?,
                    output_interval,
                    ts,
                    ts,
                    None,
                    None,
                )
                .map_other_context("rollup compaction planning failed")?;
            let name = format!("seg-{:08}.parquet", m.next_seq);
            let out = crate::partial_aggregate_cache::segment_path(res_dir, &name);
            let (digest, rows) = self.write_merge_to(merged_frame, &out).await?;

            if rows == 0 {
                // Cannot happen for non-empty segments (an empty segment is never
                // recorded), but if it did, dropping the inputs would delete
                // data. Leave the layout untouched and stop.
                //
                // The invariant that makes this unreachable is enforced in the
                // seal path, not here, so assert it: a build that starts
                // recording empty segments should fail loudly under test rather
                // than quietly stop compacting and grow its segment count.
                debug_assert!(
                    rows > 0,
                    "compaction of {} non-empty segments produced no rows; \
                     an empty segment must never be recorded",
                    inputs.len()
                );
                tokio::fs::remove_file(&out).await.map_other()?;
                log::warn!(
                    "rollup compaction: merge of {} segments produced no rows; leaving them alone",
                    inputs.len()
                );
                break;
            }

            let bytes = tokio::fs::metadata(&out).await.map_other()?.len();
            let replacement = crate::partial_aggregate_cache::Segment {
                name,
                lo_secs: m.segments[window.start].lo_secs,
                hi_secs: m.segments[window.end - 1].hi_secs,
                digest,
                bytes,
            };
            _ = m.segments.splice(window, [replacement]);
            m.next_seq += 1;
            superseded.extend(inputs);
        }
        Ok(superseded)
    }

    /// Build the finest resolution level by aggregating the SOURCE directly.
    ///
    /// Freshness is keyed on source CONTENT: `sources` maps the blake3 of each
    /// live source version to the event-time range it covers. Unchanged means
    /// Reuse; any difference means Incremental over the dirty range; no
    /// compatible manifest means Rebuild.
    ///
    /// There is no per-version partial cache. The cached source Parquets are
    /// aggregated through a view, pruned to the versions whose recorded
    /// `max_event_time` reaches the range being rebuilt. That prune is what the
    /// partials were really buying -- "do not rescan old versions" -- and it
    /// comes from data tlogfs already records, without a second file population
    /// and without a cache keyed by a version number.
    #[allow(clippy::too_many_arguments)]
    async fn build_level_from_source(
        &self,
        ctx: &datafusion::prelude::SessionContext,
        pieces: &AggSqlPieces,
        ts: &str,
        output_interval: Duration,
        res_dir: &std::path::Path,
        manifest: Option<crate::partial_aggregate_cache::SegmentManifest>,
        cache_dir: &std::path::Path,
        scheme: &str,
        source_nodes: &[(tinyfs::NodeID, Vec<tinyfs::FileVersionInfo>)],
        builtin_sources: Option<&[tinyfs::FileID]>,
        derived_source: bool,
        provider_context: &tinyfs::ProviderContext,
        now: &std::collections::BTreeMap<String, crate::partial_aggregate_cache::SourceRange>,
        source_snapshot: Option<&str>,
        source_snapshot_hit: bool,
        source_table: &str,
        policy: SealPolicy,
    ) -> TinyFSResult<LevelBuild> {
        let manifest = match manifest {
            Some(m)
                if crate::partial_aggregate_cache::segment_manifest_is_compatible(
                    &m,
                    policy.lateness_secs,
                ) =>
            {
                Some(m)
            }
            Some(_) => {
                crate::partial_aggregate_cache::wipe_segment_res_dir(res_dir).map_other()?;
                None
            }
            None => None,
        };
        let previous_output_digest = manifest
            .as_ref()
            .map(crate::partial_aggregate_cache::segment_manifest_digest)
            .transpose()
            .map_other()?;

        enum Plan {
            Reuse,
            /// Rebuild every output bucket at or after this event time (epoch
            /// microseconds). `None` means the whole axis.
            Incremental {
                dirty_lo_us: Option<i64>,
            },
            Rebuild,
        }

        let plan = match &manifest {
            Some(m) if m.sources == *now => Plan::Reuse,
            Some(m) => Plan::Incremental {
                // The dirty range is driven by the SYMMETRIC difference, not
                // just by additions. A digest that vanished matters as much as
                // one that appeared: it means a version was collapsed away or
                // deleted, and the buckets it contributed to must be recomputed
                // from whatever now covers them.
                dirty_lo_us: dirty_lo_us(&m.sources, now),
            },
            None => Plan::Rebuild,
        };

        if source_snapshot_hit && !matches!(plan, Plan::Reuse) {
            return Err(tinyfs::Error::Other(format!(
                "temporal-reduce source cache changed while planning '{}'; retry the export",
                self.pattern_url
            )));
        }

        if let Plan::Reuse = plan {
            let mut m = manifest.expect("reuse implies a manifest");
            if let Some(source_snapshot) = source_snapshot
                && m.source_snapshot.as_deref() != Some(source_snapshot)
            {
                m.source_snapshot = Some(source_snapshot.to_owned());
                _ = crate::partial_aggregate_cache::write_segment_manifest(res_dir, &m)
                    .await
                    .map_other()?;
            }
            let provider =
                crate::partial_aggregate_cache::listing_table_for_res_dir(res_dir, &m, ts)
                    .await
                    .map_other()?;
            let digest = crate::partial_aggregate_cache::segment_manifest_digest(&m).map_other()?;
            return Ok(LevelBuild {
                provider,
                digest,
                changed: LevelChange::Nothing,
                rebuilt: false,
            });
        }

        let rebuilt = matches!(plan, Plan::Rebuild);
        let (mut m, mut unsealed, mut changed) = match plan {
            Plan::Incremental { dirty_lo_us } => {
                let mut m = manifest.expect("incremental implies a manifest");
                // Floor to the BUCKET, not just to the second. `sealed_hi_secs`
                // is a bucket boundary everywhere else, and every consumer
                // compares it against a bucket START (`merge_partials_frame`
                // filters `date_bin(...) >= lo`). An unaligned watermark would
                // leave the bucket containing the dirty point in neither a
                // segment (they stop at the aligned edge below it) nor the hot
                // window (it starts strictly above it), silently dropping that
                // bucket -- including the very rows that made it dirty. It
                // would also prune source versions at the unaligned point,
                // dropping rows in [bucket_start, dirty_lo) that the bucket
                // still needs.
                let dirty_lo_secs = dirty_lo_us
                    .map(floor_us_to_secs)
                    .map(|s| floor_secs_to_bucket(s, output_interval));
                // Late data is ordinary work now, not a --rebuild error. Buckets
                // at or after the dirty point must be recomputed; those below
                // sealed_hi live in immutable segments, so the segments covering
                // them are UNSEALED -- dropped from the manifest and folded back
                // into the hot window, which the seal path below recomputes from
                // source and re-seals.
                //
                // This works only because segments are keyed by the bucket range
                // they cover, so "which segments hold this instant" is a lookup.
                // Under the old version-keyed layout there was no way to find
                // them again, which is exactly why it had to error instead.
                let mut unsealed = self
                    .preserve_segment_prefix(ctx, &mut m, dirty_lo_secs, res_dir, ts)
                    .await?;
                unsealed.extend(unseal_from(&mut m, dirty_lo_secs, res_dir)?);
                let changed = match dirty_lo_secs {
                    Some(lo) => LevelChange::Since(lo),
                    // An unbounded dirty range is the whole axis, not "nothing".
                    None => LevelChange::Everything,
                };
                (m, unsealed, changed)
            }
            _ => {
                crate::partial_aggregate_cache::wipe_segment_res_dir(res_dir).map_other()?;
                (
                    crate::partial_aggregate_cache::SegmentManifest {
                        format: crate::partial_aggregate_cache::SEALED_FORMAT.to_string(),
                        allowed_lateness_secs: policy.lateness_secs,
                        ..Default::default()
                    },
                    Vec::new(),
                    LevelChange::Everything,
                )
            }
        };

        // Everything the build must be able to see: the hot window
        // [sealed_hi, inf) plus the dirty range. Pruning below this is what
        // keeps an incremental build off the whole history; pruning ABOVE it
        // would silently drop contributing rows, so take the lower of the two.
        let read_lo_us = match (m.sealed_hi_secs, changed.dirty_lo()) {
            (Some(sealed_hi), Some(dirty_lo)) => Some(secs_to_us(sealed_hi.min(dirty_lo))),
            // No watermark means every bucket is hot: read everything.
            (None, _) => None,
            (Some(sealed_hi), None) => Some(secs_to_us(sealed_hi)),
        };

        // Aggregate the sources into partial columns on the fly. This view is
        // what `seal_and_recompute` folds, so it plays exactly the role the
        // partials directory used to -- as a query, not as a file population.
        let provider = if derived_source {
            provider_context.record_dynamic_source_execution(read_lo_us);
            let bounds = read_lo_us.map_or(tinyfs::SeriesReadBounds::NONE, |lo| {
                tinyfs::SeriesReadBounds::from_event_time_lo(lo)
            });
            self.read_source(provider_context, ctx, bounds).await?
        } else {
            match builtin_sources {
                None => {
                    let source_set =
                        bounded_source_set(cache_dir, scheme, source_nodes, read_lo_us);
                    require_complete_coverage(&source_set)?;
                    source_set.table_provider().await.map_other()?
                }
                // Pond-native Parquet has no sidecars to be missing, so there is no
                // coverage race to defend against here.
                Some(ids) => builtin_source_provider(provider_context, ids, read_lo_us).await?,
            }
        };
        let available: std::collections::HashSet<String> = provider
            .schema()
            .fields()
            .iter()
            .map(|f| f.name().clone())
            .collect();
        if ctx.table_exist(source_table).unwrap_or(false) {
            _ = ctx.deregister_table(source_table).map_other()?;
        }
        _ = ctx
            .register_table(source_table, provider.clone())
            .map_other()?;

        let partials_view = format!("{}_partials", source_table);
        let missing = pieces
            .partials
            .iter()
            .filter(|partial| partial.column != "*" && !available.contains(&partial.column))
            .map(|partial| partial.column.clone())
            .collect::<std::collections::BTreeSet<_>>()
            .into_iter()
            .map(|column| (column, arrow::datatypes::DataType::Float64))
            .collect();
        let source = query_foundation::plans::transform::null_pad(
            ctx.read_table(provider).map_other()?,
            missing,
        )
        .map_other_context("rollup source partial padding")?;
        let partials = query_foundation::plans::reduce::reduce_timestamp_windows(
            source,
            &pieces
                .timestamp_recipe(output_interval, ts)
                .map_other_context("rollup source partial recipe")?,
        )
        .map_other_context("rollup source partial planning")?;
        let partials_provider: Arc<dyn datafusion::catalog::TableProvider> =
            Arc::new(datafusion::catalog::view::ViewTable::new(
                partials.logical_plan().clone(),
                Some("typed temporal-reduce source partials".to_owned()),
            ));
        if ctx.table_exist(&partials_view).unwrap_or(false) {
            _ = ctx.deregister_table(&partials_view).map_other()?;
        }
        let build = async {
            _ = ctx
                .register_table(&partials_view, partials_provider)
                .map_other_context("rollup source partial view")?;
            self.seal_and_recompute(
                ctx,
                pieces,
                ts,
                output_interval,
                res_dir,
                &partials_view,
                "time_bucket",
                &mut m,
                policy,
            )
            .await
        }
        .await;
        let cleanup = ctx
            .deregister_table(&partials_view)
            .map_other_context("rollup source partial view cleanup");
        let superseded = match (build, cleanup) {
            (Ok(superseded), Ok(_)) => superseded,
            (Err(build_error), Ok(_)) => return Err(build_error),
            (Ok(_), Err(cleanup_error)) => return Err(cleanup_error),
            (Err(build_error), Err(cleanup_error)) => {
                return Err(tinyfs::Error::Other(format!(
                    "{build_error}; additionally failed to clean up partial view: {cleanup_error}"
                )));
            }
        };

        m.sources = now.clone();
        m.source_snapshot = source_snapshot.map(str::to_owned);
        m.source_digest = None;

        let digest = crate::partial_aggregate_cache::write_segment_manifest(res_dir, &m)
            .await
            .map_other()?;
        if !rebuilt && previous_output_digest.as_ref() == Some(&digest) {
            changed = LevelChange::Nothing;
        }
        // Only now that the manifest naming the merged segments is durable.
        unsealed.extend(superseded);
        crate::partial_aggregate_cache::remove_superseded(&unsealed).await;
        let provider = crate::partial_aggregate_cache::listing_table_for_res_dir(res_dir, &m, ts)
            .await
            .map_other()?;
        Ok(LevelBuild {
            provider,
            digest,
            changed,
            rebuilt,
        })
    }

    /// Build a coarser resolution level by folding the next-finer level's segments +
    /// hot (`finer_table`, bucket column `ts`) into `output_interval` (Phase 3
    /// step 2). Freshness is keyed on the finer level's manifest digest
    /// (`finer_digest`) plus whether it was rebuilt:
    ///  - finer reused and its digest unchanged → Reuse;
    ///  - finer appended (not rebuilt) → advance this level (bounded seal + hot);
    ///  - finer rebuilt, or no compatible manifest → rebuild this level.
    ///
    /// This level's eligible watermark aligns no later than the finer level's,
    /// but seal gates can advance their actual frontiers on different builds.
    /// Dirty-range propagation below keeps earlier coarse segments correct.
    ///
    /// `finer_changed` is what the finer level changed. Late data is NOT a
    /// rebuild -- it takes the finer level's incremental path -- so
    /// `finer_rebuilt` alone would leave this level's segments below its own
    /// watermark holding pre-backfill values forever. This level therefore
    /// unseals from the same point, or unseals entirely when the finer level's
    /// dirty range was unbounded.
    ///
    /// `finer_changed` alone is not sufficient, however: it reports only what
    /// moved in THIS call, and a sibling output file's earlier build may already
    /// have consumed the finer level's change. This level therefore ALSO
    /// compares `now` against the source set it last folded and unseals from
    /// whichever of the two points is lower.
    #[allow(clippy::too_many_arguments)]
    async fn build_level_from_finer(
        &self,
        ctx: &datafusion::prelude::SessionContext,
        pieces: &AggSqlPieces,
        ts: &str,
        output_interval: Duration,
        res_dir: &std::path::Path,
        finer_table: &str,
        finer_digest: &str,
        finer_rebuilt: bool,
        finer_changed: LevelChange,
        now: &std::collections::BTreeMap<String, crate::partial_aggregate_cache::SourceRange>,
        source_snapshot: Option<&str>,
        policy: SealPolicy,
    ) -> TinyFSResult<LevelBuild> {
        let manifest = match crate::partial_aggregate_cache::read_verified_segment_manifest(res_dir)
            .map_other()?
        {
            Some(m)
                if crate::partial_aggregate_cache::segment_manifest_is_compatible(
                    &m,
                    policy.lateness_secs,
                ) =>
            {
                Some(m)
            }
            Some(_) => {
                crate::partial_aggregate_cache::wipe_segment_res_dir(res_dir).map_other()?;
                None
            }
            None => None,
        };

        // Reuse: the finer output artifacts are unchanged. Adopt newer source
        // bookkeeping so an irrelevant wildcard member does not keep widening
        // a later, genuinely dirty range.
        if !finer_rebuilt
            && let Some(mut m) = manifest.clone()
            && m.source_digest.as_deref() == Some(finer_digest)
        {
            let snapshot_current =
                source_snapshot.is_none() || m.source_snapshot.as_deref() == source_snapshot;
            let digest = if m.sources == *now && snapshot_current {
                crate::partial_aggregate_cache::segment_manifest_digest(&m).map_other()?
            } else {
                m.sources = now.clone();
                if let Some(source_snapshot) = source_snapshot {
                    m.source_snapshot = Some(source_snapshot.to_owned());
                }
                crate::partial_aggregate_cache::write_segment_manifest(res_dir, &m)
                    .await
                    .map_other()?
            };
            let provider =
                crate::partial_aggregate_cache::listing_table_for_res_dir(res_dir, &m, ts)
                    .await
                    .map_other()?;
            return Ok(LevelBuild {
                provider,
                digest,
                changed: LevelChange::Nothing,
                rebuilt: false,
            });
        }

        // Advance in place when the finer level only appended (its sealed history
        // below our watermark is immutable, so our segments stay valid);
        // otherwise rebuild from empty.
        let can_advance = !finer_rebuilt && manifest.is_some();
        let (mut m, mut unsealed, changed, rebuilt) = if can_advance {
            let mut m = manifest.expect("can_advance implies a manifest");
            // This level has TWO independent reasons to distrust its sealed
            // history, and must honour the lower of them.
            //
            // (1) `finer_changed`: what the finer level moved in THIS call.
            //
            // (2) The source content this level last folded versus what is live
            //     now. This is not implied by (1). Each output file
            //     (`res=1h.series`, `res=1d.series`) is a separate build over
            //     the same cache, and the finer level's change is consumed by
            //     whichever build runs first: by the time the coarse file is
            //     built, the finest level legitimately reports `Nothing` -- it
            //     is unchanged since a moment ago -- while THIS level has never
            //     folded the backfill. The same gap opens whenever a previous
            //     build failed between the finer level's manifest write and
            //     this one's.
            //
            //     Keying only on (1) would advance in place, recompute only the
            //     hot window `[sealed_hi, inf)`, and then record the new finer
            //     digest -- marking itself fresh forever while every sealed
            //     bucket below the watermark keeps its pre-backfill value.
            //
            // Computing (2) from the same symmetric difference the finest level
            // uses is what makes each level's freshness self-sufficient: it does
            // not depend on which files are built, in what order, or on how many
            // finer-level changes have been consumed since this level last ran.
            let source_changed = if m.sources == *now {
                LevelChange::Nothing
            } else {
                match dirty_lo_us(&m.sources, now) {
                    Some(us) => LevelChange::Since(floor_secs_to_bucket(
                        floor_us_to_secs(us),
                        output_interval,
                    )),
                    // An unbounded dirty range is the whole axis, not "nothing".
                    None => LevelChange::Everything,
                }
            };
            // Align to OUR (coarser) bucket: a watermark must be a bucket
            // boundary or the bucket straddling it belongs to neither the
            // sealed nor the hot side. See `floor_secs_to_bucket`.
            let dirty = match finer_changed {
                LevelChange::Since(lo) => {
                    LevelChange::Since(floor_secs_to_bucket(lo, output_interval))
                }
                other => other,
            }
            .min(source_changed);
            // Late data at the finest level lowered ITS watermark; ours must
            // follow, or our segments keep their pre-backfill values forever.
            let unsealed = match dirty {
                // Nothing below our watermark moved, so our segments stand.
                LevelChange::Nothing => Vec::new(),
                LevelChange::Since(lo) => {
                    let mut stale = self
                        .preserve_segment_prefix(ctx, &mut m, Some(lo), res_dir, ts)
                        .await?;
                    stale.extend(unseal_from(&mut m, Some(lo), res_dir)?);
                    stale
                }
                // Unbounded: unseal everything.
                LevelChange::Everything => unseal_from(&mut m, None, res_dir)?,
            };
            // `sealed_hi_secs` bounds the physical cache scan, not the logical
            // output change. An unsealed level may recompute its whole hot file,
            // but buckets before `dirty` remain byte-for-byte equivalent and
            // downstream exports can still reuse their historical partitions.
            let changed = dirty;
            (m, unsealed, changed, false)
        } else {
            crate::partial_aggregate_cache::wipe_segment_res_dir(res_dir).map_other()?;
            (
                crate::partial_aggregate_cache::SegmentManifest {
                    format: crate::partial_aggregate_cache::SEALED_FORMAT.to_string(),
                    allowed_lateness_secs: policy.lateness_secs,
                    ..Default::default()
                },
                Vec::new(),
                LevelChange::Everything,
                true,
            )
        };

        let superseded = self
            .seal_and_recompute(
                ctx,
                pieces,
                ts,
                output_interval,
                res_dir,
                finer_table,
                ts,
                &mut m,
                policy,
            )
            .await?;
        m.sources = now.clone();
        m.source_snapshot = source_snapshot.map(str::to_owned);
        m.source_digest = Some(finer_digest.to_string());

        let digest = crate::partial_aggregate_cache::write_segment_manifest(res_dir, &m)
            .await
            .map_other()?;
        // Only now that the manifest naming the merged segments is durable.
        unsealed.extend(superseded);
        crate::partial_aggregate_cache::remove_superseded(&unsealed).await;
        let provider = crate::partial_aggregate_cache::listing_table_for_res_dir(res_dir, &m, ts)
            .await
            .map_other()?;
        Ok(LevelBuild {
            provider,
            digest,
            changed,
            rebuilt,
        })
    }

    /// Execute `frame`, streaming the result to `path` atomically. Returns
    /// the written file's blake3 digest and its row count. The row count lets the
    /// caller drop empty segments (gaps with no data) rather than record an
    /// empty segment file, while still advancing the watermark.
    async fn write_merge_to(
        &self,
        frame: datafusion::dataframe::DataFrame,
        path: &std::path::Path,
    ) -> TinyFSResult<(String, u64)> {
        let stream = frame
            .execute_stream()
            .await
            .map_other_context("rollup sealed-cache plan execution failed")?;
        let schema = stream.schema();
        let rows = Arc::new(std::sync::atomic::AtomicU64::new(0));
        let rows_w = rows.clone();
        let mapped = stream.map(move |r| {
            r.inspect(|batch| {
                let _ = rows_w.fetch_add(
                    batch.num_rows() as u64,
                    std::sync::atomic::Ordering::Relaxed,
                );
            })
            .map_err(|e| crate::error::Error::Arrow(e.to_string()))
        });
        let digest = crate::version_cache::write_parquet_atomic(path, schema, Box::pin(mapped))
            .await
            .map_other()?;
        Ok((digest, rows.load(std::sync::atomic::Ordering::Relaxed)))
    }

    /// Preserve the clean prefix of the one sealed segment straddling a bounded
    /// dirty point. The suffix is rebuilt from source; the prefix is copied from
    /// already-aggregated partials, so retroactive repair never has to rescan raw
    /// history merely because a cold build created one large segment.
    async fn preserve_segment_prefix(
        &self,
        ctx: &datafusion::prelude::SessionContext,
        manifest: &mut crate::partial_aggregate_cache::SegmentManifest,
        dirty_lo_secs: Option<i64>,
        res_dir: &std::path::Path,
        ts: &str,
    ) -> TinyFSResult<Vec<std::path::PathBuf>> {
        let Some(dirty_lo_secs) = dirty_lo_secs else {
            return Ok(Vec::new());
        };
        let Some(index) = manifest.segments.iter().position(|segment| {
            segment.lo_secs.is_none_or(|lo| lo < dirty_lo_secs) && segment.hi_secs > dirty_lo_secs
        }) else {
            return Ok(Vec::new());
        };

        let old = manifest.segments[index].clone();
        let old_path = crate::partial_aggregate_cache::segment_path(res_dir, &old.name);
        let table = crate::partial_aggregate_cache::listing_table_for_files(
            std::slice::from_ref(&old_path),
            res_dir,
            ts,
        )
        .await
        .map_other()?;
        let prefix = ctx
            .read_table(table)
            .map_other()?
            .filter(col(Column::from_name(ts)).lt(lit(
                datafusion::common::ScalarValue::TimestampMicrosecond(
                    Some(secs_to_us(dirty_lo_secs)),
                    None,
                ),
            )))
            .map_other_context("rollup segment-prefix planning failed")?;
        let name = format!("seg-{:08}.parquet", manifest.next_seq);
        let path = crate::partial_aggregate_cache::segment_path(res_dir, &name);
        let (digest, rows) = self.write_merge_to(prefix, &path).await?;
        if rows == 0 {
            tokio::fs::remove_file(&path).await.map_other()?;
            return Ok(Vec::new());
        }

        let bytes = tokio::fs::metadata(&path).await.map_other()?.len();
        manifest.segments[index] = crate::partial_aggregate_cache::Segment {
            name,
            lo_secs: old.lo_secs,
            hi_secs: dirty_lo_secs,
            digest,
            bytes,
        };
        manifest.next_seq += 1;
        // Conservative: the discarded suffix cannot be larger than the old
        // segment, and overestimating only makes the next seal happen sooner.
        manifest.hot_bytes = manifest.hot_bytes.saturating_add(old.bytes);
        Ok(vec![old_path])
    }

    /// Read every source's selected live versions (caching format-backed
    /// parses) and the content identity of the set: blake3 -> event-time range.
    async fn discover_sources(
        &self,
        provider_api: &crate::Provider,
        source_files: &[tinyfs::NodePath],
        format_provider: Option<&dyn crate::FormatProvider>,
        cache_dir: &std::path::Path,
    ) -> TinyFSResult<DiscoveredSources> {
        let scheme = self.config.in_pattern.scheme();
        let mut sources = Vec::with_capacity(source_files.len());
        for node_path in source_files {
            let file_url = crate::Url::parse(&node_file_url(scheme, node_path)).map_other()?;
            sources.push((file_url, node_path.clone()));
        }
        let listed = provider_api
            .discover_node_contents(&sources, format_provider, cache_dir)
            .await
            .map_other()?;

        let mut discovered = DiscoveredSources {
            source_nodes: Vec::with_capacity(listed.len()),
            identities: std::collections::BTreeMap::new(),
        };
        for (node_path, (source_node_id, versions)) in source_files.iter().zip(listed) {
            if crate::format::oteljson::known_empty_series(scheme, &versions) {
                continue;
            }
            // Series versions are disjoint chunks. Non-series sources must
            // select one revision, not merge replacement history. Format-backed
            // files were narrowed to current contents above; keep the guard
            // for other sources still exposing multiple non-series versions.
            let is_series = matches!(
                node_path.id().entry_type(),
                EntryType::FilePhysicalSeries | EntryType::TablePhysicalSeries
            );
            if !is_series && versions.len() > 1 {
                return Err(tinyfs::Error::Other(format!(
                    "temporal-reduce rollup: source '{}' is a non-series file with \
                 {} selected versions. Each version is a full re-snapshot, so they \
                 overlap and cannot be aggregated together without \
                 double-counting. Use a series entry type for incrementally \
                 appended data, or reduce a single-version source.",
                    node_path.path().display(),
                    versions.len()
                )));
            }

            for v in &versions {
                // This append changes the byte stream, not the OTLP input rows.
                // Leaving it out of the metric source map permits Plan::Reuse.
                if crate::format::oteljson::known_empty_version(scheme, v) {
                    continue;
                }
                let _ = discovered.identities.insert(
                    crate::provider_api::source_version_key(&source_node_id, v),
                    source_range(scheme, v),
                );
            }
            discovered.source_nodes.push((source_node_id, versions));
        }
        Ok(discovered)
    }

    /// Identity of the root this reduce resolves its pattern against; imported
    /// nodes resolve against their own pond's root.
    async fn root_identity(&self) -> TinyFSResult<tinyfs::FileID> {
        Ok(self
            .context
            .root()
            .await
            .map_other_context("Failed to get root")?
            .node_path()
            .id())
    }

    /// Resolve this partition's `pattern_url` to concrete source file
    /// NodePaths, deduplicated by node id. Directories and non-file nodes are
    /// skipped. Memoized for the transaction: schema discovery, config filling
    /// and source discovery all ask for the same set.
    async fn resolve_source_files(&self) -> TinyFSResult<Vec<tinyfs::NodePath>> {
        if let Some(partition) = &self.partition {
            return self
                .config
                .captured_sites(&self.context)
                .await?
                .get(&partition.name)
                .cloned()
                .transpose()
                .map(Option::unwrap_or_default)
                .map_err(tinyfs::Error::Other);
        }
        let memo_key = format!(
            "temporal-reduce:resolve:{}:{}",
            self.root_identity().await?,
            self.pattern_url
        );
        let context = &self.context.context;
        if let Some(files) = context.get_transaction_memo::<Vec<tinyfs::NodePath>>(&memo_key) {
            return Ok(files.as_ref().clone());
        }

        let files = self.resolve_source_files_uncached().await?;
        context.set_transaction_memo(memo_key, Arc::new(files.clone()))?;
        Ok(files)
    }

    async fn schema_source(&self) -> TinyFSResult<Option<tinyfs::NodePath>> {
        let key = format!(
            "temporal-reduce:schema-source:{}:{}",
            self.root_identity().await?,
            self.source_key()
        );
        let context = &self.context.context;
        if let Some(file) = context.get_transaction_memo::<Option<tinyfs::NodePath>>(&key) {
            return Ok(file.as_ref().clone());
        }
        let file = schema_representative(
            self.resolve_source_files().await?,
            self.config.in_pattern.scheme(),
            &self.context,
        )
        .await?;
        context.set_transaction_memo(key, Arc::new(file.clone()))?;
        Ok(file)
    }

    async fn resolve_source_files_uncached(&self) -> TinyFSResult<Vec<tinyfs::NodePath>> {
        let url = crate::Url::parse(&self.pattern_url)
            .map_other_context(format!("Invalid pattern URL '{}'", self.pattern_url))?;
        let tinyfs_path = url.path().to_string();

        let tinyfs_root = self
            .context
            .root()
            .await
            .map_other_context("Failed to get root")?;

        let is_exact =
            !tinyfs_path.contains('*') && !tinyfs_path.contains('?') && !tinyfs_path.contains('[');

        let matches: Vec<tinyfs::NodePath> = if is_exact {
            match tinyfs_root.resolve_path(&tinyfs_path).await {
                Ok((_wd, tinyfs::Lookup::Found(np))) => vec![np],
                Ok(_) | Err(tinyfs::Error::NotFound(_)) => Vec::new(),
                Err(error) => return Err(error),
            }
        } else {
            tinyfs_root
                .collect_matches(&tinyfs_path)
                .await
                .map_other_context(format!("Failed to resolve pattern '{}'", tinyfs_path))?
                .into_iter()
                .map(|(np, _captures)| np)
                .collect()
        };

        use std::collections::HashSet;
        let mut seen = HashSet::new();
        let mut files = Vec::new();
        for np in matches {
            let file_id = np.id();
            if !file_id.entry_type().is_file() {
                continue;
            }
            if seen.insert(file_id.node_id()) {
                files.push(np);
            }
        }
        Ok(files)
    }

    async fn ensure_inner(&self) -> TinyFSResult<()> {
        crate::factory::lazy_sql_file::ensure_inner_series(&self.inner, &self.context, || async {
            // Create unique pattern name based on source path to avoid collisions
            // when multiple temporal reduce files are active in the same session
            // CRITICAL: Lowercase to match DataFusion's case-insensitive table name handling
            // Replace ALL non-alphanumeric characters with underscore so the name is
            // a valid unquoted SQL identifier (spaces, parens, slashes, etc.).
            let pattern_name = self.pattern_name();

            let source_url = crate::Url::parse(&self.pattern_url)
                .map_other_context(format!("Invalid pattern URL '{}'", self.pattern_url))?;

            let sql_config = SqlDerivedConfig::new(
                {
                    let mut patterns = HashMap::new();
                    _ = patterns.insert(pattern_name.clone(), source_url);
                    patterns
                },
                None,
            )
            .with_transforms(self.config.transforms.clone());

            Ok(sql_config)
        })
        .await
    }

    async fn typed_single_pass_provider(
        &self,
        id: tinyfs::FileID,
        context: &tinyfs::ProviderContext,
    ) -> TinyFSResult<Arc<dyn datafusion::catalog::TableProvider>> {
        context.record_non_incremental_plan();
        log::info!(
            "query-plan visibility: node={id} locality=timestamp-local incremental=false reason=temporal-reduce-cache-unavailable"
        );
        let filled = self.filled_config().await?;
        let pieces = AggSqlPieces::build(&filled)?;
        let empty_source = self.schema_source().await?.is_none();
        let source = if empty_source {
            let mut fields = vec![arrow::datatypes::Field::new(
                &filled.time_column,
                arrow::datatypes::DataType::Timestamp(
                    arrow::datatypes::TimeUnit::Microsecond,
                    Some("UTC".into()),
                ),
                true,
            )];
            fields.extend(
                self.configured_empty_source_columns()?
                    .into_iter()
                    .map(|column| {
                        arrow::datatypes::Field::new(
                            column,
                            arrow::datatypes::DataType::Float64,
                            true,
                        )
                    }),
            );
            let empty = datafusion::datasource::MemTable::try_new(
                Arc::new(arrow::datatypes::Schema::new(fields)),
                vec![vec![]],
            )
            .map_other_context("create empty temporal-reduce source")?;
            context
                .datafusion_session
                .read_table(Arc::new(empty))
                .map_other_context("open empty temporal-reduce source")?
        } else {
            self.ensure_inner().await?;
            let pattern_name = self.pattern_name();
            let inner = self.inner.lock().await;
            let inner = inner.as_ref().expect("inner initialized by ensure_inner");
            if self.partition.is_some() {
                let table = self
                    .read_source(
                        context,
                        &context.datafusion_session,
                        tinyfs::SeriesReadBounds::NONE,
                    )
                    .await?;
                context
                    .datafusion_session
                    .read_table(inner.apply_transforms(table, &pattern_name).await?)
            } else {
                let (tables, _) = inner.register_source_tables(id, context).await?;
                let table = tables.get(&pattern_name).ok_or_else(|| {
                    tinyfs::Error::Other(format!(
                        "temporal-reduce source table is missing for pattern '{pattern_name}'"
                    ))
                })?;
                context.datafusion_session.table(table).await
            }
            .map_other_context("failed to open temporal-reduce source")?
        };
        let partials = query_foundation::plans::reduce::reduce_timestamp_windows(
            source,
            &pieces
                .timestamp_recipe(self.duration, &filled.time_column)
                .map_other_context("temporal-reduce single-pass recipe")?,
        )
        .map_other_context("temporal-reduce single-pass partial planning")?;
        let output = pieces
            .reconstruct_bucketed_frame(partials, &filled.time_column)
            .map_other_context("temporal-reduce single-pass reconstruction")?;
        let provider: Arc<dyn datafusion::catalog::TableProvider> = if empty_source {
            Arc::new(
                datafusion::datasource::MemTable::try_new(
                    Arc::new(output.schema().as_arrow().clone()),
                    vec![vec![]],
                )
                .map_other_context("create empty temporal-reduce output")?,
            )
        } else {
            Arc::new(datafusion::catalog::view::ViewTable::new(
                output.logical_plan().clone(),
                Some("typed temporal-reduce single-pass".to_owned()),
            ))
        };
        let cache_key = crate::TableProviderKey::new(id, crate::VersionSelection::LatestVersion)
            .to_cache_string();
        context.set_table_provider_cache(cache_key, Arc::clone(&provider))?;
        Ok(provider)
    }

    #[must_use]
    pub fn create_handle(self) -> tinyfs::FileHandle {
        tinyfs::FileHandle::new(Arc::new(tokio::sync::Mutex::new(Box::new(self))))
    }
}

crate::factory::lazy_sql_file::impl_lazy_sql_derived_file_metadata!(TemporalReduceSqlFile);

#[async_trait::async_trait]
impl tinyfs::QueryableFile for TemporalReduceSqlFile {
    // Bounded reads filter the reduced output on its own bucket column; no
    // bound is forwarded to the inputs, so no input axis needs proving here.
    fn event_time_column(&self) -> Option<&str> {
        Some(&self.config.time_column)
    }

    async fn as_table_provider(
        &self,
        id: tinyfs::FileID,
        context: &tinyfs::ProviderContext,
    ) -> tinyfs::Result<Arc<dyn datafusion::catalog::TableProvider>> {
        let cache_key = crate::TableProviderKey::new(id, crate::VersionSelection::LatestVersion)
            .to_cache_string();
        if let Some(cached) = context.get_table_provider_cache(&cache_key) {
            return Ok(cached);
        }

        // Prefer the incremental partial-aggregate cache. A rollup error is
        // propagated rather than masked by the single-pass delegate, so any
        // rollup bug surfaces instead of silently degrading to O(history) reads.
        if let Some(provider) = self.try_partial_aggregate_provider(id, context).await? {
            return Ok(provider);
        }

        log::debug!("planning typed single-pass temporal-reduce: id={id}");
        self.typed_single_pass_provider(id, context).await
    }

    async fn as_table_provider_bounded(
        &self,
        id: tinyfs::FileID,
        context: &tinyfs::ProviderContext,
        bounds: tinyfs::SeriesReadBounds,
    ) -> tinyfs::Result<Arc<dyn datafusion::catalog::TableProvider>> {
        let provider = self.as_table_provider(id, context).await?;
        let Some(event_time_lo) = bounds.event_time_lo else {
            return Ok(provider);
        };
        let frame = context
            .datafusion_session
            .read_table(provider)
            .map_other_context("read temporal-reduce output for bounded plan")?
            .filter(col(Column::from_name(&self.config.time_column)).gt_eq(lit(
                datafusion::scalar::ScalarValue::TimestampMicrosecond(Some(event_time_lo), None),
            )))
            .map_other_context("apply temporal-reduce output bound")?;
        Ok(Arc::new(datafusion::catalog::view::ViewTable::new(
            frame.logical_plan().clone(),
            Some("bounded typed temporal-reduce output".to_owned()),
        )))
    }

    async fn query_lineage(
        &self,
        _id: tinyfs::FileID,
        context: &tinyfs::ProviderContext,
    ) -> TinyFSResult<Option<tinyfs::QueryLineage>> {
        if context.cache_dir().is_none()
            || self
                .config
                .transforms
                .as_ref()
                .is_some_and(|transforms| !transforms.is_empty())
        {
            return Ok(None);
        }

        let config = serde_json::to_value(&self.config)
            .map_other_context("temporal-reduce lineage config")?;
        let recipe =
            serde_json::to_vec(&config).map_other_context("temporal-reduce lineage recipe")?;
        let mut recipe_hasher = blake3::Hasher::new();
        _ = recipe_hasher.update(b"watertown:temporal-reduce-lineage:v1");
        update_schema_hash(&mut recipe_hasher, &recipe);
        update_schema_hash(&mut recipe_hasher, &self.duration.as_micros().to_le_bytes());
        update_schema_hash(&mut recipe_hasher, self.source_path.as_bytes());
        update_schema_hash(&mut recipe_hasher, self.source_key().as_bytes());

        let root = self.context.root().await?;
        let fs = self.context.context.filesystem();
        let provider =
            crate::Provider::with_context(Arc::new(fs), Arc::new(context.clone())).with_root(root);
        let Some(nested) = self.source_lineage(&provider).await? else {
            return Ok(None);
        };
        let mut lineage = tinyfs::QueryLineage::new(recipe_hasher.finalize().to_hex().to_string());
        lineage.extend(nested);
        Ok(Some(lineage))
    }
}

/// Build the full source URL string for a matched source file under a format
/// provider scheme. Mirrors `SqlDerivedFile::node_file_url`.
/// One transaction's discovery of a source pattern, shared by every reduce of
/// that pattern.
struct DiscoveredSources {
    source_nodes: Vec<(tinyfs::NodeID, Vec<tinyfs::FileVersionInfo>)>,
    identities: std::collections::BTreeMap<String, crate::partial_aggregate_cache::SourceRange>,
}

fn node_file_url(scheme: &str, node_path: &tinyfs::NodePath) -> String {
    format!("{}://{}", scheme, node_path.path().display())
}

/// Canonical string over the parts of a temporal-reduce config that change the
/// meaning of the cached partials: the source pattern, the finest resolution at
/// which partials are stored, the time column, and the schema-filled
/// aggregation set. Feeds [`crate::partial_aggregate_cache::cfg_hash`].
///
/// The output resolution is deliberately excluded: partials are stored once at
/// the finest resolution and shared across every coarser resolution of the same
/// site, which re-bin them at merge time.
fn partial_aggregate_cfg_canonical(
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
    if filled.in_pattern.scheme() == "oteljson" {
        let _ = write!(s, "format={};", crate::format::oteljson::ROW_RECIPE);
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
fn parse_nesting_resolutions(resolutions: &[String]) -> TinyFSResult<Vec<Duration>> {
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

#[cfg(test)]
fn duration_to_sql_interval(duration: Duration) -> String {
    let total_seconds = duration.as_secs();

    // Convert to appropriate SQL interval
    if total_seconds.is_multiple_of(86400) {
        // Days
        format!("INTERVAL {} DAY", total_seconds / 86400)
    } else if total_seconds.is_multiple_of(3600) {
        // Hours
        format!("INTERVAL {} HOUR", total_seconds / 3600)
    } else if total_seconds.is_multiple_of(60) {
        // Minutes
        format!("INTERVAL {} MINUTE", total_seconds / 60)
    } else {
        // Seconds
        format!("INTERVAL {} SECOND", total_seconds)
    }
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
fn match_column_pattern(column: &str, pattern: &str) -> bool {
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

/// Decomposable partial-aggregate kinds stored in the inner CTE.
///
/// Every supported output aggregation is reconstructed from one or more of
/// these associative partials so that the same machinery can later merge
/// partials across input versions and across cascaded resolutions. `Avg` is
/// never stored directly; it is lowered to `Sum` and `Count` and reconstructed
/// as `Sum / Count` in the final SELECT.
#[derive(Clone, Copy, PartialEq, Eq, Hash)]
enum PartialKind {
    Sum,
    Count,
    Min,
    Max,
    CountStar,
}

impl PartialKind {
    fn tag(self) -> &'static str {
        match self {
            PartialKind::Sum => "sum",
            PartialKind::Count => "count",
            PartialKind::Min => "min",
            PartialKind::Max => "max",
            PartialKind::CountStar => "cstar",
        }
    }

    /// SQL expression computing this partial over raw source rows, grouped into
    /// a time bucket. Aliased to the partial's internal column name.
    #[cfg(test)]
    fn raw_expr(self, column: &str, alias: &str) -> String {
        match self {
            PartialKind::Sum => format!("SUM(\"{column}\") AS \"{alias}\""),
            PartialKind::Count => format!("COUNT(\"{column}\") AS \"{alias}\""),
            PartialKind::Min => format!("MIN(\"{column}\") AS \"{alias}\""),
            PartialKind::Max => format!("MAX(\"{column}\") AS \"{alias}\""),
            PartialKind::CountStar => format!("COUNT(*) AS \"{alias}\""),
        }
    }

    /// Like [`raw_expr`], but emits a typed placeholder when the source column
    /// is absent from this input version. An oteljson source builds a per-file
    /// wide schema from the metric names present in that file, so a metric that
    /// appears or is renamed over history is missing from older versions. The
    /// single-pass query never sees this because it reads the unioned glob where
    /// the absent column reads as NULL, but a per-version partial query plans
    /// against one version's schema and would fail on `SUM("missing")`. The
    /// placeholder keeps the partial output schema identical across versions,
    /// which the cross-version merge listing table requires, and contributes
    /// nothing on merge: NULL sums/mins/maxes are ignored and a zero count adds
    /// nothing.
    #[cfg(test)]
    fn raw_expr_or_absent(self, column: &str, alias: &str, present: bool) -> String {
        if present || matches!(self, PartialKind::CountStar) {
            return self.raw_expr(column, alias);
        }
        match self {
            PartialKind::Sum | PartialKind::Min | PartialKind::Max => {
                format!("CAST(NULL AS DOUBLE) AS \"{alias}\"")
            }
            PartialKind::Count => format!("CAST(0 AS BIGINT) AS \"{alias}\""),
            PartialKind::CountStar => format!("COUNT(*) AS \"{alias}\""),
        }
    }

    /// SQL expression merging an already-computed partial across partitions
    /// (input versions, cascaded levels), grouped by `time_bucket`. The merge
    /// is associative: sums and counts add, mins/maxes extend. The result keeps
    /// the same alias so the reconstruction SELECT is identical whether it runs
    /// over raw-grouped or merged partials.
    #[cfg(test)]
    fn merge_expr(self, alias: &str) -> String {
        match self {
            // SUM is nullable in DataFusion; COUNT is not. Single-pass COUNT
            // columns are non-nullable, so restore that with COALESCE here to
            // keep the merged output schema identical (counts can never be
            // NULL: a bucket only exists because it had rows).
            PartialKind::Count | PartialKind::CountStar => {
                format!("COALESCE(SUM(\"{alias}\"), 0) AS \"{alias}\"")
            }
            PartialKind::Sum => format!("SUM(\"{alias}\") AS \"{alias}\""),
            PartialKind::Min => format!("MIN(\"{alias}\") AS \"{alias}\""),
            PartialKind::Max => format!("MAX(\"{alias}\") AS \"{alias}\""),
        }
    }
}

/// A single decomposable partial column in the bucketed partials table.
struct PartialDef {
    kind: PartialKind,
    /// Source column name, or `"*"` for `COUNT(*)`.
    column: String,
    /// Internal partial column alias, e.g. `__p_sum_0`.
    alias: String,
}

/// The decomposed form of a temporal aggregation: the set of decomposable
/// partial columns plus the output-column reconstructions that reference them.
///
/// The same pieces drive three SQL forms:
/// - the single-pass query ([`AggSqlPieces::full_sql`]) used when no rollup
///   cache is available (identical to a direct `AVG/MIN/MAX/...` GROUP BY);
/// - the per-version partial query ([`AggSqlPieces::partial_sql`]) whose output
///   is cached once per immutable input version;
/// - the cross-version merge query ([`AggSqlPieces::merge_sql`]) that combines
///   cached partials back into the final output.
struct AggSqlPieces {
    group_by: Vec<String>,
    partials: Vec<PartialDef>,
    reconstructions: Vec<Reconstruction>,
}

enum Reconstruction {
    Direct {
        partial: String,
        output: String,
    },
    Average {
        sum: String,
        count: String,
        output: String,
    },
}

impl Reconstruction {
    #[cfg(test)]
    fn sql_expr(&self) -> String {
        match self {
            Self::Direct { partial, output } => format!("\"{partial}\" AS \"{output}\""),
            Self::Average { sum, count, output } => {
                format!("CAST(\"{sum}\" AS DOUBLE) / NULLIF(\"{count}\", 0) AS \"{output}\"")
            }
        }
    }
}

impl AggSqlPieces {
    /// Build the decomposed pieces from the (schema-filled) config.
    fn build(config: &TemporalReduceConfig) -> TinyFSResult<Self> {
        config.validate_group_by()?;
        let mut aliases: HashMap<(PartialKind, String), String> = HashMap::new();
        let mut partials: Vec<PartialDef> = Vec::new();
        let mut reconstructions = Vec::new();
        let mut used_aliases = std::collections::HashSet::new();
        let mut output_names = std::collections::HashSet::from([config.time_column.clone()]);
        output_names.extend(config.group_by.iter().cloned());

        // Register a partial for (kind, column), deduplicating so e.g. Avg and
        // Sum on the same column share a single SUM partial. Returns its alias.
        fn register(
            kind: PartialKind,
            column: &str,
            aliases: &mut HashMap<(PartialKind, String), String>,
            partials: &mut Vec<PartialDef>,
        ) -> String {
            let key = (kind, column.to_string());
            if let Some(existing) = aliases.get(&key) {
                return existing.clone();
            }
            let alias = format!("__p_{}_{}", kind.tag(), partials.len());
            partials.push(PartialDef {
                kind,
                column: column.to_string(),
                alias: alias.clone(),
            });
            _ = aliases.insert(key, alias.clone());
            alias
        }

        fn output_name(
            default: String,
            configured: Option<&HashMap<String, String>>,
            used_aliases: &mut std::collections::HashSet<String>,
            output_names: &mut std::collections::HashSet<String>,
        ) -> TinyFSResult<String> {
            let output = configured
                .and_then(|aliases| aliases.get(&default))
                .cloned()
                .unwrap_or_else(|| default.clone());
            if output.is_empty() {
                return Err(tinyfs::Error::Other(format!(
                    "temporal-reduce output alias for '{default}' must not be empty"
                )));
            }
            if !output_names.insert(output.clone()) {
                return Err(tinyfs::Error::Other(format!(
                    "duplicate temporal-reduce output column '{output}'"
                )));
            }
            _ = used_aliases.insert(default);
            Ok(output)
        }

        for agg in &config.aggregations {
            let columns = agg.columns.as_ref().ok_or_else(|| {
                // This should never happen since
                // TemporalReduceSqlFile.generate_sql_with_discovered_schema()
                // fills in None columns before building the pieces.
                tinyfs::Error::Other(
                    "Internal error: AggSqlPieces::build called with None columns".to_string(),
                )
            })?;

            for column in columns {
                if column == "*" && matches!(agg.agg_type, AggregationType::Count) {
                    // Special case: count(*) becomes "timestamp.count".
                    let out_alias = output_name(
                        "timestamp.count".to_owned(),
                        config.output_aliases.as_ref(),
                        &mut used_aliases,
                        &mut output_names,
                    )?;
                    let p = register(PartialKind::CountStar, "*", &mut aliases, &mut partials);
                    reconstructions.push(Reconstruction::Direct {
                        partial: p,
                        output: out_alias,
                    });
                    continue;
                }

                // Generate alias in format: scope.parameter.unit.agg
                let out_alias = output_name(
                    format!("{}.{}", column, agg.agg_type.to_sql().to_lowercase()),
                    config.output_aliases.as_ref(),
                    &mut used_aliases,
                    &mut output_names,
                )?;
                match agg.agg_type {
                    AggregationType::Avg => {
                        // Avg is not associative; store Sum and Count partials
                        // and reconstruct Avg = Sum / Count. NULLIF guards the
                        // empty bucket so the result is NULL, matching AVG.
                        let sum = register(PartialKind::Sum, column, &mut aliases, &mut partials);
                        let count =
                            register(PartialKind::Count, column, &mut aliases, &mut partials);
                        reconstructions.push(Reconstruction::Average {
                            sum: sum.clone(),
                            count: count.clone(),
                            output: out_alias.clone(),
                        });
                    }
                    AggregationType::Sum => {
                        let p = register(PartialKind::Sum, column, &mut aliases, &mut partials);
                        reconstructions.push(Reconstruction::Direct {
                            partial: p.clone(),
                            output: out_alias.clone(),
                        });
                    }
                    AggregationType::Count => {
                        let p = register(PartialKind::Count, column, &mut aliases, &mut partials);
                        reconstructions.push(Reconstruction::Direct {
                            partial: p.clone(),
                            output: out_alias.clone(),
                        });
                    }
                    AggregationType::Min => {
                        let p = register(PartialKind::Min, column, &mut aliases, &mut partials);
                        reconstructions.push(Reconstruction::Direct {
                            partial: p.clone(),
                            output: out_alias.clone(),
                        });
                    }
                    AggregationType::Max => {
                        let p = register(PartialKind::Max, column, &mut aliases, &mut partials);
                        reconstructions.push(Reconstruction::Direct {
                            partial: p.clone(),
                            output: out_alias.clone(),
                        });
                    }
                }
            }
        }

        if let Some(configured) = &config.output_aliases
            && let Some(unknown) = configured.keys().find(|name| !used_aliases.contains(*name))
        {
            return Err(tinyfs::Error::Other(format!(
                "temporal-reduce output alias references unknown aggregate '{unknown}'"
            )));
        }

        Ok(Self {
            group_by: config.group_by.clone(),
            partials,
            reconstructions,
        })
    }

    /// Partial expressions computed over raw source rows (one row per bucket).
    #[cfg(test)]
    fn raw_partial_exprs(&self) -> Vec<String> {
        self.partials
            .iter()
            .map(|p| p.kind.raw_expr(&p.column, &p.alias))
            .collect()
    }

    /// Partial expressions for one input version, substituting typed
    /// placeholders for source columns absent from that version's schema.
    #[cfg(test)]
    fn raw_partial_exprs_for(&self, available: &std::collections::HashSet<String>) -> Vec<String> {
        self.partials
            .iter()
            .map(|p| {
                let present = p.column == "*" || available.contains(&p.column);
                p.kind.raw_expr_or_absent(&p.column, &p.alias, present)
            })
            .collect()
    }

    /// Partial expressions merging cached partials across partitions.
    #[cfg(test)]
    fn merge_partial_exprs(&self) -> Vec<String> {
        self.partials
            .iter()
            .map(|p| p.kind.merge_expr(&p.alias))
            .collect()
    }
}

/// Time-bucketing `date_bin` expression for an interval, binning from epoch.
///
/// DATE_TRUNC only supports single calendar units and discards the multiplier,
/// so DATE_TRUNC('hour', ts) is the same whether the config says 1h or 4h.
/// date_bin() properly handles multi-unit intervals like INTERVAL '4 HOUR'.
#[cfg(test)]
fn date_bin_expr(interval: &str, ts: &str) -> String {
    format!("date_bin({interval}, {ts}, TIMESTAMP '1970-01-01T00:00:00')")
}

/// Generate the single-pass SQL query for temporal aggregation.
///
/// The query groups the source into time buckets, computes the decomposable
/// partials (`Sum`, `Count`, `Min`, `Max`, `COUNT(*)`), and reconstructs the
/// requested output columns, including `Avg = Sum / Count`. Output column
/// names, ordering, and values are identical to a direct `AVG/MIN/MAX/...`
/// GROUP BY. This form is used when no partial-aggregate cache is available.
#[cfg(test)]
async fn generate_temporal_sql(
    config: &TemporalReduceConfig,
    interval: Duration,
    _source_path: &str,
    _context: &crate::FactoryContext,
    pattern_name: &str,
) -> TinyFSResult<String> {
    let pieces = AggSqlPieces::build(config)?;
    Ok(pieces.full_sql(interval, &config.time_column, pattern_name))
}

impl AggSqlPieces {
    fn timestamp_recipe(
        &self,
        interval: Duration,
        ts: &str,
    ) -> datafusion::error::Result<query_foundation::plans::reduce::TimestampWindowReduce> {
        use query_foundation::plans::reduce::TimestampPartialAggregate;

        let aggregates = self
            .partials
            .iter()
            .map(|partial| match partial.kind {
                PartialKind::Sum => TimestampPartialAggregate::Sum {
                    value: partial.column.clone(),
                    output: partial.alias.clone(),
                },
                PartialKind::Count => TimestampPartialAggregate::Count {
                    value: partial.column.clone(),
                    output: partial.alias.clone(),
                },
                PartialKind::Min => TimestampPartialAggregate::Min {
                    value: partial.column.clone(),
                    output: partial.alias.clone(),
                },
                PartialKind::Max => TimestampPartialAggregate::Max {
                    value: partial.column.clone(),
                    output: partial.alias.clone(),
                },
                PartialKind::CountStar => TimestampPartialAggregate::CountStar {
                    output: partial.alias.clone(),
                },
            })
            .collect();
        query_foundation::plans::reduce::TimestampWindowReduce::try_new(ts, interval, aggregates)
            .and_then(|recipe| recipe.with_groups(self.group_by.clone()))
    }

    fn merge_partials_frame(
        &self,
        frame: datafusion::dataframe::DataFrame,
        output_interval: Duration,
        ts: &str,
        in_bucket_col: &str,
        lower_bound: Option<i64>,
        upper_bound: Option<i64>,
    ) -> datafusion::error::Result<datafusion::dataframe::DataFrame> {
        use query_foundation::plans::reduce::TimestampPartialAggregate;

        let aggregates = self
            .partials
            .iter()
            .map(|partial| match partial.kind {
                PartialKind::Sum | PartialKind::Count | PartialKind::CountStar => {
                    TimestampPartialAggregate::Sum {
                        value: partial.alias.clone(),
                        output: partial.alias.clone(),
                    }
                }
                PartialKind::Min => TimestampPartialAggregate::Min {
                    value: partial.alias.clone(),
                    output: partial.alias.clone(),
                },
                PartialKind::Max => TimestampPartialAggregate::Max {
                    value: partial.alias.clone(),
                    output: partial.alias.clone(),
                },
            })
            .collect();
        let recipe = query_foundation::plans::reduce::TimestampWindowReduce::try_new(
            in_bucket_col,
            output_interval,
            aggregates,
        )?
        .with_groups(self.group_by.clone())?
        .with_epoch_second_bounds(lower_bound, upper_bound);
        let merged = query_foundation::plans::reduce::reduce_timestamp_windows(frame, &recipe)?;
        let output_timestamp =
            arrow::datatypes::DataType::Timestamp(arrow::datatypes::TimeUnit::Microsecond, None);
        let mut projection = vec![
            coalesce(vec![
                cast(
                    col(Column::from_name("time_bucket")),
                    output_timestamp.clone(),
                ),
                lit(datafusion::common::ScalarValue::TimestampMicrosecond(
                    Some(0),
                    None,
                )),
            ])
            .alias(ts),
        ];
        projection.extend(self.group_expressions());
        projection.extend(self.partials.iter().map(|partial| {
            let value = col(Column::from_name(&partial.alias));
            match partial.kind {
                PartialKind::Count | PartialKind::CountStar => {
                    coalesce(vec![value, lit(0_i64)]).alias(&partial.alias)
                }
                _ => value,
            }
        }));
        let order = std::iter::once(ts)
            .chain(self.group_by.iter().map(String::as_str))
            .map(|name| col(Column::from_name(name)).sort(true, true))
            .collect();
        merged.select(projection)?.sort(order)
    }

    /// Single-pass query: group raw rows into buckets, compute partials, and
    /// reconstruct the output columns in one statement.
    #[cfg(test)]
    fn full_sql(&self, interval: Duration, ts: &str, table: &str) -> String {
        let interval = duration_to_sql_interval(interval);
        let bin = date_bin_expr(&interval, ts);
        // COALESCE forces DataFusion to infer a non-nullable timestamp schema,
        // even though the fallback is never used.
        format!(
            r#"
        WITH time_buckets AS (
          SELECT 
            {bin} AS time_bucket{groups},
            {partial_exprs}
          FROM {table}
          WHERE {ts} IS NOT NULL
          GROUP BY {bin}{groups}
        )
        SELECT 
          COALESCE(CAST(time_bucket AS TIMESTAMP), CAST(0 AS TIMESTAMP)) AS {ts},
          {select_exprs}
        FROM time_buckets
        ORDER BY time_bucket{groups}
        "#,
            groups = self.group_sql_suffix(),
            partial_exprs = self.raw_partial_exprs().join(",\n            "),
            select_exprs = self.reconstruction_sql_exprs().join(",\n          "),
        )
    }

    /// Per-version partial query: group one immutable input version into
    /// buckets and emit `time_bucket` plus the partial columns. The output is
    /// cached once per version; it carries no reconstruction so the partials
    /// stay mergeable across versions.
    #[cfg(test)]
    fn partial_sql(
        &self,
        interval: Duration,
        ts: &str,
        version_table: &str,
        available: &std::collections::HashSet<String>,
    ) -> String {
        let interval = duration_to_sql_interval(interval);
        let bin = date_bin_expr(&interval, ts);
        format!(
            r#"
        SELECT 
          {bin} AS time_bucket{groups},
          {partial_exprs}
        FROM {version_table}
        WHERE {ts} IS NOT NULL
        GROUP BY {bin}{groups}
        "#,
            groups = self.group_sql_suffix(),
            partial_exprs = self.raw_partial_exprs_for(available).join(",\n          "),
        )
    }

    /// Cross-version merge query: merge cached per-version partials by
    /// `time_bucket`, re-binning to `output_interval`, then reconstruct the
    /// output columns. The reconstruction is identical to the single-pass form,
    /// so a straddling boundary bucket present in two versions is recombined
    /// exactly.
    ///
    /// Partials are stored at the finest resolution; `output_interval` may be a
    /// coarser nesting multiple, in which case `date_bin` re-buckets the finer
    /// partials into the coarser bucket. When `output_interval` equals the
    /// partial interval the re-bin is an identity because the partial
    /// `time_bucket` values are already aligned to that interval.
    ///
    /// `lower_bound` / `upper_bound` scope the aggregate to a bucket window: when
    /// `lower_bound` is `Some(lo)`, only partials whose output bucket is `>= lo`
    /// are fed to the `GROUP BY`; when `upper_bound` is `Some(hi)`, only those
    /// `< hi` (exclusive). Both are in **epoch seconds** (matching
    /// `min_output_bucket`'s `lo_secs`), so the comparison is independent of the
    /// partials' timestamp unit. Bounding the aggregate keeps the hash table to
    /// one accumulator per bucket in the window instead of one per bucket over
    /// all history (design §1a / Phase 1), and lets Phase 2 compute a segment
    /// `[lo, hi)` and the open hot window `[hi, ∞)` as two bounded merges. The
    /// predicate is pushed *into* the partials scan (a `WHERE` before the
    /// `GROUP BY`) so it prunes input rows rather than aggregation output. It is
    /// exact because every partial row in one output bucket shares the same
    /// `date_bin` value, so no output bucket straddles a bound. `None`/`None`
    /// aggregates all history (cold rebuild after a cache miss).
    ///
    /// Retained as the reference definition of the reconstructed output and as
    /// the equivalence oracle in tests; production now writes mergeable partials
    /// via [`merge_partials_frame`] and reconstructs at read time via
    /// [`reconstruct_frame`], whose composition is exactly this query.
    #[cfg(test)]
    fn merge_sql(
        &self,
        output_interval: Duration,
        ts: &str,
        partials_table: &str,
        lower_bound: Option<i64>,
        upper_bound: Option<i64>,
    ) -> String {
        let interval = duration_to_sql_interval(output_interval);
        let bin = date_bin_expr(&interval, "time_bucket");
        let mut preds: Vec<String> = Vec::new();
        if let Some(lo) = lower_bound {
            preds.push(format!("CAST(EXTRACT(EPOCH FROM {bin}) AS BIGINT) >= {lo}"));
        }
        if let Some(hi) = upper_bound {
            preds.push(format!("CAST(EXTRACT(EPOCH FROM {bin}) AS BIGINT) < {hi}"));
        }
        let where_clause = if preds.is_empty() {
            String::new()
        } else {
            format!("WHERE {}", preds.join(" AND "))
        };
        format!(
            r#"
        WITH merged AS (
          SELECT 
            {bin} AS time_bucket{groups},
            {merge_exprs}
          FROM {partials_table}
          {where_clause}
          GROUP BY {bin}{groups}
        )
        SELECT 
          COALESCE(CAST(time_bucket AS TIMESTAMP), CAST(0 AS TIMESTAMP)) AS {ts},
          {select_exprs}
        FROM merged
        ORDER BY time_bucket{groups}
        "#,
            groups = self.group_sql_suffix(),
            merge_exprs = self.merge_partial_exprs().join(",\n            "),
            select_exprs = self.reconstruction_sql_exprs().join(",\n          "),
        )
    }

    #[cfg(test)]
    fn group_sql_suffix(&self) -> String {
        self.group_by
            .iter()
            .map(|name| format!(", \"{}\"", name.replace('"', "\"\"")))
            .collect()
    }

    #[cfg(test)]
    fn reconstruction_sql_exprs(&self) -> Vec<String> {
        self.group_by
            .iter()
            .map(|name| format!("\"{}\"", name.replace('"', "\"\"")))
            .chain(self.reconstructions.iter().map(Reconstruction::sql_expr))
            .collect()
    }

    /// Reconstruct user-visible aggregates from stored mergeable partials.
    fn reconstruct_frame(
        &self,
        frame: datafusion::dataframe::DataFrame,
        ts: &str,
    ) -> datafusion::error::Result<datafusion::dataframe::DataFrame> {
        let mut projection = vec![col(Column::from_name(ts))];
        projection.extend(self.group_expressions());
        projection.extend(self.reconstruction_expressions());
        frame.select(projection)
    }

    fn reconstruct_bucketed_frame(
        &self,
        frame: datafusion::dataframe::DataFrame,
        ts: &str,
    ) -> datafusion::error::Result<datafusion::dataframe::DataFrame> {
        let mut projection = vec![
            coalesce(vec![
                cast(
                    col(Column::from_name("time_bucket")),
                    arrow::datatypes::DataType::Timestamp(
                        arrow::datatypes::TimeUnit::Microsecond,
                        None,
                    ),
                ),
                lit(datafusion::common::ScalarValue::TimestampMicrosecond(
                    Some(0),
                    None,
                )),
            ])
            .alias(ts),
        ];
        projection.extend(self.group_expressions());
        projection.extend(self.reconstruction_expressions());
        let order = std::iter::once(ts)
            .chain(self.group_by.iter().map(String::as_str))
            .map(|name| col(Column::from_name(name)).sort(true, true))
            .collect();
        frame.select(projection)?.sort(order)
    }

    fn group_expressions(&self) -> Vec<datafusion::logical_expr::Expr> {
        self.group_by
            .iter()
            .map(|name| col(Column::from_name(name)))
            .collect()
    }

    fn reconstruction_expressions(&self) -> Vec<datafusion::logical_expr::Expr> {
        self.reconstructions
            .iter()
            .map(|reconstruction| match reconstruction {
                Reconstruction::Direct { partial, output } => {
                    col(Column::from_name(partial)).alias(output)
                }
                Reconstruction::Average { sum, count, output } => (cast(
                    col(Column::from_name(sum)),
                    arrow::datatypes::DataType::Float64,
                ) / cast(
                    nullif(col(Column::from_name(count)), lit(0_i64)),
                    arrow::datatypes::DataType::Float64,
                ))
                .alias(output),
            })
            .collect()
    }
}
pub struct TemporalReduceDirectory {
    config: TemporalReduceConfig,
    context: crate::FactoryContext,
    parsed_resolutions: Vec<(String, Duration)>,
    #[cfg(test)]
    source_membership_scans: TestAtomicU64,
}

impl TemporalReduceDirectory {
    pub fn new(config: TemporalReduceConfig, context: crate::FactoryContext) -> TinyFSResult<Self> {
        // Parse all resolutions upfront, validating that they nest so cascaded
        // rollups stay exact.
        _ = parse_nesting_resolutions(&config.resolutions)?;
        let mut parsed_resolutions = Vec::new();

        for res_str in &config.resolutions {
            let duration = humantime::parse_duration(res_str)
                .map_other_context(format!("Invalid resolution '{}'", res_str))?;
            parsed_resolutions.push((res_str.clone(), duration));
        }

        Ok(Self {
            config,
            context,
            parsed_resolutions,
            #[cfg(test)]
            source_membership_scans: TestAtomicU64::new(0),
        })
    }

    async fn captured_sites(&self) -> TinyFSResult<Arc<CapturedSites>> {
        #[cfg(test)]
        {
            _ = self
                .source_membership_scans
                .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        }

        self.config.captured_sites(&self.context).await
    }

    /// Create a site directory node with consistent logic (eliminates duplication)
    fn create_site_directory_node(&self, site_name: String, source_node: Node) -> Node {
        let pattern_url = self.config.in_pattern.to_string();
        let mut site_directory = TemporalReduceSiteDirectory::new(
            site_name.clone(),
            self.config.in_pattern.path().to_owned(),
            source_node,
            pattern_url.clone(),
            self.config.clone(),
            self.context.clone(),
            self.parsed_resolutions.clone(),
        );
        if self.config.out_pattern.contains('$') {
            let mut hasher = blake3::Hasher::new();
            if let Some(root) = self.context.effective_root() {
                update_schema_hash(&mut hasher, root.id().to_string().as_bytes());
            }
            for value in [&pattern_url, &self.config.out_pattern, &site_name] {
                update_schema_hash(&mut hasher, value.as_bytes());
            }
            site_directory.partition = Some(Arc::new(CapturedPartition {
                key: format!("partition:v3:{}", hasher.finalize().to_hex()),
                name: site_name.clone(),
            }));
        }

        Node::new(
            self.site_directory_id(&site_name),
            NodeType::Directory(site_directory.create_handle()),
        )
    }

    // Directory identity depends only on the capture, even if a member is a broken link.
    fn site_directory_id(&self, site_name: &str) -> tinyfs::FileID {
        let mut id_bytes = Vec::new();
        id_bytes.extend_from_slice(site_name.as_bytes());
        id_bytes.extend_from_slice(self.config.in_pattern.to_string().as_bytes());
        id_bytes.extend_from_slice(b"temporal-reduce-site-directory");
        // Use this temporal reduce directory's NodeID as the PartID for children
        let parent_part_id = tinyfs::PartID::from_node_id(self.context.file_id.node_id());
        tinyfs::FileID::from_content(
            parent_part_id,
            EntryType::DirectoryDynamic,
            &id_bytes,
            self.context.file_id.pond_id(),
        )
    }

    /// Create a DirHandle from this temporal reduce directory
    #[must_use]
    pub fn create_handle(self) -> DirHandle {
        DirHandle::new(Arc::new(tokio::sync::Mutex::new(Box::new(self))))
    }
}

#[async_trait]
impl Directory for TemporalReduceDirectory {
    async fn get(&self, name: &str) -> TinyFSResult<Option<Node>> {
        // A literal out_pattern declares exactly one stable directory name.
        // Defer source membership and schema work to the queryable file, where
        // snapshot-bound caches can prove an unchanged source set without
        // traversing retained history.
        if !self.config.out_pattern.contains('$') {
            if name != self.config.out_pattern {
                return Ok(None);
            }
            let root = self.context.root().await?;
            return Ok(Some(self.create_site_directory_node(
                name.to_owned(),
                root.node_path().node,
            )));
        }

        let sites = self.captured_sites().await?;
        let Some(files) = sites.get(name) else {
            return Ok(None);
        };
        let files = files
            .as_ref()
            .map_err(|message| tinyfs::Error::Other(message.clone()))?;
        Ok(files
            .first()
            .map(|file| self.create_site_directory_node(name.to_owned(), file.node.clone())))
    }

    async fn insert(&mut self, _name: String, _id: Node) -> TinyFSResult<()> {
        Err(tinyfs::Error::Other(
            "temporal-reduce directory is read-only".to_string(),
        ))
    }

    async fn remove(&mut self, _name: &str) -> TinyFSResult<Option<Node>> {
        Err(tinyfs::Error::Other(
            "temporal-reduce directory is read-only".to_string(),
        ))
    }

    async fn entries(
        &self,
    ) -> TinyFSResult<Pin<Box<dyn Stream<Item = TinyFSResult<tinyfs::DirectoryEntry>> + Send>>>
    {
        if !self.config.out_pattern.contains('$') {
            let entry = tinyfs::DirectoryEntry::new(
                self.config.out_pattern.clone(),
                self.site_directory_id(&self.config.out_pattern).node_id(),
                EntryType::DirectoryDynamic,
                0,
            );
            return Ok(Box::pin(stream::iter(vec![Ok(entry)])));
        }

        let sites = self.captured_sites().await?;
        let mut entries = Vec::new();
        for site_name in sites.keys() {
            let dir_entry = tinyfs::DirectoryEntry::new(
                site_name.clone(),
                self.site_directory_id(site_name).node_id(),
                EntryType::DirectoryDynamic,
                0,
            );
            entries.push(Ok(dir_entry));
        }

        let stream = stream::iter(entries);
        Ok(Box::pin(stream))
    }
}

#[async_trait]
impl tinyfs::Metadata for TemporalReduceDirectory {
    async fn metadata(&self) -> TinyFSResult<NodeMetadata> {
        Ok(NodeMetadata {
            version: 1,
            size: None,
            blake3: None,
            bao_outboard: None,
            entry_type: EntryType::DirectoryDynamic,
            timestamp: 0,
        })
    }
}

/// Intermediate directory for a specific site/output in temporal reduce
/// This creates the resolution files (res=1h.series, res=2h.series, etc.) for a single site
pub struct TemporalReduceSiteDirectory {
    site_name: String,
    source_path: String,
    source_node: Node,
    /// URL to use as the SqlDerived pattern source (may contain glob for multi-file cases).
    pattern_url: String,
    partition: Option<Arc<CapturedPartition>>,
    config: TemporalReduceConfig,
    context: crate::FactoryContext,
    parsed_resolutions: Vec<(String, Duration)>,
}

impl TemporalReduceSiteDirectory {
    #[must_use]
    pub fn new(
        site_name: String,
        source_path: String,
        source_node: Node,
        pattern_url: String,
        config: TemporalReduceConfig,
        context: crate::FactoryContext,
        parsed_resolutions: Vec<(String, Duration)>,
    ) -> Self {
        Self {
            site_name,
            source_path,
            source_node,
            pattern_url,
            partition: None,
            config,
            context,
            parsed_resolutions,
        }
    }

    #[must_use]
    pub fn create_handle(self) -> DirHandle {
        DirHandle::new(Arc::new(tokio::sync::Mutex::new(Box::new(self))))
    }

    /// Create a temporal SQL file for this site and resolution
    async fn create_temporal_sql_file(
        &self,
        duration: Duration,
    ) -> TinyFSResult<tinyfs::FileHandle> {
        let mut sql_file = TemporalReduceSqlFile::new(
            self.config.clone(),
            duration,
            self.source_node.clone(),
            self.source_path.clone(),
            self.pattern_url.clone(),
            self.context.clone(),
        );
        sql_file.partition.clone_from(&self.partition);

        Ok(tinyfs::FileHandle::new(Arc::new(tokio::sync::Mutex::new(
            Box::new(sql_file),
        ))))
    }
}

#[async_trait]
impl Directory for TemporalReduceSiteDirectory {
    async fn entries(
        &self,
    ) -> TinyFSResult<Pin<Box<dyn Stream<Item = TinyFSResult<tinyfs::DirectoryEntry>> + Send>>>
    {
        let mut entries = vec![];

        // Create DirectoryEntry for each resolution without creating the file yet
        for (res_str, _duration) in &self.parsed_resolutions {
            let filename = format!("res={}.series", res_str);

            // Create deterministic FileID for this entry - note: we already have the EntryType from dir_entry below
            // Use pattern_url (not source_path) so the ID is stable regardless
            // of which representative file was picked from a multi-file glob.
            let mut id_bytes = Vec::new();
            id_bytes.extend_from_slice(self.site_name.as_bytes());
            id_bytes.extend_from_slice(self.pattern_url.as_bytes());
            id_bytes.extend_from_slice(res_str.as_bytes());
            id_bytes.extend_from_slice(filename.as_bytes());
            id_bytes.extend_from_slice(b"temporal-reduce-site-entry");
            // Use this temporal reduce site directory's NodeID as the PartID for children
            let parent_part_id = tinyfs::PartID::from_node_id(self.context.file_id.node_id());
            let file_id = tinyfs::FileID::from_content(
                parent_part_id,
                EntryType::TableDynamic,
                &id_bytes,
                self.context.file_id.pond_id(),
            );

            let dir_entry = tinyfs::DirectoryEntry::new(
                filename.clone(),
                file_id.node_id(),
                EntryType::TableDynamic,
                0,
            );
            entries.push(Ok(dir_entry));
        }

        let stream = stream::iter(entries);
        Ok(Box::pin(stream))
    }

    async fn get(&self, name: &str) -> TinyFSResult<Option<Node>> {
        // Check if the requested name matches any of our resolution files
        for (res_str, duration) in &self.parsed_resolutions {
            let filename = format!("res={}.series", res_str);
            if filename == name {
                let sql_file = self.create_temporal_sql_file(*duration).await?;

                // Create deterministic FileID for this temporal-reduce entry
                // Use pattern_url (not source_path) so the ID is stable regardless
                // of which representative file was picked from a multi-file glob.
                let mut id_bytes = Vec::new();
                id_bytes.extend_from_slice(self.site_name.as_bytes());
                id_bytes.extend_from_slice(self.pattern_url.as_bytes());
                id_bytes.extend_from_slice(res_str.as_bytes());
                id_bytes.extend_from_slice(filename.as_bytes());
                id_bytes.extend_from_slice(b"temporal-reduce-site-entry");
                // Use this temporal reduce site directory's NodeID as the PartID for children
                let parent_part_id = tinyfs::PartID::from_node_id(self.context.file_id.node_id());
                let file_id = tinyfs::FileID::from_content(
                    parent_part_id,
                    EntryType::TableDynamic,
                    &id_bytes,
                    self.context.file_id.pond_id(),
                );

                let node_ref = Node::new(file_id, NodeType::File(sql_file));
                return Ok(Some(node_ref));
            }
        }
        Ok(None)
    }

    async fn insert(&mut self, _name: String, _node: Node) -> TinyFSResult<()> {
        // Temporal reduce site directories are read-only
        Err(tinyfs::Error::Other(
            "Temporal reduce site directories are read-only".to_string(),
        ))
    }

    async fn remove(&mut self, _name: &str) -> TinyFSResult<Option<Node>> {
        // Temporal reduce site directories are read-only
        Err(tinyfs::Error::Other(
            "Temporal reduce site directories are read-only".to_string(),
        ))
    }
}

#[async_trait]
impl tinyfs::Metadata for TemporalReduceSiteDirectory {
    async fn metadata(&self) -> TinyFSResult<NodeMetadata> {
        Ok(NodeMetadata {
            version: 1,
            size: None,
            blake3: None,
            bao_outboard: None,
            entry_type: EntryType::DirectoryDynamic,
            timestamp: 0,
        })
    }
}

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

/// Validate temporal reduce configuration
fn validate_temporal_reduce_config(config: &[u8]) -> TinyFSResult<Value> {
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

fn validate_temporal_reduce_series_config(config: &[u8]) -> TinyFSResult<Value> {
    let (config_value, series_config) = crate::factory::config_util::parse_yaml_config::<
        TemporalReduceSeriesConfig,
    >(config, "Invalid temporal-reduce-series config")?;
    if series_config.in_pattern.path().contains(['*', '?']) {
        return Err(tinyfs::Error::Other(
            "temporal-reduce-series requires one exact logical source URL".to_owned(),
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

/// Prefer the newest filename in this output partition. A rotated OTLP file
/// containing only proven zero-point versions cannot supply metric columns;
/// a file with even one older sample-bearing (or unclassified) version can.
async fn schema_representative(
    mut files: Vec<tinyfs::NodePath>,
    scheme: &str,
    context: &crate::FactoryContext,
) -> TinyFSResult<Option<tinyfs::NodePath>> {
    let by_name =
        |a: &tinyfs::NodePath, b: &tinyfs::NodePath| a.path.as_os_str().cmp(b.path.as_os_str());
    if scheme != "oteljson" {
        return Ok(files.into_iter().max_by(by_name));
    }

    files.sort_unstable_by(by_name);
    while let Some(file) = files.pop() {
        if file.id().entry_type() != EntryType::FilePhysicalSeries {
            return Ok(Some(file));
        }
        let versions = context
            .context
            .persistence
            .list_file_versions(file.id())
            .await?;
        if !crate::format::oteljson::known_empty_series(scheme, &versions) {
            return Ok(Some(file));
        }
    }
    Ok(None)
}

/// Event-time range covered by one source version (epoch microseconds, `max`
/// inclusive), from the bounds tlogfs records on a series version.
///
/// A version without recorded bounds gets the whole axis. That is not a special
/// case to test for later: it makes any dirty range containing it unbounded, so
/// the build falls back to reading everything -- correct, merely not pruned.
fn source_range(
    scheme: &str,
    v: &tinyfs::FileVersionInfo,
) -> crate::partial_aggregate_cache::SourceRange {
    match crate::format_cache::version_event_time_range(scheme, v) {
        Some((min_us, max_us)) => crate::partial_aggregate_cache::SourceRange { min_us, max_us },
        _ => crate::partial_aggregate_cache::SourceRange::UNKNOWN,
    }
}

/// Oldest event time (epoch µs) touched by the difference between the cached
/// source set and the current one, or `None` if the difference reaches the
/// beginning of time (or a version with no recorded range).
///
/// The SYMMETRIC difference matters: a digest that disappeared invalidates the
/// buckets it fed just as much as a new one does.
fn dirty_lo_us(
    before: &std::collections::BTreeMap<String, crate::partial_aggregate_cache::SourceRange>,
    after: &std::collections::BTreeMap<String, crate::partial_aggregate_cache::SourceRange>,
) -> Option<i64> {
    let mut lo: Option<i64> = None;
    let mut note = |r: &crate::partial_aggregate_cache::SourceRange| {
        lo = Some(match lo {
            Some(cur) => cur.min(r.min_us),
            None => r.min_us,
        });
    };
    for (k, r) in after {
        if before.get(k) != Some(r) {
            note(r);
        }
    }
    for (k, r) in before {
        if !after.contains_key(k) {
            note(r);
        }
    }
    match lo {
        Some(v) if v == i64::MIN => None,
        other => other,
    }
}

/// Fold every sealed segment that covers a bucket at or after `dirty_lo_secs`
/// back into the hot window, returning their files (to delete once the manifest
/// that no longer names them is durable).
///
/// This is how late data is handled. A backfill below the watermark used to be a
/// hard error demanding `--rebuild`, because segments were keyed by which source
/// versions produced them and there was no way to ask "which segments hold this
/// instant". Segments are keyed by bucket range now, so that question is a
/// lookup: drop the ones that answer it, lower `sealed_hi` to the oldest drop,
/// and the ordinary seal path recomputes those buckets from source and re-seals
/// them. No merge-in-place, no separate late-data path.
///
/// `dirty_lo_secs = None` means the dirty range reaches the beginning of time, so
/// everything unseals -- which is a rebuild, expressed in the same terms.
fn unseal_from(
    m: &mut crate::partial_aggregate_cache::SegmentManifest,
    dirty_lo_secs: Option<i64>,
    res_dir: &std::path::Path,
) -> TinyFSResult<Vec<std::path::PathBuf>> {
    // Nothing sealed reaches the dirty range: no unsealing to do.
    let Some(sealed_hi) = m.sealed_hi_secs else {
        return Ok(Vec::new());
    };
    if dirty_lo_secs.is_some_and(|lo| sealed_hi <= lo) {
        return Ok(Vec::new());
    }

    // A segment covers [lo, hi); it is dirty iff it holds any bucket >= dirty_lo.
    let dirty = |r: &crate::partial_aggregate_cache::Segment| match dirty_lo_secs {
        Some(lo) => r.hi_secs > lo,
        None => true,
    };
    let (dropped, kept): (Vec<_>, Vec<_>) = std::mem::take(&mut m.segments)
        .into_iter()
        .partition(|r| dirty(r));
    m.segments = kept;

    // The new watermark is the dirty point, lowered further to the bottom edge
    // of any segment straddling it -- a segment is dropped whole, so everything
    // it covered is hot again. A `None` bottom edge reached the beginning of
    // time, so nothing stays sealed.
    //
    // This is computed from the dirty point rather than from the dropped
    // segments alone, because the watermark can legitimately have advanced over
    // a span that produced no segment file: sealing an empty range (a gap in the
    // data) records the watermark and writes nothing. Deriving the new watermark
    // only from dropped files would leave it above the dirty point with no
    // segment covering the difference, silently losing those buckets.
    let mut new_hi: Option<i64> = dirty_lo_secs;
    let mut open_ended = dirty_lo_secs.is_none();
    for r in &dropped {
        match r.lo_secs {
            Some(lo) => new_hi = Some(new_hi.map_or(lo, |cur: i64| cur.min(lo))),
            None => open_ended = true,
        }
    }
    m.sealed_hi_secs = if open_ended { None } else { new_hi };

    // Those bytes are hot again, so account for them: the seal gate reads
    // `hot_bytes` to decide whether freezing is worthwhile, and the next build
    // rewrites exactly this much.
    m.hot_bytes = m
        .hot_bytes
        .saturating_add(dropped.iter().map(|r| r.bytes).sum());

    Ok(dropped
        .iter()
        .map(|r| crate::partial_aggregate_cache::segment_path(res_dir, &r.name))
        .collect())
}

/// Preserve the ListingTable's rejection of incompatible field types, rather
/// than letting UNION coerce them. Metadata is removed first: it does not
/// affect compatibility, and `try_merge` rejects differing values for a key.
fn check_source_schema_types(schemas: Vec<arrow::datatypes::Schema>) -> TinyFSResult<()> {
    use arrow::datatypes::{DataType, Field, Fields, Schema};
    fn strip(field: &Field) -> Field {
        let data_type = match field.data_type() {
            DataType::Struct(children) => DataType::Struct(
                children
                    .iter()
                    .map(|child| strip(child))
                    .collect::<Fields>(),
            ),
            DataType::List(child) => DataType::List(Arc::new(strip(child))),
            DataType::LargeList(child) => DataType::LargeList(Arc::new(strip(child))),
            DataType::FixedSizeList(child, size) => {
                DataType::FixedSizeList(Arc::new(strip(child)), *size)
            }
            DataType::Map(child, sorted) => DataType::Map(Arc::new(strip(child)), *sorted),
            other => other.clone(),
        };
        Field::new(field.name(), data_type, field.is_nullable())
    }
    let schemas = schemas
        .iter()
        .map(|schema| Schema::new(schema.fields().iter().map(|f| strip(f)).collect::<Fields>()));
    _ = Schema::try_merge(schemas).map_other()?;
    Ok(())
}

/// The cached source Parquets to aggregate, pruned to versions that can reach
/// `read_lo_us` (epoch µs). `None` reads every live version.
/// A provider over the pond-native Parquet source versions that a rebuild of
/// the current range can reach.
///
/// The format-cache route scans sidecar Parquets, because a text source must be
/// parsed before it can be aggregated. A pond-native source needs no sidecar:
/// its own version files are already the columnar leaves, and re-encoding them
/// into the cache would store the same rows twice. Both routes prune by the
/// same event-time bound, so the "do not rescan old versions" property that
/// makes the build incremental is identical -- only the files differ.
async fn builtin_source_provider(
    context: &tinyfs::ProviderContext,
    source_ids: &[tinyfs::FileID],
    read_lo_us: Option<i64>,
) -> TinyFSResult<Arc<dyn datafusion::catalog::TableProvider>> {
    let bounds = read_lo_us.map_or(
        tinyfs::SeriesReadBounds::NONE,
        tinyfs::SeriesReadBounds::from_event_time_lo,
    );

    // Keep per-node schema discovery ahead of row pruning, including for
    // globs. A list of only the retained version URLs loses historical columns.
    if let [only] = source_ids {
        return crate::create_table_provider(
            *only,
            context,
            crate::TableProviderOptions {
                bounds,
                ..Default::default()
            },
        )
        .await
        .map_other();
    }

    let mut frames = Vec::with_capacity(source_ids.len());
    let mut schemas = Vec::with_capacity(source_ids.len());
    for id in source_ids {
        let provider = crate::create_table_provider(
            *id,
            context,
            crate::TableProviderOptions {
                bounds,
                ..Default::default()
            },
        )
        .await
        .map_other()?;
        schemas.push(provider.schema().as_ref().clone());
        frames.push(
            context
                .datafusion_session
                .read_table(provider)
                .map_other()?,
        );
    }
    check_source_schema_types(schemas)?;
    let mut frames = frames.into_iter();
    let mut combined = frames.next().ok_or_else(|| {
        tinyfs::Error::Other("temporal-reduce has no native source files".to_owned())
    })?;
    for frame in frames {
        combined = combined.union_by_name(frame).map_other()?;
    }
    Ok(Arc::new(datafusion::catalog::view::ViewTable::new(
        combined.logical_plan().clone(),
        None,
    )))
}

fn bounded_source_set(
    cache_dir: &std::path::Path,
    scheme: &str,
    source_nodes: &[(tinyfs::NodeID, Vec<tinyfs::FileVersionInfo>)],
    read_lo_us: Option<i64>,
) -> crate::format_cache::FormatCachedSet {
    let bounds = read_lo_us.map_or(tinyfs::SeriesReadBounds::NONE, |lo| {
        tinyfs::SeriesReadBounds::from_event_time_lo(lo)
    });
    crate::format_cache::glob_cached_set_bounded(cache_dir, scheme, source_nodes, &bounds)
}

/// Reject a source set that does not cover every live version it will claim.
///
/// The build that follows records `now` -- the digest of every selected source
/// version -- as the coverage of what it wrote. A selected version whose sidecar
/// vanished contributes no rows, so the manifest would assert coverage the
/// cache does not have. That undercount then agrees with itself forever: the
/// next build compares `sources == now`, finds them equal, reuses, and never
/// recomputes. Failing here is what keeps a lost race from becoming permanent
/// wrong output; the retry re-caches the version and succeeds.
///
/// It is a race, not a data error. `cache_url_contents` writes a sidecar for
/// every selected version before this point, so a single build cannot reach this by
/// itself -- only a concurrent reconciler deleting a sidecar this reader still
/// considers live can, and neither side takes a lock.
///
/// Split out from the call site so the check has a name and a test: the
/// condition it guards is by construction unreachable in-process, which is
/// exactly the kind of guard that rots unnoticed.
fn require_complete_coverage(set: &crate::format_cache::FormatCachedSet) -> TinyFSResult<()> {
    if set.missing().is_empty() {
        return Ok(());
    }
    Err(tinyfs::Error::Other(format!(
        "temporal-reduce rollup: {} live source version(s) have no cached \
         Parquet (first: {}). This is a lost race with cache \
         reconciliation, not a data error; re-run the read.",
        set.missing().len(),
        set.missing()[0].display(),
    )))
}

fn timestamp_scalar_secs(value: datafusion::common::ScalarValue) -> TinyFSResult<Option<i64>> {
    match value {
        datafusion::common::ScalarValue::TimestampSecond(value, _) => Ok(value),
        datafusion::common::ScalarValue::TimestampMillisecond(value, _) => {
            Ok(value.map(|value| value.div_euclid(1_000)))
        }
        datafusion::common::ScalarValue::TimestampMicrosecond(value, _) => {
            Ok(value.map(|value| value.div_euclid(1_000_000)))
        }
        datafusion::common::ScalarValue::TimestampNanosecond(value, _) => {
            Ok(value.map(|value| value.div_euclid(1_000_000_000)))
        }
        other => Err(tinyfs::Error::Other(format!(
            "output-bucket bounds produced non-timestamp value {other:?}"
        ))),
    }
}

/// Epoch microseconds -> epoch seconds, rounding DOWN (toward -inf, so it holds
/// for pre-epoch times too). Every µs->s conversion here widens the range it
/// bounds, so a rounding error can only cause extra work, never dropped data.
fn floor_us_to_secs(us: i64) -> i64 {
    us.div_euclid(1_000_000)
}

/// Epoch seconds -> the start of the output bucket containing them, rounding
/// DOWN. `sealed_hi_secs` and every segment edge are bucket boundaries, and the
/// read path filters on a bucket START, so any value used as a watermark must
/// be aligned or the bucket straddling it belongs to neither the sealed nor the
/// hot side.
fn floor_secs_to_bucket(secs: i64, interval: Duration) -> i64 {
    let i = interval.as_secs() as i64;
    if i <= 0 { secs } else { secs.div_euclid(i) * i }
}

fn secs_to_us(secs: i64) -> i64 {
    secs.saturating_mul(1_000_000)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::FactoryRegistry;
    use arrow::array::{Float64Array, TimestampMillisecondArray};
    use arrow::datatypes::{DataType, Field, Schema, TimeUnit};
    use arrow::record_batch::RecordBatch;
    use std::sync::Arc;
    use tinyfs::{EntryType, FileID, NodeType};

    use crate::factory::test_support::{
        create_parquet_file, create_test_environment, test_context,
    };

    /// Consumers such as pump-state take bounded incremental reads only from
    /// sources that declare their event-time axis, and the bound must apply to
    /// exactly that output column.
    #[tokio::test]
    async fn reduced_output_declares_the_axis_its_bounded_reads_honor() {
        use tokio::io::AsyncWriteExt;
        let (fs, context) = create_test_environment().await;
        let root = fs.root().await.unwrap();
        _ = root.create_dir_path("/ingest").await.unwrap();
        let mut writer = root
            .async_writer_path_with_type("/ingest/weather-1.csv", EntryType::FilePhysicalVersion)
            .await
            .unwrap();
        writer
            .write_all(b"timestamp,temperature\n1970-01-01T00:00:00,1.0\n1970-01-01T02:00:00,3.0\n")
            .await
            .unwrap();
        writer.shutdown().await.unwrap();
        let config = TemporalReduceConfig {
            in_pattern: crate::Url::parse("csv:///ingest/weather-*.csv").unwrap(),
            out_pattern: "weather".to_string(),
            time_column: "timestamp".to_string(),
            group_by: Vec::new(),
            resolutions: vec!["1h".to_string()],
            aggregations: vec![agg(AggregationType::Avg, &["temperature"])],
            output_aliases: None,
            transforms: None,
            allowed_lateness: None,
            seal_target_bytes: None,
            max_live_segments: None,
        };
        let directory =
            TemporalReduceDirectory::new(config, test_context(&context, FileID::root())).unwrap();
        let NodeType::Directory(site) = directory
            .create_handle()
            .get("weather")
            .await
            .unwrap()
            .unwrap()
            .node_type
        else {
            panic!("expected directory");
        };
        let node = site.get("res=1h.series").await.unwrap().unwrap();
        let NodeType::File(handle) = &node.node_type else {
            panic!("expected file");
        };
        let file = handle.get_file().await;
        let guard = file.lock().await;
        let queryable = guard.as_queryable().unwrap();
        assert_eq!(queryable.event_time_column(), Some("timestamp"));

        let bounded = queryable
            .as_table_provider_bounded(
                node.id,
                &context,
                tinyfs::SeriesReadBounds::from_event_time_lo(3_600_000_000),
            )
            .await
            .unwrap();
        let batches = context
            .datafusion_session
            .read_table(bounded)
            .unwrap()
            .collect()
            .await
            .unwrap();
        let times: Vec<i64> = batches
            .iter()
            .flat_map(|batch| {
                arrow::compute::cast(batch.column_by_name("timestamp").unwrap(), &DataType::Int64)
                    .unwrap()
                    .as_any()
                    .downcast_ref::<arrow::array::Int64Array>()
                    .unwrap()
                    .values()
                    .to_vec()
            })
            .collect();
        assert_eq!(times, vec![7_200_000_000]);
    }

    #[test]
    fn source_schema_check_ignores_metadata_but_rejects_type_conflicts() {
        let tagged = |value: &str| {
            let meta = HashMap::from([("unit".to_string(), value.to_string())]);
            let inner = Field::new("v", DataType::Float64, true).with_metadata(meta.clone());
            Schema::new(vec![
                Field::new("value", DataType::Float64, true).with_metadata(meta.clone()),
                Field::new("nested", DataType::Struct(vec![inner].into()), true),
            ])
            .with_metadata(meta)
        };
        check_source_schema_types(vec![tagged("C"), tagged("F")])
            .expect("differing metadata must not block a multi-source reduction");
        let conflicting = Schema::new(vec![Field::new("value", DataType::Utf8, true)]);
        assert!(check_source_schema_types(vec![tagged("C"), conflicting]).is_err());
    }

    fn cfg_with_aggs(aggregations: Vec<AggregationConfig>) -> TemporalReduceConfig {
        TemporalReduceConfig {
            in_pattern: crate::Url::parse("series:///sources/*").unwrap(),
            out_pattern: "$0".to_string(),
            time_column: "timestamp".to_string(),
            group_by: Vec::new(),
            resolutions: vec!["1d".to_string()],
            aggregations,
            output_aliases: None,
            transforms: None,
            allowed_lateness: None,
            // Seal on every advance, as before the size gate existed: these
            // tests assert seal MECHANICS on datasets far under any real target.
            seal_target_bytes: Some(0),
            max_live_segments: None,
        }
    }

    fn agg(t: AggregationType, cols: &[&str]) -> AggregationConfig {
        AggregationConfig {
            agg_type: t,
            columns: Some(cols.iter().map(|c| c.to_string()).collect()),
        }
    }

    /// The canonical config string is the INPUT to `cfg_hash`, and the hash
    /// names the on-disk `merged_{cfg_hash}_{node}` directory that every
    /// deployed pond already has. Renaming this function from
    /// `rollup_cfg_canonical` must not change a byte it emits.
    ///
    /// The failure mode is silent: a perturbed string yields a fresh namespace,
    /// the old directories are simply never looked at again, and the only
    /// symptom is that every pond recomputes its whole history once and the
    /// stale directories leak.
    #[test]
    fn cfg_canonical_string_is_pinned() {
        let cfg = cfg_with_aggs(vec![
            agg(AggregationType::Sum, &["depth", "temp"]),
            agg(AggregationType::Count, &["depth"]),
        ]);
        assert_eq!(
            partial_aggregate_cfg_canonical(&cfg, Duration::from_secs(3600), "series:///sources/*"),
            "src=series:///sources/*;finest=3600s;ts=timestamp;\
             agg=SUM:depth,temp,;agg=COUNT:depth,;"
        );
    }

    #[test]
    fn grouping_columns_are_validated_and_separate_cache_identity() {
        let mut config = cfg_with_aggs(vec![agg(AggregationType::Count, &["*"])]);
        let canonical = |config: &TemporalReduceConfig| {
            partial_aggregate_cfg_canonical(config, Duration::from_secs(86400), "series:///source")
        };
        let ungrouped = canonical(&config);
        config.group_by = vec!["site".into(), "page.uri".into()];
        assert_ne!(canonical(&config), ungrouped);
        let grouped = canonical(&config);
        config.group_by = vec!["site, page.uri".into()];
        assert_ne!(canonical(&config), grouped);
        for groups in [
            vec![""],
            vec!["site", "site"],
            vec!["timestamp"],
            vec!["time_bucket"],
            vec!["__p_count_0"],
            vec!["timestamp.count"],
        ] {
            config.group_by = groups.into_iter().map(str::to_owned).collect();
            assert!(AggSqlPieces::build(&config).is_err());
        }
        config.group_by = vec!["site".into()];
        config.output_aliases = Some(HashMap::from([("timestamp.count".into(), "site".into())]));
        assert!(AggSqlPieces::build(&config).is_err());
    }

    #[test]
    fn output_aliases_are_validated_and_participate_in_cache_identity() {
        let mut cfg = cfg_with_aggs(vec![
            agg(AggregationType::Sum, &["usage_gpm"]),
            agg(AggregationType::Sum, &["pump_minutes"]),
        ]);
        cfg.output_aliases = Some(HashMap::from([
            ("pump_minutes.sum".to_owned(), "pump_minutes".to_owned()),
            ("usage_gpm.sum".to_owned(), "gallons".to_owned()),
        ]));

        let pieces = AggSqlPieces::build(&cfg).unwrap();
        assert_eq!(
            pieces
                .reconstructions
                .iter()
                .map(Reconstruction::sql_expr)
                .collect::<Vec<_>>(),
            vec![
                "\"__p_sum_0\" AS \"gallons\"",
                "\"__p_sum_1\" AS \"pump_minutes\"",
            ]
        );
        assert!(
            partial_aggregate_cfg_canonical(
                &cfg,
                Duration::from_secs(86400),
                "series:///usage/rate"
            )
            .ends_with("alias=pump_minutes.sum:pump_minutes;alias=usage_gpm.sum:gallons;")
        );

        cfg.output_aliases = Some(HashMap::from([(
            "missing.sum".to_owned(),
            "gallons".to_owned(),
        )]));
        assert!(
            AggSqlPieces::build(&cfg)
                .err()
                .unwrap()
                .to_string()
                .contains("unknown aggregate 'missing.sum'")
        );

        cfg.output_aliases = Some(HashMap::from([
            ("pump_minutes.sum".to_owned(), "value".to_owned()),
            ("usage_gpm.sum".to_owned(), "value".to_owned()),
        ]));
        assert!(
            AggSqlPieces::build(&cfg)
                .err()
                .unwrap()
                .to_string()
                .contains("duplicate temporal-reduce output column 'value'")
        );
    }

    fn lowering_context() -> crate::FactoryContext {
        // generate_temporal_sql does not read the context; any valid one works.
        let provider_context = crate::factory::test_support::create_provider_context();
        test_context(&provider_context, FileID::root())
    }

    #[tokio::test]
    async fn lineage_schema_cache_requires_exact_physical_lineage() {
        let (fs, provider_context) = create_test_environment().await;
        let root_node = fs.root().await.unwrap().node_path().node;
        let context = test_context(&provider_context, FileID::root());
        let config = cfg_with_aggs(vec![AggregationConfig {
            agg_type: AggregationType::Avg,
            columns: None,
        }]);
        let file = TemporalReduceSqlFile::new(
            config.clone(),
            Duration::from_secs(3600),
            root_node.clone(),
            "/sources/site.series".to_owned(),
            "series:///sources/site.series".to_owned(),
            context.clone(),
        );
        *file.discovered_columns.lock().await =
            Some(vec!["temperature".to_owned(), "salinity".to_owned()]);

        let cache_dir = tempfile::tempdir().unwrap();
        let lineage = tinyfs::QueryLineage {
            recipe_identity: "pivot-recipe".to_owned(),
            timestamp_local: false,
            leaves: vec![tinyfs::QuerySourceLeaf {
                identity: "source:content-a".to_owned(),
                min_event_time: Some(10),
                max_event_time: Some(20),
            }],
        };
        let path = file.lineage_schema_cache_path(cache_dir.path(), &lineage);
        file.write_lineage_schema_cache(&path, &lineage)
            .await
            .unwrap();

        let restored = TemporalReduceSqlFile::new(
            config.clone(),
            Duration::from_secs(3600),
            root_node.clone(),
            "/sources/site.series".to_owned(),
            "series:///sources/site.series".to_owned(),
            context.clone(),
        );
        assert!(
            restored
                .load_lineage_schema_cache(&path, &lineage)
                .await
                .unwrap()
        );
        assert_eq!(
            *restored.discovered_columns.lock().await,
            Some(vec!["temperature".to_owned(), "salinity".to_owned()])
        );

        let changed = tinyfs::QueryLineage {
            recipe_identity: lineage.recipe_identity.clone(),
            timestamp_local: false,
            leaves: vec![tinyfs::QuerySourceLeaf {
                identity: "source:content-b".to_owned(),
                min_event_time: Some(21),
                max_event_time: Some(30),
            }],
        };
        let stale = TemporalReduceSqlFile::new(
            config,
            Duration::from_secs(3600),
            root_node,
            "/sources/site.series".to_owned(),
            "series:///sources/site.series".to_owned(),
            context,
        );
        assert!(
            !stale
                .load_lineage_schema_cache(&path, &changed)
                .await
                .unwrap()
        );
        assert!(stale.discovered_columns.lock().await.is_none());
    }

    #[tokio::test]
    async fn captured_reductions_apply_the_same_parquet_cast_as_sql_patterns() {
        use crate::factory::test_support::create_parquet_from_batch;
        let (fs, ctx) = create_test_environment().await;
        let root = fs.root().await.unwrap();
        _ = root.create_dir_all("/logs/weather").await.unwrap();
        for (name, kind, value) in [
            ("a.raw", EntryType::FilePhysicalVersion, 7.0),
            ("z.series", EntryType::TablePhysicalSeries, 2.0),
            ("snapshot.parquet", EntryType::TablePhysicalVersion, 11.0),
        ] {
            let batch = RecordBatch::try_from_iter([
                (
                    "timestamp",
                    Arc::new(TimestampMillisecondArray::from(vec![1000])) as arrow::array::ArrayRef,
                ),
                ("flow", Arc::new(Float64Array::from(vec![value]))),
            ])
            .unwrap();
            _ = create_parquet_from_batch(&fs, &format!("/logs/weather/{name}"), &batch, kind)
                .await
                .unwrap();
        }
        let mut config = cfg_with_aggs(vec![agg(AggregationType::Sum, &["flow"])]);
        _ = root.create_dir_all("/logs/notes").await.unwrap();
        _ = crate::factory::test_support::create_file_with_type(
            &fs,
            "/logs/notes/readme.txt",
            b"raw text".to_vec(),
            EntryType::FilePhysicalVersion,
        )
        .await
        .unwrap();
        // Same captures and transaction; only the second URL requests a cast.
        for (scheme, sum) in [("file", 13.0), ("series", 9.0)] {
            config.in_pattern = crate::Url::parse(&format!("{scheme}:///logs/*/*")).unwrap();
            let directory =
                TemporalReduceDirectory::new(config.clone(), test_context(&ctx, FileID::root()))
                    .unwrap();
            assert_eq!(
                directory.get("notes").await.unwrap().is_some(),
                scheme == "series"
            );
            assert_eq!(
                daily_max_col(&ctx, config.clone(), "flow.sum")
                    .await
                    .unwrap(),
                [sum]
            );
        }
        let cache = tempfile::tempdir().unwrap();
        for scheme in ["file", "table"] {
            config.in_pattern =
                crate::Url::parse(&format!("{scheme}:///logs/*/*.parquet")).unwrap();
            for context in [&ctx, &ctx.clone().with_cache_dir(cache.path().into())] {
                assert_eq!(
                    daily_max_col(context, config.clone(), "flow.sum")
                        .await
                        .unwrap(),
                    [11.0]
                );
            }
        }
    }

    #[tokio::test]
    async fn terminal_file_links_preserve_captures_and_reduce_the_target_once() {
        let (fs, ctx) = create_test_environment().await;
        let root = fs.root().await.unwrap();
        append_day_series(&fs, "/station.data", 1).await;
        for (dir, target) in [("a", "/station.data"), ("b", "../../station.data")] {
            _ = root.create_dir_all(format!("/logs/{dir}")).await.unwrap();
            _ = root
                .create_symlink_path(format!("/logs/{dir}/weather.csv"), target)
                .await
                .unwrap();
        }
        _ = root
            .create_symlink_path("/logs/b/broken.csv", "/missing.data")
            .await
            .unwrap();
        let mut config = cfg_with_aggs(vec![agg(AggregationType::Sum, &["temperature"])]);
        config.in_pattern = crate::Url::parse("csv:///logs/*/*.csv").unwrap();
        config.out_pattern = "$1".into();
        let directory =
            TemporalReduceDirectory::new(config.clone(), test_context(&ctx, FileID::root()))
                .unwrap();
        let entries = directory.entries().await.unwrap().collect::<Vec<_>>().await;
        assert_eq!(
            entries
                .iter()
                .map(|e| e.as_ref().unwrap().name.as_str())
                .collect::<Vec<_>>(),
            ["broken", "weather"]
        );
        assert!(
            matches!(directory.get("broken").await, Err(error) if error.to_string().contains("/logs/b/broken.csv"))
        );
        assert_eq!(
            daily_max_col(&ctx, config, "temperature.sum")
                .await
                .unwrap(),
            [expected_day_sum(1)]
        );
    }

    #[tokio::test]
    async fn empty_otel_rotation_preserves_partition_rows_schema_and_cache() {
        use tokio::io::AsyncWriteExt;
        let persistence = tinyfs::MemoryPersistence::default();
        let fs = tinyfs::FS::new(persistence.clone()).await.unwrap();
        let root = fs.root().await.unwrap();
        for dir in ["/logs", "/logs/a", "/logs/b"] {
            _ = root.create_dir_path(dir).await.unwrap();
        }
        let cache = tempfile::tempdir().unwrap();
        let context = |cached| {
            let session = Arc::new(datafusion::prelude::SessionContext::new());
            _ = crate::register_tinyfs_object_store(&session, persistence.clone()).unwrap();
            let ctx = crate::ProviderContext::new(session, Arc::new(persistence.clone()));
            if cached {
                ctx.with_cache_dir(cache.path().to_owned())
            } else {
                ctx
            }
        };
        async fn append(root: &tinyfs::WD, path: &str, value: Option<f64>) {
            let mut writer = root
                .async_writer_path_with_type(path, EntryType::FilePhysicalSeries)
                .await
                .unwrap();
            let line = if let Some(value) = value {
                serde_json::json!({"resourceMetrics":[{"scopeMetrics":[{"metrics":[{"name":"flow","gauge":{
                    "dataPoints":[{"timeUnixNano":"1000000000","asDouble":value}]
                }}]}]}]})
            } else {
                writer.set_exact_logical_attributes(
                    crate::format::oteljson::NO_POINTS_ATTRIBUTES
                        .as_bytes()
                        .to_vec(),
                );
                serde_json::json!({"resourceMetrics":[]})
            };
            writer
                .write_all(format!("{line}\n").as_bytes())
                .await
                .unwrap();
            writer.shutdown().await.unwrap();
        }
        async fn read(
            ctx: &crate::ProviderContext,
            config: &TemporalReduceConfig,
            name: &str,
        ) -> (FileID, Vec<f64>, Option<tinyfs::QueryLineage>) {
            let dir =
                TemporalReduceDirectory::new(config.clone(), test_context(ctx, FileID::root()))
                    .unwrap();
            let site = dir.get(name).await.unwrap().unwrap();
            let NodeType::Directory(site) = site.node_type else {
                panic!("expected site")
            };
            let output = site.get("res=1d.series").await.unwrap().unwrap();
            let NodeType::File(file) = output.node_type else {
                panic!("expected resolution")
            };
            let file = file.get_file().await;
            let guard = file.lock().await;
            let query = guard.as_queryable().unwrap();
            let table = query.as_table_provider(output.id, ctx).await.unwrap();
            assert!(table.schema().field_with_name("flow.sum").is_ok());
            let batches = ctx
                .datafusion_session
                .read_table(table)
                .unwrap()
                .collect()
                .await
                .unwrap();
            let rows = batches
                .iter()
                .flat_map(|batch| {
                    batch
                        .column_by_name("flow.sum")
                        .unwrap()
                        .as_any()
                        .downcast_ref::<Float64Array>()
                        .unwrap()
                        .values()
                        .iter()
                        .copied()
                })
                .collect();
            (
                output.id,
                rows,
                query.query_lineage(output.id, ctx).await.unwrap(),
            )
        }

        let mut captured = cfg_with_aggs(vec![agg(AggregationType::Sum, &["flow"])]);
        captured.in_pattern = crate::Url::parse("oteljson:///logs/*/*.json").unwrap();
        let mut literal = captured.clone();
        literal.in_pattern = crate::Url::parse("oteljson:///logs/a/*.json").unwrap();
        literal.out_pattern = "data".to_owned();

        append(&root, "/logs/a/one.json", None).await;
        append(&root, "/logs/b/one.json", Some(37.0)).await;
        for cached in [false, true] {
            assert!(read(&context(cached), &literal, "data").await.1.is_empty());
        }
        append(&root, "/logs/a/one.json", Some(2.0)).await;
        let (id, before, lineage) = read(&context(true), &captured, "a").await;
        assert_eq!(before, [2.0]);
        let lineage = lineage.expect("cached OTLP lineage");
        assert_eq!(
            lineage
                .leaves
                .iter()
                .filter(|leaf| !leaf.identity.starts_with("recipe:"))
                .count(),
            1
        );

        append(&root, "/logs/a/two.json", None).await;
        for cached in [false, true] {
            let ctx = context(cached);
            let (after_id, rows, after_lineage) = read(&ctx, &captured, "a").await;
            assert_eq!(after_id, id);
            assert_eq!(rows, [2.0]);
            assert_eq!(read(&ctx, &captured, "b").await.1, [37.0]);
            if cached {
                assert_eq!(after_lineage.as_ref(), Some(&lineage));
                assert_eq!(
                    ctx.get_export_hint(&id).unwrap().change,
                    tinyfs::ExportChange::Unchanged
                );
            }
        }
    }

    #[tokio::test]
    async fn empty_source_with_explicit_columns_preserves_output_schema() {
        let (fs, provider_context) = create_test_environment().await;
        let root_node = fs.root().await.unwrap().node_path().node;
        let config = TemporalReduceConfig {
            in_pattern: crate::Url::parse("series:///missing/*.series").unwrap(),
            out_pattern: "data".to_owned(),
            time_column: "timestamp".to_owned(),
            group_by: Vec::new(),
            resolutions: vec!["1h".to_owned()],
            aggregations: vec![
                agg(AggregationType::Avg, &["temperature"]),
                agg(AggregationType::Min, &["temperature"]),
                agg(AggregationType::Max, &["temperature"]),
            ],
            output_aliases: None,
            transforms: None,
            allowed_lateness: None,
            seal_target_bytes: None,
            max_live_segments: None,
        };
        let file = TemporalReduceSqlFile::new(
            config,
            Duration::from_secs(3600),
            root_node,
            "/missing/source.series".to_owned(),
            "series:///missing/*.series".to_owned(),
            test_context(&provider_context, FileID::root()),
        );
        let provider =
            tinyfs::QueryableFile::as_table_provider(&file, FileID::root(), &provider_context)
                .await
                .unwrap();
        assert_eq!(
            provider
                .schema()
                .fields()
                .iter()
                .map(|field| field.name().as_str())
                .collect::<Vec<_>>(),
            vec![
                "timestamp",
                "temperature.avg",
                "temperature.min",
                "temperature.max"
            ]
        );
        let batches = provider_context
            .datafusion_session
            .read_table(provider)
            .unwrap()
            .collect()
            .await
            .unwrap();
        assert_eq!(batches.iter().map(RecordBatch::num_rows).sum::<usize>(), 0);
    }

    /// Phase 1: Avg must be lowered to decomposable Sum/Count partials and
    /// reconstructed as Sum/Count in the final SELECT. No bare AVG(...) is
    /// emitted, and the output column alias is preserved.
    #[tokio::test]
    async fn test_avg_lowered_to_sum_over_count() {
        let config = cfg_with_aggs(vec![agg(AggregationType::Avg, &["temperature"])]);
        let ctx = lowering_context();
        let sql = generate_temporal_sql(&config, Duration::from_secs(86400), "x", &ctx, "source_t")
            .await
            .unwrap();

        assert!(
            !sql.contains("AVG("),
            "Avg must not be emitted directly: {sql}"
        );
        assert!(
            sql.contains("SUM(\"temperature\")"),
            "expected Sum partial: {sql}"
        );
        assert!(
            sql.contains("COUNT(\"temperature\")"),
            "expected Count partial: {sql}"
        );
        assert!(
            sql.contains("AS \"temperature.avg\""),
            "expected reconstructed avg alias: {sql}"
        );
        assert!(
            sql.contains("NULLIF("),
            "Avg reconstruction must guard empty buckets: {sql}"
        );
    }

    /// Avg and Sum on the same column share a single SUM partial (dedup).
    #[tokio::test]
    async fn test_partials_deduplicated_across_aggregations() {
        let config = cfg_with_aggs(vec![
            agg(AggregationType::Avg, &["temperature"]),
            agg(AggregationType::Sum, &["temperature"]),
        ]);
        let ctx = lowering_context();
        let sql = generate_temporal_sql(&config, Duration::from_secs(86400), "x", &ctx, "source_t")
            .await
            .unwrap();

        assert_eq!(
            sql.matches("SUM(\"temperature\")").count(),
            1,
            "Sum partial must be computed once and reused: {sql}"
        );
        assert!(sql.contains("AS \"temperature.avg\""), "{sql}");
        assert!(sql.contains("AS \"temperature.sum\""), "{sql}");
    }

    /// Min/Max/Count(*) map to their decomposable partials with preserved aliases.
    #[tokio::test]
    async fn test_min_max_count_partials() {
        let config = cfg_with_aggs(vec![
            agg(AggregationType::Min, &["temperature"]),
            agg(AggregationType::Max, &["temperature"]),
            agg(AggregationType::Count, &["*"]),
        ]);
        let ctx = lowering_context();
        let sql = generate_temporal_sql(&config, Duration::from_secs(86400), "x", &ctx, "source_t")
            .await
            .unwrap();

        assert!(sql.contains("MIN(\"temperature\")"), "{sql}");
        assert!(sql.contains("MAX(\"temperature\")"), "{sql}");
        assert!(sql.contains("COUNT(*)"), "{sql}");
        assert!(sql.contains("AS \"temperature.min\""), "{sql}");
        assert!(sql.contains("AS \"temperature.max\""), "{sql}");
        assert!(sql.contains("AS \"timestamp.count\""), "{sql}");
    }

    /// SQL-split correctness: running the per-version partial query and then the
    /// cross-version merge query over a SINGLE input version must reproduce the
    /// single-pass query's output exactly (byte-for-byte per column). With one
    /// version each bucket has exactly one partial row, so the merge is an
    /// identity over the partials and no float reassociation occurs.
    #[tokio::test]
    async fn test_partial_then_merge_equals_full_single_pass() {
        use arrow::array::{Float64Array, TimestampMillisecondArray};
        use datafusion::datasource::MemTable;
        use datafusion::prelude::SessionContext;

        // Two daily buckets of sub-daily samples with distinct values so avg,
        // min, max, sum, and count all exercise non-trivial reconstruction.
        let schema = Arc::new(Schema::new(vec![
            Field::new(
                "timestamp",
                DataType::Timestamp(TimeUnit::Millisecond, None),
                false,
            ),
            Field::new("temperature", DataType::Float64, true),
            Field::new("salinity", DataType::Float64, true),
        ]));
        let day = 86_400_000i64;
        let ts = vec![0, day / 4, day / 2, day, day + day / 4, day + day / 2];
        let temp = vec![20.0, 21.5, 19.0, 25.0, 24.0, 26.5];
        let sal = vec![30.0, 31.0, 32.0, 33.0, 34.0, 35.0];
        let batch = RecordBatch::try_new(
            schema.clone(),
            vec![
                Arc::new(TimestampMillisecondArray::from(ts)),
                Arc::new(Float64Array::from(temp)),
                Arc::new(Float64Array::from(sal)),
            ],
        )
        .unwrap();

        let config = cfg_with_aggs(vec![
            agg(AggregationType::Avg, &["temperature"]),
            agg(AggregationType::Min, &["temperature"]),
            agg(AggregationType::Max, &["temperature"]),
            agg(AggregationType::Sum, &["salinity"]),
            agg(AggregationType::Count, &["*"]),
        ]);
        let pieces = AggSqlPieces::build(&config).unwrap();
        let interval = Duration::from_secs(86_400);

        let ctx = SessionContext::new();
        let src = MemTable::try_new(schema.clone(), vec![vec![batch]]).unwrap();
        _ = ctx.register_table("src", Arc::new(src)).unwrap();

        // Single-pass output.
        let full_sql = pieces.full_sql(interval, "timestamp", "src");
        let full = ctx.sql(&full_sql).await.unwrap().collect().await.unwrap();

        // Per-version partials -> register -> merge.
        let available: std::collections::HashSet<String> =
            ["temperature".to_string(), "salinity".to_string()]
                .into_iter()
                .collect();
        let partial_sql = pieces.partial_sql(interval, "timestamp", "src", &available);
        let partials = ctx
            .sql(&partial_sql)
            .await
            .unwrap()
            .collect()
            .await
            .unwrap();
        let partials_schema = partials[0].schema();
        let partials_table = MemTable::try_new(partials_schema, vec![partials]).unwrap();
        _ = ctx
            .register_table("partials", Arc::new(partials_table))
            .unwrap();
        let merge_sql = pieces.merge_sql(interval, "timestamp", "partials", None, None);
        let merged = ctx.sql(&merge_sql).await.unwrap().collect().await.unwrap();

        let full = arrow::compute::concat_batches(&full[0].schema(), &full).unwrap();
        let merged = arrow::compute::concat_batches(&merged[0].schema(), &merged).unwrap();

        assert_eq!(
            full.schema().fields(),
            merged.schema().fields(),
            "merge output schema must match single-pass"
        );
        assert_eq!(full.num_rows(), merged.num_rows());
        for col in 0..full.num_columns() {
            assert_eq!(
                full.column(col).to_data(),
                merged.column(col).to_data(),
                "column {} ({}) differs between single-pass and partial+merge",
                col,
                full.schema().field(col).name()
            );
        }
    }

    /// A source column that is absent from an older input version must not break
    /// the per-version partial query: an oteljson source builds a per-file wide
    /// schema from the metric names present in that file, so a metric that is
    /// added or renamed over history is missing from earlier versions. The
    /// partial query for such a version emits typed placeholders for the absent
    /// column, keeping the partial schema identical across versions so the merge
    /// can union them, and the merged output matches a single-pass query over
    /// the union of both versions.
    #[tokio::test]
    async fn test_partial_tolerates_column_absent_in_older_version() {
        use arrow::array::{Float64Array, TimestampMillisecondArray};
        use datafusion::datasource::MemTable;
        use datafusion::prelude::SessionContext;

        let day = 86_400_000i64;

        // Older version: only "temperature" exists; "salinity" had not yet
        // appeared in the source.
        let v0_schema = Arc::new(Schema::new(vec![
            Field::new(
                "timestamp",
                DataType::Timestamp(TimeUnit::Millisecond, None),
                false,
            ),
            Field::new("temperature", DataType::Float64, true),
        ]));
        let v0 = RecordBatch::try_new(
            v0_schema.clone(),
            vec![
                Arc::new(TimestampMillisecondArray::from(vec![0, day / 4])),
                Arc::new(Float64Array::from(vec![20.0, 22.0])),
            ],
        )
        .unwrap();

        // Newer version: both columns present.
        let v1_schema = Arc::new(Schema::new(vec![
            Field::new(
                "timestamp",
                DataType::Timestamp(TimeUnit::Millisecond, None),
                false,
            ),
            Field::new("temperature", DataType::Float64, true),
            Field::new("salinity", DataType::Float64, true),
        ]));
        let v1 = RecordBatch::try_new(
            v1_schema.clone(),
            vec![
                Arc::new(TimestampMillisecondArray::from(vec![day, day + day / 4])),
                Arc::new(Float64Array::from(vec![25.0, 24.0])),
                Arc::new(Float64Array::from(vec![33.0, 34.0])),
            ],
        )
        .unwrap();

        let config = cfg_with_aggs(vec![
            agg(AggregationType::Avg, &["temperature"]),
            agg(AggregationType::Sum, &["salinity"]),
            agg(AggregationType::Min, &["salinity"]),
            agg(AggregationType::Max, &["salinity"]),
            agg(AggregationType::Count, &["*"]),
        ]);
        let pieces = AggSqlPieces::build(&config).unwrap();
        let interval = Duration::from_secs(86_400);
        let ctx = SessionContext::new();

        // Per-version partials, each planned against that version's own schema.
        let mut all_partials = Vec::new();
        for (i, (batch, schema)) in [(v0, v0_schema), (v1, v1_schema)].into_iter().enumerate() {
            let table = format!("v{i}");
            let available: std::collections::HashSet<String> =
                schema.fields().iter().map(|f| f.name().clone()).collect();
            let mem = MemTable::try_new(schema, vec![vec![batch]]).unwrap();
            _ = ctx.register_table(table.as_str(), Arc::new(mem)).unwrap();
            let partial_sql = pieces.partial_sql(interval, "timestamp", &table, &available);
            let mut part = ctx
                .sql(&partial_sql)
                .await
                .unwrap()
                .collect()
                .await
                .unwrap();
            all_partials.append(&mut part);
        }

        // All partial batches must share one schema so the merge can union them.
        let partials_schema = all_partials[0].schema();
        for p in &all_partials {
            assert_eq!(
                p.schema(),
                partials_schema,
                "per-version partial schemas must be identical across versions"
            );
        }
        let partials_table = MemTable::try_new(partials_schema, vec![all_partials]).unwrap();
        _ = ctx
            .register_table("partials", Arc::new(partials_table))
            .unwrap();
        let merge_sql = pieces.merge_sql(interval, "timestamp", "partials", None, None);
        let merged = ctx.sql(&merge_sql).await.unwrap().collect().await.unwrap();
        let merged = arrow::compute::concat_batches(&merged[0].schema(), &merged).unwrap();

        // Two daily buckets: day 0 (temperature only) and day 1 (both columns).
        assert_eq!(merged.num_rows(), 2);

        let merged_schema = merged.schema();
        let names: Vec<&str> = merged_schema
            .fields()
            .iter()
            .map(|f| f.name().as_str())
            .collect();
        let sal_sum_idx = names.iter().position(|n| *n == "salinity.sum").unwrap();
        let sal_sum = merged
            .column(sal_sum_idx)
            .as_any()
            .downcast_ref::<Float64Array>()
            .unwrap();
        use arrow::array::Array;
        // Day 0 had no salinity column at all -> NULL; day 1 -> 33 + 34 = 67.
        assert!(sal_sum.is_null(0), "day-0 salinity sum must be NULL");
        assert_eq!(sal_sum.value(1), 67.0);
    }

    /// each with 3 days of hourly data, then validates that temporal-reduce correctly:
    /// - Discovers all source files matching the pattern
    /// - Creates site subdirectories for each matched file
    /// - Generates daily aggregated files with correct avg/min/max values
    /// - Produces exactly 3 rows (one per day) for each site
    #[tokio::test]
    async fn test_temporal_reduce_multi_site_daily_aggregation() {
        let _ = env_logger::try_init();

        let (fs, provider_context) = create_test_environment().await;

        // Create source series files with 3 days of hourly data
        {
            let root = fs.root().await.unwrap();
            _ = root.create_dir_path("/sources").await.unwrap();

            // Schema: timestamp + temperature + salinity
            let schema = Arc::new(Schema::new(vec![
                Field::new(
                    "timestamp",
                    DataType::Timestamp(TimeUnit::Millisecond, None),
                    false,
                ),
                Field::new("temperature", DataType::Float64, false),
                Field::new("salinity", DataType::Float64, false),
            ]));

            // Create 3 series files, each with 3 days of hourly data
            // Day boundaries: Day 0 = 0-86399999ms, Day 1 = 86400000-172799999ms, Day 2 = 172800000-259199999ms
            for site_num in 1..=3 {
                let filename = format!("/sources/site{}.series", site_num);
                let base_temp = 15.0 + (site_num as f64) * 5.0; // site1=20, site2=25, site3=30
                let base_salinity = 30.0 + (site_num as f64) * 2.0; // site1=32, site2=34, site3=36

                let mut all_timestamps = Vec::new();
                let mut all_temps = Vec::new();
                let mut all_salinities = Vec::new();

                // 3 days x 24 hours = 72 data points per site
                for day in 0..3 {
                    for hour in 0..24 {
                        let timestamp_ms = (day * 86400 + hour * 3600) * 1000; // milliseconds
                        all_timestamps.push(timestamp_ms);
                        all_temps.push(base_temp + hour as f64); // temperature increases by hour
                        all_salinities.push(base_salinity + hour as f64 * 0.1);
                    }
                }

                let batch = RecordBatch::try_new(
                    schema.clone(),
                    vec![
                        Arc::new(TimestampMillisecondArray::from(all_timestamps)),
                        Arc::new(Float64Array::from(all_temps)),
                        Arc::new(Float64Array::from(all_salinities)),
                    ],
                )
                .unwrap();

                // Write the series file using create_parquet_file helper
                let mut buf = Vec::new();
                {
                    let mut writer = parquet::arrow::arrow_writer::ArrowWriter::try_new(
                        &mut buf,
                        schema.clone(),
                        None,
                    )
                    .unwrap();
                    writer.write(&batch).unwrap();
                    let _ = writer.close().unwrap();
                }

                let _ = create_parquet_file(&fs, &filename, buf, EntryType::TablePhysicalSeries)
                    .await
                    .unwrap();
            }
        }

        // Create temporal-reduce directory and verify aggregations
        {
            // Create temporal-reduce configuration
            let config = TemporalReduceConfig {
                in_pattern: crate::Url::parse("series:///sources/*.series").unwrap(),
                out_pattern: "$0".to_string(), // Preserve filename as site directory name
                time_column: "timestamp".to_string(),
                group_by: Vec::new(),
                resolutions: vec!["1d".to_string()], // Daily aggregation
                aggregations: vec![
                    AggregationConfig {
                        agg_type: AggregationType::Avg,
                        columns: Some(vec!["temperature".to_string(), "salinity".to_string()]),
                    },
                    AggregationConfig {
                        agg_type: AggregationType::Min,
                        columns: Some(vec!["temperature".to_string()]),
                    },
                    AggregationConfig {
                        agg_type: AggregationType::Max,
                        columns: Some(vec!["temperature".to_string()]),
                    },
                ],
                output_aliases: None,
                transforms: None,
                allowed_lateness: None,
                // Seal on every advance, as before the size gate existed: these
                // tests assert seal MECHANICS on datasets far under any real target.
                seal_target_bytes: Some(0),
                max_live_segments: None,
            };

            let context = test_context(&provider_context, FileID::root());
            let temporal_dir = TemporalReduceDirectory::new(config, context).unwrap();
            let temporal_handle = temporal_dir.create_handle();

            // Verify we have 3 site directories
            // Note: The pattern "*.series" wildcard captures only the part matching "*" (e.g., "site1")
            // The out_pattern "$0" uses the first capture group, so directory names are just "site1", "site2", "site3"
            use futures::StreamExt;
            let mut entries_stream = temporal_handle.entries().await.unwrap();
            let mut site_names = Vec::new();
            while let Some(entry_result) = entries_stream.next().await {
                let entry = entry_result.unwrap();
                site_names.push(entry.name.clone());
            }
            site_names.sort();

            // The glob pattern "/sources/*.series" captures just the part matching * (without .series)
            // so we expect "site1", "site2", "site3" as directory names
            assert_eq!(
                site_names,
                vec!["site1", "site2", "site3"],
                "Should find all 3 site directories (without .series extension)"
            );

            // Verify each site has correct daily aggregations
            for site_num in 1..=3 {
                let site_name = format!("site{}", site_num);
                let base_temp = 15.0 + (site_num as f64) * 5.0;

                // Get the site directory
                let site_node = temporal_handle.get(&site_name).await.unwrap().unwrap();
                let site_dir = match &site_node.node_type {
                    NodeType::Directory(dir) => dir,
                    _ => panic!("Expected directory for {}", site_name),
                };

                // Get the daily aggregation file
                let daily_file_node = site_dir.get("res=1d.series").await.unwrap().unwrap();
                let file_id = daily_file_node.id;

                // Read and verify the aggregated data using QueryableFile interface
                if let NodeType::File(file_handle) = &daily_file_node.node_type {
                    let file_arc = file_handle.get_file().await;
                    let file_guard = file_arc.lock().await;

                    // Get table provider to query the data
                    let queryable_file = file_guard
                        .as_queryable()
                        .expect("Temporal-reduce should create QueryableFile");

                    let table_provider = queryable_file
                        .as_table_provider(file_id, &provider_context)
                        .await
                        .unwrap();

                    // Execute query to get results
                    let ctx = &provider_context.datafusion_session;
                    let table_name = format!("temporal_{}", site_num);
                    _ = ctx.register_table(&table_name, table_provider).unwrap();

                    let query = format!("SELECT * FROM {} ORDER BY timestamp", table_name);
                    let dataframe = ctx.sql(&query).await.unwrap();
                    let batches = dataframe.collect().await.unwrap();

                    // Should have exactly 3 rows (one per day)
                    let total_rows: usize = batches.iter().map(|b| b.num_rows()).sum();
                    assert_eq!(
                        total_rows, 3,
                        "Site {} should have exactly 3 daily aggregated rows",
                        site_num
                    );

                    // Verify schema has expected columns
                    assert!(!batches.is_empty(), "Should have at least one batch");
                    let result_schema = &batches[0].schema();
                    assert!(
                        result_schema.column_with_name("timestamp").is_some(),
                        "Should have timestamp column"
                    );
                    assert!(
                        result_schema.column_with_name("temperature.avg").is_some(),
                        "Should have temperature.avg column"
                    );
                    assert!(
                        result_schema.column_with_name("salinity.avg").is_some(),
                        "Should have salinity.avg column"
                    );
                    assert!(
                        result_schema.column_with_name("temperature.min").is_some(),
                        "Should have temperature.min column"
                    );
                    assert!(
                        result_schema.column_with_name("temperature.max").is_some(),
                        "Should have temperature.max column"
                    );

                    // Verify values for first day (day 0)
                    // Each day has 24 hours: hour 0-23
                    // Expected avg temperature: base_temp + (0+1+2+...+23)/24 = base_temp + 11.5
                    // Expected min temperature: base_temp + 0 = base_temp
                    // Expected max temperature: base_temp + 23 = base_temp + 23
                    let first_batch = &batches[0];
                    let temp_avg_col = first_batch
                        .column_by_name("temperature.avg")
                        .unwrap()
                        .as_any()
                        .downcast_ref::<Float64Array>()
                        .unwrap();

                    let temp_min_col = first_batch
                        .column_by_name("temperature.min")
                        .unwrap()
                        .as_any()
                        .downcast_ref::<Float64Array>()
                        .unwrap();

                    let temp_max_col = first_batch
                        .column_by_name("temperature.max")
                        .unwrap()
                        .as_any()
                        .downcast_ref::<Float64Array>()
                        .unwrap();

                    let expected_avg = base_temp + 11.5; // Average of 0..23
                    let expected_min = base_temp;
                    let expected_max = base_temp + 23.0;

                    assert!(
                        (temp_avg_col.value(0) - expected_avg).abs() < 0.01,
                        "Site {} day 0: expected avg={}, got={}",
                        site_num,
                        expected_avg,
                        temp_avg_col.value(0)
                    );
                    assert_eq!(
                        temp_min_col.value(0),
                        expected_min,
                        "Site {} day 0: min temperature mismatch",
                        site_num
                    );
                    assert_eq!(
                        temp_max_col.value(0),
                        expected_max,
                        "Site {} day 0: max temperature mismatch",
                        site_num
                    );

                    log::info!(
                        "[OK] Site {} verified: {} rows, avg={:.2}, min={:.2}, max={:.2}",
                        site_num,
                        total_rows,
                        temp_avg_col.value(0),
                        temp_min_col.value(0),
                        temp_max_col.value(0)
                    );
                } else {
                    panic!("Expected file node for {}/res=1d.series", site_name);
                }
            }
        }

        log::info!("[OK] Temporal-reduce integration test completed successfully");
        log::info!("   - Created 3 series files with 72 hourly records each (3 days)");
        log::info!("   - Verified temporal-reduce discovered all 3 sites");
        log::info!("   - Validated daily aggregations: 3 rows per site");
        log::info!("   - Confirmed avg/min/max calculations are correct");
    }

    #[test]
    fn test_factory_registration() {
        let factory = FactoryRegistry::get_factory("temporal-reduce");
        assert!(factory.is_some());
        let factory = factory.unwrap();
        assert_eq!(factory.name, "temporal-reduce");
        assert!(factory.description.contains("temporal downsampling"));

        let direct = FactoryRegistry::get_factory("temporal-reduce-series").unwrap();
        assert!(direct.create_file.is_some());
        assert!(direct.create_directory.is_none());
    }

    #[test]
    fn direct_series_config_rejects_ambiguous_sources_and_aliases() {
        let valid = br#"
in_pattern: series:///usage/rate
time_column: timestamp
resolution: 1d
aggregations:
  - type: sum
    columns: [usage_gpm, pump_minutes]
output_aliases:
  usage_gpm.sum: gallons
  pump_minutes.sum: pump_minutes
"#;
        _ = FactoryRegistry::validate_config("temporal-reduce-series", valid).unwrap();

        let wildcard = std::str::from_utf8(valid)
            .unwrap()
            .replace("series:///usage/rate", "series:///usage/*");
        assert!(
            FactoryRegistry::validate_config("temporal-reduce-series", wildcard.as_bytes())
                .unwrap_err()
                .to_string()
                .contains("one exact logical source URL")
        );

        let duplicate = std::str::from_utf8(valid).unwrap().replace(
            "pump_minutes.sum: pump_minutes",
            "pump_minutes.sum: gallons",
        );
        assert!(
            FactoryRegistry::validate_config("temporal-reduce-series", duplicate.as_bytes())
                .unwrap_err()
                .to_string()
                .contains("duplicate temporal-reduce-series output alias 'gallons'")
        );

        let time_collision = std::str::from_utf8(valid)
            .unwrap()
            .replace("usage_gpm.sum: gallons", "usage_gpm.sum: timestamp");
        assert!(
            FactoryRegistry::validate_config("temporal-reduce-series", time_collision.as_bytes())
                .unwrap_err()
                .to_string()
                .contains("conflicts with the time column")
        );
    }

    #[tokio::test]
    async fn direct_series_factory_preserves_public_output_schema() {
        let (fs, provider_context) = create_test_environment().await;
        let root = fs.root().await.unwrap();
        _ = root.create_dir_path("/ingest").await.unwrap();
        use tokio::io::AsyncWriteExt;
        let mut writer = root
            .async_writer_path_with_type("/ingest/usage.csv", EntryType::FilePhysicalVersion)
            .await
            .unwrap();
        writer
            .write_all(
                b"timestamp,usage_gpm,pump_minutes\n\
                  1970-01-01T00:00:00,2.0,1\n\
                  1970-01-01T00:01:00,3.0,1\n",
            )
            .await
            .unwrap();
        writer.shutdown().await.unwrap();

        let config = br#"
in_pattern: csv:///ingest/usage.csv
time_column: timestamp
resolution: 1d
aggregations:
  - type: sum
    columns: [usage_gpm, pump_minutes]
output_aliases:
  usage_gpm.sum: gallons
  pump_minutes.sum: pump_minutes
"#;
        let handle = FactoryRegistry::create_file(
            "temporal-reduce-series",
            config,
            test_context(&provider_context, FileID::root()),
        )
        .await
        .unwrap();
        let file = handle.get_file().await;
        let guard = file.lock().await;
        let provider = guard
            .as_queryable()
            .unwrap()
            .as_table_provider(FileID::root(), &provider_context)
            .await
            .unwrap();
        assert_eq!(
            provider
                .schema()
                .fields()
                .iter()
                .map(|field| field.name().as_str())
                .collect::<Vec<_>>(),
            vec!["timestamp", "gallons", "pump_minutes"]
        );
        let batches = provider_context
            .datafusion_session
            .read_table(provider)
            .unwrap()
            .collect()
            .await
            .unwrap();
        assert_eq!(batches.iter().map(RecordBatch::num_rows).sum::<usize>(), 1);
        let gallons = batches[0]
            .column_by_name("gallons")
            .unwrap()
            .as_any()
            .downcast_ref::<Float64Array>()
            .unwrap();
        assert_eq!(gallons.value(0), 5.0);
    }

    /// Test that source_url() preserves the URL scheme from in_pattern.
    /// This is critical: format providers (oteljson://, csv://) must not be
    /// silently rewritten to series:// or file://.
    #[tokio::test]
    async fn test_source_url_preserves_scheme() {
        let (fs, provider_context) = create_test_environment().await;

        // Create a dummy source node (we only need it for TemporalReduceSqlFile construction)
        let root = fs.root().await.unwrap();
        _ = root.create_dir_path("/ingest").await.unwrap();
        use tokio::io::AsyncWriteExt;
        let mut w = root
            .async_writer_path_with_type("/ingest/test.json", EntryType::FilePhysicalVersion)
            .await
            .unwrap();
        w.write_all(b"test").await.unwrap();
        w.flush().await.unwrap();
        w.shutdown().await.unwrap();
        let node_path = root.get_node_path("/ingest/test.json").await.unwrap();

        let make_file = |scheme: &str, path: &str| {
            let in_pattern = crate::Url::parse(&format!("{}://{}", scheme, path)).unwrap();
            let pattern_url = in_pattern.to_string();
            let config = TemporalReduceConfig {
                in_pattern,
                out_pattern: "out".to_string(),
                time_column: "timestamp".to_string(),
                group_by: Vec::new(),
                resolutions: vec!["1h".to_string()],
                aggregations: vec![],
                output_aliases: None,
                transforms: None,
                allowed_lateness: None,
                // Seal on every advance, as before the size gate existed: these
                // tests assert seal MECHANICS on datasets far under any real target.
                seal_target_bytes: Some(0),
                max_live_segments: None,
            };
            TemporalReduceSqlFile::new(
                config,
                Duration::from_secs(3600),
                node_path.node.clone(),
                path.to_string(),
                pattern_url,
                test_context(&provider_context, FileID::root()),
            )
        };

        // Format providers must preserve their scheme
        let oteljson_file = make_file("oteljson", "/ingest/test.json");
        assert_eq!(
            oteljson_file.source_url(),
            "oteljson:///ingest/test.json",
            "oteljson:// scheme must be preserved"
        );

        let csv_file = make_file("csv", "/data/metrics.csv");
        assert_eq!(
            csv_file.source_url(),
            "csv:///data/metrics.csv",
            "csv:// scheme must be preserved"
        );

        let excelhtml_file = make_file("excelhtml", "/data/report.html");
        assert_eq!(
            excelhtml_file.source_url(),
            "excelhtml:///data/report.html",
            "excelhtml:// scheme must be preserved"
        );

        // Builtin schemes: series and table are now entry type suffixes.
        // series:///path parses to format=file + entry_type=series,
        // so full_scheme() returns "file+series" (the canonical form).
        let series_file = make_file("series", "/combined/site1.series");
        assert_eq!(
            series_file.source_url(),
            "file+series:///combined/site1.series",
            "series entry type must be preserved via full_scheme()"
        );

        let table_file = make_file("table", "/tables/lookup");
        assert_eq!(
            table_file.source_url(),
            "file+table:///tables/lookup",
            "table entry type must be preserved via full_scheme()"
        );

        let file_file = make_file("file", "/raw/data.parquet");
        assert_eq!(
            file_file.source_url(),
            "file:///raw/data.parquet",
            "file:// scheme must be preserved"
        );
    }

    /// Integration test: temporal-reduce with CSV format provider (non-Parquet source).
    ///
    /// This validates the fix for the bug where temporal-reduce hardcoded series://
    /// in ensure_inner() and used direct as_queryable() in discover_source_columns(),
    /// causing "Corrupt footer" errors when the source was a non-Parquet format like
    /// CSV, OTelJSON, or ExcelHTML.
    #[tokio::test]
    async fn test_temporal_reduce_with_csv_format_provider() {
        let _ = env_logger::try_init();

        let (fs, provider_context) = create_test_environment().await;

        // Create a raw CSV file (entry type = data, NOT table:series)
        // This is exactly the scenario that broke: raw data files with a format provider URL
        {
            let root = fs.root().await.unwrap();
            _ = root.create_dir_path("/ingest").await.unwrap();

            // Generate CSV data: timestamp, temperature, humidity
            // 48 rows: 2 days of hourly readings
            // Use RFC3339 timestamps so CSV parser infers Timestamp type (not Int64)
            // Use fractional values so CSV parser infers Float64 (not Int64)
            let mut csv_data = String::from("timestamp,temperature,humidity\n");
            for day in 0..2 {
                for hour in 0..24 {
                    let total_secs = day * 86400 + hour * 3600;
                    let h = total_secs / 3600;
                    let m = (total_secs % 3600) / 60;
                    let s = total_secs % 60;
                    // Format as ISO 8601: 1970-01-01T00:00:00 + offset
                    let d = day + 1; // 1-indexed day
                    let ts = format!("1970-01-{:02}T{:02}:{:02}:{:02}", d, h % 24, m, s);
                    let temp = 20.5 + hour as f64;
                    let humidity = 50.5 + hour as f64 * 0.5;
                    csv_data.push_str(&format!("{},{},{}\n", ts, temp, humidity));
                }
            }

            // Write as raw data file (FilePhysicalVersion, NOT TablePhysicalSeries)
            use tokio::io::AsyncWriteExt;
            let mut w = root
                .async_writer_path_with_type("/ingest/weather.csv", EntryType::FilePhysicalVersion)
                .await
                .unwrap();
            w.write_all(csv_data.as_bytes()).await.unwrap();
            w.flush().await.unwrap();
            w.shutdown().await.unwrap();
        }

        // Create temporal-reduce with csv:// in_pattern
        {
            let config = TemporalReduceConfig {
                in_pattern: crate::Url::parse("csv:///ingest/weather.csv").unwrap(),
                out_pattern: "weather".to_string(),
                time_column: "timestamp".to_string(),
                group_by: Vec::new(),
                resolutions: vec!["1d".to_string()],
                aggregations: vec![
                    AggregationConfig {
                        agg_type: AggregationType::Avg,
                        columns: Some(vec!["temperature".to_string(), "humidity".to_string()]),
                    },
                    AggregationConfig {
                        agg_type: AggregationType::Min,
                        columns: Some(vec!["temperature".to_string()]),
                    },
                    AggregationConfig {
                        agg_type: AggregationType::Max,
                        columns: Some(vec!["temperature".to_string()]),
                    },
                ],
                output_aliases: None,
                transforms: None,
                allowed_lateness: None,
                // Seal on every advance, as before the size gate existed: these
                // tests assert seal MECHANICS on datasets far under any real target.
                seal_target_bytes: Some(0),
                max_live_segments: None,
            };

            let context = test_context(&provider_context, FileID::root());
            let temporal_dir = TemporalReduceDirectory::new(config, context).unwrap();
            let temporal_handle = temporal_dir.create_handle();

            // Verify directory structure: should have "weather" subdirectory
            use futures::StreamExt;
            let mut entries_stream = temporal_handle.entries().await.unwrap();
            let mut site_names = Vec::new();
            while let Some(entry_result) = entries_stream.next().await {
                let entry = entry_result.unwrap();
                site_names.push(entry.name.clone());
            }
            assert_eq!(
                site_names,
                vec!["weather"],
                "Should create 'weather' site directory from out_pattern"
            );

            // Navigate to the site directory
            let weather_node = temporal_handle.get("weather").await.unwrap().unwrap();
            let weather_dir = match &weather_node.node_type {
                NodeType::Directory(dir) => dir,
                _ => panic!("Expected directory for 'weather'"),
            };

            // Get the daily aggregation file
            let daily_node = weather_dir.get("res=1d.series").await.unwrap().unwrap();
            let file_id = daily_node.id;

            // Query the aggregated data -- this is where the bug manifested as "Corrupt footer"
            if let NodeType::File(file_handle) = &daily_node.node_type {
                let file_arc = file_handle.get_file().await;
                let file_guard = file_arc.lock().await;

                let queryable = file_guard.as_queryable().expect("Should be queryable");

                let table_provider = queryable
                    .as_table_provider(file_id, &provider_context)
                    .await
                    .expect("Table provider creation should succeed with csv:// source");

                // Query: verify results
                let ctx = &provider_context.datafusion_session;
                _ = ctx.register_table("csv_reduced", table_provider).unwrap();
                let df = ctx
                    .sql("SELECT * FROM csv_reduced ORDER BY timestamp")
                    .await
                    .unwrap();
                let batches = df.collect().await.unwrap();

                let total_rows: usize = batches.iter().map(|b| b.num_rows()).sum();
                assert_eq!(total_rows, 2, "Should have 2 aggregated rows (2 days)");

                // Debug: print schema and row count
                log::info!(
                    "CSV reduced: {} rows, schema: {:?}",
                    total_rows,
                    batches[0].schema()
                );

                // Verify schema
                let schema = &batches[0].schema();
                assert!(schema.column_with_name("timestamp").is_some());
                assert!(schema.column_with_name("temperature.avg").is_some());
                assert!(schema.column_with_name("humidity.avg").is_some());
                assert!(schema.column_with_name("temperature.min").is_some());
                assert!(schema.column_with_name("temperature.max").is_some());

                // Verify day 0 values: avg temp = 20.5 + avg(0..23) = 20.5 + 11.5 = 32.0
                let temp_avg = batches[0]
                    .column_by_name("temperature.avg")
                    .unwrap()
                    .as_any()
                    .downcast_ref::<Float64Array>()
                    .unwrap();
                assert!(
                    (temp_avg.value(0) - 32.0).abs() < 0.01,
                    "Day 0 avg temperature: expected 32.0, got {}",
                    temp_avg.value(0)
                );

                let temp_min = batches[0]
                    .column_by_name("temperature.min")
                    .unwrap()
                    .as_any()
                    .downcast_ref::<Float64Array>()
                    .unwrap();
                assert_eq!(temp_min.value(0), 20.5, "Day 0 min temperature");

                let temp_max = batches[0]
                    .column_by_name("temperature.max")
                    .unwrap()
                    .as_any()
                    .downcast_ref::<Float64Array>()
                    .unwrap();
                assert_eq!(temp_max.value(0), 43.5, "Day 0 max temperature");

                log::info!("[OK] CSV format provider temporal-reduce test passed");
                log::info!("   - Raw CSV data read via csv:// scheme (not Parquet)");
                log::info!("   - 48 hourly rows aggregated to 2 daily rows");
                log::info!("   - avg/min/max values verified correct");
            } else {
                panic!("Expected file node for weather/res=1d.series");
            }
        }
    }

    #[tokio::test]
    async fn literal_output_directory_avoids_source_membership_scans() {
        let (_fs, provider_context) = create_test_environment().await;
        let config = TemporalReduceConfig {
            in_pattern: crate::Url::parse("csv:///ingest/weather-*.csv").unwrap(),
            out_pattern: "weather".to_owned(),
            time_column: "timestamp".to_owned(),
            group_by: Vec::new(),
            resolutions: vec!["1d".to_owned()],
            aggregations: vec![agg(AggregationType::Max, &["temperature"])],
            output_aliases: None,
            transforms: None,
            allowed_lateness: None,
            seal_target_bytes: Some(0),
            max_live_segments: None,
        };
        let directory =
            TemporalReduceDirectory::new(config, test_context(&provider_context, FileID::root()))
                .unwrap();

        assert!(directory.get("weather").await.unwrap().is_some());
        assert!(directory.get("other").await.unwrap().is_none());
        let entries = directory.entries().await.unwrap().collect::<Vec<_>>().await;
        assert_eq!(entries.len(), 1);
        assert_eq!(entries[0].as_ref().unwrap().name, "weather");
        assert_eq!(
            directory
                .source_membership_scans
                .load(std::sync::atomic::Ordering::Relaxed),
            0,
            "literal output lookup and enumeration must not traverse source membership"
        );
    }

    #[tokio::test]
    async fn warm_source_snapshot_avoids_retained_history_queries() {
        let persistence = tinyfs::MemoryPersistence::default();
        let fs = tinyfs::FS::new(persistence.clone()).await.unwrap();
        let root = fs.root().await.unwrap();
        _ = root.create_dir_path("/ingest").await.unwrap();

        use tokio::io::AsyncWriteExt;
        for day in 1..=28 {
            let csv = format!(
                "timestamp,temperature\n1970-02-{day:02}T00:00:00,{}.5\n",
                day + 20
            );
            let mut writer = root
                .async_writer_path_with_type("/ingest/weather.csv", EntryType::FilePhysicalSeries)
                .await
                .unwrap();
            writer.write_all(csv.as_bytes()).await.unwrap();
            writer.shutdown().await.unwrap();
        }

        let config = TemporalReduceConfig {
            in_pattern: crate::Url::parse("csv:///ingest/weather.csv").unwrap(),
            out_pattern: "weather".to_owned(),
            time_column: "timestamp".to_owned(),
            group_by: Vec::new(),
            resolutions: vec!["1d".to_owned()],
            aggregations: vec![agg(AggregationType::Max, &["temperature"])],
            output_aliases: None,
            transforms: None,
            allowed_lateness: None,
            seal_target_bytes: Some(0),
            max_live_segments: None,
        };
        let cache = tempfile::tempdir().unwrap();

        let make_context = || {
            let session = Arc::new(datafusion::prelude::SessionContext::new());
            _ = crate::register_tinyfs_object_store(&session, persistence.clone()).unwrap();
            crate::ProviderContext::new(session, Arc::new(persistence.clone()))
                .with_cache_dir(cache.path().to_path_buf())
        };
        async fn build(
            config: TemporalReduceConfig,
            context: &crate::ProviderContext,
        ) -> tinyfs::ExportHint {
            let factory_context = test_context(context, FileID::root());
            let directory = TemporalReduceDirectory::new(config, factory_context).unwrap();
            let handle = directory.create_handle();
            let site = handle.get("weather").await.unwrap().unwrap();
            let NodeType::Directory(site) = site.node_type else {
                panic!("weather must be a directory");
            };
            let output = site.get("res=1d.series").await.unwrap().unwrap();
            let NodeType::File(file) = output.node_type else {
                panic!("daily output must be a file");
            };
            let file = file.get_file().await;
            let guard = file.lock().await;
            let queryable = guard.as_queryable().unwrap();
            _ = queryable
                .as_table_provider(output.id, context)
                .await
                .unwrap();
            context
                .get_export_hint(&output.id)
                .expect("rollup must publish an export hint")
        }

        _ = build(config.clone(), &make_context()).await;
        persistence.reset_metrics();

        let hint = build(config.clone(), &make_context()).await;
        let metrics = persistence.metrics();
        assert_eq!(hint.change, tinyfs::ExportChange::Unchanged);
        assert_eq!(
            metrics.version_lists, 0,
            "warm planning must not enumerate retained source history"
        );
        assert_eq!(
            metrics.version_info_reads, 0,
            "one snapshot proof replaces per-version point reads"
        );

        let mut writer = root
            .async_writer_path_with_type("/ingest/weather.csv", EntryType::FilePhysicalSeries)
            .await
            .unwrap();
        writer
            .write_all(b"timestamp,temperature\n1970-03-05T00:00:00,99.5\n")
            .await
            .unwrap();
        writer.shutdown().await.unwrap();
        persistence.reset_metrics();

        let changed = build(config, &make_context()).await;
        assert_ne!(changed.change, tinyfs::ExportChange::Unchanged);
        assert!(
            persistence.metrics().version_lists > 0,
            "a changed snapshot must fall back to exact source discovery"
        );
    }

    #[tokio::test]
    async fn reduces_sharing_a_source_pattern_discover_it_once_per_generation() {
        use tokio::io::AsyncWriteExt;
        let persistence = tinyfs::MemoryPersistence::default();
        let fs = tinyfs::FS::new(persistence.clone()).await.unwrap();
        let root = fs.root().await.unwrap();
        _ = root.create_dir_path("/ingest").await.unwrap();
        async fn append(root: &tinyfs::WD, path: &str, csv: String) {
            let mut writer = root
                .async_writer_path_with_type(path, EntryType::FilePhysicalSeries)
                .await
                .unwrap();
            writer.write_all(csv.as_bytes()).await.unwrap();
            writer.shutdown().await.unwrap();
        }
        for (station, day) in [("a", 1), ("a", 2), ("b", 1)] {
            append(
                &root,
                &format!("/ingest/{station}.csv"),
                format!("timestamp,temperature\n1970-02-{day:02}T00:00:00,{day}.5\n"),
            )
            .await;
        }

        let session = Arc::new(datafusion::prelude::SessionContext::new());
        _ = crate::register_tinyfs_object_store(&session, persistence.clone()).unwrap();
        let cache = tempfile::tempdir().unwrap();
        let context = crate::ProviderContext::new(session, Arc::new(persistence.clone()))
            .with_cache_dir(cache.path().to_path_buf());
        let reduce = |site: &str, aggregation| TemporalReduceConfig {
            in_pattern: crate::Url::parse("csv:///ingest/*.csv").unwrap(),
            out_pattern: site.to_owned(),
            time_column: "timestamp".to_owned(),
            group_by: Vec::new(),
            resolutions: vec!["1d".to_owned()],
            aggregations: vec![agg(aggregation, &["temperature"])],
            output_aliases: None,
            transforms: None,
            allowed_lateness: None,
            seal_target_bytes: Some(0),
            max_live_segments: None,
        };
        async fn rows(site: &str, config: TemporalReduceConfig, context: &crate::ProviderContext) {
            let directory =
                TemporalReduceDirectory::new(config, test_context(context, FileID::root()))
                    .unwrap();
            let site_node = directory.create_handle().get(site).await.unwrap().unwrap();
            let NodeType::Directory(site_dir) = site_node.node_type else {
                panic!("{site} must be a directory");
            };
            let output = site_dir.get("res=1d.series").await.unwrap().unwrap();
            let NodeType::File(file) = output.node_type else {
                panic!("daily output must be a file");
            };
            let file = file.get_file().await;
            let guard = file.lock().await;
            let provider = guard
                .as_queryable()
                .unwrap()
                .as_table_provider(output.id, context)
                .await
                .unwrap();
            assert!(
                context.get_export_hint(&output.id).is_some(),
                "{site} must take the incremental rollup path"
            );
            let table = format!("rollup_{}", site.replace('-', "_"));
            _ = context
                .datafusion_session
                .register_table(&table, provider)
                .unwrap();
            let count = context
                .datafusion_session
                .sql(&format!("SELECT COUNT(*) FROM {table}"))
                .await
                .unwrap()
                .collect()
                .await
                .unwrap();
            assert!(count[0].num_rows() == 1);
        }

        rows("max", reduce("max", AggregationType::Max), &context).await;
        let first = persistence.metrics().version_lists;
        assert!(first > 0, "the first reduce discovers its sources");

        persistence.reset_metrics();
        rows("min", reduce("min", AggregationType::Min), &context).await;
        assert_eq!(
            persistence.metrics().version_lists,
            0,
            "a second reduce of the same pattern reuses the transaction's discovery"
        );

        append(
            &root,
            "/ingest/b.csv",
            "timestamp,temperature\n1970-02-03T00:00:00,9.5\n".to_owned(),
        )
        .await;
        persistence.reset_metrics();
        rows("avg", reduce("avg", AggregationType::Avg), &context).await;
        assert!(
            persistence.metrics().version_lists > 0,
            "a mutation invalidates the memoized discovery"
        );
    }

    /// Phase 2: the incremental partial-aggregate cache must produce the same aggregated
    /// values as the single-pass delegate, and a second read over an unchanged
    /// source must reuse the cached partials without recomputing any.
    #[tokio::test]
    async fn grouped_rollup_preserves_dimensions_through_cascade_reuse_and_backfill() {
        use arrow::array::{Array, Int64Array, StringArray, TimestampMicrosecondArray};
        use tinyfs::arrow::ParquetExt;

        type Row = (i64, Option<String>, String, i64, f64);
        const DAY: i64 = 86_400_000_000;
        let persistence = tinyfs::MemoryPersistence::default();
        let fs = tinyfs::FS::new(persistence.clone()).await.unwrap();
        let root = fs.root().await.unwrap();
        let tmp = tempfile::tempdir().unwrap();

        async fn append(root: &tinyfs::WD, rows: &[(i64, Option<&str>, &str, f64)]) {
            let batch = RecordBatch::try_from_iter(vec![
                (
                    "timestamp",
                    Arc::new(TimestampMicrosecondArray::from(
                        rows.iter().map(|r| r.0).collect::<Vec<_>>(),
                    )) as arrow::array::ArrayRef,
                ),
                (
                    "site",
                    Arc::new(StringArray::from(
                        rows.iter().map(|r| r.1).collect::<Vec<_>>(),
                    )),
                ),
                (
                    "page.uri",
                    Arc::new(StringArray::from(
                        rows.iter().map(|r| r.2).collect::<Vec<_>>(),
                    )),
                ),
                (
                    "value",
                    Arc::new(Float64Array::from(
                        rows.iter().map(|r| r.3).collect::<Vec<_>>(),
                    )),
                ),
            ])
            .unwrap();
            _ = root
                .write_series_from_batch("/events", &batch, Some("timestamp"))
                .await
                .unwrap();
        }

        let make_context = |cached: bool| {
            let session = Arc::new(datafusion::prelude::SessionContext::new());
            _ = crate::register_tinyfs_object_store(&session, persistence.clone()).unwrap();
            let context = crate::ProviderContext::new(session, Arc::new(persistence.clone()));
            if cached {
                context.with_cache_dir(tmp.path().to_path_buf())
            } else {
                context
            }
        };
        let mut config = cfg_with_aggs(vec![
            agg(AggregationType::Count, &["*"]),
            AggregationConfig {
                agg_type: AggregationType::Avg,
                columns: None,
            },
        ]);
        config.in_pattern = crate::Url::parse("series:///events").unwrap();
        config.out_pattern = "events".into();
        config.group_by = vec!["site".into(), "page.uri".into()];
        config.resolutions = vec!["1h".into(), "1d".into()];
        config.output_aliases = Some(HashMap::from([("timestamp.count".into(), "views".into())]));
        config.allowed_lateness = Some("0s".into());
        config.max_live_segments = Some(1);

        async fn collect(
            context: &crate::ProviderContext,
            config: TemporalReduceConfig,
            resolution: &str,
        ) -> Vec<Row> {
            let dir = TemporalReduceDirectory::new(config, test_context(context, FileID::root()))
                .unwrap()
                .create_handle();
            let node = dir.get("events").await.unwrap().unwrap();
            let NodeType::Directory(dir) = node.node_type else {
                panic!("directory");
            };
            let node = dir
                .get(&format!("res={resolution}.series"))
                .await
                .unwrap()
                .unwrap();
            let NodeType::File(file) = node.node_type else {
                panic!("file");
            };
            let file = file.get_file().await;
            let file = file.lock().await;
            let provider = file
                .as_queryable()
                .unwrap()
                .as_table_provider(node.id, context)
                .await
                .unwrap();
            _ = context
                .datafusion_session
                .register_table("reduced", provider)
                .unwrap();
            let batches = context
                .datafusion_session
                .sql(
                    r#"SELECT CAST(timestamp AS BIGINT) AS t, arrow_cast(site, 'Utf8') AS site_key,
                          arrow_cast("page.uri", 'Utf8') AS page_key, views, "value.avg"
                   FROM reduced ORDER BY t, site_key NULLS FIRST, page_key"#,
                )
                .await
                .unwrap()
                .collect()
                .await
                .unwrap();
            let mut rows = Vec::new();
            for batch in batches {
                let timestamps = batch
                    .column(0)
                    .as_any()
                    .downcast_ref::<Int64Array>()
                    .unwrap();
                let sites = batch
                    .column(1)
                    .as_any()
                    .downcast_ref::<StringArray>()
                    .unwrap();
                let pages = batch
                    .column(2)
                    .as_any()
                    .downcast_ref::<StringArray>()
                    .unwrap();
                let counts = batch
                    .column(3)
                    .as_any()
                    .downcast_ref::<Int64Array>()
                    .unwrap();
                let averages = batch
                    .column(4)
                    .as_any()
                    .downcast_ref::<Float64Array>()
                    .unwrap();
                for i in 0..batch.num_rows() {
                    rows.push((
                        timestamps.value(i),
                        (!sites.is_null(i)).then(|| sites.value(i).to_owned()),
                        pages.value(i).to_owned(),
                        counts.value(i),
                        averages.value(i),
                    ));
                }
            }
            rows
        }

        append(
            &root,
            &[
                (0, Some("a"), "x", 2.0),
                (1, Some("a"), "x", 4.0),
                (3_600_000_000, Some("a"), "x", 6.0),
                (0, Some("a"), "y", 8.0),
                (0, Some("b"), "x", 10.0),
                (0, None, "x", 12.0),
                (3 * DAY, Some("a"), "x", 20.0),
            ],
        )
        .await;
        let cached = make_context(true);
        let initial = collect(&cached, config.clone(), "1d").await;
        assert_eq!(cached.plan_visibility_metrics().non_incremental_plans, 0);
        assert_eq!(
            initial,
            vec![
                (0, None, "x".into(), 1, 12.0),
                (0, Some("a".into()), "x".into(), 3, 4.0),
                (0, Some("a".into()), "y".into(), 1, 8.0),
                (0, Some("b".into()), "x".into(), 1, 10.0),
                (3 * DAY, Some("a".into()), "x".into(), 1, 20.0),
            ]
        );
        for resolution in ["1h", "1d"] {
            assert_eq!(
                collect(&make_context(true), config.clone(), resolution).await,
                collect(&make_context(false), config.clone(), resolution).await,
            );
        }
        let manifests = walk_find(tmp.path(), &|name| name == "manifest.json");
        assert_eq!(manifests.len(), 2);
        for path in &manifests {
            let manifest =
                crate::partial_aggregate_cache::read_segment_manifest(path.parent().unwrap())
                    .unwrap()
                    .unwrap();
            assert!(!manifest.segments.is_empty(), "old buckets must be sealed");
        }
        let fingerprint = || {
            let mut paths = walk_find(tmp.path(), &|name| {
                name.ends_with(".parquet") || name == "manifest.json"
            });
            paths.sort();
            paths
                .into_iter()
                .map(|path| {
                    let modified = std::fs::metadata(&path).unwrap().modified().unwrap();
                    let bytes = std::fs::read(&path).unwrap();
                    (path, modified, bytes)
                })
                .collect::<Vec<_>>()
        };
        let before = fingerprint();
        assert_eq!(
            collect(&make_context(true), config.clone(), "1d").await,
            initial
        );
        assert_eq!(fingerprint(), before, "warm read must reuse cache files");

        append(&root, &[(6 * DAY, Some("a"), "x", 40.0)]).await;
        _ = collect(&make_context(true), config.clone(), "1d").await;
        append(
            &root,
            &[(0, Some("a"), "x", 14.0), (0, Some("b"), "y", 30.0)],
        )
        .await;
        let backfilled = collect(&make_context(true), config.clone(), "1d").await;
        assert_eq!(
            backfilled,
            vec![
                (0, None, "x".into(), 1, 12.0),
                (0, Some("a".into()), "x".into(), 4, 6.5),
                (0, Some("a".into()), "y".into(), 1, 8.0),
                (0, Some("b".into()), "x".into(), 1, 10.0),
                (0, Some("b".into()), "y".into(), 1, 30.0),
                (3 * DAY, Some("a".into()), "x".into(), 1, 20.0),
                (6 * DAY, Some("a".into()), "x".into(), 1, 40.0),
            ]
        );
        for resolution in ["1h", "1d"] {
            assert_eq!(
                collect(&make_context(true), config.clone(), resolution).await,
                collect(&make_context(false), config.clone(), resolution).await,
            );
        }
    }

    #[tokio::test]
    async fn test_rollup_cache_matches_single_pass_and_is_incremental() {
        let _ = env_logger::try_init();

        let persistence = tinyfs::MemoryPersistence::default();
        let fs = tinyfs::FS::new(persistence.clone())
            .await
            .expect("create FS");

        // Two CSV source files matched by a glob, one day of hourly data each.
        {
            let root = fs.root().await.unwrap();
            _ = root.create_dir_path("/ingest").await.unwrap();

            for day in 0..2u32 {
                let mut csv_data = String::from("timestamp,temperature,humidity\n");
                for hour in 0..24u32 {
                    let d = day + 1;
                    let ts = format!("1970-01-{:02}T{:02}:00:00", d, hour);
                    let temp = 20.5 + hour as f64;
                    let humidity = 50.5 + hour as f64 * 0.5;
                    csv_data.push_str(&format!("{},{},{}\n", ts, temp, humidity));
                }

                use tokio::io::AsyncWriteExt;
                let path = format!("/ingest/weather-{}.csv", day + 1);
                let mut w = root
                    .async_writer_path_with_type(&path, EntryType::FilePhysicalVersion)
                    .await
                    .unwrap();
                w.write_all(csv_data.as_bytes()).await.unwrap();
                w.flush().await.unwrap();
                w.shutdown().await.unwrap();
            }
        }

        let config = || TemporalReduceConfig {
            in_pattern: crate::Url::parse("csv:///ingest/weather-*.csv").unwrap(),
            out_pattern: "weather".to_string(),
            time_column: "timestamp".to_string(),
            group_by: Vec::new(),
            resolutions: vec!["1d".to_string()],
            aggregations: vec![
                agg(AggregationType::Avg, &["temperature", "humidity"]),
                agg(AggregationType::Min, &["temperature"]),
                agg(AggregationType::Max, &["temperature"]),
            ],
            output_aliases: None,
            transforms: None,
            allowed_lateness: None,
            // Seal on every advance, as before the size gate existed: these
            // tests assert seal MECHANICS on datasets far under any real target.
            seal_target_bytes: Some(0),
            max_live_segments: None,
        };

        let make_ctx = |cache: Option<std::path::PathBuf>| {
            let session = Arc::new(datafusion::prelude::SessionContext::new());
            let _ = crate::register_tinyfs_object_store(&session, persistence.clone())
                .expect("register object store");
            let ctx = crate::ProviderContext::new(session, Arc::new(persistence.clone()));
            match cache {
                Some(dir) => ctx.with_cache_dir(dir),
                None => ctx,
            }
        };

        // Collect the daily aggregation under a given provider context. Returns
        // the (avg_temp, avg_humidity, min_temp, max_temp) tuples per day.
        async fn collect_daily(
            fs: &tinyfs::FS,
            provider_context: &crate::ProviderContext,
            config: TemporalReduceConfig,
        ) -> Vec<(f64, f64, f64, f64)> {
            let _ = fs;
            let context = test_context(provider_context, FileID::root());
            let temporal_dir = TemporalReduceDirectory::new(config, context).unwrap();
            let temporal_handle = temporal_dir.create_handle();

            let weather_node = temporal_handle.get("weather").await.unwrap().unwrap();
            let weather_dir = match &weather_node.node_type {
                NodeType::Directory(dir) => dir,
                _ => panic!("expected directory"),
            };
            let daily_node = weather_dir.get("res=1d.series").await.unwrap().unwrap();
            let file_id = daily_node.id;

            let NodeType::File(file_handle) = &daily_node.node_type else {
                panic!("expected file node");
            };
            let file_arc = file_handle.get_file().await;
            let file_guard = file_arc.lock().await;
            let queryable = file_guard.as_queryable().expect("queryable");
            let table_provider = queryable
                .as_table_provider(file_id, provider_context)
                .await
                .expect("table provider");

            let ctx = &provider_context.datafusion_session;
            _ = ctx.register_table("reduced", table_provider).unwrap();
            let plan = ctx
                .table("reduced")
                .await
                .unwrap()
                .create_physical_plan()
                .await
                .unwrap();
            let plan = datafusion::physical_plan::displayable(plan.as_ref())
                .indent(true)
                .to_string();
            assert!(
                !plan.contains("MemoryExec"),
                "temporal-reduce must preserve its source scan without materialization:\n{plan}"
            );
            let batches = ctx
                .sql("SELECT \"temperature.avg\", \"humidity.avg\", \"temperature.min\", \"temperature.max\" FROM reduced ORDER BY timestamp")
                .await
                .unwrap()
                .collect()
                .await
                .unwrap();

            let mut rows = Vec::new();
            for b in &batches {
                let col = |name: &str| {
                    b.column_by_name(name)
                        .unwrap()
                        .as_any()
                        .downcast_ref::<Float64Array>()
                        .unwrap()
                        .clone()
                };
                let ta = col("temperature.avg");
                let ha = col("humidity.avg");
                let tmin = col("temperature.min");
                let tmax = col("temperature.max");
                for i in 0..b.num_rows() {
                    rows.push((ta.value(i), ha.value(i), tmin.value(i), tmax.value(i)));
                }
            }
            rows
        }

        /// Every cache file with its content digest, under `filter`ed dirs.
        ///
        /// Incrementality is asserted on this rather than on a file COUNT: a
        /// count cannot tell reuse apart from recompute-and-overwrite, which is
        /// exactly the failure worth catching now that the cache is a fixed
        /// handful of files instead of one per source version.
        fn cache_fingerprint(
            cache_dir: &std::path::Path,
            keep: &dyn Fn(&std::path::Path) -> bool,
        ) -> Vec<(String, String)> {
            let mut out = Vec::new();
            let mut stack = vec![cache_dir.to_path_buf()];
            while let Some(dir) = stack.pop() {
                let Ok(entries) = std::fs::read_dir(&dir) else {
                    continue;
                };
                for entry in entries.flatten() {
                    let path = entry.path();
                    if path.is_dir() {
                        stack.push(path);
                    } else if keep(&path) {
                        let bytes = std::fs::read(&path).unwrap();
                        out.push((
                            path.strip_prefix(cache_dir).unwrap().display().to_string(),
                            blake3::hash(&bytes).to_hex().to_string(),
                        ));
                    }
                }
            }
            out.sort();
            out
        }

        let tmp = tempfile::tempdir().unwrap();
        let cache_dir = tmp.path().to_path_buf();

        // Rollup path (cache enabled).
        let cache_ctx = make_ctx(Some(cache_dir.clone()));
        let rollup_rows = collect_daily(&fs, &cache_ctx, config()).await;

        // Single-pass path (no cache) for the same config.
        let nocache_ctx = make_ctx(None);
        let single_rows = collect_daily(&fs, &nocache_ctx, config()).await;
        assert_eq!(
            cache_ctx.plan_visibility_metrics().non_incremental_plans,
            0,
            "incremental rollup must not be classified as a fallback"
        );
        assert_eq!(
            nocache_ctx.plan_visibility_metrics().non_incremental_plans,
            1,
            "cacheless temporal reduction must be visible in metrics"
        );

        assert_eq!(rollup_rows.len(), 2, "two daily rows");
        assert_eq!(
            rollup_rows, single_rows,
            "rollup output must equal single-pass output"
        );

        // Known expected values for day 0 (hours 0..23).
        let (ta0, _ha0, tmin0, tmax0) = rollup_rows[0];
        assert!((ta0 - 32.0).abs() < 1e-9, "day0 avg temp");
        assert_eq!(tmin0, 20.5, "day0 min temp");
        assert_eq!(tmax0, 43.5, "day0 max temp");

        // The cache names the content of both source files, and holds only the
        // merged levels -- no per-source-version file population.
        let all = |_: &std::path::Path| true;
        let after_first = cache_fingerprint(&cache_dir, &all);
        let manifests = walk_find(&cache_dir, &|n| n == "manifest.json");
        assert_eq!(
            manifests.len(),
            1,
            "one manifest, for the single resolution"
        );
        let m =
            crate::partial_aggregate_cache::read_segment_manifest(manifests[0].parent().unwrap())
                .unwrap()
                .unwrap();
        assert_eq!(m.sources.len(), 2, "one source entry per source file");

        // A second read over an unchanged source, with a fresh session but the
        // same cache directory, must REUSE: identical output, and not one cache
        // byte rewritten.
        let cache_ctx2 = make_ctx(Some(cache_dir.clone()));
        let rollup_rows2 = collect_daily(&fs, &cache_ctx2, config()).await;
        assert_eq!(rollup_rows2, rollup_rows, "incremental read matches");
        assert_eq!(
            cache_fingerprint(&cache_dir, &all),
            after_first,
            "second read over unchanged sources must not rewrite the cache"
        );
    }

    /// Phase 3: cascading rollups. Multiple nesting resolutions of one site
    /// share a single set of finest-resolution partials; each resolution
    /// re-bins those partials and matches its single-pass output, and raw is
    /// scanned only once regardless of how many resolutions are read.
    #[tokio::test]
    async fn test_rollup_cascading_resolutions_share_finest_partials() {
        let _ = env_logger::try_init();

        let persistence = tinyfs::MemoryPersistence::default();
        let fs = tinyfs::FS::new(persistence.clone())
            .await
            .expect("create FS");

        {
            let root = fs.root().await.unwrap();
            _ = root.create_dir_path("/ingest").await.unwrap();
            for day in 0..2u32 {
                let mut csv_data = String::from("timestamp,temperature\n");
                for hour in 0..24u32 {
                    let d = day + 1;
                    let ts = format!("1970-01-{:02}T{:02}:00:00", d, hour);
                    let temp = 20.5 + hour as f64 + day as f64 * 100.0;
                    csv_data.push_str(&format!("{},{}\n", ts, temp));
                }
                use tokio::io::AsyncWriteExt;
                let path = format!("/ingest/weather-{}.csv", day + 1);
                let mut w = root
                    .async_writer_path_with_type(&path, EntryType::FilePhysicalVersion)
                    .await
                    .unwrap();
                w.write_all(csv_data.as_bytes()).await.unwrap();
                w.flush().await.unwrap();
                w.shutdown().await.unwrap();
            }
        }

        let config = || TemporalReduceConfig {
            in_pattern: crate::Url::parse("csv:///ingest/weather-*.csv").unwrap(),
            out_pattern: "weather".to_string(),
            time_column: "timestamp".to_string(),
            group_by: Vec::new(),
            resolutions: vec!["1h".to_string(), "6h".to_string(), "1d".to_string()],
            aggregations: vec![
                agg(AggregationType::Avg, &["temperature"]),
                agg(AggregationType::Min, &["temperature"]),
                agg(AggregationType::Max, &["temperature"]),
            ],
            output_aliases: None,
            transforms: None,
            allowed_lateness: None,
            // Seal on every advance, as before the size gate existed: these
            // tests assert seal MECHANICS on datasets far under any real target.
            seal_target_bytes: Some(0),
            max_live_segments: None,
        };

        let make_ctx = |cache: Option<std::path::PathBuf>| {
            let session = Arc::new(datafusion::prelude::SessionContext::new());
            let _ = crate::register_tinyfs_object_store(&session, persistence.clone())
                .expect("register object store");
            let ctx = crate::ProviderContext::new(session, Arc::new(persistence.clone()));
            match cache {
                Some(dir) => ctx.with_cache_dir(dir),
                None => ctx,
            }
        };

        async fn collect_resolution(
            provider_context: &crate::ProviderContext,
            config: TemporalReduceConfig,
            res_file: &str,
            table: &str,
        ) -> Vec<(f64, f64, f64)> {
            let context = test_context(provider_context, FileID::root());
            let temporal_dir = TemporalReduceDirectory::new(config, context).unwrap();
            let temporal_handle = temporal_dir.create_handle();

            let weather_node = temporal_handle.get("weather").await.unwrap().unwrap();
            let weather_dir = match &weather_node.node_type {
                NodeType::Directory(dir) => dir,
                _ => panic!("expected directory"),
            };
            let node = weather_dir.get(res_file).await.unwrap().unwrap();
            let file_id = node.id;
            let NodeType::File(file_handle) = &node.node_type else {
                panic!("expected file node");
            };
            let file_arc = file_handle.get_file().await;
            let file_guard = file_arc.lock().await;
            let queryable = file_guard.as_queryable().expect("queryable");
            let table_provider = queryable
                .as_table_provider(file_id, provider_context)
                .await
                .expect("table provider");

            let ctx = &provider_context.datafusion_session;
            _ = ctx.register_table(table, table_provider).unwrap();
            let batches = ctx
                .sql(&format!(
                    "SELECT \"temperature.avg\", \"temperature.min\", \"temperature.max\" FROM {} ORDER BY timestamp",
                    table
                ))
                .await
                .unwrap()
                .collect()
                .await
                .unwrap();

            let mut rows = Vec::new();
            for b in &batches {
                let col = |name: &str| {
                    b.column_by_name(name)
                        .unwrap()
                        .as_any()
                        .downcast_ref::<Float64Array>()
                        .unwrap()
                        .clone()
                };
                let avg = col("temperature.avg");
                let min = col("temperature.min");
                let max = col("temperature.max");
                for i in 0..b.num_rows() {
                    rows.push((avg.value(i), min.value(i), max.value(i)));
                }
            }
            rows
        }

        /// Every cache file with its content digest, under `filter`ed dirs.
        ///
        /// Incrementality is asserted on this rather than on a file COUNT: a
        /// count cannot tell reuse apart from recompute-and-overwrite, which is
        /// exactly the failure worth catching now that the cache is a fixed
        /// handful of files instead of one per source version.
        fn cache_fingerprint(
            cache_dir: &std::path::Path,
            keep: &dyn Fn(&std::path::Path) -> bool,
        ) -> Vec<(String, String)> {
            let mut out = Vec::new();
            let mut stack = vec![cache_dir.to_path_buf()];
            while let Some(dir) = stack.pop() {
                let Ok(entries) = std::fs::read_dir(&dir) else {
                    continue;
                };
                for entry in entries.flatten() {
                    let path = entry.path();
                    if path.is_dir() {
                        stack.push(path);
                    } else if keep(&path) {
                        let bytes = std::fs::read(&path).unwrap();
                        out.push((
                            path.strip_prefix(cache_dir).unwrap().display().to_string(),
                            blake3::hash(&bytes).to_hex().to_string(),
                        ));
                    }
                }
            }
            out.sort();
            out
        }

        let tmp = tempfile::tempdir().unwrap();
        let cache_dir = tmp.path().to_path_buf();
        let cache_ctx = make_ctx(Some(cache_dir.clone()));

        // Read all three resolutions from the cascading rollup path.
        let hourly = collect_resolution(&cache_ctx, config(), "res=1h.series", "r_1h").await;
        // The finest level (res3600) is the only one that touches raw source.
        let finest = |p: &std::path::Path| p.to_string_lossy().contains("res3600");
        let finest_after_1h = cache_fingerprint(&cache_dir, &finest);
        assert!(
            !finest_after_1h.is_empty(),
            "the finest resolution must be materialized"
        );
        let six_hourly = collect_resolution(&cache_ctx, config(), "res=6h.series", "r_6h").await;
        let daily = collect_resolution(&cache_ctx, config(), "res=1d.series", "r_1d").await;

        // Raw is scanned once. The coarser resolutions fold the finest level's
        // output, so they must leave it byte-identical -- if a coarser read
        // rewrote it, the cascade would be rescanning source per resolution.
        assert_eq!(
            cache_fingerprint(&cache_dir, &finest),
            finest_after_1h,
            "coarser resolutions must reuse the finest level untouched"
        );

        // Each cascaded resolution matches its single-pass output.
        let single_1h =
            collect_resolution(&make_ctx(None), config(), "res=1h.series", "s_1h").await;
        let single_6h =
            collect_resolution(&make_ctx(None), config(), "res=6h.series", "s_6h").await;
        let single_1d =
            collect_resolution(&make_ctx(None), config(), "res=1d.series", "s_1d").await;

        assert_eq!(hourly.len(), 48, "48 hourly buckets");
        assert_eq!(six_hourly.len(), 8, "8 six-hourly buckets");
        assert_eq!(daily.len(), 2, "2 daily buckets");
        assert_eq!(hourly, single_1h, "1h cascade == single-pass");
        assert_eq!(six_hourly, single_6h, "6h cascade == single-pass");
        assert_eq!(daily, single_1d, "1d cascade == single-pass");
    }

    /// Phase 3 step 2: requesting only the coarsest resolution transparently
    /// materializes the finer levels it folds from. The finest level folds the
    /// shared partials; each coarser level folds the next-finer level's sealed
    /// segments + hot (not the raw partials), so every intermediate `res{secs}` dir
    /// must exist on disk with its own manifest + hot file, and the coarse
    /// manifest must record the finer digest it folded (`source_digest`).
    #[tokio::test]
    async fn test_rollup_cascade_materializes_finer_levels_on_disk() {
        let _ = env_logger::try_init();

        let persistence = tinyfs::MemoryPersistence::default();
        let fs = tinyfs::FS::new(persistence.clone())
            .await
            .expect("create FS");
        {
            let root = fs.root().await.unwrap();
            _ = root.create_dir_path("/ingest").await.unwrap();
        }
        // Three days of hourly data so the coarse watermark advances and seals.
        for day in 1..=3u32 {
            append_day_series(&fs, "/ingest/weather.csv", day).await;
        }

        let config = TemporalReduceConfig {
            in_pattern: crate::Url::parse("csv:///ingest/weather.csv").unwrap(),
            out_pattern: "weather".to_string(),
            time_column: "timestamp".to_string(),
            group_by: Vec::new(),
            resolutions: vec!["1h".to_string(), "6h".to_string(), "1d".to_string()],
            aggregations: vec![agg(AggregationType::Max, &["temperature"])],
            output_aliases: None,
            transforms: None,
            allowed_lateness: Some("1d".to_string()),
            // Seal on every advance, as before the size gate existed: these
            // tests assert seal MECHANICS on datasets far under any real target.
            seal_target_bytes: Some(0),
            max_live_segments: None,
        };

        let tmp = tempfile::tempdir().unwrap();
        let cache_dir = tmp.path().to_path_buf();
        let ctx = reduce_ctx(&persistence, &cache_dir);

        // Read ONLY the coarsest resolution. This must build 1h -> 6h -> 1d.
        let daily = daily_max(&ctx, config).await.unwrap();
        assert_eq!(daily.len(), 3, "3 daily buckets");

        // Every level's res dir must exist with a manifest + hot file.
        let manifests = walk_find(&cache_dir, &|n| n == "manifest.json");
        let mut res_secs: Vec<u64> = manifests
            .iter()
            .filter_map(|p| {
                p.parent()
                    .and_then(|d| d.file_name())
                    .and_then(|n| n.to_str())
                    .and_then(|n| n.strip_prefix("res"))
                    .and_then(|s| s.parse::<u64>().ok())
            })
            .collect();
        res_secs.sort_unstable();
        assert_eq!(
            res_secs,
            vec![3600, 21600, 86400],
            "cascade must materialize the 1h, 6h and 1d levels on disk"
        );
        let hots = walk_find(&cache_dir, &|n| n == "hot.parquet");
        assert_eq!(hots.len(), 3, "each level recomputes its own hot window");

        // The finest level aggregates the sources (source_digest == None, and
        // `sources` names their content); each coarser level records the finer
        // manifest digest it folded instead.
        for m_path in &manifests {
            let res_dir = m_path.parent().unwrap();
            let secs: u64 = res_dir
                .file_name()
                .and_then(|n| n.to_str())
                .and_then(|n| n.strip_prefix("res"))
                .and_then(|s| s.parse().ok())
                .unwrap();
            let m = crate::partial_aggregate_cache::read_segment_manifest(res_dir)
                .unwrap()
                .unwrap();
            if secs == 3600 {
                assert!(
                    m.source_digest.is_none(),
                    "finest level aggregates sources, not a finer level"
                );
                assert!(
                    !m.sources.is_empty(),
                    "finest level tracks the content of its live source versions"
                );
            } else {
                assert!(
                    m.source_digest.is_some(),
                    "coarse level {secs}s must record the finer digest it folded"
                );
            }
        }
    }

    fn range(min_us: i64, max_us: i64) -> crate::partial_aggregate_cache::SourceRange {
        crate::partial_aggregate_cache::SourceRange { min_us, max_us }
    }

    fn source_map(
        entries: &[(&str, crate::partial_aggregate_cache::SourceRange)],
    ) -> std::collections::BTreeMap<String, crate::partial_aggregate_cache::SourceRange> {
        entries
            .iter()
            .map(|(k, r)| ((*k).to_string(), *r))
            .collect()
    }

    /// The dirty point is driven by the SYMMETRIC difference of the source sets.
    /// A version that DISAPPEARED -- collapsed away or deleted -- invalidates the
    /// buckets it fed just as surely as a new one does, so keying only on
    /// additions would serve output still containing its rows.
    #[test]
    fn test_dirty_lo_us_covers_both_directions() {
        let a = range(1_000, 2_000);
        let b = range(5_000, 6_000);
        let c = range(9_000, 9_500);

        let before = source_map(&[("a", a), ("b", b)]);

        assert_eq!(
            dirty_lo_us(&before, &before),
            None,
            "unchanged: no dirty range"
        );

        // Pure append: only the new version's span is dirty.
        let appended = source_map(&[("a", a), ("b", b), ("c", c)]);
        assert_eq!(dirty_lo_us(&before, &appended), Some(9_000));

        // Removal: the vanished version's span is dirty even though nothing
        // was added.
        let removed = source_map(&[("a", a)]);
        assert_eq!(dirty_lo_us(&before, &removed), Some(5_000));

        // A collapse -- several versions replaced by one merged version with the
        // same content -- is dirty over the whole span it replaces, and no
        // further back.
        let collapsed = source_map(&[("merged", range(1_000, 6_000))]);
        assert_eq!(dirty_lo_us(&before, &collapsed), Some(1_000));

        // A version with no recorded range makes the dirty range unbounded, so
        // the build reads everything rather than pruning something it cannot
        // prove is unaffected.
        let unknown = source_map(&[
            ("a", a),
            ("b", b),
            ("c", crate::partial_aggregate_cache::SourceRange::UNKNOWN),
        ]);
        assert_eq!(dirty_lo_us(&before, &unknown), None);
    }

    /// Late data unseals: segments covering the dirty point are dropped and the
    /// watermark falls back to the bottom of the oldest one dropped, so the
    /// ordinary seal path recomputes those buckets from source.
    #[test]
    fn test_unseal_from_drops_segments_covering_the_dirty_point() {
        let seg = |name: &str, lo: Option<i64>, hi: i64| crate::partial_aggregate_cache::Segment {
            name: name.to_string(),
            lo_secs: lo,
            hi_secs: hi,
            digest: "d".to_string(),
            bytes: 100,
        };
        let base = crate::partial_aggregate_cache::SegmentManifest {
            format: crate::partial_aggregate_cache::SEALED_FORMAT.to_string(),
            sealed_hi_secs: Some(300),
            segments: vec![
                seg("seg-0", None, 100),
                seg("seg-1", Some(100), 200),
                seg("seg-2", Some(200), 300),
            ],
            hot_bytes: 7,
            ..Default::default()
        };
        let dir = std::path::Path::new("/tmp/unused");

        // Dirty above the watermark: nothing sealed is affected.
        let mut m = base.clone();
        assert!(unseal_from(&mut m, Some(400), dir).unwrap().is_empty());
        assert_eq!(m.segments.len(), 3);
        assert_eq!(m.sealed_hi_secs, Some(300));

        // Dirty inside the middle segment: it and everything after it are
        // dropped, and the watermark falls to that segment's bottom -- not to
        // the dirty point, because a segment is dropped whole.
        let mut m = base.clone();
        let dropped = unseal_from(&mut m, Some(150), dir).unwrap();
        assert_eq!(dropped.len(), 2, "seg-1 and seg-2");
        assert_eq!(m.segments.len(), 1);
        assert_eq!(m.sealed_hi_secs, Some(100));
        assert_eq!(m.hot_bytes, 207, "unsealed bytes are hot again");

        // An unbounded dirty range unseals everything.
        let mut m = base.clone();
        let dropped = unseal_from(&mut m, None, dir).unwrap();
        assert_eq!(dropped.len(), 3);
        assert!(m.segments.is_empty());
        assert_eq!(m.sealed_hi_secs, None);

        // A watermark advanced over an empty span records no segment file. The
        // watermark must still fall back to the dirty point, or the buckets
        // between them would be neither sealed nor recomputed -- silently lost.
        let mut m = crate::partial_aggregate_cache::SegmentManifest {
            sealed_hi_secs: Some(500),
            segments: vec![seg("seg-0", None, 100)],
            ..Default::default()
        };
        let dropped = unseal_from(&mut m, Some(300), dir).unwrap();
        assert!(dropped.is_empty(), "no segment covers [300, 500)");
        assert_eq!(m.sealed_hi_secs, Some(300));

        // The watermark this produces is exactly the dirty point, so the dirty
        // point MUST already be bucket-aligned -- see `floor_secs_to_bucket` and
        // the caller. An unaligned one would leave the bucket containing it in
        // neither a segment (they stop at the aligned edge below) nor the hot
        // window (it starts strictly at or above the watermark, because the read
        // filters on a bucket START), dropping that bucket and the very rows
        // that made it dirty.
        let interval = Duration::from_secs(100);
        let mut m = crate::partial_aggregate_cache::SegmentManifest {
            sealed_hi_secs: Some(500),
            segments: vec![seg("seg-0", None, 100)],
            ..Default::default()
        };
        let unaligned = 350;
        let _ = unseal_from(&mut m, Some(floor_secs_to_bucket(unaligned, interval)), dir).unwrap();
        assert_eq!(
            m.sealed_hi_secs,
            Some(300),
            "the watermark must fall to the START of the bucket holding the \
             dirty point, not to the dirty point itself"
        );
    }

    /// Watermarks are bucket boundaries; flooring must round toward -inf so it
    /// holds for pre-epoch times too.
    #[test]
    fn test_floor_secs_to_bucket_rounds_down() {
        let hour = Duration::from_secs(3600);
        assert_eq!(floor_secs_to_bucket(3600, hour), 3600, "already aligned");
        assert_eq!(floor_secs_to_bucket(3601, hour), 3600);
        assert_eq!(floor_secs_to_bucket(7199, hour), 3600);
        // Pre-epoch: -1s is in the bucket starting at -3600, not at 0.
        assert_eq!(floor_secs_to_bucket(-1, hour), -3600);
        assert_eq!(floor_secs_to_bucket(-3600, hour), -3600);
        // A zero interval cannot divide; pass the value through rather than panic.
        assert_eq!(floor_secs_to_bucket(42, Duration::from_secs(0)), 42);
    }

    /// Phase 3: non-nesting resolution sets are rejected so cascaded rollups can
    /// never silently miscompute a straddling bucket.
    #[test]
    fn test_non_nesting_resolutions_rejected() {
        // 90m is not an integer multiple of 60m, and 60m does not divide 90m.
        let err = parse_nesting_resolutions(&["1h".to_string(), "90m".to_string()]);
        assert!(err.is_err(), "non-nesting resolutions must be rejected");

        // Nesting sets are accepted and returned finest-first.
        let ok = parse_nesting_resolutions(&["1d".to_string(), "1h".to_string(), "6h".to_string()])
            .unwrap();
        assert_eq!(ok.first().copied(), Some(Duration::from_secs(3600)));
    }

    #[tokio::test]
    async fn test_rollup_replacement_invalidates_cached_aggregates() {
        use crate::factory::test_support::create_file_with_type;
        use arrow::array::Int64Array;
        use tinyfs::QueryableFile;

        let persistence = tinyfs::MemoryPersistence::default();
        let fs = tinyfs::FS::new(persistence.clone()).await.unwrap();
        let cache = tempfile::tempdir().unwrap();
        let mut config = cfg_with_aggs(vec![
            agg(AggregationType::Count, &["*"]),
            agg(AggregationType::Sum, &["temperature"]),
        ]);
        config.in_pattern = crate::Url::parse("csv:///readings.csv").unwrap();
        config.allowed_lateness = Some("0s".into());
        config.output_aliases = Some(HashMap::from([
            ("timestamp.count".into(), "views".into()),
            ("temperature.sum".into(), "total".into()),
        ]));

        async fn reduce(
            persistence: tinyfs::MemoryPersistence,
            config: &TemporalReduceConfig,
            cache_dir: Option<&std::path::Path>,
        ) -> Vec<(i64, i64, f64)> {
            let session = Arc::new(datafusion::prelude::SessionContext::new());
            _ = crate::register_tinyfs_object_store(&session, persistence.clone()).unwrap();
            let mut context = crate::ProviderContext::new(session.clone(), Arc::new(persistence));
            if let Some(cache_dir) = cache_dir {
                context = context.with_cache_dir(cache_dir.to_path_buf());
            }
            let file = TemporalReduceSqlFile::new_direct(
                config.clone(),
                Duration::from_secs(86400),
                config.in_pattern.path().to_owned(),
                config.in_pattern.to_string(),
                test_context(&context, FileID::root()),
            );
            let table = file
                .as_table_provider(FileID::root(), &context)
                .await
                .unwrap();
            _ = session.register_table("reduced", table).unwrap();
            let batches = session
                .sql(
                    "SELECT CAST(date_part('epoch', timestamp) AS BIGINT) AS t, views, total \
                     FROM reduced ORDER BY t",
                )
                .await
                .unwrap()
                .collect()
                .await
                .unwrap();
            let mut rows = Vec::new();
            for batch in batches {
                let timestamps = batch
                    .column(0)
                    .as_any()
                    .downcast_ref::<Int64Array>()
                    .unwrap();
                let counts = batch
                    .column(1)
                    .as_any()
                    .downcast_ref::<Int64Array>()
                    .unwrap();
                let sums = batch
                    .column(2)
                    .as_any()
                    .downcast_ref::<Float64Array>()
                    .unwrap();
                for row in 0..batch.num_rows() {
                    rows.push((timestamps.value(row), counts.value(row), sums.value(row)));
                }
            }
            rows
        }

        for (contents, expected) in [
            (
                "1970-01-02T00:00:00,10.0\n1970-01-02T01:00:00,20.0\n1970-01-05T00:00:00,50.0\n",
                vec![(86400, 2, 30.0), (345600, 1, 50.0)],
            ),
            (
                "1970-01-01T00:00:00,7.0\n1970-01-02T00:00:00,11.0\n1970-01-07T00:00:00,70.0\n",
                vec![(0, 1, 7.0), (86400, 1, 11.0), (518400, 1, 70.0)],
            ),
            ("1970-01-02T00:00:00,3.0\n", vec![(86400, 1, 3.0)]),
        ] {
            _ = create_file_with_type(
                &fs,
                "/readings.csv",
                format!("timestamp,temperature\n{contents}").into_bytes(),
                EntryType::FilePhysicalVersion,
            )
            .await
            .unwrap();
            assert_eq!(
                reduce(persistence.clone(), &config, Some(cache.path())).await,
                expected,
                "replacement must invalidate corrected, removed, and backfilled buckets"
            );
            assert_eq!(
                reduce(persistence.clone(), &config, None).await,
                expected,
                "cache availability must not change query membership"
            );
        }
    }

    /// A FilePhysicalSeries source appends disjoint deltas, so a later version
    /// carrying EARLIER timestamps (late / out-of-order data, e.g. a collector
    /// flushing a buffered sample after a newer one) must merge correctly rather
    /// than being refused. The overlap guard applies only to non-series sources;
    /// series versions are disjoint deltas and the GROUP BY time_bucket merge is
    /// order-independent.
    #[tokio::test]
    async fn test_rollup_series_tolerates_late_data() {
        let _ = env_logger::try_init();

        let persistence = tinyfs::MemoryPersistence::default();
        let fs = tinyfs::FS::new(persistence.clone())
            .await
            .expect("create FS");

        // Each appended version is a self-contained CSV (header + that day's
        // hourly rows); the format cache parses every series version
        // independently, so the deltas stay disjoint by timestamp.
        async fn append_day(root: &tinyfs::WD, path: &str, day: u32) {
            use tokio::io::AsyncWriteExt;
            let mut csv_data = String::from("timestamp,temperature\n");
            for hour in 0..24u32 {
                let ts = format!("1970-01-{:02}T{:02}:00:00", day, hour);
                // Encode the day into the value so per-day aggregates differ.
                let temp = 20.5 + hour as f64 + day as f64 * 100.0;
                csv_data.push_str(&format!("{},{}\n", ts, temp));
            }
            let mut w = root
                .async_writer_path_with_type(path, EntryType::FilePhysicalSeries)
                .await
                .unwrap();
            w.write_all(csv_data.as_bytes()).await.unwrap();
            w.flush().await.unwrap();
            w.shutdown().await.unwrap();
        }

        {
            let root = fs.root().await.unwrap();
            _ = root.create_dir_path("/ingest").await.unwrap();
            // Version 1: day 2. Version 2: day 1 -- earlier timestamps arriving
            // after a newer bucket was already sealed in version 1.
            append_day(&root, "/ingest/weather.csv", 2).await;
            append_day(&root, "/ingest/weather.csv", 1).await;
        }

        let config = TemporalReduceConfig {
            in_pattern: crate::Url::parse("csv:///ingest/weather.csv").unwrap(),
            out_pattern: "weather".to_string(),
            time_column: "timestamp".to_string(),
            group_by: Vec::new(),
            resolutions: vec!["1d".to_string()],
            aggregations: vec![
                agg(AggregationType::Avg, &["temperature"]),
                agg(AggregationType::Min, &["temperature"]),
                agg(AggregationType::Max, &["temperature"]),
            ],
            output_aliases: None,
            transforms: None,
            allowed_lateness: None,
            // Seal on every advance, as before the size gate existed: these
            // tests assert seal MECHANICS on datasets far under any real target.
            seal_target_bytes: Some(0),
            max_live_segments: None,
        };

        let tmp = tempfile::tempdir().unwrap();
        let cache_dir = tmp.path().to_path_buf();

        let session = Arc::new(datafusion::prelude::SessionContext::new());
        let _ = crate::register_tinyfs_object_store(&session, persistence.clone())
            .expect("register object store");
        let provider_context = crate::ProviderContext::new(session, Arc::new(persistence.clone()))
            .with_cache_dir(cache_dir.clone());

        let context = test_context(&provider_context, FileID::root());
        let temporal_dir = TemporalReduceDirectory::new(config, context).unwrap();
        let temporal_handle = temporal_dir.create_handle();

        let weather_node = temporal_handle.get("weather").await.unwrap().unwrap();
        let NodeType::Directory(weather_dir) = &weather_node.node_type else {
            panic!("expected directory");
        };
        let daily_node = weather_dir.get("res=1d.series").await.unwrap().unwrap();
        let file_id = daily_node.id;
        let NodeType::File(file_handle) = &daily_node.node_type else {
            panic!("expected file node");
        };
        let file_arc = file_handle.get_file().await;
        let file_guard = file_arc.lock().await;
        let queryable = file_guard.as_queryable().expect("queryable");
        let table_provider = queryable
            .as_table_provider(file_id, &provider_context)
            .await
            .expect("late series data must merge, not error");
        drop(file_guard);

        let ctx = &provider_context.datafusion_session;
        _ = ctx.register_table("reduced", table_provider).unwrap();
        let batches = ctx
            .sql(
                "SELECT \"temperature.avg\", \"temperature.min\", \"temperature.max\" \
                 FROM reduced ORDER BY timestamp",
            )
            .await
            .unwrap()
            .collect()
            .await
            .unwrap();

        let mut rows = Vec::new();
        for b in &batches {
            let col = |name: &str| {
                b.column_by_name(name)
                    .unwrap()
                    .as_any()
                    .downcast_ref::<Float64Array>()
                    .unwrap()
                    .clone()
            };
            let avg = col("temperature.avg");
            let min = col("temperature.min");
            let max = col("temperature.max");
            for i in 0..b.num_rows() {
                rows.push((avg.value(i), min.value(i), max.value(i)));
            }
        }

        // hours 0..23 -> mean hour 11.5, so avg = 120.5 + day*100 here is
        // 20.5 + 11.5 + day*100. Day 1 sorts first despite arriving last.
        assert_eq!(rows.len(), 2, "expected two daily buckets, got {:?}", rows);
        let approx = |a: f64, b: f64| (a - b).abs() < 1e-9;
        assert!(
            approx(rows[0].0, 132.0) && approx(rows[0].1, 120.5) && approx(rows[0].2, 143.5),
            "day 1 (late-arriving) aggregates wrong: {:?}",
            rows[0]
        );
        assert!(
            approx(rows[1].0, 232.0) && approx(rows[1].1, 220.5) && approx(rows[1].2, 243.5),
            "day 2 aggregates wrong: {:?}",
            rows[1]
        );
    }

    /// Merged-output cache across the three shapes of a rebuild: seed, APPEND a
    /// newer version, and BACKFILL one older than everything already built.
    ///
    /// The backfill is the point. It was a hard error suggesting `--rebuild`
    /// until segments were keyed by the bucket range they cover; now the
    /// segments holding the backfilled buckets are unsealed and recomputed, and
    /// the output is simply correct.
    #[tokio::test]
    async fn test_merged_cache_incremental_splice_append_and_backfill() {
        let _ = env_logger::try_init();

        let persistence = tinyfs::MemoryPersistence::default();
        let fs = tinyfs::FS::new(persistence.clone())
            .await
            .expect("create FS");

        async fn append_day(root: &tinyfs::WD, path: &str, day: u32) {
            use tokio::io::AsyncWriteExt;
            let mut csv = String::from("timestamp,temperature\n");
            for hour in 0..24u32 {
                let ts = format!("1970-01-{:02}T{:02}:00:00", day, hour);
                let temp = 20.5 + hour as f64 + day as f64 * 100.0;
                csv.push_str(&format!("{},{}\n", ts, temp));
            }
            let mut w = root
                .async_writer_path_with_type(path, EntryType::FilePhysicalSeries)
                .await
                .unwrap();
            w.write_all(csv.as_bytes()).await.unwrap();
            w.flush().await.unwrap();
            w.shutdown().await.unwrap();
        }

        {
            let root = fs.root().await.unwrap();
            _ = root.create_dir_path("/ingest").await.unwrap();
            // Version 1: day 2.
            append_day(&root, "/ingest/weather.csv", 2).await;
        }

        let config = || TemporalReduceConfig {
            in_pattern: crate::Url::parse("csv:///ingest/weather.csv").unwrap(),
            out_pattern: "weather".to_string(),
            time_column: "timestamp".to_string(),
            group_by: Vec::new(),
            resolutions: vec!["1d".to_string()],
            aggregations: vec![
                agg(AggregationType::Avg, &["temperature"]),
                agg(AggregationType::Min, &["temperature"]),
                agg(AggregationType::Max, &["temperature"]),
            ],
            output_aliases: None,
            transforms: None,
            allowed_lateness: None,
            // Seal on every advance, as before the size gate existed: these
            // tests assert seal MECHANICS on datasets far under any real target.
            seal_target_bytes: Some(0),
            max_live_segments: None,
        };

        let make_ctx = |cache: Option<std::path::PathBuf>| {
            let session = Arc::new(datafusion::prelude::SessionContext::new());
            let _ = crate::register_tinyfs_object_store(&session, persistence.clone())
                .expect("register object store");
            let ctx = crate::ProviderContext::new(session, Arc::new(persistence.clone()));
            match cache {
                Some(dir) => ctx.with_cache_dir(dir),
                None => ctx,
            }
        };

        async fn collect_daily(
            provider_context: &crate::ProviderContext,
            config: TemporalReduceConfig,
        ) -> (Vec<(f64, f64, f64)>, Option<tinyfs::ExportHint>) {
            let context = test_context(provider_context, FileID::root());
            let temporal_dir = TemporalReduceDirectory::new(config, context).unwrap();
            let temporal_handle = temporal_dir.create_handle();
            let weather_node = temporal_handle.get("weather").await.unwrap().unwrap();
            let NodeType::Directory(weather_dir) = &weather_node.node_type else {
                panic!("expected directory");
            };
            let daily_node = weather_dir.get("res=1d.series").await.unwrap().unwrap();
            let file_id = daily_node.id;
            let NodeType::File(file_handle) = &daily_node.node_type else {
                panic!("expected file node");
            };
            let file_arc = file_handle.get_file().await;
            let file_guard = file_arc.lock().await;
            let queryable = file_guard.as_queryable().expect("queryable");
            let table_provider = queryable
                .as_table_provider(file_id, provider_context)
                .await
                .expect("table provider");
            drop(file_guard);
            let hint = provider_context.get_export_hint(&file_id);
            let ctx = &provider_context.datafusion_session;
            _ = ctx.register_table("reduced", table_provider).unwrap();
            let batches = ctx
                .sql(
                    "SELECT \"temperature.avg\", \"temperature.min\", \"temperature.max\" \
                     FROM reduced ORDER BY timestamp",
                )
                .await
                .unwrap()
                .collect()
                .await
                .unwrap();
            let mut rows = Vec::new();
            for b in &batches {
                let col = |name: &str| {
                    b.column_by_name(name)
                        .unwrap()
                        .as_any()
                        .downcast_ref::<Float64Array>()
                        .unwrap()
                        .clone()
                };
                let avg = col("temperature.avg");
                let min = col("temperature.min");
                let max = col("temperature.max");
                for i in 0..b.num_rows() {
                    rows.push((avg.value(i), min.value(i), max.value(i)));
                }
            }
            (rows, hint)
        }

        let tmp = tempfile::tempdir().unwrap();
        let cache_dir = tmp.path().to_path_buf();
        let approx = |a: f64, b: f64| (a - b).abs() < 1e-9;

        // Build 1: only day 2 -> seeds the merged cache.
        let (rows1, hint1) = collect_daily(&make_ctx(Some(cache_dir.clone())), config()).await;
        assert_eq!(rows1.len(), 1, "one daily bucket after build 1");
        assert!(approx(rows1[0].0, 232.0), "day2 avg wrong: {:?}", rows1);
        // First build is a cache miss, so the export does a full deterministic write.
        let hint1 = hint1.expect("build 1 publishes an export hint");
        assert_eq!(
            hint1.change,
            tinyfs::ExportChange::Everything,
            "build 1 is a full rebuild"
        );

        // Build 2 (APPEND): add day 3 -> splice cached day2 prefix + fresh day3.
        {
            let root = fs.root().await.unwrap();
            append_day(&root, "/ingest/weather.csv", 3).await;
        }
        let (rows2, hint2) = collect_daily(&make_ctx(Some(cache_dir.clone())), config()).await;
        assert_eq!(
            rows2.len(),
            2,
            "append splice: two buckets, got {:?}",
            rows2
        );
        assert!(
            approx(rows2[0].0, 232.0) && approx(rows2[1].0, 332.0),
            "append splice values wrong: {:?}",
            rows2
        );
        // Append splice changes buckets from day 3 onward and publishes a new digest.
        let hint2 = hint2.expect("build 2 publishes an export hint");
        assert_ne!(
            hint1.digest, hint2.digest,
            "append changes the merged digest"
        );
        // The bounded change is derived from the event-time range tlogfs records on
        // each source version. MemoryPersistence records none, so every version
        // reports an unknown range and the dirty range is the whole axis -- the
        // export rewrites everything. Correct, merely unoptimized; `dirty_lo_us`
        // is unit-tested directly on known ranges. What matters here is that the
        // unknown case degrades to MORE work, never to stale output.
        assert!(
            hint2.change == tinyfs::ExportChange::Everything,
            "sources with no recorded event range must widen the dirty range, \
             not narrow it: {:?}",
            hint2.change
        );

        // Build 3 (BACKFILL): add day 1, older than everything already built and
        // potentially below the sealed watermark. This used to be a hard error
        // demanding --rebuild, because segments were keyed by the source versions
        // that produced them and there was no way to find which held day 1.
        // Segments are keyed by bucket range now, so the affected ones are simply
        // unsealed and recomputed.
        {
            let root = fs.root().await.unwrap();
            append_day(&root, "/ingest/weather.csv", 1).await;
        }
        let (rows3, hint3) = collect_daily(&make_ctx(Some(cache_dir.clone())), config()).await;
        assert_eq!(rows3.len(), 3, "backfill adds a bucket, got {:?}", rows3);
        assert!(
            approx(rows3[0].0, 132.0) && approx(rows3[1].0, 232.0) && approx(rows3[2].0, 332.0),
            "backfill values wrong (a double-count would inflate these): {:?}",
            rows3
        );
        let hint3 = hint3.expect("build 3 publishes an export hint");
        assert_ne!(hint2.digest, hint3.digest, "backfill changes the digest");
    }

    /// Regression: partials are shared by every resolution, so when a later
    /// build appends a source version the FIRST resolution read writes the new
    /// shared partial. A coarser resolution read afterward must still reflect
    /// the appended data. Before the coverage-based freshness check, the coarser
    /// resolution saw no partial written by its own invocation and served a
    /// stale merged cache, freezing coarse charts while the finest stayed fresh.
    #[tokio::test]
    async fn test_merged_cache_coarse_resolution_reflects_sibling_append() {
        let _ = env_logger::try_init();

        let persistence = tinyfs::MemoryPersistence::default();
        let fs = tinyfs::FS::new(persistence.clone())
            .await
            .expect("create FS");

        async fn append_day(root: &tinyfs::WD, path: &str, day: u32) {
            use tokio::io::AsyncWriteExt;
            let mut csv = String::from("timestamp,temperature\n");
            for hour in 0..24u32 {
                let ts = format!("1970-01-{:02}T{:02}:00:00", day, hour);
                let temp = 20.5 + hour as f64 + day as f64 * 100.0;
                csv.push_str(&format!("{},{}\n", ts, temp));
            }
            let mut w = root
                .async_writer_path_with_type(path, EntryType::FilePhysicalSeries)
                .await
                .unwrap();
            w.write_all(csv.as_bytes()).await.unwrap();
            w.flush().await.unwrap();
            w.shutdown().await.unwrap();
        }

        {
            let root = fs.root().await.unwrap();
            _ = root.create_dir_path("/ingest").await.unwrap();
            append_day(&root, "/ingest/weather.csv", 1).await;
        }

        let config = || TemporalReduceConfig {
            in_pattern: crate::Url::parse("csv:///ingest/weather.csv").unwrap(),
            out_pattern: "weather".to_string(),
            time_column: "timestamp".to_string(),
            group_by: Vec::new(),
            resolutions: vec!["1h".to_string(), "1d".to_string()],
            aggregations: vec![agg(AggregationType::Max, &["temperature"])],
            output_aliases: None,
            transforms: None,
            allowed_lateness: None,
            // Seal on every advance, as before the size gate existed: these
            // tests assert seal MECHANICS on datasets far under any real target.
            seal_target_bytes: Some(0),
            max_live_segments: None,
        };

        let make_ctx = |cache: std::path::PathBuf| {
            let session = Arc::new(datafusion::prelude::SessionContext::new());
            let _ = crate::register_tinyfs_object_store(&session, persistence.clone())
                .expect("register object store");
            crate::ProviderContext::new(session, Arc::new(persistence.clone()))
                .with_cache_dir(cache)
        };

        async fn collect_res(
            provider_context: &crate::ProviderContext,
            config: TemporalReduceConfig,
            res_file: &str,
        ) -> Vec<f64> {
            let context = test_context(provider_context, FileID::root());
            let temporal_dir = TemporalReduceDirectory::new(config, context).unwrap();
            let temporal_handle = temporal_dir.create_handle();
            let weather_node = temporal_handle.get("weather").await.unwrap().unwrap();
            let NodeType::Directory(weather_dir) = &weather_node.node_type else {
                panic!("expected directory");
            };
            let node = weather_dir.get(res_file).await.unwrap().unwrap();
            let file_id = node.id;
            let NodeType::File(file_handle) = &node.node_type else {
                panic!("expected file node");
            };
            let file_arc = file_handle.get_file().await;
            let file_guard = file_arc.lock().await;
            let queryable = file_guard.as_queryable().expect("queryable");
            let table_provider = queryable
                .as_table_provider(file_id, provider_context)
                .await
                .expect("table provider");
            drop(file_guard);
            let ctx = &provider_context.datafusion_session;
            let table = format!("t_{}", res_file.replace(['=', '.'], "_"));
            _ = ctx.register_table(&table, table_provider).unwrap();
            let batches = ctx
                .sql(&format!(
                    "SELECT \"temperature.max\" FROM {} ORDER BY timestamp",
                    table
                ))
                .await
                .unwrap()
                .collect()
                .await
                .unwrap();
            let mut rows = Vec::new();
            for b in &batches {
                let col = b
                    .column_by_name("temperature.max")
                    .unwrap()
                    .as_any()
                    .downcast_ref::<Float64Array>()
                    .unwrap()
                    .clone();
                for i in 0..b.num_rows() {
                    rows.push(col.value(i));
                }
            }
            rows
        }

        let tmp = tempfile::tempdir().unwrap();
        let cache_dir = tmp.path().to_path_buf();

        // Build 1: seed BOTH resolutions' merged caches with day 1 only.
        let daily1 = collect_res(&make_ctx(cache_dir.clone()), config(), "res=1d.series").await;
        let hourly1 = collect_res(&make_ctx(cache_dir.clone()), config(), "res=1h.series").await;
        assert_eq!(daily1.len(), 1, "one daily bucket after build 1");
        assert_eq!(hourly1.len(), 24, "24 hourly buckets after build 1");

        // Append day 2 as a new source version.
        {
            let root = fs.root().await.unwrap();
            append_day(&root, "/ingest/weather.csv", 2).await;
        }

        // Build 2: read the FINEST resolution first. This writes the new shared
        // finest partial and refreshes only the 1h merged cache.
        let ctx2 = make_ctx(cache_dir.clone());
        let hourly2 = collect_res(&ctx2, config(), "res=1h.series").await;
        assert_eq!(hourly2.len(), 48, "48 hourly buckets after append");

        // The COARSE resolution is read next. Its own invocation writes no
        // partial, yet it must reflect the appended day 2.
        let daily2 = collect_res(&ctx2, config(), "res=1d.series").await;
        assert_eq!(
            daily2.len(),
            2,
            "coarse resolution must reflect the sibling-written append, got {:?}",
            daily2
        );
        let approx = |a: f64, b: f64| (a - b).abs() < 1e-9;
        assert!(
            approx(daily2[0], 143.5) && approx(daily2[1], 243.5),
            "coarse daily max wrong after append: {:?}",
            daily2
        );
    }

    // ---- Phase 2 segment / allowed_lateness tests ---------------------

    async fn append_day_series(fs: &tinyfs::FS, path: &str, day: u32) {
        use tokio::io::AsyncWriteExt;
        let root = fs.root().await.unwrap();
        let mut csv = String::from("timestamp,temperature\n");
        for hour in 0..24u32 {
            let ts = format!("1970-01-{:02}T{:02}:00:00", day, hour);
            let temp = 20.5 + hour as f64 + day as f64 * 100.0;
            csv.push_str(&format!("{},{}\n", ts, temp));
        }
        let mut w = root
            .async_writer_path_with_type(path, EntryType::FilePhysicalSeries)
            .await
            .unwrap();
        w.write_all(csv.as_bytes()).await.unwrap();
        w.flush().await.unwrap();
        w.shutdown().await.unwrap();
    }

    /// Give the version just appended by [`append_day_series`] the event-time
    /// bounds tlogfs records on a real series version.
    ///
    /// `MemoryPersistence` records none, so `source_range` returns `UNKNOWN` for
    /// every version and `dirty_lo_us` is therefore always `None` -- "the dirty
    /// range reaches the beginning of time". That is safe (it degrades to
    /// reading everything) but it makes an append unseal the ENTIRE history, so
    /// a test built on the bare helper never accumulates more than one segment
    /// and can never reach compaction. Setting the bounds restores the partial
    /// unsealing the branch exists to provide.
    ///
    /// Only the latest version is touched, which is the one the append just
    /// created; earlier versions keep the bounds they were given.
    async fn set_day_bounds(fs: &tinyfs::FS, path: &str, day: u32) {
        let day_start_secs = i64::from(day - 1) * 86_400;
        let mut attrs = HashMap::new();
        _ = attrs.insert(
            "min_event_time".to_string(),
            (day_start_secs * 1_000_000).to_string(),
        );
        _ = attrs.insert(
            "max_event_time".to_string(),
            ((day_start_secs + 23 * 3600) * 1_000_000).to_string(),
        );
        let root = fs.root().await.unwrap();
        root.set_extended_attributes(path, attrs).await.unwrap();
    }

    fn lateness_config(lateness: Option<&str>) -> TemporalReduceConfig {
        TemporalReduceConfig {
            in_pattern: crate::Url::parse("csv:///ingest/weather.csv").unwrap(),
            out_pattern: "weather".to_string(),
            time_column: "timestamp".to_string(),
            group_by: Vec::new(),
            resolutions: vec!["1d".to_string()],
            // Max ALONE is invariant under both double-counting and dropping a
            // duplicate: max(x, x) == x. It cannot distinguish "every row was
            // read once" from "the sealed window was summed twice", which is
            // exactly how the original double-count survived review (see
            // testsuite 733, where the blind statistic was avg). Sum is carried
            // alongside it so these tests can assert a total.
            aggregations: vec![
                agg(AggregationType::Max, &["temperature"]),
                agg(AggregationType::Sum, &["temperature"]),
            ],
            output_aliases: None,
            transforms: None,
            allowed_lateness: lateness.map(str::to_string),
            // Seal on every advance, as before the size gate existed: these
            // tests assert seal MECHANICS on datasets far under any real target.
            seal_target_bytes: Some(0),
            max_live_segments: None,
        }
    }

    fn reduce_ctx(
        persistence: &tinyfs::MemoryPersistence,
        cache_dir: &std::path::Path,
    ) -> crate::ProviderContext {
        let session = Arc::new(datafusion::prelude::SessionContext::new());
        let _ = crate::register_tinyfs_object_store(&session, persistence.clone())
            .expect("register object store");
        crate::ProviderContext::new(session, Arc::new(persistence.clone()))
            .with_cache_dir(cache_dir.to_path_buf())
    }

    async fn daily_max(
        provider_context: &crate::ProviderContext,
        config: TemporalReduceConfig,
    ) -> Result<Vec<f64>, String> {
        let context = test_context(provider_context, FileID::root());
        let temporal_dir = TemporalReduceDirectory::new(config, context).unwrap();
        let temporal_handle = temporal_dir.create_handle();
        let weather_node = temporal_handle.get("weather").await.unwrap().unwrap();
        let NodeType::Directory(weather_dir) = &weather_node.node_type else {
            panic!("expected directory");
        };
        let daily_node = weather_dir.get("res=1d.series").await.unwrap().unwrap();
        let file_id = daily_node.id;
        let NodeType::File(file_handle) = &daily_node.node_type else {
            panic!("expected file node");
        };
        let file_arc = file_handle.get_file().await;
        let file_guard = file_arc.lock().await;
        let queryable = file_guard.as_queryable().expect("queryable");
        let table_provider = match queryable.as_table_provider(file_id, provider_context).await {
            Ok(p) => p,
            Err(e) => return Err(e.to_string()),
        };
        drop(file_guard);
        let ctx = &provider_context.datafusion_session;
        _ = ctx.register_table("reduced", table_provider).unwrap();
        let batches = ctx
            .sql("SELECT \"temperature.max\" FROM reduced ORDER BY timestamp")
            .await
            .unwrap()
            .collect()
            .await
            .unwrap();
        let mut rows = Vec::new();
        for b in &batches {
            let col = b
                .column_by_name("temperature.max")
                .unwrap()
                .as_any()
                .downcast_ref::<Float64Array>()
                .unwrap()
                .clone();
            for i in 0..b.num_rows() {
                rows.push(col.value(i));
            }
        }
        _ = ctx.deregister_table("reduced").unwrap();
        Ok(rows)
    }

    /// Each day appended by [`append_day_series`] holds 24 hourly rows of
    /// `20.5 + hour + day * 100`, so its total is `768 + 2400 * day`. A rollup
    /// that counted the day twice would report double this; one that dropped a
    /// segment would report less. Unlike the daily max, this moves.
    fn expected_day_sum(day: u32) -> f64 {
        768.0 + 2400.0 * f64::from(day)
    }

    /// Like [`daily_max`] but reads an arbitrary output column, for aggregations
    /// other than Max (e.g. verifying `temperature.avg` reconstructs at read).
    async fn daily_max_col(
        provider_context: &crate::ProviderContext,
        config: TemporalReduceConfig,
        column: &str,
    ) -> Result<Vec<f64>, String> {
        let context = test_context(provider_context, FileID::root());
        let temporal_dir = TemporalReduceDirectory::new(config, context).unwrap();
        let temporal_handle = temporal_dir.create_handle();
        let weather_node = temporal_handle.get("weather").await.unwrap().unwrap();
        let NodeType::Directory(weather_dir) = &weather_node.node_type else {
            panic!("expected directory");
        };
        let daily_node = weather_dir.get("res=1d.series").await.unwrap().unwrap();
        let file_id = daily_node.id;
        let NodeType::File(file_handle) = &daily_node.node_type else {
            panic!("expected file node");
        };
        let file_arc = file_handle.get_file().await;
        let file_guard = file_arc.lock().await;
        let queryable = file_guard.as_queryable().expect("queryable");
        let table_provider = match queryable.as_table_provider(file_id, provider_context).await {
            Ok(p) => p,
            Err(e) => return Err(e.to_string()),
        };
        drop(file_guard);
        let ctx = &provider_context.datafusion_session;
        _ = ctx.register_table("reduced", table_provider).unwrap();
        let batches = ctx
            .sql(&format!(
                "SELECT \"{column}\" FROM reduced ORDER BY timestamp"
            ))
            .await
            .unwrap()
            .collect()
            .await
            .unwrap();
        let mut rows = Vec::new();
        for b in &batches {
            let col = b
                .column_by_name(column)
                .unwrap()
                .as_any()
                .downcast_ref::<Float64Array>()
                .unwrap()
                .clone();
            for i in 0..b.num_rows() {
                rows.push(col.value(i));
            }
        }
        _ = ctx.deregister_table("reduced").unwrap();
        Ok(rows)
    }

    #[tokio::test]
    async fn otel_backfill_pivots_within_each_file_before_reducing() {
        use tokio::io::AsyncWriteExt;

        async fn append(
            root: &tinyfs::WD,
            path: &str,
            day: i64,
            received_day: Option<i64>,
            observations: &[(&str, f64)],
        ) {
            let mut writer = root
                .async_writer_path_with_type(path, EntryType::FilePhysicalSeries)
                .await
                .unwrap();
            let line = if observations.is_empty() {
                writer.set_exact_logical_attributes(
                    crate::format::oteljson::NO_POINTS_ATTRIBUTES
                        .as_bytes()
                        .to_vec(),
                );
                serde_json::json!({"resourceMetrics":[]})
            } else {
                let us = day * 86_400_000_000;
                let (field, unit, indexed_us) = match received_day {
                    Some(d) => ("received_at", "microseconds", d * 86_400_000_000),
                    None => ("timeUnixNano", "nanoseconds", us),
                };
                writer.set_temporal_metadata(indexed_us, indexed_us, field.to_owned());
                writer.set_exact_logical_attributes(if received_day.is_none() {
                    crate::format::oteljson::POINT_TIME_ATTRIBUTES
                        .as_bytes()
                        .to_vec()
                } else {
                    crate::format::temporal_log_attributes(field, unit)
                });
                let metrics: Vec<_> = observations
                    .iter()
                    .map(|(name, value)| {
                        serde_json::json!({"name":name, "gauge":{"dataPoints":[
                            {"timeUnixNano":(us * 1000).to_string(), "asDouble":value}
                        ]}})
                    })
                    .collect();
                serde_json::json!({"resourceMetrics":[{"scopeMetrics":[{"metrics":metrics}]}]})
            };
            writer
                .write_all(format!("{line}\n").as_bytes())
                .await
                .unwrap();
            writer.shutdown().await.unwrap();
        }

        let persistence = tinyfs::MemoryPersistence::default();
        let fs = Arc::new(tinyfs::FS::new(persistence.clone()).await.unwrap());
        let root = fs.root().await.unwrap();
        _ = root.create_dir_path("/ingest").await.unwrap();
        let a = "/ingest/a.json";
        let b = "/ingest/b.json";
        // a's first chunk has recorded bounds on a different axis. Pruning it
        // by received_at would silently discard its sparse metric on backfill.
        append(
            &root,
            a,
            2,
            Some(0),
            &[("temperature", 5.), ("scope.keep", 4.)],
        )
        .await;
        for (day, value) in [(1, 1.), (2, 100.), (3, 7.)] {
            append(
                &root,
                b,
                day,
                None,
                &[("temperature", value), ("scope.keep", 1.)],
            )
            .await;
        }
        let cache = tempfile::tempdir().unwrap();
        let ctx = || reduce_ctx(&persistence, cache.path());
        let mut config = lateness_config(Some("0s"));
        config.in_pattern = crate::Url::parse("oteljson:///ingest/*.json").unwrap();
        config.aggregations = vec![agg(AggregationType::Sum, &["temperature", "scope.keep"])];
        assert_eq!(
            daily_max_col(&ctx(), config.clone(), "temperature.sum")
                .await
                .unwrap(),
            [1., 105., 7.]
        );

        // A sparse correction to the already-sealed middle day. It overwrites
        // only a's temperature; both the other metric and file b must survive.
        append(&root, a, 2, None, &[]).await;
        append(
            &root,
            a,
            2,
            None,
            &[("temperature", 2.), ("__wt_order", 9.)],
        )
        .await;
        assert_eq!(
            daily_max_col(&ctx(), config.clone(), "temperature.sum")
                .await
                .unwrap(),
            [1., 102., 7.]
        );
        assert_eq!(
            daily_max_col(&ctx(), config, "scope.keep.sum")
                .await
                .unwrap(),
            [1., 5., 1.]
        );

        let session = datafusion::prelude::SessionContext::new();
        let mut reads = Vec::new();
        for provider in [
            crate::Provider::new(fs.clone()),
            crate::Provider::with_context(fs, Arc::new(ctx())),
        ] {
            let table = provider
                .create_provider_for_url("oteljson:///ingest/a.json", &session)
                .await
                .unwrap();
            let schema = table.schema();
            let batches = session.read_table(table).unwrap().collect().await.unwrap();
            reads.push(arrow::compute::concat_batches(&schema, &batches).unwrap());
        }
        assert_eq!(reads[0].num_rows(), 1);
        assert_eq!(
            reads[0], reads[1],
            "the cache must match the byte-stream pivot, including sparse metrics"
        );
    }

    #[tokio::test]
    async fn bounded_builtin_glob_preserves_columns_from_pruned_versions() {
        use arrow::array::{ArrayRef, Int64Array};
        use arrow::datatypes::{DataType, Field, Schema};
        use tinyfs::arrow::ParquetExt;

        let (fs, context) = create_test_environment().await;
        let root = fs.root().await.unwrap();
        let old = RecordBatch::try_new(
            Arc::new(Schema::new(vec![
                Field::new("timestamp", DataType::Int64, false),
                Field::new("retired", DataType::Int64, true),
            ])),
            vec![
                Arc::new(Int64Array::from(vec![1])),
                Arc::new(Int64Array::from(vec![42])),
            ],
        )
        .unwrap();
        _ = root
            .write_series_from_batch("/a.series", &old, Some("timestamp"))
            .await
            .unwrap();
        for (path, timestamp) in [("/a.series", 2), ("/b.series", 3)] {
            let batch = RecordBatch::try_from_iter([(
                "timestamp",
                Arc::new(Int64Array::from(vec![timestamp])) as ArrayRef,
            )])
            .unwrap();
            _ = root
                .write_series_from_batch(path, &batch, Some("timestamp"))
                .await
                .unwrap();
        }
        let ids = [
            root.get_node_path("/a.series").await.unwrap().id(),
            root.get_node_path("/b.series").await.unwrap().id(),
        ];
        let provider = builtin_source_provider(&context, &ids, Some(2))
            .await
            .unwrap();
        let batches = context
            .datafusion_session
            .read_table(provider)
            .unwrap()
            .select_columns(&["timestamp", "retired"])
            .unwrap()
            .sort(vec![col("timestamp").sort(true, true)])
            .unwrap()
            .collect()
            .await
            .unwrap();
        let batch = arrow::compute::concat_batches(&batches[0].schema(), &batches).unwrap();
        assert_eq!(batch.num_rows(), 2);
        assert_eq!(
            batch
                .column(0)
                .as_any()
                .downcast_ref::<Int64Array>()
                .unwrap()
                .values()
                .as_ref(),
            &[2, 3]
        );
        assert_eq!(batch.column(1).null_count(), 2);
    }

    /// Two live appends must contribute twice, regardless of whether the
    /// backend reports a per-chunk or cumulative hash.
    #[tokio::test]
    async fn test_identical_content_appended_twice_is_not_mistaken_for_no_change() {
        let _ = env_logger::try_init();
        let persistence = tinyfs::MemoryPersistence::default();
        let fs = tinyfs::FS::new(persistence.clone()).await.unwrap();
        {
            let root = fs.root().await.unwrap();
            _ = root.create_dir_path("/ingest").await.unwrap();
        }
        let tmp = tempfile::tempdir().unwrap();
        let cache_dir = tmp.path().to_path_buf();

        // Build 1: one copy of day 5.
        append_day_series(&fs, "/ingest/weather.csv", 5).await;
        let first = daily_max_col(
            &reduce_ctx(&persistence, &cache_dir),
            lateness_config(Some("0s")),
            "temperature.sum",
        )
        .await
        .unwrap();
        assert_eq!(first.len(), 1, "one daily bucket, got {:?}", first);
        let approx = |a: f64, b: f64| (a - b).abs() < 1e-6;
        assert!(
            approx(first[0], expected_day_sum(5)),
            "seed sum wrong: {:?}",
            first
        );

        // Append the SAME bytes again: a second live version, identical content,
        // identical blake3, identical recorded event range.
        append_day_series(&fs, "/ingest/weather.csv", 5).await;

        // Build 2 must see a change. Max would hide this entirely
        // (max(x, x) == x); only an additive statistic can tell.
        let second = daily_max_col(
            &reduce_ctx(&persistence, &cache_dir),
            lateness_config(Some("0s")),
            "temperature.sum",
        )
        .await
        .unwrap();
        assert_eq!(second.len(), 1, "still one daily bucket, got {:?}", second);
        assert!(
            approx(second[0], 2.0 * expected_day_sum(5)),
            "a second live version with identical content is a real append and \
             must be counted: got {:?}, want {}",
            second,
            2.0 * expected_day_sum(5)
        );
    }

    /// The rollup aborts rather than aggregate a source set that is missing a
    /// live version's sidecar.
    ///
    /// The condition is a lost race with cache reconciliation, so a single build
    /// cannot produce it: `cache_url_contents` writes a sidecar for every selected
    /// version before the read. That unreachability is why this is tested at the
    /// check rather than through a build -- the alternative is no coverage at
    /// all for a guard whose whole value is preventing a permanent undercount.
    ///
    /// Built through `glob_cached_set_bounded`, the same constructor the build
    /// uses, so the sidecar naming and the retention filter are exercised too:
    /// a hand-built `CachedSet` would prove only that the `if` works.
    #[test]
    fn a_source_set_missing_a_live_sidecar_aborts_the_build() {
        let tmp = tempfile::tempdir().unwrap();
        let cache_dir = tmp.path().to_path_buf();
        let node_id = tinyfs::NodeID::new("00000000-0000-7000-8000-00000000002a".to_string());

        let mk = |v: u64, hash: &str| tinyfs::FileVersionInfo {
            version: v,
            timestamp: 1_700_000_000_000_000,
            size: 128,
            blake3: Some(hash.to_string()),
            entry_type: EntryType::FilePhysicalSeries,
            extended_metadata: None,
        };
        let versions = vec![mk(1, "aaa"), mk(2, "bbb")];
        let nodes = vec![(node_id, versions.clone())];

        // Both live versions cached: the ordinary state, and the build proceeds.
        for v in &versions {
            let p = crate::format_cache::cache_version_path(&cache_dir, "csv", &node_id, v);
            std::fs::create_dir_all(p.parent().unwrap()).unwrap();
            std::fs::write(&p, b"parquet").unwrap();
        }
        let set = bounded_source_set(&cache_dir, "csv", &nodes, None);
        assert_eq!(set.files().len(), 2, "both sidecars are present");
        assert!(
            require_complete_coverage(&set).is_ok(),
            "a fully cached source set must not abort"
        );

        // A concurrent reconciler deletes one, mid-read.
        let gone =
            crate::format_cache::cache_version_path(&cache_dir, "csv", &node_id, &versions[1]);
        std::fs::remove_file(&gone).unwrap();

        let set = bounded_source_set(&cache_dir, "csv", &nodes, None);
        assert_eq!(
            set.files().len(),
            1,
            "the surviving sidecar would still aggregate -- silently, and short \
             by one version"
        );
        let err = require_complete_coverage(&set)
            .expect_err("a live version with no sidecar must abort, not undercount");
        let msg = err.to_string();
        assert!(
            msg.contains("no cached"),
            "message must say what is wrong: {msg}"
        );
        assert!(
            msg.contains(&gone.display().to_string()),
            "message must name the missing sidecar: {msg}"
        );
        assert!(
            msg.contains("re-run"),
            "the operator must be told this is retryable, not a data error: {msg}"
        );
    }

    fn walk_find(dir: &std::path::Path, pred: &dyn Fn(&str) -> bool) -> Vec<std::path::PathBuf> {
        let mut out = Vec::new();
        let Ok(entries) = std::fs::read_dir(dir) else {
            return out;
        };
        for entry in entries.flatten() {
            let path = entry.path();
            if path.is_dir() {
                out.extend(walk_find(&path, pred));
            } else if let Some(name) = path.file_name().and_then(|n| n.to_str())
                && pred(name)
            {
                out.push(path);
            }
        }
        out
    }

    /// Phase 3 step 1 invariant: segment + hot files store the *mergeable
    /// partials* (`__p_*`: sum/count/min/max), not the reconstructed output
    /// columns. This is what makes a segment associatively foldable (so a coarser
    /// resolution can later be built from a finer one without corrupting `Avg`),
    /// while consumers still read reconstructed output via the read-time view.
    #[tokio::test]
    async fn test_sealed_runs_store_partials_not_output() {
        let _ = env_logger::try_init();
        let persistence = tinyfs::MemoryPersistence::default();
        let fs = tinyfs::FS::new(persistence.clone()).await.unwrap();
        {
            let root = fs.root().await.unwrap();
            _ = root.create_dir_path("/ingest").await.unwrap();
        }
        let tmp = tempfile::tempdir().unwrap();
        let cache_dir = tmp.path().to_path_buf();

        // An Avg aggregation is the discriminating case: reconstructed `avg` is
        // not foldable, but the stored sum+count partials are.
        let config = || TemporalReduceConfig {
            in_pattern: crate::Url::parse("csv:///ingest/weather.csv").unwrap(),
            out_pattern: "weather".to_string(),
            time_column: "timestamp".to_string(),
            group_by: Vec::new(),
            resolutions: vec!["1d".to_string()],
            aggregations: vec![agg(AggregationType::Avg, &["temperature"])],
            output_aliases: None,
            transforms: None,
            allowed_lateness: Some("1d".to_string()),
            // Seal on every advance, as before the size gate existed: these
            // tests assert seal MECHANICS on datasets far under any real target.
            seal_target_bytes: Some(0),
            max_live_segments: None,
        };

        // Grow history so the watermark advances and buckets seal into segments.
        for day in 1..=4u32 {
            append_day_series(&fs, "/ingest/weather.csv", day).await;
            let context = test_context(&reduce_ctx(&persistence, &cache_dir), FileID::root());
            let temporal_dir = TemporalReduceDirectory::new(config(), context).unwrap();
            let temporal_handle = temporal_dir.create_handle();
            let weather_node = temporal_handle.get("weather").await.unwrap().unwrap();
            let NodeType::Directory(weather_dir) = &weather_node.node_type else {
                panic!("expected directory");
            };
            let daily_node = weather_dir.get("res=1d.series").await.unwrap().unwrap();
            let file_id = daily_node.id;
            let NodeType::File(file_handle) = &daily_node.node_type else {
                panic!("expected file node");
            };
            let file_arc = file_handle.get_file().await;
            let file_guard = file_arc.lock().await;
            let queryable = file_guard.as_queryable().expect("queryable");
            let pctx = reduce_ctx(&persistence, &cache_dir);
            // Rebuild against a fresh cache_dir-backed context each iteration.
            let _ = queryable.as_table_provider(file_id, &pctx).await;
        }

        let segs = walk_find(&cache_dir, &|n| {
            n.starts_with("seg-") && n.ends_with(".parquet")
        });
        assert!(!segs.is_empty(), "expected at least one segment file");

        // Inspect the on-disk schema of a segment file.
        let inspect = datafusion::prelude::SessionContext::new();
        inspect
            .register_parquet(
                "seg",
                segs[0].to_string_lossy().as_ref(),
                datafusion::prelude::ParquetReadOptions::default(),
            )
            .await
            .unwrap();
        let schema = inspect.table("seg").await.unwrap().schema().clone();
        let cols: Vec<String> = schema.fields().iter().map(|f| f.name().clone()).collect();

        assert!(
            cols.iter().any(|c| c == "timestamp"),
            "segment must carry the timestamp column, got {cols:?}"
        );
        assert!(
            cols.iter().any(|c| c.starts_with("__p_sum_")),
            "segment must store the sum partial, got {cols:?}"
        );
        assert!(
            cols.iter().any(|c| c.starts_with("__p_count_")),
            "segment must store the count partial, got {cols:?}"
        );
        assert!(
            !cols.iter().any(|c| c == "temperature.avg"),
            "segment must NOT store the reconstructed output column, got {cols:?}"
        );

        // And the read-time view still reconstructs the output column correctly.
        let rows = daily_max_col(
            &reduce_ctx(&persistence, &cache_dir),
            config(),
            "temperature.avg",
        )
        .await
        .unwrap();
        let approx = |a: f64, b: f64| (a - b).abs() < 1e-9;
        assert_eq!(rows.len(), 4);
        for (i, day) in (1..=4u32).enumerate() {
            // Daily mean of temps 20.5+hour+day*100 over hours 0..24.
            let expected = 20.5 + 11.5 + day as f64 * 100.0;
            assert!(approx(rows[i], expected), "day {day} avg wrong: {rows:?}");
        }
    }

    /// As history grows by append-only versions, the watermark advances and
    /// output buckets that fall out of the allowed_lateness window are frozen
    /// into immutable `seg-*.parquet` files; the query output still spans all
    /// days. This is the mechanism that bounds per-build memory to the hot
    /// window instead of all history.
    #[tokio::test]
    async fn test_sealed_runs_advance_as_history_grows() {
        let _ = env_logger::try_init();
        let persistence = tinyfs::MemoryPersistence::default();
        let fs = tinyfs::FS::new(persistence.clone()).await.unwrap();
        {
            let root = fs.root().await.unwrap();
            _ = root.create_dir_path("/ingest").await.unwrap();
        }
        let tmp = tempfile::tempdir().unwrap();
        let cache_dir = tmp.path().to_path_buf();

        // Append days 1..=4 as successive newer versions, rebuilding each time.
        for day in 1..=4u32 {
            append_day_series(&fs, "/ingest/weather.csv", day).await;
            let rows = daily_max(
                &reduce_ctx(&persistence, &cache_dir),
                lateness_config(Some("1d")),
            )
            .await
            .expect("append within lateness window must succeed");
            assert_eq!(rows.len(), day as usize, "day {day}: one bucket per day");
        }

        // The watermark (data_hi - 1d) has advanced past the earliest days, so
        // at least one segment file must exist on disk.
        let segs = walk_find(&cache_dir, &|n| {
            n.starts_with("seg-") && n.ends_with(".parquet")
        });
        assert!(
            !segs.is_empty(),
            "expected segment files after history advanced, found none under {}",
            cache_dir.display()
        );
        // A hot file and a manifest must also be present.
        let hots = walk_find(&cache_dir, &|n| n == "hot.parquet");
        assert!(!hots.is_empty(), "expected a hot.parquet");
        let manifests = walk_find(&cache_dir, &|n| n == "manifest.json");
        assert_eq!(manifests.len(), 1, "one manifest for the single resolution");

        // Final output still spans all four days with correct maxima.
        let rows = daily_max(
            &reduce_ctx(&persistence, &cache_dir),
            lateness_config(Some("1d")),
        )
        .await
        .unwrap();
        let approx = |a: f64, b: f64| (a - b).abs() < 1e-9;
        assert_eq!(rows.len(), 4);
        for (i, day) in (1..=4u32).enumerate() {
            assert!(
                approx(rows[i], 43.5 + day as f64 * 100.0),
                "day {day} max wrong: {:?}",
                rows
            );
        }
    }

    /// A seal whose frozen span turns out to hold no buckets must advance the
    /// watermark without leaving anything behind.
    ///
    /// The span `[sealed_hi, wm)` is chosen from the watermark alone, before
    /// anything knows whether it contains data, so the seal writes a candidate
    /// Parquet and only then learns it produced zero rows. This is routine, not
    /// exotic: on a first build `sealed_hi` is `None` and `wm` is the newest
    /// bucket, so a source whose data all sits in that newest bucket freezes an
    /// empty span every time.
    ///
    /// Three things have to happen together, and each fails differently:
    ///  - the candidate file is deleted, or it is an orphan -- unnamed by any
    ///    manifest, so no later build will ever clean it up;
    ///  - `next_seq` does not advance, so sequence numbers track real segments;
    ///  - `sealed_hi` DOES advance to `wm`, or the same empty span is re-frozen
    ///    and re-discarded on every subsequent build.
    #[tokio::test]
    async fn a_seal_that_freezes_no_rows_records_no_segment_and_leaves_no_file() {
        let _ = env_logger::try_init();
        let persistence = tinyfs::MemoryPersistence::default();
        let fs = tinyfs::FS::new(persistence.clone()).await.unwrap();
        {
            let root = fs.root().await.unwrap();
            _ = root.create_dir_path("/ingest").await.unwrap();
        }
        let tmp = tempfile::tempdir().unwrap();
        let cache_dir = tmp.path().to_path_buf();

        // A single day, so the newest bucket IS the only bucket. With zero
        // lateness the watermark lands on it, and the frozen span below it --
        // everything before day 1 -- is empty.
        append_day_series(&fs, "/ingest/weather.csv", 1).await;
        let rows = daily_max(
            &reduce_ctx(&persistence, &cache_dir),
            lateness_config(Some("0s")),
        )
        .await
        .unwrap();
        assert_eq!(
            rows.len(),
            1,
            "the one day still reads back, got {:?}",
            rows
        );

        let manifests = walk_find(&cache_dir, &|n| n == "manifest.json");
        assert_eq!(manifests.len(), 1, "one manifest for the single resolution");
        let m: crate::partial_aggregate_cache::SegmentManifest =
            serde_json::from_slice(&std::fs::read(&manifests[0]).unwrap()).unwrap();

        assert!(
            m.sealed_hi_secs.is_some(),
            "the watermark must advance past the empty span, or every later \
             build re-freezes and re-discards it"
        );
        assert!(
            m.segments.is_empty(),
            "an empty span must not be recorded as a segment: {:?}",
            m.segments
        );
        assert_eq!(
            m.next_seq, 0,
            "a discarded candidate must not consume a sequence number"
        );
        let segs = walk_find(&cache_dir, &|n| {
            n.starts_with("seg-") && n.ends_with(".parquet")
        });
        assert!(
            segs.is_empty(),
            "the zero-row candidate was left on disk as an orphan; no manifest \
             names it, so nothing will ever delete it: {segs:?}"
        );

        // The layout stays usable: a later append seals normally on top of the
        // watermark the empty seal advanced.
        append_day_series(&fs, "/ingest/weather.csv", 2).await;
        let rows = daily_max(
            &reduce_ctx(&persistence, &cache_dir),
            lateness_config(Some("0s")),
        )
        .await
        .unwrap();
        let approx = |a: f64, b: f64| (a - b).abs() < 1e-9;
        assert_eq!(rows.len(), 2, "both days, got {:?}", rows);
        assert!(
            approx(rows[0], 143.5) && approx(rows[1], 243.5),
            "values wrong after sealing on top of an empty span: {:?}",
            rows
        );
    }

    /// Compaction bounds the number of live segment files, and the merged segments
    /// answer exactly what the originals did.
    ///
    /// Seals on every advance and sets a tiny backstop so that many small segments
    /// accumulate and the ragged-input path fires -- the situation a real pond
    /// reaches over months, reproduced in a few dozen buckets. Without
    /// compaction the segment count grows forever and every query opens all of them.
    ///
    /// The load-bearing assertion is not the file count but the VALUES: merging
    /// partials is associative, so folding a window of segments into one must give
    /// bit-for-bit the same answer as leaving them apart. If it did not, the
    /// symptom would be a silently wrong aggregate, which is why the check is on
    /// every day's maximum rather than on the shape of the cache.
    ///
    /// Each append is given real event-time bounds ([`set_day_bounds`]). Without
    /// them the dirty range is unbounded, every append unseals the whole
    /// history, and the cache never holds two segments at once -- so nothing
    /// reaches compaction and this test asserts nothing about it.
    #[tokio::test]
    async fn compaction_bounds_segment_count_without_changing_answers() {
        let _ = env_logger::try_init();
        let persistence = tinyfs::MemoryPersistence::default();
        let fs = tinyfs::FS::new(persistence.clone()).await.unwrap();
        {
            let root = fs.root().await.unwrap();
            _ = root.create_dir_path("/ingest").await.unwrap();
        }
        let tmp = tempfile::tempdir().unwrap();
        let cache_dir = tmp.path().to_path_buf();

        const DAYS: u32 = 16;
        let compacting = || {
            let mut c = lateness_config(Some("1d"));
            c.seal_target_bytes = Some(0); // seal on every advance
            c.max_live_segments = Some(2); // force the backstop constantly
            c
        };

        for day in 1..=DAYS {
            append_day_series(&fs, "/ingest/weather.csv", day).await;
            set_day_bounds(&fs, "/ingest/weather.csv", day).await;
            let rows = daily_max(&reduce_ctx(&persistence, &cache_dir), compacting())
                .await
                .expect("append within lateness window must succeed");
            assert_eq!(rows.len(), day as usize, "day {day}: one bucket per day");
        }

        // Every day is still answered correctly after repeated merges.
        let rows = daily_max(&reduce_ctx(&persistence, &cache_dir), compacting())
            .await
            .unwrap();
        let approx = |a: f64, b: f64| (a - b).abs() < 1e-9;
        assert_eq!(rows.len(), DAYS as usize, "all days survive compaction");
        for (i, day) in (1..=DAYS).enumerate() {
            assert!(
                approx(rows[i], 43.5 + f64::from(day) * 100.0),
                "day {day} max wrong after compaction: {rows:?}"
            );
        }

        // The load-bearing assertion: a merge that duplicated or dropped rows
        // leaves the daily max untouched but moves the daily sum.
        let sums = daily_max_col(
            &reduce_ctx(&persistence, &cache_dir),
            compacting(),
            "temperature.sum",
        )
        .await
        .unwrap();
        assert_eq!(
            sums.len(),
            DAYS as usize,
            "one sum per day after compaction"
        );
        for (i, day) in (1..=DAYS).enumerate() {
            assert!(
                approx(sums[i], expected_day_sum(day)),
                "day {day} sum wrong after compaction (double-counted or dropped): \
                 got {}, want {}",
                sums[i],
                expected_day_sum(day)
            );
        }

        // The segment count is bounded well below one-per-sealed-advance.
        let manifests = walk_find(&cache_dir, &|n| n == "manifest.json");
        assert_eq!(manifests.len(), 1, "one manifest for the single resolution");
        let m: Value = serde_json::from_slice(&std::fs::read(&manifests[0]).unwrap()).unwrap();
        let live = m["segments"].as_array().expect("segments array").len();
        // Tight on purpose: the backstop merges until the count is back within
        // max_live_segments, so anything above it means compaction did not run to
        // completion. A loose bound like `live < DAYS` would pass even with
        // compaction disabled entirely, since sealing alone yields one run per
        // day -- which is exactly the growth this phase exists to stop.
        //
        // Equality, not `<=`, and for a second reason. This test used to be
        // vacuous: without per-version event-time bounds every append unsealed
        // the whole history, so the cache never held two segments at once,
        // choose_merge_window always returned None, and the count was 1 for a
        // reason that had nothing to do with compaction -- a `panic!` at the top
        // of the merge did not fire anywhere in the provider suite. Landing
        // exactly ON the limit is the fingerprint of accumulate-then-merge;
        // landing below it means the segments never accumulated at all.
        assert_eq!(
            live, 2,
            "compaction left {live} runs; max_live_segments was 2 (after {DAYS} days). \
             Fewer than 2 means segments never accumulated and the merge never ran."
        );

        // Superseded inputs were actually deleted, not merely unlinked from the
        // manifest -- otherwise compaction would trade read cost for unbounded
        // disk. Every segment file on disk must be one the manifest names.
        let named: std::collections::BTreeSet<String> = m["segments"]
            .as_array()
            .unwrap()
            .iter()
            .map(|r| r["name"].as_str().unwrap().to_string())
            .collect();
        let on_disk = walk_find(&cache_dir, &|n| {
            n.starts_with("seg-") && n.ends_with(".parquet")
        });
        for f in &on_disk {
            let n = f.file_name().unwrap().to_str().unwrap();
            assert!(named.contains(n), "orphaned run left on disk: {n}");
        }
        assert_eq!(on_disk.len(), live, "disk and manifest must agree");
    }

    /// Sparse output must seal after one day of eligible backlog, without
    /// changing results or making older buckets immune to late correction.
    #[tokio::test]
    async fn sparse_data_seals_daily_and_preserves_late_correction() {
        let _ = env_logger::try_init();
        let persistence = tinyfs::MemoryPersistence::default();
        let fs = tinyfs::FS::new(persistence.clone()).await.unwrap();
        {
            let root = fs.root().await.unwrap();
            _ = root.create_dir_path("/ingest").await.unwrap();
        }
        let tmp = tempfile::tempdir().unwrap();
        let cache_dir = tmp.path().to_path_buf();

        // Same shape as the mechanics test, but leaving seal_target_bytes unset
        // so the real default (SEAL_TARGET_BYTES) applies.
        let default_target = || {
            let mut c = lateness_config(Some("1d"));
            c.seal_target_bytes = None;
            c
        };

        for day in 1..=4u32 {
            append_day_series(&fs, "/ingest/weather.csv", day).await;
            set_day_bounds(&fs, "/ingest/weather.csv", day).await;
            let rows = daily_max(&reduce_ctx(&persistence, &cache_dir), default_target())
                .await
                .expect("append within lateness window must succeed");
            assert_eq!(rows.len(), day as usize, "day {day}: one bucket per day");
            let manifests = walk_find(&cache_dir, &|n| n == "manifest.json");
            assert_eq!(manifests.len(), 1);
            let manifest: crate::partial_aggregate_cache::SegmentManifest =
                serde_json::from_slice(&std::fs::read(&manifests[0]).unwrap()).unwrap();
            if day < 3 {
                assert!(
                    manifest.segments.is_empty(),
                    "no day of sealable backlog yet"
                );
            } else {
                assert_eq!(
                    manifest.sealed_hi_secs,
                    Some(i64::from(day - 2) * 86_400),
                    "sparse history must not wait weeks to seal"
                );
            }
        }

        let segs = walk_find(&cache_dir, &|n| {
            n.starts_with("seg-") && n.ends_with(".parquet")
        });
        assert!(
            !segs.is_empty(),
            "the age trigger must seal below the byte target"
        );

        let rows = daily_max(&reduce_ctx(&persistence, &cache_dir), default_target())
            .await
            .unwrap();
        let approx = |a: f64, b: f64| (a - b).abs() < 1e-9;
        assert_eq!(
            rows.len(),
            4,
            "sealed and hot results must retain all four days"
        );
        for (i, day) in (1..=4u32).enumerate() {
            assert!(
                approx(rows[i], 43.5 + day as f64 * 100.0),
                "day {day} max wrong: {rows:?}"
            );
        }

        let sums = daily_max_col(
            &reduce_ctx(&persistence, &cache_dir),
            default_target(),
            "temperature.sum",
        )
        .await
        .unwrap();
        for (i, day) in (1..=4u32).enumerate() {
            assert!(
                approx(sums[i], 768.0 + day as f64 * 2400.0),
                "day {day} was lost or counted twice: {sums:?}"
            );
        }

        let manifests = walk_find(&cache_dir, &|n| n == "manifest.json");
        assert_eq!(manifests.len(), 1, "one manifest for the single resolution");
        let m: Value = serde_json::from_slice(&std::fs::read(&manifests[0]).unwrap()).unwrap();
        assert!(!m["segments"].as_array().unwrap().is_empty());

        // The gate's INPUT must be the real size of hot, not a placeholder.
        // Everything above here is equally satisfied by hot_bytes == 0, which is
        // what a swallowed stat error used to record: the gate would then block
        // every seal forever and the hot window would grow without bound, with
        // this test still green. Pin the recorded value against the file.
        let hots = walk_find(&cache_dir, &|n| n == "hot.parquet");
        assert_eq!(hots.len(), 1, "one hot file for the single resolution");
        let on_disk = std::fs::metadata(&hots[0]).unwrap().len();
        assert!(on_disk > 0, "hot.parquet must retain the recent window");
        assert_eq!(
            m["hot_bytes"].as_u64(),
            Some(on_disk),
            "manifest must record the hot file's actual size: {m}"
        );
        assert!(
            on_disk < crate::partial_aggregate_cache::SEAL_TARGET_BYTES,
            "the premise of this test is that hot is under the seal target"
        );

        {
            use tokio::io::AsyncWriteExt;
            let root = fs.root().await.unwrap();
            let mut writer = root
                .async_writer_path_with_type("/ingest/weather.csv", EntryType::FilePhysicalSeries)
                .await
                .unwrap();
            writer
                .write_all(b"timestamp,temperature\n1970-01-01T12:30:00,999.0\n")
                .await
                .unwrap();
            writer.shutdown().await.unwrap();
            root.set_extended_attributes(
                "/ingest/weather.csv",
                HashMap::from([
                    ("min_event_time".to_owned(), "45000000000".to_owned()),
                    ("max_event_time".to_owned(), "45000000000".to_owned()),
                ]),
            )
            .await
            .unwrap();
        }
        let corrected = daily_max(&reduce_ctx(&persistence, &cache_dir), default_target())
            .await
            .unwrap();
        assert_eq!(corrected.len(), 4);
        assert!(
            approx(corrected[0], 999.0),
            "sealed day was not repaired: {corrected:?}"
        );
        let corrected_sums = daily_max_col(
            &reduce_ctx(&persistence, &cache_dir),
            default_target(),
            "temperature.sum",
        )
        .await
        .unwrap();
        assert!(approx(corrected_sums[0], sums[0] + 999.0));
        assert_eq!(&corrected_sums[1..], &sums[1..]);
    }

    /// A backfill that lands INSIDE the allowed_lateness window (nothing older
    /// than it has been sealed yet) is accepted and merged, in contrast to the
    /// beyond-window backfill that hard-fails. Here a generous 10-day window
    /// keeps everything hot, so day 1 arriving last still merges cleanly.
    #[tokio::test]
    async fn test_within_window_backfill_succeeds() {
        let _ = env_logger::try_init();
        let persistence = tinyfs::MemoryPersistence::default();
        let fs = tinyfs::FS::new(persistence.clone()).await.unwrap();
        {
            let root = fs.root().await.unwrap();
            _ = root.create_dir_path("/ingest").await.unwrap();
        }
        let tmp = tempfile::tempdir().unwrap();
        let cache_dir = tmp.path().to_path_buf();

        // Seed with day 5, then backfill day 1 (four days earlier) under a
        // 10-day lateness window: the watermark is far below day 1, so nothing
        // is sealed and the backfill is within the hot window.
        append_day_series(&fs, "/ingest/weather.csv", 5).await;
        let r1 = daily_max(
            &reduce_ctx(&persistence, &cache_dir),
            lateness_config(Some("10d")),
        )
        .await
        .unwrap();
        assert_eq!(r1.len(), 1);

        append_day_series(&fs, "/ingest/weather.csv", 1).await;
        let rows = daily_max(
            &reduce_ctx(&persistence, &cache_dir),
            lateness_config(Some("10d")),
        )
        .await
        .expect("within-window backfill must succeed");
        let approx = |a: f64, b: f64| (a - b).abs() < 1e-9;
        assert_eq!(rows.len(), 2, "day1 + day5, got {:?}", rows);
        assert!(
            approx(rows[0], 143.5) && approx(rows[1], 543.5),
            "within-window backfill values wrong: {:?}",
            rows
        );
    }

    /// Regression: a coarse level must unseal on a backfill even when the finer
    /// level's change was already consumed by a SIBLING output file's build.
    ///
    /// Each output file is a separate build over the shared cache, and
    /// `res=1h.series` is read before `res=1d.series` here. The 1h build
    /// unseals and absorbs the backfill; the 1d build that follows therefore
    /// sees the 1h level report `Nothing` -- it genuinely did not move in that
    /// call -- while the 1d level has never folded the backfilled day.
    ///
    /// Keying the 1d level's unsealing on the finer level's in-call change alone
    /// made it advance in place, recompute only its hot window, and record the
    /// new finer digest, marking itself fresh forever with the backfilled day
    /// missing from its sealed history. It now also compares the live source set
    /// against the one it last folded, so the staleness is visible to it
    /// directly.
    #[tokio::test]
    async fn test_coarse_unseals_backfill_consumed_by_sibling_build() {
        let _ = env_logger::try_init();
        let persistence = tinyfs::MemoryPersistence::default();
        let fs = tinyfs::FS::new(persistence.clone()).await.unwrap();
        {
            let root = fs.root().await.unwrap();
            _ = root.create_dir_path("/ingest").await.unwrap();
        }
        let tmp = tempfile::tempdir().unwrap();
        let cache_dir = tmp.path().to_path_buf();

        // Both resolutions, so the 1d level is built by folding the 1h level.
        // Zero lateness plus a zero seal target puts everything below the
        // newest bucket into sealed segments, which is where the defect hides:
        // a hot-window recompute alone cannot repair a sealed bucket.
        let config = || TemporalReduceConfig {
            resolutions: vec!["1h".to_string(), "1d".to_string()],
            ..lateness_config(Some("0s"))
        };

        async fn sums(
            provider_context: &crate::ProviderContext,
            config: TemporalReduceConfig,
            res_file: &str,
        ) -> Vec<f64> {
            let context = test_context(provider_context, FileID::root());
            let temporal_dir = TemporalReduceDirectory::new(config, context).unwrap();
            let temporal_handle = temporal_dir.create_handle();
            let weather_node = temporal_handle.get("weather").await.unwrap().unwrap();
            let NodeType::Directory(weather_dir) = &weather_node.node_type else {
                panic!("expected directory");
            };
            let node = weather_dir.get(res_file).await.unwrap().unwrap();
            let file_id = node.id;
            let NodeType::File(file_handle) = &node.node_type else {
                panic!("expected file node");
            };
            let file_arc = file_handle.get_file().await;
            let file_guard = file_arc.lock().await;
            let queryable = file_guard.as_queryable().expect("queryable");
            let table_provider = queryable
                .as_table_provider(file_id, provider_context)
                .await
                .expect("table provider");
            drop(file_guard);
            let ctx = &provider_context.datafusion_session;
            let table = format!("t_{}", res_file.replace(['=', '.'], "_"));
            _ = ctx.register_table(&table, table_provider).unwrap();
            let batches = ctx
                .sql(&format!(
                    "SELECT \"temperature.sum\" FROM {} ORDER BY timestamp",
                    table
                ))
                .await
                .unwrap()
                .collect()
                .await
                .unwrap();
            let mut rows = Vec::new();
            for b in &batches {
                let col = b
                    .column_by_name("temperature.sum")
                    .unwrap()
                    .as_any()
                    .downcast_ref::<Float64Array>()
                    .unwrap()
                    .clone();
                for i in 0..b.num_rows() {
                    rows.push(col.value(i));
                }
            }
            _ = ctx.deregister_table(&table).unwrap();
            rows
        }

        // Seed both levels with days 3..=5, so the 1d level accumulates sealed
        // segments well above the day the backfill will land in.
        for day in 3..=5u32 {
            append_day_series(&fs, "/ingest/weather.csv", day).await;
        }
        let seeded = sums(
            &reduce_ctx(&persistence, &cache_dir),
            config(),
            "res=1d.series",
        )
        .await;
        assert_eq!(seeded.len(), 3, "days 3..=5 seeded, got {:?}", seeded);
        let _ = sums(
            &reduce_ctx(&persistence, &cache_dir),
            config(),
            "res=1h.series",
        )
        .await;

        // Backfill day 1: older than every sealed bucket in either level.
        append_day_series(&fs, "/ingest/weather.csv", 1).await;

        // The FINEST resolution is read first and consumes the change.
        let ctx = reduce_ctx(&persistence, &cache_dir);
        let hourly = sums(&ctx, config(), "res=1h.series").await;
        assert_eq!(
            hourly.len(),
            24 * 4,
            "four days of hourly buckets after the backfill, got {}",
            hourly.len()
        );

        // The COARSE resolution is read second, in the same session. Its finer
        // level now reports no change, but it has never folded day 1.
        let daily = sums(&ctx, config(), "res=1d.series").await;
        assert_eq!(
            daily.len(),
            4,
            "coarse level dropped the backfilled day, which its sealed segments \
             cannot repair by recomputing the hot window alone: {:?}",
            daily
        );
        let approx = |a: f64, b: f64| (a - b).abs() < 1e-6;
        for (i, day) in [1u32, 3, 4, 5].iter().copied().enumerate() {
            assert!(
                approx(daily[i], expected_day_sum(day)),
                "coarse day {} sum wrong (a double-count inflates, a lost \
                 segment deflates): got {}, want {}",
                day,
                daily[i],
                expected_day_sum(day)
            );
        }
    }

    /// Seal gates fire per level, so sparse data under the one-day backlog gate
    /// lets either level's sealed frontier pass the other's. A late correction
    /// between the two frontiers is still hot in one level and sealed in the
    /// other. Both levels must still equal a from-scratch rebuild, whichever
    /// output file is built first after the correction.
    #[tokio::test]
    async fn crossed_seal_frontiers_repair_late_correction() {
        let _ = env_logger::try_init();
        for hourly_first in [false, true] {
            crossed_seal_frontiers_case(hourly_first).await;
        }
    }

    async fn crossed_seal_frontiers_case(hourly_first: bool) {
        const H: i64 = 3600;
        let persistence = tinyfs::MemoryPersistence::default();
        let fs = tinyfs::FS::new(persistence.clone()).await.unwrap();
        {
            let root = fs.root().await.unwrap();
            _ = root.create_dir_path("/ingest").await.unwrap();
        }
        let tmp = tempfile::tempdir().unwrap();
        let cache_dir = tmp.path().to_path_buf();

        // The real default seal target, so only the one-day backlog gate seals.
        let config = || TemporalReduceConfig {
            resolutions: vec!["1h".to_string(), "1d".to_string()],
            seal_target_bytes: None,
            ..lateness_config(Some("1d"))
        };

        async fn append(fs: &tinyfs::FS, rows: &[(i64, f64)]) {
            use tokio::io::AsyncWriteExt;
            let mut csv = String::from("timestamp,temperature\n");
            for (secs, v) in rows {
                let ts = chrono::DateTime::from_timestamp(*secs, 0).unwrap();
                csv.push_str(&format!("{},{v:.2}\n", ts.format("%Y-%m-%dT%H:%M:%S")));
            }
            let root = fs.root().await.unwrap();
            let mut w = root
                .async_writer_path_with_type("/ingest/weather.csv", EntryType::FilePhysicalSeries)
                .await
                .unwrap();
            w.write_all(csv.as_bytes()).await.unwrap();
            w.shutdown().await.unwrap();
            let lo = rows.iter().map(|r| r.0).min().unwrap() * 1_000_000;
            let hi = rows.iter().map(|r| r.0).max().unwrap() * 1_000_000;
            root.set_extended_attributes(
                "/ingest/weather.csv",
                HashMap::from([
                    ("min_event_time".to_owned(), lo.to_string()),
                    ("max_event_time".to_owned(), hi.to_string()),
                ]),
            )
            .await
            .unwrap();
        }

        async fn bucket_sums(
            provider_context: &crate::ProviderContext,
            config: TemporalReduceConfig,
            res: &str,
        ) -> Vec<(i64, f64)> {
            let context = test_context(provider_context, FileID::root());
            let temporal_dir = TemporalReduceDirectory::new(config, context).unwrap();
            let weather = temporal_dir
                .create_handle()
                .get("weather")
                .await
                .unwrap()
                .unwrap();
            let NodeType::Directory(weather_dir) = &weather.node_type else {
                panic!("expected directory");
            };
            let node = weather_dir
                .get(&format!("res={res}.series"))
                .await
                .unwrap()
                .unwrap();
            let NodeType::File(file_handle) = &node.node_type else {
                panic!("expected file node");
            };
            let file_arc = file_handle.get_file().await;
            let file_guard = file_arc.lock().await;
            let table_provider = file_guard
                .as_queryable()
                .expect("queryable")
                .as_table_provider(node.id, provider_context)
                .await
                .expect("table provider");
            drop(file_guard);
            let ctx = &provider_context.datafusion_session;
            let table = format!("crossed_{res}");
            _ = ctx.register_table(&table, table_provider).unwrap();
            let batches = ctx
                .sql(&format!(
                    "SELECT to_unixtime(timestamp) AS secs, \"temperature.sum\" AS s \
                     FROM {table} ORDER BY timestamp"
                ))
                .await
                .unwrap()
                .collect()
                .await
                .unwrap();
            _ = ctx.deregister_table(&table).unwrap();
            let mut out = Vec::new();
            for b in &batches {
                let secs = arrow::compute::cast(b.column(0), &DataType::Int64).unwrap();
                let secs = secs
                    .as_any()
                    .downcast_ref::<arrow::array::Int64Array>()
                    .unwrap();
                let sums = b.column(1).as_any().downcast_ref::<Float64Array>().unwrap();
                for i in 0..b.num_rows() {
                    out.push((secs.value(i), sums.value(i)));
                }
            }
            out
        }

        let sealed_hi = |interval_secs: i64| -> Option<i64> {
            let dir = format!("res{interval_secs}");
            let manifests = walk_find(&cache_dir, &|n| n == "manifest.json");
            let path = manifests
                .iter()
                .find(|p| p.parent().unwrap().ends_with(&dir))
                .unwrap_or_else(|| panic!("no manifest for {dir}: {manifests:?}"));
            let m: crate::partial_aggregate_cache::SegmentManifest =
                serde_json::from_slice(&std::fs::read(path).unwrap()).unwrap();
            m.sealed_hi_secs
        };
        let frontiers = || (sealed_hi(H), sealed_hi(24 * H));

        let hours = |r: std::ops::RangeInclusive<i64>| -> Vec<(i64, f64)> {
            r.map(|h| (h * H, h as f64 + 0.25)).collect()
        };
        let mut all: Vec<(i64, f64)> = Vec::new();

        // Data starts mid-day, so the hourly backlog is measured from 12:00 and
        // the daily backlog from midnight: the two gates fire on different builds.
        // Each step: (rows, expected (hourly, daily) sealed_hi after the build).
        let steps = [
            // Daily seals day 1; hourly backlog is only 18h.
            (hours(12..=54), (None, Some(24 * H))),
            // Hourly passes daily: [12h, 36h) is now a full day of backlog.
            (hours(55..=60), (Some(36 * H), Some(24 * H))),
            // Daily passes hourly again: it seals day 2; hourly has only 12h.
            (hours(61..=72), (Some(36 * H), Some(48 * H))),
        ];
        for (rows, want) in steps {
            append(&fs, &rows).await;
            all.extend(rows);
            _ = bucket_sums(&reduce_ctx(&persistence, &cache_dir), config(), "1d").await;
            assert_eq!(frontiers(), want, "(hourly, daily) sealed_hi");
        }

        // Late, between the frontiers: hot in the hourly level, sealed in daily.
        let late = (42 * H + 30 * 60, 999.0);
        append(&fs, &[late]).await;
        all.push(late);

        let ctx = reduce_ctx(&persistence, &cache_dir);
        let (hourly, daily) = if hourly_first {
            let hourly = bucket_sums(&ctx, config(), "1h").await;
            (hourly, bucket_sums(&ctx, config(), "1d").await)
        } else {
            let daily = bucket_sums(&ctx, config(), "1d").await;
            (bucket_sums(&ctx, config(), "1h").await, daily)
        };

        let rebuild_dir = tempfile::tempdir().unwrap();
        let rebuild_ctx = reduce_ctx(&persistence, rebuild_dir.path());
        let rebuilt_daily = bucket_sums(&rebuild_ctx, config(), "1d").await;
        let rebuilt_hourly = bucket_sums(&rebuild_ctx, config(), "1h").await;

        let expected = |interval: i64| -> Vec<(i64, f64)> {
            let mut m = std::collections::BTreeMap::<i64, f64>::new();
            for (secs, v) in &all {
                *m.entry(secs.div_euclid(interval) * interval).or_default() += v;
            }
            m.into_iter().collect()
        };
        let label = if hourly_first { "1h first" } else { "1d first" };
        assert_eq!(daily, expected(24 * H), "{label}: daily sums");
        assert_eq!(hourly, expected(H), "{label}: hourly sums");
        assert_eq!(daily, rebuilt_daily, "{label}: daily vs rebuild");
        assert_eq!(hourly, rebuilt_hourly, "{label}: hourly vs rebuild");
        assert!(
            daily.contains(&(
                24 * H,
                (24..48).map(|h| h as f64 + 0.25).sum::<f64>() + 999.0
            )),
            "{label}: sealed daily segment was not repaired: {daily:?}"
        );
    }

    /// Changing `allowed_lateness` invalidates the sealed layout: the manifest
    /// records the value it was built under, and a build with a different value
    /// wipes the res dir and rebuilds from the retained partials. The rebuilt
    /// manifest reflects the new lateness and the output is still correct.
    #[tokio::test]
    async fn test_allowed_lateness_change_resets_cache() {
        let _ = env_logger::try_init();
        let persistence = tinyfs::MemoryPersistence::default();
        let fs = tinyfs::FS::new(persistence.clone()).await.unwrap();
        {
            let root = fs.root().await.unwrap();
            _ = root.create_dir_path("/ingest").await.unwrap();
        }
        let tmp = tempfile::tempdir().unwrap();
        let cache_dir = tmp.path().to_path_buf();

        // Build days 1..=3 under a 1-day window (seals early runs).
        for day in 1..=3u32 {
            append_day_series(&fs, "/ingest/weather.csv", day).await;
            _ = daily_max(
                &reduce_ctx(&persistence, &cache_dir),
                lateness_config(Some("1d")),
            )
            .await
            .unwrap();
        }
        let manifests = walk_find(&cache_dir, &|n| n == "manifest.json");
        assert_eq!(manifests.len(), 1);
        let m: Value = serde_json::from_slice(&std::fs::read(&manifests[0]).unwrap()).unwrap();
        assert_eq!(m["allowed_lateness_secs"], 86400, "1d window recorded");

        // Rebuild the SAME data with a 3-day window: mismatch -> reset + rebuild.
        let rows = daily_max(
            &reduce_ctx(&persistence, &cache_dir),
            lateness_config(Some("3d")),
        )
        .await
        .expect("lateness change resets and rebuilds cleanly");
        let approx = |a: f64, b: f64| (a - b).abs() < 1e-9;
        assert_eq!(rows.len(), 3, "all three days after reset, got {:?}", rows);
        for (i, day) in (1..=3u32).enumerate() {
            assert!(
                approx(rows[i], 43.5 + day as f64 * 100.0),
                "day {day} max wrong after reset: {:?}",
                rows
            );
        }
        let m2: Value = serde_json::from_slice(&std::fs::read(&manifests[0]).unwrap()).unwrap();
        assert_eq!(
            m2["allowed_lateness_secs"], 259200,
            "manifest reflects the new 3d window after reset"
        );
    }

    /// Read-path memory bound: the segments + hot file are declared sorted on
    /// the timestamp column, so a full-history `ORDER BY timestamp` over a
    /// multi-run reduced series is satisfied by a streaming k-way merge, never a
    /// `SortExec` that buffers the whole series. This is the O(1)-memory read
    /// path from design §3. We assert the physical plan of a fresh consumer
    /// session (target_partitions high enough that each file is its own
    /// partition) contains a `SortPreservingMergeExec` and no `SortExec`.
    #[tokio::test]
    async fn test_sealed_read_uses_sort_preserving_merge() {
        let _ = env_logger::try_init();
        let persistence = tinyfs::MemoryPersistence::default();
        let fs = tinyfs::FS::new(persistence.clone()).await.unwrap();
        {
            let root = fs.root().await.unwrap();
            _ = root.create_dir_path("/ingest").await.unwrap();
        }
        let tmp = tempfile::tempdir().unwrap();
        let cache_dir = tmp.path().to_path_buf();

        // Grow history to several days under a 1-day window so multiple sealed
        // runs plus a hot file coexist.
        for day in 1..=6u32 {
            append_day_series(&fs, "/ingest/weather.csv", day).await;
            _ = daily_max(
                &reduce_ctx(&persistence, &cache_dir),
                lateness_config(Some("1d")),
            )
            .await
            .unwrap();
        }
        // At least one segment plus the hot file, i.e. two separately-ordered
        // inputs -- which is what the k-way merge has to reconcile. Only one run
        // survives here: MemoryPersistence records no event-time bounds, so every
        // source version reports an unknown range, every build's dirty range is
        // the whole axis, and the sealed segments are unsealed and re-sealed as
        // one. Under tlogfs the bounds are recorded and segments accumulate.
        let segs = walk_find(&cache_dir, &|n| {
            n.starts_with("seg-") && n.ends_with(".parquet")
        });
        assert!(
            !segs.is_empty(),
            "test needs a segment plus hot to exercise the merge, got none"
        );

        // Acquire the reduced table provider (built during the last rollup).
        let provider_context = reduce_ctx(&persistence, &cache_dir);
        let context = test_context(&provider_context, FileID::root());
        let temporal_dir =
            TemporalReduceDirectory::new(lateness_config(Some("1d")), context).unwrap();
        let temporal_handle = temporal_dir.create_handle();
        let weather_node = temporal_handle.get("weather").await.unwrap().unwrap();
        let NodeType::Directory(weather_dir) = &weather_node.node_type else {
            panic!("expected directory");
        };
        let daily_node = weather_dir.get("res=1d.series").await.unwrap().unwrap();
        let file_id = daily_node.id;
        let NodeType::File(file_handle) = &daily_node.node_type else {
            panic!("expected file node");
        };
        let file_arc = file_handle.get_file().await;
        let file_guard = file_arc.lock().await;
        let queryable = file_guard.as_queryable().expect("queryable");
        let table_provider = queryable
            .as_table_provider(file_id, &provider_context)
            .await
            .unwrap();
        drop(file_guard);

        // Fresh consumer session, independent of the build session, with enough
        // target partitions that each segment + hot lands in its own scan
        // partition, and statistics-based file-group splitting enabled (as the
        // rollup build enables on the shared production session) so the declared
        // per-file ordering is honored.
        let mut config = datafusion::prelude::SessionConfig::new().with_target_partitions(8);
        config
            .options_mut()
            .execution
            .split_file_groups_by_statistics = true;
        let consumer = datafusion::prelude::SessionContext::new_with_config(config);
        _ = consumer.register_table("reduced", table_provider).unwrap();
        let plan = consumer
            .sql("SELECT * FROM reduced ORDER BY \"timestamp\"")
            .await
            .unwrap()
            .create_physical_plan()
            .await
            .unwrap();
        let plan_str = datafusion::physical_plan::displayable(plan.as_ref())
            .indent(true)
            .to_string();
        assert!(
            !plan_str.contains("SortExec"),
            "full-history ORDER BY must NOT buffer via a global SortExec; plan was:\n{plan_str}"
        );
        assert!(
            !plan_str.contains("MemoryExec"),
            "typed reconstruction must retain the bounded file scan instead of materializing; plan was:\n{plan_str}"
        );
        // The ORDER BY must be satisfied by streaming: either a k-way
        // `SortPreservingMergeExec` across per-file partitions, or directly by the
        // scan's declared `output_ordering` when the disjoint, individually-sorted
        // run/hot files collapse into a single ordered file group. Both are
        // O(1)-memory (no whole-series buffering).
        assert!(
            plan_str.contains("SortPreservingMergeExec") || plan_str.contains("output_ordering"),
            "full-history ORDER BY must stream (SortPreservingMergeExec or scan output_ordering); plan was:\n{plan_str}"
        );

        // The plan must still produce correct, fully-ordered output.
        let batches = consumer
            .sql("SELECT \"temperature.max\" FROM reduced ORDER BY \"timestamp\"")
            .await
            .unwrap()
            .collect()
            .await
            .unwrap();
        let mut rows = Vec::new();
        for b in &batches {
            let col = b
                .column_by_name("temperature.max")
                .unwrap()
                .as_any()
                .downcast_ref::<Float64Array>()
                .unwrap()
                .clone();
            for i in 0..b.num_rows() {
                rows.push(col.value(i));
            }
        }
        let approx = |a: f64, b: f64| (a - b).abs() < 1e-9;
        assert_eq!(rows.len(), 6, "six daily buckets");
        for (i, day) in (1..=6u32).enumerate() {
            assert!(
                approx(rows[i], 43.5 + day as f64 * 100.0),
                "day {day} max wrong: {:?}",
                rows
            );
        }
    }
}
