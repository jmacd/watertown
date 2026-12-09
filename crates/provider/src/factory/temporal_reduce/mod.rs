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
        if let Some(row_recipe) = crate::FormatRegistry::row_recipe(self.config.in_pattern.scheme())
        {
            update_schema_hash(&mut hasher, row_recipe.as_bytes());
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
        let datafusion_ctx = Arc::new(utilities::query_session::isolated(
            &self.context.context.datafusion_session,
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
        let builtin_scheme = crate::SchemeRegistry::is_builtin(scheme);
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
            if discovered.source_nodes.is_empty() {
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
                utilities::pond_trace_await!(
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
                    ),
                    "roll up source at {} seconds",
                    utilities::recording::resolution = level.as_secs()
                )
                .map_other()??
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
        let data_bounds = utilities::pond_trace_await!(
            self.output_bucket_bounds_secs(ctx, input_table, in_bucket_col, output_interval),
            "Find bucket bounds"
        )
        .map_other()??;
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
            let (seg_digest, rows) = utilities::pond_trace_await!(
                self.write_merge_to(seal, &seg_file),
                "Write sealed segment"
            )
            .map_other()??;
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
        let (hot_digest, _rows) = utilities::pond_trace_await!(
            self.write_merge_to(hot, &hot_file),
            "Recompute hot window"
        )
        .map_other()??;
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

        utilities::pond_trace_event!(
            "rollup decision {}; current sources {}, previous {}",
            utilities::recording::decision = match &plan {
                Plan::Reuse => "reuse",
                Plan::Incremental { .. } => "incremental",
                Plan::Rebuild => "rebuild",
            },
            utilities::recording::current_sources = now.len() as u64,
            utilities::recording::previous_sources =
                manifest.as_ref().map_or(0, |m| m.sources.len()) as u64
        );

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
                    source_set.table_provider(ctx).await.map_other()?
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
            utilities::pond_trace_await!(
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
                ),
                "seal and recompute rollup"
            )
            .map_other()?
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
        let rule = crate::contribution::ContributionRule::for_scheme(scheme);
        for (node_path, (source_node_id, versions)) in source_files.iter().zip(listed) {
            if rule.proves_empty_series(&versions) {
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
                // A proven-empty append changes the byte stream, not the input
                // rows. Leaving it out of the source map permits Plan::Reuse.
                let Some(range) = source_range(rule.of(v)) else {
                    continue;
                };
                let _ = discovered.identities.insert(
                    crate::provider_api::source_version_key(&source_node_id, v),
                    range,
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

/// Prefer the newest filename in this output partition. A rotated file whose
/// versions are all proven to add no rows cannot supply columns; a file with
/// even one older row-bearing (or unclassified) version can.
async fn schema_representative(
    mut files: Vec<tinyfs::NodePath>,
    scheme: &str,
    context: &crate::FactoryContext,
) -> TinyFSResult<Option<tinyfs::NodePath>> {
    let by_name =
        |a: &tinyfs::NodePath, b: &tinyfs::NodePath| a.path.as_os_str().cmp(b.path.as_os_str());
    let Some(rule) = crate::contribution::ContributionRule::for_format_scheme(scheme) else {
        return Ok(files.into_iter().max_by(by_name));
    };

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
        if !rule.proves_empty_series(&versions) {
            return Ok(Some(file));
        }
    }
    Ok(None)
}

/// Event-time range covered by one source version's rows (epoch
/// microseconds, `max` inclusive), or `None` for a version proven to add none.
///
/// A version without both bounds gets the whole axis. That is not a special
/// case to test for later: it makes any dirty range containing it unbounded, so
/// the build falls back to reading everything -- correct, merely not pruned.
fn source_range(
    contribution: crate::contribution::Contribution,
) -> Option<crate::partial_aggregate_cache::SourceRange> {
    if contribution == crate::contribution::Contribution::Empty {
        return None;
    }
    Some(match contribution.range() {
        Some((min_us, max_us)) => crate::partial_aggregate_cache::SourceRange { min_us, max_us },
        None => crate::partial_aggregate_cache::SourceRange::UNKNOWN,
    })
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
mod tests;
