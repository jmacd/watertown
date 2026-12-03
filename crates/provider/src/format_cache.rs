// SPDX-FileCopyrightText: 2025 Caspar Water Company
//
// SPDX-License-Identifier: Apache-2.0

//! Format provider cache -- per-version Parquet cache for format providers.
//!
//! Format providers (oteljson, csv, excelhtml) parse raw file bytes into Arrow
//! RecordBatches on every read.  This module caches the parsed output of each
//! individual file version as a Parquet file on disk in `{POND}/cache/`.
//!
//! Key properties:
//! - Per-version caching: each version is independently immutable (blake3 hash),
//!   so there is nothing to invalidate.
//! - Incremental: only uncached versions are parsed; cached versions are free.
//! - Throwaway: `rm -rf {POND}/cache/` is always safe.
//! - Scans selected Parquets directly, except where OTLP chunks of the same
//!   file can contribute observations at the same timestamp.

use arrow::datatypes::SchemaRef;
use datafusion::catalog::TableProvider;
use datafusion::dataframe::DataFrame;
use datafusion::execution::context::SessionContext;
use datafusion::logical_expr::{LogicalPlan, Union};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use tinyfs::FileVersionInfo;

use crate::version_cache::{CachedSet, LiveVersions, SidecarDir, SidecarNaming};

/// Result type for format cache operations
type Result<T> = std::result::Result<T, crate::error::Error>;

/// Directory for a file's cached format conversions.
///
/// Returns `{cache_dir}/{scheme}_{node_id}/`
#[must_use]
pub fn cache_node_dir(cache_dir: &Path, scheme: &str, node_id: &tinyfs::NodeID) -> PathBuf {
    cache_dir.join(format!("{}_{}", scheme, node_id))
}

/// This node's cached versions, as a [`SidecarDir`].
///
/// [`SidecarNaming::NodeOwned`]: the directory holds exactly one node's
/// versions, so every Parquet in it belongs to that node.
#[must_use]
pub fn node_sidecars(cache_dir: &Path, scheme: &str, node_id: &tinyfs::NodeID) -> SidecarDir {
    SidecarDir::new(
        cache_node_dir(cache_dir, scheme, node_id),
        SidecarNaming::NodeOwned,
    )
}

/// Path for a single version's cached Parquet file.
///
/// Returns `{cache_dir}/{scheme}_{node_id}/v{version}_{blake3}.parquet`
#[must_use]
pub fn cache_version_path(
    cache_dir: &Path,
    scheme: &str,
    node_id: &tinyfs::NodeID,
    version: &FileVersionInfo,
) -> PathBuf {
    node_sidecars(cache_dir, scheme, node_id).sidecar_path(node_id, version)
}

/// Project the supplied versions onto the sidecars this format needs, before
/// filesystem I/O. For reconciliation the input is always the full live set;
/// query bounds must never participate in deciding which files to delete.
fn sidecar_versions(
    scheme: &str,
    node_id: &tinyfs::NodeID,
    versions: &[FileVersionInfo],
) -> LiveVersions {
    LiveVersions::from_persistence(
        *node_id,
        versions
            .iter()
            .filter(|v| !crate::format::oteljson::known_empty_version(scheme, v))
            .cloned()
            .collect(),
    )
}

/// Check which of a node's live versions are missing from the cache.
///
/// Adds only; never deletes. Use it when `versions` may be a SUBSET of the
/// node's live versions -- notably the dynamic-file path, which synthesizes a
/// single version from metadata because such nodes have no persistence records.
/// Reconciling against a subset would delete the sidecars of every version not
/// in it. Callers holding the full live set should use
/// [`reconcile_cached_versions`] instead, so the cache stays a projection of
/// what is live rather than growing forever.
#[must_use]
pub fn find_uncached_versions(
    cache_dir: &Path,
    scheme: &str,
    node_id: &tinyfs::NodeID,
    versions: &[FileVersionInfo],
) -> Vec<FileVersionInfo> {
    let live = sidecar_versions(scheme, node_id, versions);
    node_sidecars(cache_dir, scheme, node_id).missing(&live)
}

/// Make a node's cache directory a projection of its live versions: delete the
/// sidecars of versions that are no longer live, and report which live versions
/// still need writing.
///
/// This is the collection step the format cache never had. Every other property
/// in this module's header held -- per-version files are immutable, so there was
/// nothing to INVALIDATE -- but nothing ever removed them, so the directory grew
/// by one Parquet for every version ever written and was never bounded. Version
/// collapse makes that worse than mere disk cost: it replaces a run of versions
/// with one merged version carrying the same content, so the superseded
/// sidecars are duplicates of data the merged one already holds.
///
/// Reads are what keep it bounded, because reads are what happen. Deleting is
/// safe: a sidecar is derived data, regenerable from the source version.
///
/// `versions` MUST be the node's complete live set, as returned by
/// `list_file_versions`. Passing a subset deletes the rest.
pub fn reconcile_cached_versions(
    cache_dir: &Path,
    scheme: &str,
    node_id: &tinyfs::NodeID,
    versions: &[FileVersionInfo],
) -> Result<Vec<FileVersionInfo>> {
    let live = sidecar_versions(scheme, node_id, versions);
    let rec = node_sidecars(cache_dir, scheme, node_id).reconcile(&live)?;
    if !rec.removed.is_empty() {
        log::debug!(
            "[SWEEP] format cache: removed {} superseded sidecar(s) for {}_{}",
            rec.removed.len(),
            scheme,
            node_id
        );
    }
    Ok(rec.missing)
}

/// Write a single version's format output to cache as Parquet.
///
/// Streams batches from the format provider to disk without collecting them,
/// and writes atomically so a crash cannot leave a truncated file that a later
/// run would mistake for a complete cached version.
pub async fn cache_write_version(
    cache_dir: &Path,
    scheme: &str,
    node_id: &tinyfs::NodeID,
    version: &FileVersionInfo,
    schema: SchemaRef,
    stream: crate::version_cache::BatchStream,
) -> Result<PathBuf> {
    node_sidecars(cache_dir, scheme, node_id)
        .write_sidecar(node_id, version, schema, stream)
        .await
}

/// Extract a series version's recorded `max_event_time` (epoch µs) from its
/// extended metadata, if present. Non-series versions and versions written
/// without event-time bounds return `None` (and are always retained by an
/// event-time bound -- a missing bound must never drop data).
#[must_use]
pub fn version_max_event_time(v: &FileVersionInfo) -> Option<i64> {
    metadata_number(v, "max_event_time")
}

fn metadata_number(v: &FileVersionInfo, key: &str) -> Option<i64> {
    v.extended_metadata.as_ref()?.get(key)?.parse().ok()
}

/// Bounds can index a different JSON field from the one OTLP pivots on.
/// Only the declared point-time axis proves that chunks cannot share a row.
pub(crate) fn version_event_time_range(scheme: &str, v: &FileVersionInfo) -> Option<(i64, i64)> {
    if scheme == "oteljson" && !crate::format::oteljson::has_point_time_bounds(v) {
        return None;
    }
    let lo = metadata_number(v, "min_event_time")?;
    let hi = version_max_event_time(v)?;
    (lo <= hi).then_some((lo, hi))
}

pub(crate) fn otel_chunk_order(v: &FileVersionInfo) -> i64 {
    if metadata_number(v, "collapsed_through").is_some() {
        metadata_number(v, "collapsed_from").unwrap_or(0)
    } else {
        v.version as i64
    }
}

pub(crate) fn retains_otel_chunk(
    bounds: &tinyfs::SeriesReadBounds,
    v: &FileVersionInfo,
    range: Option<(i64, i64)>,
) -> bool {
    bounds.retains(
        range.map(|(_, hi)| hi),
        metadata_number(v, "collapsed_through").unwrap_or(v.version as i64),
    )
}

/// Build a table over only the cached version Parquets retained by
/// `bounds` (per-version event-time / watermark prune), so a bounded reader
/// scans only the hot files instead of all cached history.
///
/// When `bounds` is [`tinyfs::SeriesReadBounds::NONE`] this covers every supplied
/// version. When the bounds retain no version, an empty table over the merged
/// cache schema is returned (0 rows), never a silent full scan.
///
/// `versions` must contain live versions selected by the caller (current
/// content, series chunks, or explicit history). The scan names their files
/// explicitly rather than listing the cache directory, which accumulates a
/// Parquet per version ever written: version collapse replaces a run of
/// versions with one merged version carrying the same content, so a listing
/// would return both the merged version and the superseded ones it stands for,
/// silently double-counting every row.
pub async fn listing_table_from_cache_bounded(
    cache_dir: &Path,
    scheme: &str,
    node_id: &tinyfs::NodeID,
    versions: &[FileVersionInfo],
    bounds: &tinyfs::SeriesReadBounds,
    _ctx: &SessionContext,
) -> Result<Arc<dyn TableProvider>> {
    let mut set = FormatCachedSet::new(scheme);
    set.add_node(cache_dir, scheme, node_id, versions, bounds);
    set.table_provider().await
}

/// A format scan preserves file boundaries until overlapping OTLP chunks have
/// been pivoted. Other formats, and OTLP chunks with disjoint times, are
/// ordinary concatenations and share a single listing scan.
#[derive(Debug, Clone)]
pub struct FormatCachedSet {
    sidecars: CachedSet,
    otel: bool,
    ambiguous_node: Option<tinyfs::NodeID>,
    /// Each group indexes sidecars from ONE file, in byte-stream order.
    overlaps: Vec<Vec<usize>>,
}

impl FormatCachedSet {
    fn new(scheme: &str) -> Self {
        Self {
            sidecars: CachedSet::empty(),
            otel: scheme == "oteljson",
            ambiguous_node: None,
            overlaps: Vec::new(),
        }
    }

    fn add_node(
        &mut self,
        cache_dir: &Path,
        scheme: &str,
        node_id: &tinyfs::NodeID,
        versions: &[FileVersionInfo],
        bounds: &tinyfs::SeriesReadBounds,
    ) {
        if crate::format::oteljson::ambiguous_versions(scheme, versions) {
            self.ambiguous_node = Some(*node_id);
            return;
        }
        let live = sidecar_versions(scheme, node_id, versions);
        if !versions.is_empty() && live.is_empty() {
            // Every input was proven empty by OTLP, not merely pruned by bounds.
            self.sidecars.extend(CachedSet::empty_with_schema(
                crate::format::oteljson::create_arrow_schema(&[]),
            ));
            return;
        }
        let offset = self.files().len();
        let mut intervals = Vec::new();
        let set = node_sidecars(cache_dir, scheme, node_id).cached_set(&live, |v| {
            if !self.otel {
                return bounds.retains(version_max_event_time(v), v.version as i64);
            }
            let range = version_event_time_range(scheme, v);
            if !retains_otel_chunk(bounds, v, range) {
                return false;
            }
            if live.len() > 1 {
                let seq = otel_chunk_order(v);
                let (lo, hi) = range.unwrap_or((i64::MIN, i64::MAX));
                intervals.push((lo, hi, seq, offset + intervals.len()));
            }
            true
        });
        if intervals.len() > 1 && set.missing().is_empty() {
            intervals.sort_unstable();
            let mut remaining = intervals.as_mut_slice();
            while let Some(&(_, mut hi, _, _)) = remaining.first() {
                // Closed intervals: equality at a chunk boundary is precisely
                // the case where a raw UNION can double-count a timestamp.
                let mut end = 1;
                while let Some(&(lo, next_hi, _, _)) = remaining.get(end)
                    && lo <= hi
                {
                    hi = hi.max(next_hi);
                    end += 1;
                }
                let (group, rest) = remaining.split_at_mut(end);
                if group.len() > 1 {
                    group.sort_unstable_by_key(|&(_, _, seq, i)| (seq, i));
                    self.overlaps
                        .push(group.iter().map(|&(_, _, _, i)| i).collect());
                }
                remaining = rest;
            }
        }
        self.sidecars.extend(set);
    }

    #[must_use]
    pub fn files(&self) -> &[PathBuf] {
        self.sidecars.files()
    }

    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.sidecars.is_empty()
    }

    #[must_use]
    pub fn missing(&self) -> &[PathBuf] {
        self.sidecars.missing()
    }

    /// At least one file must be opened through the backend's series reader,
    /// even if older builds have left sidecars at every expected path.
    pub(crate) fn requires_series_reader(&self) -> bool {
        self.ambiguous_node.is_some()
    }

    pub async fn table_provider(&self) -> Result<Arc<dyn TableProvider>> {
        use datafusion::common::Column;
        use datafusion::functions_aggregate::first_last::last_value_udaf;
        use datafusion::logical_expr::{ExprFunctionExt, expr::NullTreatment};
        use datafusion::prelude::{col, lit};

        if let Some(node) = self.ambiguous_node {
            return Err(crate::Error::Arrow(format!(
                "OTLP series {node} has repeated live version numbers and must be read as a byte stream"
            )));
        }
        if !self.otel {
            return self.sidecars.table_provider().await;
        }
        if let Some(path) = self.missing().first() {
            return Err(crate::Error::Arrow(format!(
                "Missing OTLP sidecar '{}'",
                path.display()
            )));
        }
        let schema = self.sidecars.schema().await?;
        let mut metrics: Vec<_> = schema
            .fields()
            .iter()
            .filter(|f| f.name() != "timestamp")
            .map(|f| f.name().clone())
            .collect();
        metrics.sort_unstable();
        let schema = crate::format::oteljson::create_arrow_schema(&metrics);
        let all = 0..self.files().len();
        if self.overlaps.is_empty() {
            return self.sidecars.scan_members(schema, all);
        }
        let ctx = SessionContext::new();
        let mut order = "__wt_order".to_owned();
        while schema.field_with_name(&order).is_ok() {
            order.push('_');
        }
        let aggs = metrics
            .iter()
            .map(|metric| {
                Ok(last_value_udaf()
                    .call(vec![col(Column::from_name(metric))])
                    .order_by(vec![col(Column::from_name(&order)).sort(true, true)])
                    .null_treatment(NullTreatment::IgnoreNulls)
                    .build()?
                    .alias(metric))
            })
            .collect::<datafusion::common::Result<Vec<_>>>()?;

        let mut pivoted = vec![false; self.files().len()];
        let mut outputs = Vec::new();
        for group in &self.overlaps {
            let mut versions = Vec::with_capacity(group.len());
            for (seq, &i) in group.iter().enumerate() {
                pivoted[i] = true;
                let scan = self.sidecars.scan_members(schema.clone(), [i])?;
                let tagged = ctx.read_table(scan)?.with_column(&order, lit(seq as u64))?;
                versions.push(Arc::new(tagged.into_unoptimized_plan()));
            }
            let rows =
                union_plans(&ctx, versions)?.aggregate(vec![col("timestamp")], aggs.clone())?;
            outputs.push(Arc::new(rows.into_unoptimized_plan()));
        }
        if pivoted.contains(&false) {
            let plain = self
                .sidecars
                .scan_members(schema, all.filter(|&i| !pivoted[i]))?;
            outputs.push(Arc::new(ctx.read_table(plain)?.into_unoptimized_plan()));
        }
        Ok(union_plans(&ctx, outputs)?.into_view())
    }
}

/// Keep plans flat even for a historical file with many untimed chunks.
fn union_plans(ctx: &SessionContext, mut inputs: Vec<Arc<LogicalPlan>>) -> Result<DataFrame> {
    let plan = if inputs.len() == 1 {
        Arc::unwrap_or_clone(inputs.pop().expect("one input"))
    } else {
        LogicalPlan::Union(Union::try_new(inputs)?)
    };
    Ok(DataFrame::new(ctx.state(), plan))
}

/// The cached Parquets of the live versions of EVERY node matched by a glob,
/// as one explicit [`FormatCachedSet`].
///
/// Replaces a symlink farm. The former mechanism built
/// `{cache_dir}/{scheme}_glob_{hash}/` full of symlinks to per-node cache files
/// and then pointed a `ListingTable` at the DIRECTORY. That worked only while
/// three separate conventions all held: the caller wiped the directory first,
/// the versions handed in were live, and nothing else wrote there. Two call
/// sites performed that ritual by hand, and the wipe-then-repopulate step raced
/// any concurrent reader of the same pattern, which takes no lock.
///
/// Naming the files makes the guarantee structural instead of ritual, and it is
/// the same mechanism the rollup uses to accumulate several source nodes into
/// one scan. Schema evolution is preserved: [`CachedSet::table_provider`] merges
/// schemas across all query-selected live files before row pruning, so a column
/// that appears only in some members is present and NULL-filled elsewhere (the
/// UNION-ALL-BY-NAME property the glob directory existed to provide).
///
/// Each `versions` slice must contain that node's query-selected live versions,
/// excluding collapse-superseded chunks.
#[must_use]
pub fn glob_cached_set(
    cache_dir: &Path,
    scheme: &str,
    nodes: &[(tinyfs::NodeID, Vec<FileVersionInfo>)],
) -> FormatCachedSet {
    glob_cached_set_bounded(cache_dir, scheme, nodes, &tinyfs::SeriesReadBounds::NONE)
}

/// [`glob_cached_set`], pruned by a per-version event-time bound.
///
/// The multi-node analogue of [`listing_table_from_cache_bounded`], and the
/// reason the rollup needs no per-version partial cache: an incremental rebuild
/// of recent buckets scans only the source versions that can reach them, which
/// is the same "skip old inputs" property the partials directory provided, from
/// metadata tlogfs already records.
#[must_use]
pub fn glob_cached_set_bounded(
    cache_dir: &Path,
    scheme: &str,
    nodes: &[(tinyfs::NodeID, Vec<FileVersionInfo>)],
    bounds: &tinyfs::SeriesReadBounds,
) -> FormatCachedSet {
    let mut set = FormatCachedSet::new(scheme);
    for (node_id, versions) in nodes {
        set.add_node(cache_dir, scheme, node_id, versions, bounds);
    }
    set
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow::array::{Int64Array, StringArray};
    use arrow::datatypes::{DataType, Field, Schema};
    use arrow::record_batch::RecordBatch;
    use futures::stream::Stream;
    use std::pin::Pin;
    use std::sync::Arc;

    fn test_schema() -> SchemaRef {
        Arc::new(Schema::new(vec![
            Field::new("timestamp", DataType::Int64, false),
            Field::new("value", DataType::Utf8, true),
        ]))
    }

    fn test_batch(schema: &SchemaRef, timestamps: &[i64], values: &[&str]) -> RecordBatch {
        RecordBatch::try_new(
            schema.clone(),
            vec![
                Arc::new(Int64Array::from(timestamps.to_vec())),
                Arc::new(StringArray::from(
                    values.iter().map(|s| Some(*s)).collect::<Vec<_>>(),
                )),
            ],
        )
        .unwrap()
    }

    fn test_version(version: u64, blake3: &str) -> FileVersionInfo {
        FileVersionInfo {
            version,
            timestamp: 0,
            size: 100,
            blake3: Some(blake3.to_string()),
            entry_type: tinyfs::EntryType::FilePhysicalVersion,
            extended_metadata: None,
        }
    }

    /// A series version stamped with a recorded `max_event_time` (epoch µs),
    /// as `list_file_versions` exposes for `FilePhysicalSeries` files.
    fn test_series_version(version: u64, blake3: &str, max_event_time: i64) -> FileVersionInfo {
        let mut meta = std::collections::HashMap::new();
        let _ = meta.insert("max_event_time".to_string(), max_event_time.to_string());
        FileVersionInfo {
            version,
            timestamp: 0,
            size: 100,
            blake3: Some(blake3.to_string()),
            entry_type: tinyfs::EntryType::FilePhysicalSeries,
            extended_metadata: Some(meta),
        }
    }

    fn test_node_id() -> tinyfs::NodeID {
        tinyfs::NodeID::new(uuid7::uuid7().to_string())
    }

    #[tokio::test]
    async fn otel_legacy_collapse_is_read_before_the_loose_tail() {
        use arrow::array::{Float64Array, TimestampNanosecondArray};

        let cache = tempfile::tempdir().unwrap();
        let node = test_node_id();
        let tail = test_series_version(6, "tail", 100);
        let mut merged = test_series_version(9, "merged", 100);
        // A pre-tiering run without collapsed_from covers [0, 5], even
        // though its physical version was allocated after the loose tail.
        _ = merged
            .extended_metadata
            .as_mut()
            .unwrap()
            .insert("collapsed_through".into(), "5".into());
        let schema = crate::format::oteljson::create_arrow_schema(&["value".into()]);
        for (v, value) in [(&tail, 2.), (&merged, 5.)] {
            let batch = RecordBatch::try_new(
                schema.clone(),
                vec![
                    Arc::new(TimestampNanosecondArray::from(vec![100_000])),
                    Arc::new(Float64Array::from(vec![value])),
                ],
            )
            .unwrap();
            _ = cache_write_version(
                cache.path(),
                "oteljson",
                &node,
                v,
                schema.clone(),
                Box::pin(futures::stream::iter([Ok(batch)])),
            )
            .await
            .unwrap();
        }
        let ctx = SessionContext::new();
        let table = listing_table_from_cache_bounded(
            cache.path(),
            "oteljson",
            &node,
            &[tail, merged],
            &tinyfs::SeriesReadBounds::NONE,
            &ctx,
        )
        .await
        .unwrap();
        let batches = ctx.read_table(table).unwrap().collect().await.unwrap();
        let batch = arrow::compute::concat_batches(&schema, &batches).unwrap();
        assert_eq!(batch.num_rows(), 1);
        assert_eq!(
            batch
                .column(1)
                .as_any()
                .downcast_ref::<Float64Array>()
                .unwrap()
                .value(0),
            2.
        );
    }

    /// Reconciling retires the sidecars of versions that are no longer live and
    /// reports nothing missing when every live version is already cached.
    ///
    /// This is the collection step the format cache lacked entirely: its files
    /// are immutable, so there was never anything to invalidate, but nothing
    /// removed them either and the directory grew by one Parquet per version
    /// ever written. Collapse is what makes that a correctness concern and not
    /// just disk: it replaces versions 1..3 with a single merged version, and
    /// the superseded sidecars hold the very rows the merged one now carries.
    #[tokio::test]
    async fn reconcile_retires_sidecars_a_collapse_superseded() {
        let tmp = tempfile::tempdir().unwrap();
        let cache_dir = tmp.path();
        let node_id = test_node_id();
        let schema = test_schema();

        let before = vec![
            test_version(1, "h1"),
            test_version(2, "h2"),
            test_version(3, "h3"),
        ];
        for v in &before {
            let batch = test_batch(&schema, &[v.version as i64], &["x"]);
            let stream: crate::version_cache::BatchStream =
                Box::pin(futures::stream::once(async move { Ok(batch) }));
            let _ = cache_write_version(cache_dir, "csv", &node_id, v, schema.clone(), stream)
                .await
                .unwrap();
        }
        let dir = cache_node_dir(cache_dir, "csv", &node_id);
        let count = |d: &Path| std::fs::read_dir(d).unwrap().count();
        assert_eq!(count(&dir), 3, "three versions cached");

        // A collapse merges 1..3 into one new, higher-numbered version with the
        // same content. `list_file_versions` would now return only version 4.
        let after = vec![test_version(4, "merged")];
        let missing = reconcile_cached_versions(cache_dir, "csv", &node_id, &after).unwrap();

        assert_eq!(
            missing.len(),
            1,
            "the merged version is not cached yet, so it must be reported missing"
        );
        assert_eq!(missing[0].version, 4);
        assert_eq!(
            count(&dir),
            0,
            "all three superseded sidecars must be gone; a cache that only adds \
             is how they survived to be double-counted"
        );

        // Cache the merged version, then reconcile again: steady state is a
        // no-op, neither deleting a live sidecar nor reporting it missing.
        let batch = test_batch(&schema, &[4], &["x"]);
        let stream: crate::version_cache::BatchStream =
            Box::pin(futures::stream::once(async move { Ok(batch) }));
        let _ = cache_write_version(cache_dir, "csv", &node_id, &after[0], schema, stream)
            .await
            .unwrap();
        let missing = reconcile_cached_versions(cache_dir, "csv", &node_id, &after).unwrap();
        assert!(
            missing.is_empty(),
            "live cached version must not be missing"
        );
        assert_eq!(count(&dir), 1, "live sidecar must survive reconciliation");
    }

    #[test]
    fn test_cache_node_dir() {
        let cache_dir = Path::new("/tmp/pond/cache");
        let node_id = test_node_id();
        let dir = cache_node_dir(cache_dir, "oteljson", &node_id);
        let dir_str = dir.to_str().unwrap();
        assert!(dir_str.starts_with("/tmp/pond/cache/oteljson_"));
        assert!(dir_str.contains(&node_id.to_string()));
    }

    #[test]
    fn test_cache_version_path() {
        let cache_dir = Path::new("/tmp/pond/cache");
        let node_id = test_node_id();
        let version = test_version(3, "abcdef1234567890");
        let path = cache_version_path(cache_dir, "csv", &node_id, &version);
        let filename = path.file_name().unwrap().to_str().unwrap();
        assert!(filename.starts_with("v3_abcdef1234567890"));
        assert!(filename.ends_with(".parquet"));
    }

    #[test]
    fn test_find_uncached_versions_all_missing() {
        let tmp = tempfile::tempdir().unwrap();
        let cache_dir = tmp.path();
        let node_id = test_node_id();
        let versions = vec![test_version(1, "aaa"), test_version(2, "bbb")];
        let uncached = find_uncached_versions(cache_dir, "oteljson", &node_id, &versions);
        assert_eq!(uncached.len(), 2);
    }

    #[test]
    fn test_find_uncached_versions_some_cached() {
        let tmp = tempfile::tempdir().unwrap();
        let cache_dir = tmp.path();
        let node_id = test_node_id();
        let versions = vec![test_version(1, "aaa"), test_version(2, "bbb")];

        // Pre-create the cache dir and v1's parquet file
        let v1_path = cache_version_path(cache_dir, "oteljson", &node_id, &versions[0]);
        std::fs::create_dir_all(v1_path.parent().unwrap()).unwrap();
        std::fs::write(&v1_path, b"fake parquet").unwrap();

        let uncached = find_uncached_versions(cache_dir, "oteljson", &node_id, &versions);
        assert_eq!(uncached.len(), 1);
        assert_eq!(uncached[0].version, 2);
    }

    #[tokio::test]
    async fn test_cache_write_version() {
        let tmp = tempfile::tempdir().unwrap();
        let cache_dir = tmp.path();
        let node_id = test_node_id();
        let version = test_version(1, "deadbeef");

        let schema = test_schema();
        let batch = test_batch(&schema, &[1000, 2000, 3000], &["a", "b", "c"]);

        let stream: Pin<
            Box<dyn Stream<Item = std::result::Result<RecordBatch, crate::error::Error>> + Send>,
        > = Box::pin(futures::stream::once(async move { Ok(batch) }));

        let path = cache_write_version(cache_dir, "oteljson", &node_id, &version, schema, stream)
            .await
            .unwrap();

        assert!(path.exists());
        assert!(path.to_str().unwrap().ends_with("v1_deadbeef.parquet"));

        // Verify the tmp file was cleaned up
        let tmp_path = path.with_extension("parquet.tmp");
        assert!(!tmp_path.exists());
    }

    #[tokio::test]
    async fn test_listing_table_from_cache() {
        let tmp = tempfile::tempdir().unwrap();
        let cache_dir = tmp.path();
        let node_id = test_node_id();

        let schema = test_schema();

        // Write two versions
        let mut versions = Vec::new();
        for i in 1_i64..=2 {
            let version = test_version(i as u64, &format!("hash{}", i));
            versions.push(version.clone());
            let batch = test_batch(&schema, &[i * 1000], &[&format!("val{}", i)]);
            let stream: Pin<
                Box<
                    dyn Stream<Item = std::result::Result<RecordBatch, crate::error::Error>> + Send,
                >,
            > = Box::pin(futures::stream::once({
                let batch = batch;
                async move { Ok(batch) }
            }));
            let _ =
                cache_write_version(cache_dir, "csv", &node_id, &version, schema.clone(), stream)
                    .await
                    .unwrap();
        }

        // Build ListingTable and verify
        let ctx = SessionContext::new();
        let table = listing_table_from_cache_bounded(
            cache_dir,
            "csv",
            &node_id,
            &versions,
            &tinyfs::SeriesReadBounds::NONE,
            &ctx,
        )
        .await
        .unwrap();

        // Should have the correct schema
        let table_schema = table.schema();
        assert_eq!(table_schema.fields().len(), 2);
        assert_eq!(table_schema.field(0).name(), "timestamp");
        assert_eq!(table_schema.field(1).name(), "value");
    }

    /// `listing_table_from_cache_bounded` includes only the version Parquets
    /// retained by the bounds: event-time prunes old versions (retaining any
    /// without a recorded bound), version_gt prunes at/below the watermark, and
    /// pruning everything yields an empty (0-row) table -- never a full scan.
    #[tokio::test]
    async fn test_listing_table_from_cache_bounded_prunes() {
        use datafusion::arrow::array::Int64Array as DfInt64Array;

        let tmp = tempfile::tempdir().unwrap();
        let cache_dir = tmp.path();
        let node_id = test_node_id();
        let schema = test_schema();

        // Three series versions, each one row, with distinct recorded event times.
        // v1 old (t=1000), v2 mid (t=2000), v3 new (t=3000).
        let versions = vec![
            test_series_version(1, "h1", 1000),
            test_series_version(2, "h2", 2000),
            test_series_version(3, "h3", 3000),
        ];
        for v in &versions {
            let batch = test_batch(&schema, &[v.version as i64], &["x"]);
            let stream: Pin<
                Box<
                    dyn Stream<Item = std::result::Result<RecordBatch, crate::error::Error>> + Send,
                >,
            > = Box::pin(futures::stream::once(async move { Ok(batch) }));
            let _ = cache_write_version(cache_dir, "jsonlogs", &node_id, v, schema.clone(), stream)
                .await
                .unwrap();
        }

        // Count rows a bounded listing table exposes.
        async fn count_rows(table: Arc<dyn TableProvider>) -> i64 {
            let ctx = SessionContext::new();
            let _ = ctx.register_table("t", table).unwrap();
            let batches = ctx
                .sql("SELECT COUNT(*) AS c FROM t")
                .await
                .unwrap()
                .collect()
                .await
                .unwrap();
            batches[0]
                .column(0)
                .as_any()
                .downcast_ref::<DfInt64Array>()
                .unwrap()
                .value(0)
        }

        let ctx = SessionContext::new();

        // NONE -> all three versions.
        let all = listing_table_from_cache_bounded(
            cache_dir,
            "jsonlogs",
            &node_id,
            &versions,
            &tinyfs::SeriesReadBounds::NONE,
            &ctx,
        )
        .await
        .unwrap();
        assert_eq!(count_rows(all).await, 3);

        // event_time_lo=2500 -> only v3 (max_event_time >= 2500).
        let hot = listing_table_from_cache_bounded(
            cache_dir,
            "jsonlogs",
            &node_id,
            &versions,
            &tinyfs::SeriesReadBounds::from_event_time_lo(2500),
            &ctx,
        )
        .await
        .unwrap();
        assert_eq!(count_rows(hot).await, 1);

        // version_gt=1 -> v2 and v3.
        let watermarked = listing_table_from_cache_bounded(
            cache_dir,
            "jsonlogs",
            &node_id,
            &versions,
            &tinyfs::SeriesReadBounds::from_version_gt(1),
            &ctx,
        )
        .await
        .unwrap();
        assert_eq!(count_rows(watermarked).await, 2);

        // event_time_lo above every recorded bound -> empty (0 rows), not a full scan.
        let empty = listing_table_from_cache_bounded(
            cache_dir,
            "jsonlogs",
            &node_id,
            &versions,
            &tinyfs::SeriesReadBounds::from_event_time_lo(9999),
            &ctx,
        )
        .await
        .unwrap();
        assert_eq!(count_rows(empty).await, 0);
    }

    #[tokio::test]
    async fn bounded_cache_preserves_live_schema_without_scanning_pruned_rows() {
        use arrow::array::Array;

        let tmp = tempfile::tempdir().unwrap();
        let node = test_node_id();
        let versions = vec![
            test_series_version(1, "old", 100),
            test_series_version(2, "new", 200),
        ];
        let old = RecordBatch::try_new(
            Arc::new(Schema::new(vec![
                Field::new("timestamp", DataType::Int64, false),
                Field::new("retired", DataType::Utf8, true),
            ])),
            vec![
                Arc::new(Int64Array::from(vec![100])),
                Arc::new(StringArray::from(vec!["old"])),
            ],
        )
        .unwrap();
        let new = RecordBatch::try_from_iter([(
            "timestamp",
            Arc::new(Int64Array::from(vec![200])) as arrow::array::ArrayRef,
        )])
        .unwrap();
        for (version, batch) in versions.iter().zip([old, new]) {
            _ = cache_write_version(
                tmp.path(),
                "jsonlogs",
                &node,
                version,
                batch.schema(),
                Box::pin(futures::stream::iter([Ok(batch)])),
            )
            .await
            .unwrap();
        }
        // A superseded or unselected sidecar must not contribute even its schema.
        let orphan = RecordBatch::try_from_iter([(
            "orphan",
            Arc::new(Int64Array::from(vec![999])) as arrow::array::ArrayRef,
        )])
        .unwrap();
        _ = cache_write_version(
            tmp.path(),
            "jsonlogs",
            &node,
            &test_series_version(3, "orphan", 999),
            orphan.schema(),
            Box::pin(futures::stream::iter([Ok(orphan)])),
        )
        .await
        .unwrap();

        let mut expected_schema = None;
        for (bounds, expected_times) in [
            (tinyfs::SeriesReadBounds::NONE, vec![100, 200]),
            (tinyfs::SeriesReadBounds::from_event_time_lo(150), vec![200]),
            (
                tinyfs::SeriesReadBounds {
                    event_time_lo: None,
                    version_gt: Some(1),
                },
                vec![200],
            ),
            (tinyfs::SeriesReadBounds::from_event_time_lo(300), vec![]),
        ] {
            for glob in [false, true] {
                let ctx = SessionContext::new();
                let table = if glob {
                    glob_cached_set_bounded(
                        tmp.path(),
                        "jsonlogs",
                        &[(node, versions.clone())],
                        &bounds,
                    )
                    .table_provider()
                    .await
                    .unwrap()
                } else {
                    listing_table_from_cache_bounded(
                        tmp.path(),
                        "jsonlogs",
                        &node,
                        &versions,
                        &bounds,
                        &ctx,
                    )
                    .await
                    .unwrap()
                };
                let schema = table.schema();
                assert!(schema.field_with_name("orphan").is_err());
                if let Some(expected) = &expected_schema {
                    assert_eq!(
                        &schema, expected,
                        "bounds must not change the logical schema"
                    );
                } else {
                    expected_schema = Some(schema);
                }
                _ = ctx.register_table("source", table).unwrap();
                let batches = ctx
                    .sql("SELECT timestamp, retired FROM source ORDER BY timestamp")
                    .await
                    .unwrap()
                    .collect()
                    .await
                    .unwrap();
                let mut times = Vec::new();
                for batch in batches {
                    let timestamps = batch
                        .column(0)
                        .as_any()
                        .downcast_ref::<Int64Array>()
                        .unwrap();
                    let retired = batch
                        .column(1)
                        .as_any()
                        .downcast_ref::<StringArray>()
                        .unwrap();
                    for index in 0..batch.num_rows() {
                        let time = timestamps.value(index);
                        times.push(time);
                        assert_eq!(retired.is_null(index), time == 200);
                    }
                }
                assert_eq!(times, expected_times);
            }
        }
        std::fs::remove_file(cache_version_path(
            tmp.path(),
            "jsonlogs",
            &node,
            &versions[0],
        ))
        .unwrap();
        assert!(
            listing_table_from_cache_bounded(
                tmp.path(),
                "jsonlogs",
                &node,
                &versions,
                &tinyfs::SeriesReadBounds::from_event_time_lo(150),
                &SessionContext::new(),
            )
            .await
            .is_err(),
            "a missing schema member must not silently narrow the schema"
        );
    }

    /// A version without a recorded `max_event_time` is always retained by an
    /// event-time bound -- a missing bound must never silently drop data.
    #[tokio::test]
    async fn test_bounded_retains_versions_without_event_time() {
        use datafusion::arrow::array::Int64Array as DfInt64Array;
        let tmp = tempfile::tempdir().unwrap();
        let cache_dir = tmp.path();
        let node_id = test_node_id();
        let schema = test_schema();

        // v1 has no recorded bound; v2 is old.
        let versions = vec![
            test_version(1, "h1"), // extended_metadata: None
            test_series_version(2, "h2", 1000),
        ];
        for v in &versions {
            let batch = test_batch(&schema, &[v.version as i64], &["x"]);
            let stream: Pin<
                Box<
                    dyn Stream<Item = std::result::Result<RecordBatch, crate::error::Error>> + Send,
                >,
            > = Box::pin(futures::stream::once(async move { Ok(batch) }));
            let _ = cache_write_version(cache_dir, "jsonlogs", &node_id, v, schema.clone(), stream)
                .await
                .unwrap();
        }

        let ctx = SessionContext::new();
        let table = listing_table_from_cache_bounded(
            cache_dir,
            "jsonlogs",
            &node_id,
            &versions,
            &tinyfs::SeriesReadBounds::from_event_time_lo(5000),
            &ctx,
        )
        .await
        .unwrap();
        let _ = ctx.register_table("t", table).unwrap();
        let batches = ctx
            .sql("SELECT COUNT(*) AS c FROM t")
            .await
            .unwrap()
            .collect()
            .await
            .unwrap();
        let c = batches[0]
            .column(0)
            .as_any()
            .downcast_ref::<DfInt64Array>()
            .unwrap()
            .value(0);
        // v2 (t=1000 < 5000) is pruned; v1 (no bound) is retained -> 1 row.
        assert_eq!(c, 1);
    }

    #[tokio::test]
    async fn glob_cached_set_scans_every_matched_node() {
        let tmp = tempfile::tempdir().unwrap();
        let cache_dir = tmp.path();

        let schema = test_schema();

        // Simulate two different nodes (different files matched by a glob)
        let node1 = test_node_id();
        let node2 = test_node_id();
        let v1 = test_version(1, "hash_a");
        let v2 = test_version(1, "hash_b");

        for (node_id, version, ts, val) in [
            (&node1, &v1, vec![100], vec!["foo"]),
            (&node2, &v2, vec![200], vec!["bar"]),
        ] {
            let batch = test_batch(&schema, &ts, &val);
            let stream: Pin<
                Box<
                    dyn Stream<Item = std::result::Result<RecordBatch, crate::error::Error>> + Send,
                >,
            > = Box::pin(futures::stream::once({
                let batch = batch;
                async move { Ok(batch) }
            }));
            let _ = cache_write_version(cache_dir, "csv", node_id, version, schema.clone(), stream)
                .await
                .unwrap();
        }

        // One explicit scan over both nodes' live versions.
        let nodes = vec![(node1, vec![v1.clone()]), (node2, vec![v2.clone()])];
        let ctx = SessionContext::new();
        let table = glob_cached_set(cache_dir, "csv", &nodes)
            .table_provider()
            .await
            .unwrap();

        let table_schema = table.schema();
        assert_eq!(table_schema.fields().len(), 2);

        // Execute a query to confirm both files are read
        let _ = ctx.register_table("source", table).unwrap();
        let df = ctx.sql("SELECT COUNT(*) as cnt FROM source").await.unwrap();
        let batches = df.collect().await.unwrap();
        let cnt = batches[0]
            .column(0)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap()
            .value(0);
        assert_eq!(cnt, 2); // One row from each node
    }

    /// Verify that the glob scan merges schemas across files
    /// with different columns (UNION ALL BY NAME semantics).  This catches the
    /// bug where schema inference from a single file drops columns that only
    /// exist in later files (e.g., sensors added over time).
    #[tokio::test]
    async fn glob_cached_set_merges_schemas_across_members() {
        let tmp = tempfile::tempdir().unwrap();
        let cache_dir = tmp.path();

        // File 1: schema has (timestamp, sensor_a)
        let schema1 = Arc::new(Schema::new(vec![
            Field::new("timestamp", DataType::Int64, false),
            Field::new("sensor_a", DataType::Utf8, true),
        ]));

        // File 2: schema has (timestamp, sensor_a, sensor_b)
        let schema2 = Arc::new(Schema::new(vec![
            Field::new("timestamp", DataType::Int64, false),
            Field::new("sensor_a", DataType::Utf8, true),
            Field::new("sensor_b", DataType::Utf8, true),
        ]));

        let node1 = test_node_id();
        let node2 = test_node_id();
        let v1 = test_series_version(1, "hash_merge_a", 1000);
        let v2 = test_series_version(1, "hash_merge_b", 1000);

        // Write file 1 with schema1
        let batch1 = RecordBatch::try_new(
            schema1.clone(),
            vec![
                Arc::new(Int64Array::from(vec![100])),
                Arc::new(StringArray::from(vec![Some("a1")])),
            ],
        )
        .unwrap();
        let stream1: Pin<
            Box<dyn Stream<Item = std::result::Result<RecordBatch, crate::error::Error>> + Send>,
        > = Box::pin(futures::stream::once({
            let b = batch1;
            async move { Ok(b) }
        }));
        let _ = cache_write_version(cache_dir, "csv", &node1, &v1, schema1.clone(), stream1)
            .await
            .unwrap();

        // Write file 2 with schema2
        let batch2 = RecordBatch::try_new(
            schema2.clone(),
            vec![
                Arc::new(Int64Array::from(vec![200])),
                Arc::new(StringArray::from(vec![Some("a2")])),
                Arc::new(StringArray::from(vec![Some("b2")])),
            ],
        )
        .unwrap();
        let stream2: Pin<
            Box<dyn Stream<Item = std::result::Result<RecordBatch, crate::error::Error>> + Send>,
        > = Box::pin(futures::stream::once({
            let b = batch2;
            async move { Ok(b) }
        }));
        let _ = cache_write_version(cache_dir, "csv", &node2, &v2, schema2.clone(), stream2)
            .await
            .unwrap();

        // Merged schema must carry all 3 columns across the two members.
        let nodes = vec![(node1, vec![v1.clone()]), (node2, vec![v2.clone()])];
        let ctx = SessionContext::new();
        let table = glob_cached_set(cache_dir, "csv", &nodes)
            .table_provider()
            .await
            .unwrap();

        let table_schema = table.schema();
        let field_names: Vec<&str> = table_schema
            .fields()
            .iter()
            .map(|f| f.name().as_str())
            .collect();
        assert!(
            field_names.contains(&"timestamp"),
            "merged schema must contain timestamp"
        );
        assert!(
            field_names.contains(&"sensor_a"),
            "merged schema must contain sensor_a"
        );
        assert!(
            field_names.contains(&"sensor_b"),
            "merged schema must contain sensor_b (from second file)"
        );

        // Query the data -- sensor_b should be NULL for file 1's row
        let _ = ctx.register_table("source", table).unwrap();
        let df = ctx
            .sql("SELECT timestamp, sensor_a, sensor_b FROM source ORDER BY timestamp")
            .await
            .unwrap();
        let batches = df.collect().await.unwrap();
        assert_eq!(batches.len(), 1);

        use arrow::array::Array;

        let ts_col = batches[0]
            .column(0)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap();
        assert_eq!(ts_col.value(0), 100);
        assert_eq!(ts_col.value(1), 200);

        let sb_col = batches[0]
            .column(2)
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        assert!(sb_col.is_null(0), "sensor_b should be NULL for file 1");
        assert_eq!(sb_col.value(1), "b2");

        // Even when every member is pruned, its schema remains available
        // through explicit live paths, never through a directory listing.
        let empty = glob_cached_set_bounded(
            cache_dir,
            "csv",
            &nodes,
            &tinyfs::SeriesReadBounds::from_event_time_lo(9999),
        )
        .table_provider()
        .await
        .unwrap();
        assert_eq!(empty.schema().fields().len(), 3);
        let empty_ctx = SessionContext::new();
        let _ = empty_ctx.register_table("source", empty).unwrap();
        let empty_batches = empty_ctx
            .sql("SELECT COUNT(*) FROM source")
            .await
            .unwrap()
            .collect()
            .await
            .unwrap();
        assert_eq!(
            empty_batches[0]
                .column(0)
                .as_any()
                .downcast_ref::<Int64Array>()
                .unwrap()
                .value(0),
            0
        );
    }
}
