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
//! - Scans selected Parquets directly. Where chunks of one OTLP file observe
//!   the same timestamp, their rows merge into one, as the byte stream's pivot
//!   does. Footer statistics and the timestamp column locate those rows, and
//!   the scan keeps a constant number of partitions however many chunks exist.

use arrow::array::{Array, ArrayRef, Float64Array, TimestampNanosecondArray};
use arrow::datatypes::SchemaRef;
use arrow::record_batch::RecordBatch;
use datafusion::catalog::TableProvider;
use datafusion::execution::context::SessionContext;
use futures::{StreamExt, TryStreamExt};
use parquet::arrow::{ParquetRecordBatchStreamBuilder, ProjectionMask};
use parquet::file::metadata::RowGroupMetaData;
use parquet::file::statistics::Statistics;
use std::collections::{BTreeMap, BTreeSet, HashMap};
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

/// A format scan over explicit sidecars. Rows concatenate, except that the
/// rows of one OTLP file's chunks at a shared timestamp merge into one row.
#[derive(Debug, Clone)]
pub struct FormatCachedSet {
    sidecars: CachedSet,
    otel: bool,
    ambiguous_node: Option<tinyfs::NodeID>,
    /// The sidecars of each OTLP file with several retained chunks, in
    /// byte-stream order.
    chunked_files: Vec<Vec<usize>>,
}

impl FormatCachedSet {
    fn new(scheme: &str) -> Self {
        Self {
            sidecars: CachedSet::empty(),
            otel: scheme == "oteljson",
            ambiguous_node: None,
            chunked_files: Vec::new(),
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
        let mut order = Vec::new();
        let set = node_sidecars(cache_dir, scheme, node_id).cached_set(&live, |v| {
            if !self.otel {
                return bounds.retains(version_max_event_time(v), v.version as i64);
            }
            let retained = retains_otel_chunk(bounds, v, version_event_time_range(scheme, v));
            if retained {
                order.push(otel_chunk_order(v));
            }
            retained
        });
        // A missing sidecar fails the read before these indexes are used.
        if order.len() > 1 && set.missing().is_empty() {
            let mut chunks: Vec<_> = order.into_iter().zip(offset..).collect();
            chunks.sort_unstable();
            self.chunked_files
                .push(chunks.into_iter().map(|(_, i)| i).collect());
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
        use datafusion::prelude::{col, lit};
        use datafusion::scalar::ScalarValue;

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
        let shared = self.shared_observations().await?;
        if shared.times.is_empty() {
            return self.sidecars.scan_members(schema, all);
        }
        // Operators above a union run once per input partition, and each
        // spillable one receives an equal share of the memory pool, so the
        // width of this plan must stay constant as chunks accumulate.
        let merged = self.merge_shared(&schema, &metrics, &shared).await?;
        let ctx = SessionContext::new();
        let times = shared
            .times
            .iter()
            .map(|&t| lit(ScalarValue::TimestampNanosecond(Some(t), None)))
            .collect();
        let holders = self
            .sidecars
            .scan_members(schema.clone(), shared.files.iter().copied())?;
        let mut rows = ctx
            .read_table(holders)?
            .filter(col("timestamp").in_list(times, true))?
            .union(ctx.read_batch(merged)?)?;
        if shared.files.len() < self.files().len() {
            let plain = self
                .sidecars
                .scan_members(schema, all.filter(|i| !shared.files.contains(i)))?;
            rows = rows.union(ctx.read_table(plain)?)?;
        }
        Ok(rows.into_view())
    }

    /// The timestamps that two chunks of one OTLP file both observe, and the
    /// sidecars with a row at any of them.
    ///
    /// Footer statistics give each chunk's time range. Only the timestamp
    /// column of row groups where ranges of one file overlap is read.
    async fn shared_observations(&self) -> Result<SharedObservations> {
        let mut shared = SharedObservations::default();
        for chunks in &self.chunked_files {
            let ranges: Vec<_> = futures::stream::iter(chunks.iter().copied())
                .map(|i| sidecar_time_range(&self.files()[i]))
                .buffered(SIDECAR_READS)
                .try_collect()
                .await?;
            let overlaps = overlapping_times(&ranges);
            if overlaps.is_empty() {
                continue;
            }
            let overlaps = &overlaps;
            let times: Vec<_> = futures::stream::iter(chunks.iter().copied().zip(ranges))
                .map(|(i, range)| async move {
                    let path = &self.files()[i];
                    if !range.is_some_and(|(lo, hi)| intersects(overlaps, lo, hi)) {
                        return Ok(Vec::new());
                    }
                    let mut times = Vec::new();
                    for batch in
                        read_sidecar(path, true, |lo, hi| intersects(overlaps, lo, hi)).await?
                    {
                        times.extend(
                            sidecar_times(path, &batch)?
                                .iter()
                                .flatten()
                                .filter(|&t| intersects(overlaps, t, t)),
                        );
                    }
                    Ok::<_, crate::Error>(times)
                })
                .buffered(SIDECAR_READS)
                .try_collect()
                .await?;
            let mut first = HashMap::new();
            for (&file, times) in chunks.iter().zip(times) {
                for time in times {
                    let owner = *first.entry(time).or_insert(file);
                    if owner != file {
                        _ = shared.times.insert(time);
                        _ = shared.files.insert(owner);
                        _ = shared.files.insert(file);
                    }
                }
            }
        }
        Ok(shared)
    }

    /// One row per OTLP file and shared timestamp, holding each metric's last
    /// non-null value in byte-stream order, as the byte stream's pivot does.
    ///
    /// A sidecar holding a shared timestamp of another file contributes its
    /// row at that timestamp unchanged, since the scan of its other rows
    /// filters every shared timestamp.
    async fn merge_shared(
        &self,
        schema: &SchemaRef,
        metrics: &[String],
        shared: &SharedObservations,
    ) -> Result<RecordBatch> {
        let mut rows: BTreeMap<(usize, i64), Vec<Option<f64>>> = BTreeMap::new();
        let wanted = |lo: i64, hi: i64| shared.times.range(lo..=hi).next().is_some();
        for (file, chunks) in self.chunked_files.iter().enumerate() {
            for i in chunks.iter().copied().filter(|i| shared.files.contains(i)) {
                let path = &self.files()[i];
                for batch in read_sidecar(path, false, wanted).await? {
                    let times = sidecar_times(path, &batch)?;
                    let values = metrics
                        .iter()
                        .map(|metric| {
                            batch
                                .column_by_name(metric)
                                .map(|column| {
                                    column.as_any().downcast_ref::<Float64Array>().ok_or_else(
                                        || {
                                            sidecar_error(
                                                path,
                                                format!("'{metric}' is not Float64"),
                                            )
                                        },
                                    )
                                })
                                .transpose()
                        })
                        .collect::<Result<Vec<_>>>()?;
                    for (row, time) in times.iter().enumerate() {
                        let Some(time) = time.filter(|t| shared.times.contains(t)) else {
                            continue;
                        };
                        let merged = rows
                            .entry((file, time))
                            .or_insert_with(|| vec![None; metrics.len()]);
                        for (slot, column) in merged.iter_mut().zip(&values) {
                            if let Some(column) = column
                                && column.is_valid(row)
                            {
                                *slot = Some(column.value(row));
                            }
                        }
                    }
                }
            }
        }
        let mut columns: Vec<ArrayRef> = vec![Arc::new(
            TimestampNanosecondArray::from_iter_values(rows.keys().map(|&(_, time)| time)),
        )];
        for m in 0..metrics.len() {
            columns.push(Arc::new(
                rows.values().map(|row| row[m]).collect::<Float64Array>(),
            ));
        }
        RecordBatch::try_new(schema.clone(), columns)
            .map_err(|error| crate::Error::Arrow(error.to_string()))
    }
}

/// Concurrent reads of one OTLP file's sidecars.
const SIDECAR_READS: usize = 16;

#[derive(Default)]
struct SharedObservations {
    times: BTreeSet<i64>,
    files: BTreeSet<usize>,
}

fn sidecar_error(path: &Path, error: impl std::fmt::Display) -> crate::Error {
    crate::Error::Arrow(format!(
        "Failed to read OTLP sidecar '{}': {error}",
        path.display()
    ))
}

async fn open_sidecar(path: &Path) -> Result<ParquetRecordBatchStreamBuilder<tokio::fs::File>> {
    let file = tokio::fs::File::open(path)
        .await
        .map_err(|error| sidecar_error(path, error))?;
    ParquetRecordBatchStreamBuilder::new(file)
        .await
        .map_err(|error| sidecar_error(path, error))
}

/// The timestamp column's leaf index, and each row group's timestamp range;
/// `None` marks a row group without rows.
fn row_group_times(
    path: &Path,
    builder: &ParquetRecordBatchStreamBuilder<tokio::fs::File>,
) -> Result<(usize, Vec<Option<(i64, i64)>>)> {
    let leaf = builder
        .parquet_schema()
        .columns()
        .iter()
        .position(|column| column.path().parts() == ["timestamp"])
        .ok_or_else(|| sidecar_error(path, "no timestamp column"))?;
    let ranges = builder
        .metadata()
        .row_groups()
        .iter()
        .map(|row_group| row_group_range(path, row_group, leaf))
        .collect::<Result<_>>()?;
    Ok((leaf, ranges))
}

fn row_group_range(
    path: &Path,
    row_group: &RowGroupMetaData,
    leaf: usize,
) -> Result<Option<(i64, i64)>> {
    if row_group.num_rows() == 0 {
        return Ok(None);
    }
    let range = match row_group.column(leaf).statistics() {
        Some(Statistics::Int64(stats)) => stats.min_opt().copied().zip(stats.max_opt().copied()),
        Some(stats) => {
            return Err(sidecar_error(
                path,
                format!("timestamp statistics are {}", stats.physical_type()),
            ));
        }
        None => None,
    };
    match range {
        Some((lo, hi)) if lo > hi => Err(sidecar_error(
            path,
            format!("timestamp statistics run backwards, {lo} > {hi}"),
        )),
        Some(range) => Ok(Some(range)),
        // Absent statistics are unknown and select the whole row group.
        None => Ok(Some((i64::MIN, i64::MAX))),
    }
}

/// A sidecar's timestamp range, or `None` when it has no rows.
async fn sidecar_time_range(path: &Path) -> Result<Option<(i64, i64)>> {
    let (_, ranges) = row_group_times(path, &open_sidecar(path).await?)?;
    Ok(ranges
        .into_iter()
        .flatten()
        .reduce(|(lo, hi), (l, h)| (lo.min(l), hi.max(h))))
}

/// The row groups whose timestamp ranges satisfy `wanted`, with only the
/// timestamp column when `times_only`.
async fn read_sidecar(
    path: &Path,
    times_only: bool,
    wanted: impl Fn(i64, i64) -> bool,
) -> Result<Vec<RecordBatch>> {
    let builder = open_sidecar(path).await?;
    let (leaf, ranges) = row_group_times(path, &builder)?;
    let row_groups: Vec<_> = ranges
        .into_iter()
        .enumerate()
        .filter_map(|(i, range)| range.filter(|&(lo, hi)| wanted(lo, hi)).map(|_| i))
        .collect();
    if row_groups.is_empty() {
        return Ok(Vec::new());
    }
    let mut builder = builder.with_row_groups(row_groups);
    if times_only {
        let mask = ProjectionMask::leaves(builder.parquet_schema(), [leaf]);
        builder = builder.with_projection(mask);
    }
    builder
        .build()
        .map_err(|error| sidecar_error(path, error))?
        .try_collect()
        .await
        .map_err(|error| sidecar_error(path, error))
}

fn sidecar_times<'a>(path: &Path, batch: &'a RecordBatch) -> Result<&'a TimestampNanosecondArray> {
    batch
        .column_by_name("timestamp")
        .and_then(|column| column.as_any().downcast_ref())
        .ok_or_else(|| sidecar_error(path, "expected a nanosecond timestamp column"))
}

/// The times inside at least two of `ranges`, as sorted, disjoint, closed
/// intervals.
fn overlapping_times(ranges: &[Option<(i64, i64)>]) -> Vec<(i64, i64)> {
    let mut sorted: Vec<_> = ranges.iter().flatten().copied().collect();
    sorted.sort_unstable();
    let mut overlaps: Vec<(i64, i64)> = Vec::new();
    let mut reach: Option<i64> = None;
    for (lo, hi) in sorted {
        // [lo, min(hi, reach)] lies inside this range and an earlier one.
        if let Some(r) = reach
            && lo <= r
        {
            let end = hi.min(r);
            match overlaps.last_mut() {
                Some(last) if lo <= last.1 => last.1 = last.1.max(end),
                _ => overlaps.push((lo, end)),
            }
        }
        reach = Some(reach.map_or(hi, |r| r.max(hi)));
    }
    overlaps
}

/// Whether `[lo, hi]` meets one of the sorted, disjoint `intervals`.
fn intersects(intervals: &[(i64, i64)], lo: i64, hi: i64) -> bool {
    let next = intervals.partition_point(|&(_, end)| end < lo);
    intervals.get(next).is_some_and(|&(start, _)| start <= hi)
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
        let mut meta = HashMap::new();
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

    type OtelRow = (i64, Option<f64>, Option<f64>);

    fn sorted(mut rows: Vec<OtelRow>) -> Vec<OtelRow> {
        rows.sort_by(|x, y| x.partial_cmp(y).unwrap());
        rows
    }

    /// Caches one OTLP chunk holding the listed metrics.
    async fn cache_otel_chunk(
        cache: &Path,
        node: &tinyfs::NodeID,
        version: &FileVersionInfo,
        times: &[i64],
        metrics: &[(&str, &[Option<f64>])],
    ) {
        let names: Vec<_> = metrics.iter().map(|(name, _)| (*name).to_owned()).collect();
        let schema = crate::format::oteljson::create_arrow_schema(&names);
        let mut columns: Vec<ArrayRef> =
            vec![Arc::new(TimestampNanosecondArray::from(times.to_vec()))];
        for (_, values) in metrics {
            columns.push(Arc::new(Float64Array::from(values.to_vec())));
        }
        let batch = RecordBatch::try_new(schema.clone(), columns).unwrap();
        _ = cache_write_version(
            cache,
            "oteljson",
            node,
            version,
            schema,
            Box::pin(futures::stream::iter([Ok(batch)])),
        )
        .await
        .unwrap();
    }

    /// `count` chunks of one file whose time ranges each overlap the next at
    /// distinct timestamps, as hourly chunks on site-staging do.
    async fn interleaved_chunks(
        cache: &Path,
        node: &tinyfs::NodeID,
        count: i64,
    ) -> Vec<FileVersionInfo> {
        let mut versions = Vec::new();
        for k in 0..count {
            let version = test_series_version(k as u64 + 1, &format!("chunk{k}"), 0);
            let t = 1000 + 10 * k;
            let x: &[Option<f64>] = &[Some(k as f64), None];
            cache_otel_chunk(cache, node, &version, &[t, t + 15], &[("x", x)]).await;
            versions.push(version);
        }
        versions
    }

    fn interleaved_rows(count: i64) -> impl Iterator<Item = OtelRow> {
        (0..count).flat_map(|k| {
            [
                (1000 + 10 * k, Some(k as f64), None),
                (1015 + 10 * k, None, None),
            ]
        })
    }

    /// The most partitions any stage of `plan` has.
    fn widest(plan: &Arc<dyn datafusion::physical_plan::ExecutionPlan>) -> usize {
        plan.children().into_iter().map(widest).fold(
            plan.properties().output_partitioning().partition_count(),
            usize::max,
        )
    }

    /// The widest stage of the scan, and its `(timestamp, x, y)` rows.
    async fn read_otel(set: &FormatCachedSet) -> (usize, Vec<OtelRow>) {
        let ctx = SessionContext::new_with_config(
            datafusion::prelude::SessionConfig::new().with_target_partitions(2),
        );
        let table = set.table_provider().await.unwrap();
        let plan = ctx
            .read_table(table)
            .unwrap()
            .create_physical_plan()
            .await
            .unwrap();
        let width = widest(&plan);
        let batches = datafusion::physical_plan::collect(plan, ctx.task_ctx())
            .await
            .unwrap();
        let mut rows = Vec::new();
        for batch in &batches {
            let times = batch
                .column_by_name("timestamp")
                .unwrap()
                .as_any()
                .downcast_ref::<TimestampNanosecondArray>()
                .unwrap();
            let metric = |name| {
                batch.column_by_name(name).map(|column| {
                    column
                        .as_any()
                        .downcast_ref::<Float64Array>()
                        .unwrap()
                        .clone()
                })
            };
            let (x, y) = (metric("x"), metric("y"));
            let value = |column: &Option<Float64Array>, row| {
                column
                    .as_ref()
                    .filter(|c| c.is_valid(row))
                    .map(|c| c.value(row))
            };
            for row in 0..batch.num_rows() {
                rows.push((times.value(row), value(&x, row), value(&y, row)));
            }
        }
        (width, sorted(rows))
    }

    /// Hourly chunks overlap in time without sharing a timestamp. They read as
    /// one plain scan whose width is independent of the chunk count: an input
    /// per chunk split site-staging's memory pool into thousands of shares.
    #[tokio::test]
    async fn otel_interleaved_chunks_scan_at_constant_width() {
        let cache = tempfile::tempdir().unwrap();
        let node = test_node_id();
        let versions = interleaved_chunks(cache.path(), &node, 40).await;
        let set = glob_cached_set(cache.path(), "oteljson", &[(node, versions)]);
        let (width, rows) = read_otel(&set).await;
        assert!(width <= 2, "40 chunks scan {width} partitions wide");
        assert_eq!(rows, sorted(interleaved_rows(40).collect()));
    }

    /// Chunks of one file at a shared timestamp merge into one row holding
    /// each metric's last value in byte-stream order, and the scan keeps a
    /// constant width beside a file of many plain chunks.
    #[tokio::test]
    async fn otel_shared_timestamps_merge_at_constant_width() {
        let cache = tempfile::tempdir().unwrap();
        let dir = cache.path();
        let (a, b, c) = (test_node_id(), test_node_id(), test_node_id());
        let a_versions: Vec<_> = (1..=3)
            .map(|v| test_series_version(v, &format!("a{v}"), 0))
            .collect();
        let x: &[Option<f64>] = &[Some(1.), Some(2.)];
        let y: &[Option<f64>] = &[Some(1.), None];
        cache_otel_chunk(dir, &a, &a_versions[0], &[100, 200], &[("x", x), ("y", y)]).await;
        let y: &[Option<f64>] = &[Some(20.), Some(3.)];
        cache_otel_chunk(dir, &a, &a_versions[1], &[200, 300], &[("y", y)]).await;
        let x: &[Option<f64>] = &[Some(30.)];
        cache_otel_chunk(dir, &a, &a_versions[2], &[300], &[("x", x)]).await;
        let b_versions: Vec<_> = (1..=2)
            .map(|v| test_series_version(v, &format!("b{v}"), 0))
            .collect();
        // b's row at 200 shares its timestamp only with chunks of a.
        let x: &[Option<f64>] = &[Some(7.), Some(4.)];
        cache_otel_chunk(dir, &b, &b_versions[0], &[200, 400], &[("x", x)]).await;
        let y: &[Option<f64>] = &[Some(40.)];
        cache_otel_chunk(dir, &b, &b_versions[1], &[400], &[("y", y)]).await;
        let c_versions = interleaved_chunks(dir, &c, 24).await;
        let nodes = [(a, a_versions), (b, b_versions), (c, c_versions)];
        let set = glob_cached_set(dir, "oteljson", &nodes);
        let (width, rows) = read_otel(&set).await;
        // Two partitions for each scan, and one for the merged rows.
        assert!(width <= 5, "the merging scan is {width} partitions wide");
        let mut expected = vec![
            (100, Some(1.), Some(1.)),
            (200, Some(2.), Some(20.)),
            (200, Some(7.), None),
            (300, Some(30.), Some(3.)),
            (400, Some(4.), Some(40.)),
        ];
        expected.extend(interleaved_rows(24));
        assert_eq!(rows, sorted(expected));
    }

    #[test]
    fn overlapping_times_are_the_times_two_ranges_cover() {
        let ranges = [
            Some((0, 100)),
            None,
            Some((10, 20)),
            Some((50, 60)),
            Some((55, 120)),
        ];
        let overlaps = overlapping_times(&ranges);
        assert_eq!(overlaps, [(10, 20), (50, 100)]);
        assert!(intersects(&overlaps, 0, 10));
        assert!(intersects(&overlaps, 20, 20));
        assert!(!intersects(&overlaps, 21, 49));
        assert!(!intersects(&overlaps, 101, 200));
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
            Arc::new(Int64Array::from(vec![200])) as ArrayRef,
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
            Arc::new(Int64Array::from(vec![999])) as ArrayRef,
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
