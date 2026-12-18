// SPDX-FileCopyrightText: 2025 Caspar Water Company
//
// SPDX-License-Identifier: Apache-2.0

//! Read live series metadata for pack maintenance; spool selected inline payloads in a separate pass.

use super::{SeriesVersionData, repeated_live_version, series_version_data};
use crate::{PackWork, StewardError};
use datafusion::execution::context::SessionContext;
use futures::StreamExt;
use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::io::SeekFrom;
use std::time::{Duration, Instant};
use sync_store::content::PayloadKind;
use tlogfs::schema::{CollapseRange, live_series_versions};
use tokio::io::{AsyncReadExt, AsyncSeekExt, AsyncWriteExt};

/// Disk-backed inline-content source shared by every series repacked in one
/// maintenance run.
///
/// One pond-wide Delta scan writes each requested inline payload to an unnamed
/// temporary file and retains only `(offset, length)` metadata in memory.
/// Callers then take one version at a time in logical order. This preserves
/// the one-leaf memory bound without issuing a complete Delta query per leaf
/// or per series.
pub(crate) struct SeriesInlineContentSpool {
    file: tokio::fs::File,
    entries: HashMap<(String, i64), Option<(u64, u64)>>,
    delta_scans: usize,
}

impl SeriesInlineContentSpool {
    /// Number of DataFusion content scans actually started to build this spool.
    #[must_use]
    pub(crate) fn delta_scans(&self) -> usize {
        self.delta_scans
    }

    /// Read and remove one expected version's inline payload.
    ///
    /// `None` means the row was externalized to `_large_files`; a missing row
    /// is an error rather than being confused with externalized content.
    pub(crate) async fn take(
        &mut self,
        pond_id: &str,
        node_id: &str,
        version: i64,
    ) -> Result<Option<Vec<u8>>, StewardError> {
        let entry = self
            .entries
            .remove(&(node_id.to_string(), version))
            .ok_or_else(|| {
            StewardError::DeltaLake(format!(
                "node {pond_id}/{node_id} version {version}: expected inline-content row is missing"
            ))
        })?;
        let Some((offset, length)) = entry else {
            return Ok(None);
        };
        let length = usize::try_from(length).map_err(|_| {
            StewardError::Content(format!(
                "node {pond_id}/{node_id} version {version}: inline content is too large to read"
            ))
        })?;
        let _position = self.file.seek(SeekFrom::Start(offset)).await?;
        let mut bytes = vec![0u8; length];
        let _bytes_read = self.file.read_exact(&mut bytes).await?;
        Ok(Some(bytes))
    }
}

#[derive(serde::Deserialize)]
struct InlineContentRow {
    node_id: String,
    version: i64,
    content: Option<Vec<u8>>,
}

// A different series may still need every version. Keep its broad version
// predicate from pulling a retained file prefix back into the shared stream.
fn suffix_filter(
    requested: &HashMap<String, (PayloadKind, HashSet<i64>)>,
    suffixes: &HashSet<String>,
) -> String {
    if suffixes.is_empty() {
        return String::new();
    }
    let mut filter = String::from(" AND CASE node_id");
    for node in suffixes {
        let versions = &requested[node].1;
        let ordered: BTreeSet<_> = versions.iter().copied().collect();
        let clause = match (ordered.first(), ordered.last()) {
            (Some(lo), Some(hi)) if hi.abs_diff(*lo) == ordered.len() as u64 - 1 => {
                format!("version BETWEEN {lo} AND {hi}")
            }
            (Some(_), Some(_)) => {
                let list = ordered
                    .iter()
                    .map(i64::to_string)
                    .collect::<Vec<_>>()
                    .join(", ");
                format!("version IN ({list})")
            }
            _ => "false".to_string(),
        };
        filter.push_str(&format!(" WHEN '{node}' THEN {clause}"));
    }
    filter.push_str(" ELSE true END");
    filter
}

/// Scan all series selected for one maintenance run once and spool their
/// requested inline payloads to disk.
///
/// The compact predicate is the intersection of requested node IDs and
/// versions. The explicit version range remains useful for Parquet pruning
/// when DataFusion declines to rewrite a long `IN` list into its pruning
/// predicate. The query can return cross-product rows that were not requested;
/// those are discarded before their payload is spooled. It deliberately has no
/// `ORDER BY`: pack maintenance already knows each series' live logical order
/// from [`read_series_live_metadata_ordered`], while sorting payloads inside
/// DataFusion could retain a whole series in memory. A one-row output batch
/// keeps deserialization bounded; the temporary file supplies random access
/// when callers consume versions in logical order.
///
/// # Errors
///
/// Returns an error if the query fails, a requested row is absent, or more
/// than one row shares a requested `(pond_id, node_id, version)` key.
pub(crate) async fn spool_series_inline_content(
    table: deltalake::DeltaTable,
    spool_directory: &std::path::Path,
    pond_id: &str,
    requested: &HashMap<String, (PayloadKind, HashSet<i64>)>,
    suffixes: &HashSet<String>,
    work: &mut PackWork,
) -> Result<SeriesInlineContentSpool, StewardError> {
    let file = tempfile::tempfile_in(spool_directory)?;
    let mut requested_count = 0;
    for (kind, versions) in requested.values() {
        requested_count += versions.len();
        work.for_kind(*kind).requested_versions += versions.len();
    }
    let mut spool = SeriesInlineContentSpool {
        file: tokio::fs::File::from_std(file),
        entries: HashMap::with_capacity(requested_count),
        delta_scans: 0,
    };
    if requested_count == 0 {
        return Ok(spool);
    }

    let trace = log::log_enabled!(target: "pond::maintain_phases", log::Level::Debug);
    let start = || trace.then(Instant::now);
    let setup = start();
    let node_ids = requested
        .keys()
        .map(|node_id| format!("'{node_id}'"))
        .collect::<Vec<_>>()
        .join(", ");
    let versions = requested
        .values()
        .flat_map(|(_, versions)| versions.iter().copied())
        .collect::<BTreeSet<_>>();
    let min_version = *versions
        .first()
        .expect("nonempty request has a minimum version");
    let max_version = *versions
        .last()
        .expect("nonempty request has a maximum version");
    let versions = versions
        .into_iter()
        .map(|version| version.to_string())
        .collect::<Vec<_>>()
        .join(", ");
    let ctx = utilities::query_session::pond_session_with_batch_size(1)?;
    let provider = table
        .table_provider()
        .await
        .map_err(|e| StewardError::DeltaLake(e.to_string()))?;
    let _previous = ctx
        .register_table("series_live", provider)
        .map_err(|e| StewardError::DeltaLake(e.to_string()))?;
    let filter = suffix_filter(requested, suffixes);
    let sql = format!(
        "SELECT node_id, version, content FROM series_live \
         WHERE pond_id = '{pond_id}' AND node_id IN ({node_ids}) \
         AND version BETWEEN {min_version} AND {max_version} \
         AND version IN ({versions}){filter}",
    );
    let mut stream = ctx
        .sql(&sql)
        .await
        .map_err(|e| StewardError::DeltaLake(e.to_string()))?
        .execute_stream()
        .await
        .map_err(|e| StewardError::DeltaLake(e.to_string()))?;
    spool.delta_scans = 1;

    let setup = setup.map(|t| t.elapsed()).unwrap_or_default();
    let mut wait = Duration::ZERO;
    let mut decode = Duration::ZERO;
    let mut write = Duration::ZERO;
    let mut batches = 0usize;
    let mut offset = 0u64;
    loop {
        let poll = start();
        let batch = stream.next().await;
        if let Some(t) = poll {
            wait += t.elapsed();
        }
        let Some(batch) = batch else { break };
        let batch = batch.map_err(|e| StewardError::DeltaLake(e.to_string()))?;
        batches += 1;
        let parse = start();
        let rows: Vec<InlineContentRow> = serde_arrow::from_record_batch(&batch)
            .map_err(|e| StewardError::DeltaLake(e.to_string()))?;
        if let Some(t) = parse {
            decode += t.elapsed();
        }
        for row in rows {
            let (kind, versions) = requested.get(&row.node_id).ok_or_else(|| {
                StewardError::DeltaLake(format!(
                    "pond {pond_id}: inline-content scan returned unexpected node {}",
                    row.node_id
                ))
            })?;
            // Count the SQL cross product before discarding unrequested pairs.
            let counts = work.for_kind(*kind);
            counts.delta_rows += 1;
            counts.delta_bytes += row.content.as_ref().map_or(0, |bytes| bytes.len() as u64);
            if !versions.contains(&row.version) {
                continue;
            }
            let key = (row.node_id.clone(), row.version);
            let entry = match row.content {
                Some(bytes) => {
                    let length = u64::try_from(bytes.len()).map_err(|_| {
                        StewardError::Content(format!(
                            "node {pond_id}/{} version {}: inline content is too large",
                            row.node_id, row.version
                        ))
                    })?;
                    let io = start();
                    spool.file.write_all(&bytes).await?;
                    if let Some(t) = io {
                        write += t.elapsed();
                    }
                    let entry = Some((offset, length));
                    offset = offset.checked_add(length).ok_or_else(|| {
                        StewardError::Content(format!(
                            "pond {pond_id}: inline-content spool length overflow"
                        ))
                    })?;
                    counts.spooled_bytes += length;
                    entry
                }
                None => None,
            };
            if spool.entries.insert(key, entry).is_some() {
                return Err(StewardError::DeltaLake(format!(
                    "node {pond_id}/{} version {}: multiple rows share one \
                     (pond_id, node_id, version) key",
                    row.node_id, row.version
                )));
            }
        }
    }

    if spool.entries.len() != requested_count {
        let missing = requested
            .iter()
            .flat_map(|(node, (_, versions))| versions.iter().map(move |v| (node.clone(), *v)))
            .filter(|key| !spool.entries.contains_key(key))
            .map(|(node_id, version)| format!("{node_id}@{version}"))
            .collect::<Vec<_>>()
            .join(", ");
        return Err(StewardError::DeltaLake(format!(
            "pond {pond_id}: requested inline-content rows are missing for [{missing}]"
        )));
    }
    let io = start();
    spool.file.flush().await?;
    if let Some(t) = io {
        write += t.elapsed();
        log::debug!(target: "pond::maintain_phases",
            "Pack spool detail batches={batches} setup_ms={} stream_wait_ms={} decode_ms={} write_ms={}",
            setup.as_millis(), wait.as_millis(), decode.as_millis(), write.as_millis());
    }
    Ok(spool)
}

/// Read a batch of series nodes' current *live* versions' identity/bookkeeping
/// metadata only, oldest first -- everything [`super::build_series_manifest`] and
/// pack-maintenance candidacy need (`logical_leaf_hash`, `logical_count`,
/// `series_schema_fingerprint`, event-time bounds, extended attributes,
/// persisted `size`) *without* selecting or deserializing the row's
/// (potentially large) inline `content` column at all.
///
/// `crate::pack_maintenance`'s discovery (shared by dry-run and a real run)
/// uses this so surveying every over-threshold series in a pond never reads,
/// decodes, or buffers a single byte of any series' actual payload. A real
/// maintenance run fetches all selected payload rows in one pond-wide scan
/// into [`SeriesInlineContentSpool`], then reads one leaf at a time from that
/// disk-backed spool.
///
/// Every [`SeriesVersionData::content`] returned here is `None` regardless of
/// whether the row's content was actually inline or externalized: nothing
/// this feeds (manifest construction and pack discovery) reads
/// `content` at all, so leaving it unset is correct, not merely convenient.
///
/// Returns live metadata by node and the largest number of stored rows
/// buffered in the node fold (excluding DataFusion's input batches).
///
/// # Errors
///
/// Returns an error if the series rows cannot be read or deserialized.
pub(crate) async fn read_series_live_metadata_ordered(
    ctx: &SessionContext,
    pond_id: &str,
    nodes: &[tlogfs::CollapsibleSeries],
) -> Result<(HashMap<String, Vec<SeriesVersionData>>, usize), StewardError> {
    let ids = nodes
        .iter()
        .map(|n| format!("'{}'", n.file_id.node_id()))
        .collect::<Vec<_>>()
        .join(", ");
    let sql = format!(
        "SELECT node_id, version, timestamp, blake3, collapsed_from, collapsed_through, \
         min_event_time, max_event_time, extended_attributes, logical_leaf_hash, \
         logical_count, series_schema_fingerprint, size FROM delta_table \
         WHERE pond_id = '{pond_id}' AND node_id IN ({ids}) ORDER BY node_id, version",
    );
    let mut batches = ctx
        .sql(&sql)
        .await
        .map_err(|e| StewardError::DeltaLake(e.to_string()))?
        .execute_stream()
        .await
        .map_err(|e| StewardError::DeltaLake(e.to_string()))?;
    let mut fold = SeriesMetadataFold::default();
    while let Some(batch) = batches.next().await {
        let batch = batch.map_err(|e| StewardError::DeltaLake(e.to_string()))?;
        let parsed: Vec<SeriesVersionMetaRow> = serde_arrow::from_record_batch(&batch)
            .map_err(|e| StewardError::DeltaLake(e.to_string()))?;
        fold.extend(pond_id, parsed)?;
    }
    fold.flush(pond_id)?;
    Ok((fold.live, fold.max_history_rows))
}

/// A batch is sized by *live* versions. Do not retain the potentially much
/// larger superseded histories of more than one node between Arrow batches.
#[derive(Default)]
struct SeriesMetadataFold {
    history: Vec<SeriesVersionMetaRow>,
    live: HashMap<String, Vec<SeriesVersionData>>,
    max_history_rows: usize,
}

impl SeriesMetadataFold {
    fn extend(
        &mut self,
        pond_id: &str,
        rows: Vec<SeriesVersionMetaRow>,
    ) -> Result<(), StewardError> {
        for row in rows {
            if self
                .history
                .last()
                .is_some_and(|last| last.node_id != row.node_id)
            {
                self.flush(pond_id)?;
            }
            self.history.push(row);
        }
        Ok(())
    }

    fn flush(&mut self, pond_id: &str) -> Result<(), StewardError> {
        let Some(first) = self.history.first_mut() else {
            return Ok(());
        };
        let node_id = std::mem::take(&mut first.node_id);
        let desc = format!("{pond_id}/{node_id}");
        self.max_history_rows = self.max_history_rows.max(self.history.len());
        let versions = ordered_series_metadata(std::mem::take(&mut self.history), &desc)?;
        if self.live.insert(node_id, versions).is_some() {
            return Err(StewardError::Content(format!(
                "pack discovery: noncontiguous metadata for {desc}"
            )));
        }
        Ok(())
    }
}

fn ordered_series_metadata(
    rows: Vec<SeriesVersionMetaRow>,
    node_desc: &str,
) -> Result<Vec<SeriesVersionData>, StewardError> {
    let ranges: Vec<(i64, CollapseRange)> = rows
        .iter()
        .map(|r| {
            (
                r.version,
                CollapseRange::new(r.version, r.collapsed_from, r.collapsed_through),
            )
        })
        .collect();
    let mut versions: BTreeMap<i64, SeriesVersionData> = BTreeMap::new();
    let mut repeated = BTreeSet::new();
    for row in rows {
        let version = row.version;
        let data = series_version_data(
            version,
            row.timestamp,
            &row.blake3,
            None,
            row.min_event_time,
            row.max_event_time,
            row.extended_attributes.as_ref(),
            &row.logical_leaf_hash,
            row.logical_count,
            &row.series_schema_fingerprint,
            row.size,
            node_desc,
        )?;
        if versions.insert(version, data).is_some() {
            let _ = repeated.insert(version);
        }
    }
    live_series_versions(&ranges)
        .into_iter()
        .filter_map(|version| {
            if repeated.contains(&version) {
                return Some(Err(repeated_live_version(node_desc, version)));
            }
            versions.get(&version).cloned().map(Ok)
        })
        .collect()
}

/// One committed series version row's identity/bookkeeping metadata, excluding
/// the inline `content` column -- see [`read_series_live_metadata_ordered`].
#[derive(serde::Deserialize)]
struct SeriesVersionMetaRow {
    node_id: String,
    version: i64,
    timestamp: i64,
    blake3: Option<String>,
    collapsed_from: Option<i64>,
    collapsed_through: Option<i64>,
    min_event_time: Option<i64>,
    max_event_time: Option<i64>,
    extended_attributes: Option<String>,
    logical_leaf_hash: Option<String>,
    logical_count: Option<i64>,
    series_schema_fingerprint: Option<String>,
    size: Option<i64>,
}

#[cfg(test)]
mod tests {
    use super::*;
    use datafusion::execution::context::SessionConfig;
    use tinyfs::EntryType;
    use tlogfs::schema::OplogEntry;

    #[tokio::test]
    async fn pack_metadata_folds_superseded_history_one_node_at_a_time() {
        use tlogfs::schema::ForArrow;
        const HISTORY: i64 = 257;
        let root = tinyfs::FileID::root();
        let nodes: Vec<_> = (0..8)
            .map(|_| tlogfs::CollapsibleSeries {
                file_id: root.new_child_id(EntryType::FilePhysicalSeries),
                live_versions: 2,
                total_bytes: 2,
            })
            .collect();
        let mut entries = Vec::new();
        // Interleave owners; the last version replaces [1, HISTORY - 1],
        // so its content precedes the remaining loose version.
        for version in (1..=HISTORY + 1).rev() {
            for (i, node) in nodes.iter().enumerate() {
                let mut row =
                    OplogEntry::new_small_file(node.file_id, i as i64, version, vec![1], 1);
                if version == HISTORY + 1 {
                    row.collapsed_from = Some(1);
                    row.collapsed_through = Some(HISTORY - 1);
                }
                entries.push(row);
            }
        }
        let batch = serde_arrow::to_record_batch(&OplogEntry::for_arrow(), &entries).unwrap();
        let ctx = SessionContext::new_with_config(SessionConfig::new().with_batch_size(31));
        let _ = ctx.register_batch("delta_table", batch).unwrap();
        let (live, peak) =
            read_series_live_metadata_ordered(&ctx, &root.pond_id().to_string(), &nodes)
                .await
                .unwrap();
        assert_eq!(
            peak,
            (HISTORY + 1) as usize,
            "buffer one stored history, not all eight"
        );
        assert_eq!(live.len(), nodes.len());
        for (i, node) in nodes.iter().enumerate() {
            let versions = &live[&node.file_id.node_id().to_string()];
            assert_eq!(
                versions.iter().map(|v| v.version).collect::<Vec<_>>(),
                [HISTORY + 1, HISTORY]
            );
            assert!(versions.iter().all(|v| v.meta.timestamp == Some(i as i64)));
        }
    }
}
