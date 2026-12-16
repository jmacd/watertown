// SPDX-FileCopyrightText: 2025 Caspar Water Company
//
// SPDX-License-Identifier: Apache-2.0

//! Survey live series versions for maintenance without rewriting their logical leaves.

use super::State;
use crate::error::TLogFSError;
use crate::schema::OplogEntry;
#[cfg(test)]
use chrono::Utc;
use std::ops::Range;
use tinyfs::{EntryType, FileID};

/// Outcome of [`State::collapse_file_series`].
#[derive(Debug, Clone)]
pub struct CollapseStats {
    /// True if a merged version was written; false for a no-op (fewer than
    /// two live versions to merge).
    pub collapsed: bool,
    /// Number of live (non-superseded, non-empty) versions before the collapse.
    pub versions_before: usize,
    /// Version number of the merged row written, when `collapsed` is true.
    pub merged_version: i64,
    /// Total bytes of merged content.
    pub bytes: u64,
}

/// Identity columns returned by the [`State::list_collapsible_series`]
/// discovery query, deserialized straight from the projected record batch.
#[derive(serde::Deserialize)]
struct CollapseCandidate {
    pond_id: String,
    part_id: String,
    node_id: String,
    live_versions: i64,
    total_bytes: i64,
}

/// A series identified by the read-only survey, with its live row count and size.
#[derive(Debug, Clone)]
pub struct CollapsibleSeries {
    /// Identity of the series node.
    pub file_id: FileID,
    /// Live versions that would be merged into one.
    pub live_versions: usize,
    /// Total live bytes across those versions: the merged run's size.
    pub total_bytes: u64,
}

/// How many adjacent same-class versions collapse into one run.
///
/// Re-exported from the shared size-tiered policy so that series collapse and
/// the partial-aggregate cache's segment compaction cannot drift apart.
pub use provider::size_tier::MERGE_FANOUT as COLLAPSE_FANOUT;

/// Choose the contiguous window of live rows to merge, or `None` for a no-op.
///
/// Thin adapter over [`provider::size_tier::choose_merge_window`]: the policy
/// depends on nothing but segment sizes, so all this does is project the sizes
/// out of the oplog rows. `size` is a nullable `i64` on disk; a missing or
/// negative size is treated as zero, which puts the row in the smallest class
/// and so makes it a merge candidate rather than an obstacle.
///
/// `live` must be ordered oldest content first; the returned range indexes it.
///
/// No longer called by `State::collapse_file_series`/`collapse_table_series`,
/// which now unconditionally refuse to write a merged row for a
/// logical-series-v2 pond (see those methods' docs and
/// `TLogFSError::CollapseUnsupported`): a merged row cannot carry the single
/// persisted logical leaf hash the persisted-leaf invariant requires. Retained
/// for the merged-row fixture and its window-selection tests.
#[allow(dead_code)]
pub(super) fn choose_collapse_window(
    live: &[&OplogEntry],
    max_live: usize,
) -> Option<Range<usize>> {
    let sizes: Vec<u64> = live
        .iter()
        .map(|r| r.size.unwrap_or(0).max(0) as u64)
        .collect();
    provider::size_tier::choose_merge_window(&sizes, max_live)
}

impl State {
    /// Validate the file-series type, then return [`TLogFSError::CollapseUnsupported`].
    /// A merged row cannot preserve the individual logical leaf hashes.
    pub async fn collapse_file_series(
        &self,
        id: FileID,
        _max_live: usize,
    ) -> Result<CollapseStats, TLogFSError> {
        if id.entry_type() != EntryType::FilePhysicalSeries {
            return Err(TLogFSError::Transaction {
                message: format!(
                    "collapse_file_series requires a FilePhysicalSeries node, got {:?} for {id}",
                    id.entry_type()
                ),
            });
        }

        // Row-rewriting collapse cannot represent the persisted-leaf
        // invariant (`docs/planning/0097-logical-series/logical-series-identity-design.md`): every
        // nonempty `FilePhysicalSeries` row is exactly one immutable
        // logical leaf with its own persisted `logical_leaf_hash`/
        // `logical_count`, and merging several rows into one physical row
        // has no single leaf identity to stamp it with. Refuse before any
        // read, decode, or write of a merged row -- never silently produce
        // an unstamped row that would violate the invariant every other
        // write path enforces (`crate::series_identity::stamp_logical_leaf`,
        // centralized in `State::store_file_content_ref`/
        // `store_file_series_from_parquet`/`store_file_from_hybrid_writer`).
        Err(TLogFSError::CollapseUnsupported {
            reason: format!(
                "collapse_file_series is unsupported for {id}: a merged row cannot carry a \
                 single persisted logical leaf hash for the versions it would absorb"
            ),
        })
    }

    /// Test-only fixture builder: synthesize a merged `FilePhysicalSeries` row
    /// exactly as the retired row-rewriting `collapse_file_series` production
    /// path used to (byte-concatenate a size-tiered window, write it through a
    /// fresh `HybridWriter` baseline, stamp `collapsed_from`/`collapsed_through`).
    ///
    /// This does NOT reinstate collapse as a production capability: it exists
    /// solely so the read path's `collapsed_from`/`collapsed_through`
    /// range-ordering logic keeps synthetic coverage for the generic row
    /// decoder. Native-v2 production user series cannot create this shape;
    /// only the reserved manifest index uses the full-history sentinel. Never
    /// call this outside a test.
    #[cfg(test)]
    pub(crate) async fn collapse_file_series_for_test(
        &self,
        id: FileID,
        max_live: usize,
    ) -> Result<CollapseStats, TLogFSError> {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};

        if id.entry_type() != EntryType::FilePhysicalSeries {
            return Err(TLogFSError::Transaction {
                message: format!(
                    "collapse_file_series_for_test requires a FilePhysicalSeries node, got \
                     {:?} for {id}",
                    id.entry_type()
                ),
            });
        }

        // Assess current versions and pick the window to merge.
        let (versions_before, window, temporal, inherited_bao, newest_version, store_path, options) = {
            let mut inner = self.inner.lock().await;
            let records = inner.query_records(id).await?;
            let live: Vec<&OplogEntry> = crate::schema::live_series_entries(&records)
                .into_iter()
                .filter(|r| r.size.unwrap_or(0) > 0)
                .collect();

            let Some(range) = choose_collapse_window(&live, max_live) else {
                return Ok(CollapseStats {
                    collapsed: false,
                    versions_before: live.len(),
                    merged_version: 0,
                    bytes: 0,
                });
            };
            let window: Vec<OplogEntry> = live[range].iter().map(|r| (*r).clone()).collect();

            let newest = window.last().expect("window is non-empty");
            let timestamp_column = newest
                .get_extended_attributes()?
                .and_then(|a| a.timestamp_column().map(str::to_owned))
                .filter(|s| !s.is_empty());
            let min_event = window.iter().filter_map(|r| r.min_event_time).min();
            let max_event = window.iter().filter_map(|r| r.max_event_time).max();
            let temporal = match (min_event, max_event, timestamp_column) {
                (Some(min), Some(max), Some(col)) => Some((min, max, col)),
                _ => None,
            };

            let inherited_bao = newest.bao_outboard.clone();
            let newest_version = newest.version;

            (
                live.len(),
                window,
                temporal,
                inherited_bao,
                newest_version,
                inner.path.clone(),
                inner.large_file_options.clone(),
            )
        };

        let lo = crate::schema::CollapseRange::of(&window[0]).lo;
        let hi = crate::schema::CollapseRange::of(window.last().expect("non-empty")).hi;

        let merged = {
            let inner = self.inner.lock().await;
            let mut buf = Vec::new();
            for record in &window {
                if record.is_large_file() {
                    let mut reader = inner.open_large_file_reader(record).await?;
                    let before = buf.len();
                    _ = reader.read_to_end(&mut buf).await.map_err(|e| {
                        TLogFSError::Internal(format!("collapse: read window content: {e}"))
                    })?;
                    debug_assert!(buf.len() >= before);
                } else {
                    buf.extend_from_slice(record.verified_content_required()?);
                }
            }
            buf
        };

        let mut writer = crate::large_files::HybridWriter::with_options(&store_path, options);
        writer
            .write_all(&merged)
            .await
            .map_err(|e| TLogFSError::Internal(format!("collapse: write merged content: {e}")))?;
        writer
            .flush()
            .await
            .map_err(|e| TLogFSError::Internal(format!("collapse: flush merged content: {e}")))?;
        let result = writer
            .finalize()
            .await
            .map_err(|e| TLogFSError::Internal(format!("collapse: finalize merged: {e}")))?;

        let content_len = result.size;

        let bao_outboard = match inherited_bao.as_deref() {
            Some(bytes) => {
                let mut inherited = utilities::bao_outboard::SeriesOutboard::from_bytes(bytes)
                    .map_err(|e| {
                        TLogFSError::Internal(format!(
                            "collapse: node {} version {} has an unreadable bao outboard \
                             ({} bytes): {e}",
                            id,
                            newest_version,
                            bytes.len(),
                        ))
                    })?;
                inherited.version_size = content_len as u64;
                inherited.to_bytes()
            }
            None => utilities::bao_outboard::SeriesOutboard::from_first_version_state(
                &result.bao_state,
                content_len as u64,
            )
            .to_bytes(),
        };

        let content_ref = if result.content.is_empty()
            && content_len >= crate::large_files::LARGE_FILE_THRESHOLD
        {
            crate::file_writer::ContentRef::Large(result.blake3, content_len as u64)
        } else {
            crate::file_writer::ContentRef::Small(result.content)
        };

        let merged_version = {
            let mut inner = self.inner.lock().await;
            let version = inner.get_next_version_for_node(id).await?;
            let now = Utc::now().timestamp_micros();
            let txn_seq = inner.txn_seq;

            let mut entry = match (content_ref, &temporal) {
                (crate::file_writer::ContentRef::Small(content), Some((min, max, col))) => {
                    let ea = crate::schema::ExtendedAttributes::for_timestamp(col, None);
                    OplogEntry::new_file_series(id, now, version, content, *min, *max, ea, txn_seq)
                }
                (crate::file_writer::ContentRef::Small(content), None) => {
                    OplogEntry::new_small_file(id, now, version, content, txn_seq)
                }
                (crate::file_writer::ContentRef::Large(b3, size), Some((min, max, col))) => {
                    let ea = crate::schema::ExtendedAttributes::for_timestamp(col, None);
                    OplogEntry::new_large_file_series(
                        id,
                        now,
                        version,
                        b3,
                        size as i64,
                        *min,
                        *max,
                        ea,
                        txn_seq,
                    )
                }
                (crate::file_writer::ContentRef::Large(b3, size), None) => {
                    OplogEntry::new_large_file(id, now, version, b3, size as i64, txn_seq)
                }
            };
            entry.set_bao_outboard(bao_outboard);
            entry.collapsed_from = Some(lo);
            entry.collapsed_through = Some(hi);
            inner.records.push(entry);
            version
        };

        let after = {
            let inner = self.inner.lock().await;
            let record = inner
                .records
                .iter()
                .rev()
                .find(|r| r.node_id == id.node_id() && r.version == merged_version)
                .ok_or_else(|| {
                    TLogFSError::Internal("collapse: merged row missing after enqueue".to_string())
                })?;
            if record.is_large_file() {
                let mut reader = inner.open_large_file_reader(record).await?;
                let mut buf = Vec::new();
                _ = reader
                    .read_to_end(&mut buf)
                    .await
                    .map_err(|e| TLogFSError::Internal(format!("collapse: verify read: {e}")))?;
                buf
            } else {
                record.verified_content_required()?.to_vec()
            }
        };
        if after != merged {
            return Err(TLogFSError::Transaction {
                message: format!(
                    "collapse invariant violated for {id}: merged {} bytes but post-collapse \
                     read {} bytes",
                    merged.len(),
                    after.len()
                ),
            });
        }

        Ok(CollapseStats {
            collapsed: true,
            versions_before,
            merged_version,
            bytes: content_len as u64,
        })
    }

    /// Validate the table-series type, then return [`TLogFSError::CollapseUnsupported`].
    /// Re-encoding several Parquet leaves into one row would lose their identities.
    pub async fn collapse_table_series(
        &self,
        id: FileID,
        _max_live: usize,
    ) -> Result<CollapseStats, TLogFSError> {
        if id.entry_type() != EntryType::TablePhysicalSeries {
            return Err(TLogFSError::Transaction {
                message: format!(
                    "collapse_table_series requires a TablePhysicalSeries node, got {:?} for {id}",
                    id.entry_type()
                ),
            });
        }

        // Row-rewriting collapse cannot represent the persisted-leaf
        // invariant (`docs/planning/0097-logical-series/logical-series-identity-design.md`): every
        // nonempty `TablePhysicalSeries` row is exactly one immutable
        // logical leaf with its own persisted `logical_leaf_hash`/
        // `logical_count`/schema fingerprint, and merging several rows into
        // one re-encoded parquet body has no single leaf identity to stamp
        // it with. Refuse before any read, decode, or write of a merged row
        // -- never silently produce an unstamped row that would violate the
        // invariant every other write path enforces
        // (`crate::series_identity::stamp_logical_leaf`, centralized in
        // `State::store_file_content_ref`/`store_file_series_from_parquet`/
        // `store_file_from_hybrid_writer`).
        Err(TLogFSError::CollapseUnsupported {
            reason: format!(
                "collapse_table_series is unsupported for {id}: a re-encoded merged row \
                 cannot carry a single persisted logical leaf hash for the versions it \
                 would absorb"
            ),
        })
    }

    /// Discover file and table series with more than `threshold` live versions.
    /// This read-only operation reports candidates for maintenance.
    ///
    /// A live row has `size > 0` and is not covered by any *other* row's
    /// collapse range `[collapsed_from, collapsed_through]`. Loose rows occupy
    /// the degenerate range `[version, version]`, so one anti-join expresses
    /// supersession for both loose rows and superseded merge runs. The query
    /// spans all partitions in the pond.
    ///
    /// # Errors
    /// Returns an error if the discovery query fails or a returned identifier
    /// cannot be parsed back into a [`FileID`].
    pub async fn list_collapsible_series(
        &self,
        threshold: usize,
    ) -> Result<Vec<FileID>, TLogFSError> {
        Ok(self
            .survey_collapsible_series(threshold)
            .await?
            .into_iter()
            .map(|c| c.file_id)
            .collect())
    }

    /// Discover collapse candidates *and* what collapsing each would cost.
    ///
    /// [`Self::list_collapsible_series`] returns the file IDs from this same survey.
    ///
    /// # Errors
    /// Returns an error if the discovery query fails or a returned identifier
    /// cannot be parsed back into a [`FileID`].
    pub async fn survey_collapsible_series(
        &self,
        threshold: usize,
    ) -> Result<Vec<CollapsibleSeries>, TLogFSError> {
        let inner = self.inner.lock().await;
        let file_series = EntryType::FilePhysicalSeries.as_str();
        let table_series = EntryType::TablePhysicalSeries.as_str();
        let series_types = format!("('{file_series}', '{table_series}')");
        // The reserved commit-log node is a series whose every version is a
        // permanent transparency-log leaf (Decision D9); it must never be
        // collapsed, so it is excluded from candidacy here.
        let log_node = tinyfs::LOG_NODE_UUID;
        let sql = format!(
            "SELECT pond_id, part_id, node_id, \
                     COUNT(*) AS live_versions, \
                     CAST(COALESCE(SUM(size), 0) AS BIGINT) AS total_bytes FROM ( \
                 SELECT t.pond_id AS pond_id, t.part_id AS part_id, t.node_id AS node_id, \
                        t.version AS version, t.size AS size, \
                        CASE WHEN t.collapsed_through IS NULL THEN t.version \
                             ELSE COALESCE(t.collapsed_from, 0) END AS lo, \
                        CASE WHEN t.collapsed_through IS NULL THEN t.version \
                             ELSE t.collapsed_through END AS hi \
                 FROM delta_table t \
                 WHERE t.file_type IN {series_types} AND t.size > 0 \
                   AND t.node_id != '{log_node}' \
             ) x \
             LEFT JOIN ( \
                 SELECT part_id AS rpart, node_id AS rnode, version AS rversion, \
                        COALESCE(collapsed_from, 0) AS rlo, collapsed_through AS rhi \
                 FROM delta_table \
                 WHERE file_type IN {series_types} AND collapsed_through IS NOT NULL \
                   AND node_id != '{log_node}' \
             ) r \
             ON x.part_id = r.rpart AND x.node_id = r.rnode AND r.rversion != x.version \
                AND r.rlo <= x.lo AND x.hi <= r.rhi \
             WHERE r.rversion IS NULL \
             GROUP BY pond_id, part_id, node_id \
             HAVING COUNT(*) > {threshold}"
        );

        let df = inner
            .session_context
            .sql(&sql)
            .await
            .map_err(|e| TLogFSError::Transaction {
                message: format!("collapse discovery query failed: {e}"),
            })?;
        let batches = df.collect().await.map_err(|e| TLogFSError::Transaction {
            message: format!("collapse discovery collect failed: {e}"),
        })?;

        let mut ids = Vec::new();
        for batch in &batches {
            let rows: Vec<CollapseCandidate> =
                serde_arrow::from_record_batch(batch).map_err(|e| TLogFSError::Transaction {
                    message: format!("collapse discovery deserialize failed: {e}"),
                })?;
            for row in rows {
                let node_id = tinyfs::NodeID::from_string(&row.node_id).map_err(|e| {
                    TLogFSError::Transaction {
                        message: format!("collapse discovery bad node_id '{}': {e}", row.node_id),
                    }
                })?;
                let part_id = tinyfs::PartID::from_hex_string(&row.part_id).map_err(|e| {
                    TLogFSError::Transaction {
                        message: format!("collapse discovery bad part_id '{}': {e}", row.part_id),
                    }
                })?;
                let pond_id =
                    row.pond_id
                        .parse::<uuid7::Uuid>()
                        .map_err(|e| TLogFSError::Transaction {
                            message: format!(
                                "collapse discovery bad pond_id '{}': {e}",
                                row.pond_id
                            ),
                        })?;
                ids.push(CollapsibleSeries {
                    file_id: FileID::new_from_ids(part_id, node_id, pond_id),
                    live_versions: usize::try_from(row.live_versions).unwrap_or(0),
                    total_bytes: u64::try_from(row.total_bytes).unwrap_or(0),
                });
            }
        }
        Ok(ids)
    }
}
