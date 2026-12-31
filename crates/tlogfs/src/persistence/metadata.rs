// SPDX-FileCopyrightText: 2025 Caspar Water Company
//
// SPDX-License-Identifier: Apache-2.0

//! Node metadata and file-version lookups over committed and pending records.
//! A byte series resumes appends from the last live bytes in stream order.

use super::{CommittedMaxima, InnerState, MAX_HINT_FILES, State, TableReadPlan, error_utils};
use crate::error::TLogFSError;
use crate::schema::OplogEntry;
use chrono::Utc;
use log::{debug, warn};
use serde::Deserialize;
use std::collections::{HashMap, HashSet};
use std::path::PathBuf;
use tinyfs::{
    EntryType, FileID, FileVersionInfo, NodeMetadata, RecordName, Result as TinyFSResult, ResultExt,
};
use utilities::bao_outboard::BLOCK_SIZE;

/// A lower limit for an unfiltered latest-version lookup in this exact
/// committed snapshot. A miss says nothing about whether the node exists.
pub fn latest_version_floor(
    table: &deltalake::DeltaTable,
    pond: &str,
    partition: &str,
    node: &str,
) -> Result<Option<i64>, TLogFSError> {
    version_floor_where(table, pond, partition, node, |_| true)
}

/// A raw table read skips rows without a positive stored size. The minimum
/// version is useful only if this file proves a row satisfies that predicate.
pub(super) fn table_content_floor(
    table: &deltalake::DeltaTable,
    id: FileID,
) -> Result<Option<i64>, TLogFSError> {
    version_floor_where(
        table,
        &id.pond_id().to_string(),
        &id.part_id().to_string(),
        &id.node_id().to_string(),
        |stats| {
            stats["nullCount"]["size"] == 0
                && stats["minValues"]["size"]
                    .as_i64()
                    .is_some_and(|size| size > 0)
        },
    )
}

fn version_floor_where(
    table: &deltalake::DeltaTable,
    pond: &str,
    partition: &str,
    node: &str,
    eligible: impl Fn(&serde_json::Value) -> bool,
) -> Result<Option<i64>, TLogFSError> {
    let mut floor = None;
    visit_partition_files(table, pond, partition, |candidate, version, stats| {
        if candidate == node && eligible(stats) {
            floor = Some(floor.map_or(version, |prior: i64| prior.max(version)));
        }
    })?;
    Ok(floor)
}

/// Sample the pinned snapshot once for a group of unfiltered MAX(version)
/// lookups in one partition. A node absent from this map still needs a lookup
/// without a version predicate. Never apply one node's floor to another.
pub fn latest_version_floors(
    table: &deltalake::DeltaTable,
    pond: &str,
    partition: &str,
) -> Result<HashMap<String, i64>, TLogFSError> {
    let mut floors = HashMap::new();
    visit_partition_files(table, pond, partition, |node, version, _| {
        _ = floors
            .entry(node.to_owned())
            .and_modify(|prior: &mut i64| *prior = (*prior).max(version))
            .or_insert(version);
    })?;
    Ok(floors)
}

fn visit_partition_files(
    table: &deltalake::DeltaTable,
    pond: &str,
    partition: &str,
    mut visit: impl FnMut(&str, i64, &serde_json::Value),
) -> Result<(), TLogFSError> {
    // Inspect only cached Add actions. Their order can affect pruning, never
    // the answer. Limit metadata work even for absent or rarely updated nodes.
    let files = table.snapshot()?.snapshot().try_log_data()?;
    for file in files.iter().take(MAX_HINT_FILES) {
        let values = file.partition_values_map();
        if values.get("pond_id").and_then(Option::as_deref) != Some(pond)
            || values.get("part_id").and_then(Option::as_deref) != Some(partition)
            || file.deletion_vector_descriptor().is_some()
        {
            continue;
        }
        let Some(raw) = file.stats() else {
            continue;
        };
        let stats: serde_json::Value = serde_json::from_str(&raw).map_err(|error| {
            TLogFSError::Internal(format!(
                "decode Delta statistics for {}: {error}",
                file.path()
            ))
        })?;
        if let Some((node, version)) = single_node_floor(&stats) {
            visit(node, version, &stats);
        }
    }
    Ok(())
}

/// Pick a suffix likely to contain the partial Bao block. A merge in a
/// different file can still hide these bytes, so verify the live rows below.
fn byte_tail_floor(table: &deltalake::DeltaTable, id: FileID) -> Result<Option<i64>, TLogFSError> {
    let mut files = Vec::new();
    let node = id.node_id().to_string();
    visit_partition_files(
        table,
        &id.pond_id().to_string(),
        &id.part_id().to_string(),
        |candidate, version, stats| {
            if candidate != node {
                return;
            }
            let nulls = &stats["nullCount"];
            if let Some(count) = stats["numRecords"].as_u64()
                && nulls["collapsed_from"] == count
                && nulls["collapsed_through"] == count
                && nulls["size"] == 0
                && let Some(size) = stats["minValues"]["size"].as_u64()
            {
                files.push((version, size.saturating_mul(count)));
            }
        },
    )?;
    files.sort_unstable_by_key(|&(version, _)| std::cmp::Reverse(version));
    let mut needed = BLOCK_SIZE as u64;
    for (version, bytes) in files {
        needed = needed.saturating_sub(bytes);
        if needed == 0 {
            return Ok(Some(version));
        }
    }
    Ok(None)
}

pub(super) fn single_node_floor(stats: &serde_json::Value) -> Option<(&str, i64)> {
    // A nonempty file containing only this node proves at least one row
    // reaches the minimum. A maximum can be a loose upper limit.
    let node = stats["minValues"]["node_id"].as_str()?;
    if stats["numRecords"].as_u64()? == 0
        || stats["nullCount"]["node_id"].as_u64()? != 0
        || stats["nullCount"]["version"].as_u64()? != 0
        || stats["maxValues"]["node_id"].as_str()? != node
    {
        return None;
    }
    Some((node, stats["minValues"]["version"].as_i64()?))
}

#[derive(Deserialize)]
pub(super) struct MetadataCandidate {
    version: i64,
    timestamp: i64,
    blake3: Option<String>,
    size: Option<i64>,
    collapsed_from: Option<i64>,
    collapsed_through: Option<i64>,
    #[serde(skip)]
    pending_index: Option<usize>,
}

impl MetadataCandidate {
    fn range(&self) -> crate::schema::CollapseRange {
        crate::schema::CollapseRange::new(self.version, self.collapsed_from, self.collapsed_through)
    }

    fn live_content(rows: &[Self]) -> impl DoubleEndedIterator<Item = &Self> {
        // Rows sharing a version number take their record-name rank order.
        let mut rows: Vec<&Self> = rows.iter().collect();
        tinyfs::persistence::rank_records(&mut rows, |row| (row.timestamp, row.blake3.as_deref()));
        let ranges: Vec<_> = rows.iter().map(|row| (row.version, row.range())).collect();
        crate::schema::live_series_indices(&ranges)
            .into_iter()
            .map(move |index| rows[index])
            .filter(|row| row.size.unwrap_or(0) > 0)
    }

    fn covers_tail(rows: &[Self], floor: i64) -> bool {
        // Every omitted row is loose and sorts before this suffix. It can
        // neither hide a retained row nor supply bytes in the last block.
        let mut needed = BLOCK_SIZE as u64;
        for row in Self::live_content(rows).rev() {
            if row.range().sort_key() < floor {
                break;
            }
            needed = needed.saturating_sub(row.size.expect("nonempty live row") as u64);
            if needed == 0 {
                return true;
            }
        }
        false
    }

    fn predicate(&self, id: FileID) -> String {
        format!(
            "pond_id = '{}' AND part_id = '{}' AND node_id = '{}' AND version = {} \
                 AND timestamp = to_timestamp_micros({})",
            id.pond_id(),
            id.part_id(),
            id.node_id(),
            self.version,
            self.timestamp
        )
    }
}

/// Columns decoded into [`VersionMetadata`]; never the payload.
const VERSION_METADATA_COLUMNS: &str = "file_type, timestamp, version, blake3, size, \
     min_event_time, max_event_time, extended_attributes, collapsed_from, collapsed_through, \
     logical_leaf_hash, logical_count, series_schema_fingerprint";

/// Upper bound on node ids in one batched version-listing predicate.
const LIST_VERSIONS_BATCH_NODES: usize = 512;

enum VersionFilter {
    All,
    Exact(u64),
    After(u64),
    LiveSuffix(i64),
}

// Even a lower-numbered imported merge can supersede a row in the suffix.
fn live_suffix_predicate(floor: i64) -> String {
    format!(
        " AND (version >= {floor} OR collapsed_from IS NOT NULL OR collapsed_through IS NOT NULL)"
    )
}

fn check_version_floor(
    id: FileID,
    floor: i64,
    mut versions: impl Iterator<Item = i64>,
) -> TinyFSResult<()> {
    if versions.any(|version| version >= floor) {
        return Ok(());
    }
    Err(tinyfs::Error::Other(format!(
        "Delta statistics require a version >= {floor} for {id}, but the snapshot returned none"
    )))
}

impl State {
    /// Candidate suffix for a native table. The caller must verify its
    /// logical membership before reusing a prefix from another snapshot.
    pub async fn committed_table_suffix(
        &self,
        id: FileID,
        after: u64,
    ) -> TinyFSResult<Option<Vec<FileVersionInfo>>> {
        let generation = self.coherence.generation();
        if id.entry_type() != EntryType::TablePhysicalSeries || self.has_pending_content(id).await?
        {
            return Ok(None);
        }
        let inner = self.inner.lock().await;
        let mut records = inner
            .query_committed_version_metadata(id, VersionFilter::After(after))
            .await?;
        self.coherence.ensure_generation(generation)?;
        records.sort_by_key(|r| r.version);
        let mut versions = Vec::with_capacity(records.len());
        let mut previous = after;
        for row in records {
            if row.file_type != EntryType::TablePhysicalSeries
                || row.collapsed_from.is_some()
                || row.collapsed_through.is_some()
                || row.size.is_none()
                || row.version as u64 <= previous
            {
                return Ok(None);
            }
            previous = row.version as u64;
            versions.push(file_version_info_from_metadata(id, row)?);
        }
        Ok(Some(versions))
    }
}

fn assert_listable(id: FileID) {
    assert!(
        !id.entry_type().is_dynamic(),
        "list_file_versions called with dynamic FileID {id} (entry_type={:?}). \
         Dynamic files are ephemeral and have no oplog records. \
         Callers must handle dynamic files without querying the persistence layer.",
        id.entry_type()
    );
}

#[derive(Clone, Deserialize)]
pub(super) struct VersionMetadata {
    file_type: EntryType,
    timestamp: i64,
    version: i64,
    blake3: Option<String>,
    size: Option<i64>,
    min_event_time: Option<i64>,
    max_event_time: Option<i64>,
    extended_attributes: Option<String>,
    collapsed_from: Option<i64>,
    collapsed_through: Option<i64>,
    logical_leaf_hash: Option<String>,
    logical_count: Option<i64>,
    series_schema_fingerprint: Option<String>,
}

impl From<&OplogEntry> for VersionMetadata {
    fn from(record: &OplogEntry) -> Self {
        Self {
            file_type: record.file_type,
            timestamp: record.timestamp,
            version: record.version,
            blake3: record.blake3.clone(),
            size: record
                .size
                .or_else(|| record.content.as_ref().map(|content| content.len() as i64)),
            min_event_time: record.min_event_time,
            max_event_time: record.max_event_time,
            extended_attributes: record.extended_attributes.clone(),
            collapsed_from: record.collapsed_from,
            collapsed_through: record.collapsed_through,
            logical_leaf_hash: record.logical_leaf_hash.clone(),
            logical_count: record.logical_count,
            series_schema_fingerprint: record.series_schema_fingerprint.clone(),
        }
    }
}

pub(super) fn file_version_info_from_metadata(
    id: FileID,
    record: VersionMetadata,
) -> TinyFSResult<FileVersionInfo> {
    let size = record
        .size
        .and_then(|size| u64::try_from(size).ok())
        .ok_or_else(|| {
            tinyfs::Error::Other(format!(
                "Missing or invalid logical size {:?} for version {} of file {id}",
                record.size, record.version
            ))
        })?;
    let extended_metadata =
        if record.file_type.is_series_file() || record.file_type == EntryType::FilePhysicalSeries {
            let (min_event_time, max_event_time) =
                record.min_event_time.zip(record.max_event_time).unzip();
            Some(
                tinyfs::VersionMetadata {
                    min_event_time,
                    max_event_time,
                    collapsed_from: record
                        .collapsed_through
                        .map(|_| record.collapsed_from.unwrap_or(0)),
                    collapsed_through: record.collapsed_through,
                    attributes: record
                        .extended_attributes
                        .as_deref()
                        .map(|s| tinyfs::version_metadata::decode_attributes(id, record.version, s))
                        .transpose()?,
                    logical_leaf_hash: record.logical_leaf_hash,
                    logical_count: record
                        .logical_count
                        .map(u64::try_from)
                        .transpose()
                        .map_err(|e| {
                            tinyfs::Error::Other(format!(
                                "file {id} version {}: invalid logical_count: {e}",
                                record.version
                            ))
                        })?,
                    series_schema_fingerprint: record.series_schema_fingerprint,
                    ..Default::default()
                }
                .checked(id, record.version)?,
            )
        } else {
            record
                .extended_attributes
                .as_deref()
                .map(|s| {
                    tinyfs::version_metadata::decode_attributes(id, record.version, s).map(
                        |attrs| tinyfs::VersionMetadata {
                            attributes: Some(attrs),
                            ..Default::default()
                        },
                    )
                })
                .transpose()?
        };
    Ok(FileVersionInfo {
        version: record.version as u64,
        timestamp: record.timestamp,
        size,
        blake3: record.blake3,
        entry_type: record.file_type,
        extended_metadata,
        occurrence: 0,
    })
}

impl InnerState {
    pub(super) async fn metadata_candidates(
        &self,
        id: FileID,
        floor: Option<i64>,
    ) -> TinyFSResult<Vec<MetadataCandidate>> {
        let pond_id = id.pond_id().to_string();
        let predicate = format!(
            "pond_id = '{pond_id}' AND part_id = '{}' AND node_id = '{}'",
            id.part_id(),
            id.node_id()
        );
        let byte_series = id.entry_type() == EntryType::FilePhysicalSeries;
        let limit = if byte_series { "" } else { " LIMIT 1" };
        let suffix = floor.map_or_else(String::new, live_suffix_predicate);
        let mut candidates: Vec<MetadataCandidate> = self
            .query_oplog_rows(&format!(
                "SELECT version, timestamp, blake3, size, collapsed_from, collapsed_through \
                 FROM delta_table WHERE {predicate}{suffix} ORDER BY version DESC, timestamp DESC{limit}"
            ))
            .await
            .map_err(error_utils::to_tinyfs_error)?;
        if let Some(floor) = floor {
            check_version_floor(id, floor, candidates.iter().map(|row| row.version))?;
        }
        candidates.extend(
            self.records
                .iter()
                .enumerate()
                .filter(|(_, record)| {
                    record.part_id == id.part_id()
                        && record.node_id == id.node_id()
                        && record.pond_id == pond_id
                })
                .map(|(index, record)| MetadataCandidate {
                    version: record.version,
                    timestamp: record.timestamp,
                    blake3: record.blake3.clone(),
                    size: record.size,
                    collapsed_from: record.collapsed_from,
                    collapsed_through: record.collapsed_through,
                    pending_index: Some(index),
                }),
        );
        candidates.sort_by_key(|row| std::cmp::Reverse((row.version, row.timestamp)));
        Ok(candidates)
    }

    /// Reconstruct only the missing partial block on a cold append. Merged
    /// historical rows occupy their range position, not their version order.
    pub(super) async fn read_series_tail(
        &self,
        id: FileID,
        before_version: i64,
        size: usize,
        rows: &[MetadataCandidate],
    ) -> TinyFSResult<Vec<u8>> {
        if size == 0 {
            return Ok(Vec::new());
        }
        let mut tail = vec![0; size];
        let mut remaining = size;
        for row in MetadataCandidate::live_content(rows).rev() {
            if remaining == 0 {
                break;
            }
            if row.version >= before_version {
                continue;
            }
            let record = if let Some(index) = row.pending_index {
                self.records[index].clone()
            } else {
                let records: Vec<OplogEntry> = self
                    .query_oplog_rows(&format!(
                        "SELECT * FROM delta_table WHERE {} LIMIT 1",
                        row.predicate(id)
                    ))
                    .await
                    .map_err(error_utils::to_tinyfs_error)?;
                records.into_iter().next().ok_or_else(|| {
                    tinyfs::Error::not_found(format!("Node {id} version {}", row.version))
                })?
            };
            let end = record.content.as_ref().map_or_else(
                || row.size.expect("nonempty live row") as u64,
                |content| content.len() as u64,
            );
            let start = end.saturating_sub(remaining as u64);
            let bytes = self.read_file_record_range(record, start..end).await?;
            tail[remaining - bytes.len()..remaining].copy_from_slice(&bytes);
            remaining -= bytes.len();
        }
        if remaining != 0 {
            return Err(tinyfs::Error::Other(format!(
                "Could not read {size} pending bytes from file {id}: {remaining} bytes missing"
            )));
        }
        Ok(tail)
    }

    pub(super) async fn metadata(&self, id: FileID) -> TinyFSResult<NodeMetadata> {
        self.metadata_and_candidates(id, None)
            .await
            .map(|(meta, _)| meta)
    }

    pub(super) async fn writer_metadata(
        &mut self,
        id: FileID,
    ) -> TinyFSResult<(NodeMetadata, Vec<MetadataCandidate>)> {
        let floor = if id.entry_type() == EntryType::FilePhysicalSeries
            && !self.pending_files.contains_key(&id)
        {
            byte_tail_floor(&self.table, id).map_err(error_utils::to_tinyfs_error)?
        } else {
            None
        };
        let (metadata, candidates) = self.metadata_and_candidates(id, floor).await?;
        // Both the full and suffix queries retain the greatest physical
        // version (even if empty or hidden) and every collapse endpoint.
        if id.entry_type() == EntryType::FilePhysicalSeries && !candidates.is_empty() {
            let watermark = self.versions.entry(id).or_default();
            if watermark.committed.is_none() {
                let mut maxima = CommittedMaxima::default();
                for row in candidates.iter().filter(|row| row.pending_index.is_none()) {
                    maxima.version = maxima.version.max(Some(row.version));
                    maxima.range_start = maxima.range_start.max(row.collapsed_from);
                    maxima.range_end = maxima.range_end.max(row.collapsed_through);
                }
                _ = watermark.seed_committed(maxima);
            }
        }
        Ok((metadata, candidates))
    }

    async fn metadata_and_candidates(
        &self,
        id: FileID,
        floor: Option<i64>,
    ) -> TinyFSResult<(NodeMetadata, Vec<MetadataCandidate>)> {
        if let Some(&entry_type) = self.pending_files.get(&id) {
            return Ok((
                NodeMetadata {
                    entry_type,
                    size: Some(0),
                    blake3: None,
                    bao_outboard: None,
                    version: 0,
                    timestamp: Utc::now().timestamp_micros(),
                },
                Vec::new(),
            ));
        }

        let mut candidates = self.metadata_candidates(id, floor).await?;
        if let Some(floor) = floor
            && !MetadataCandidate::covers_tail(&candidates, floor)
        {
            debug!("Live suffix from version {floor} for {id} is short; reading full metadata");
            candidates = self.metadata_candidates(id, None).await?;
        }
        // A merged historical run can have the highest version without
        // covering the end of the stream. Resume from the last live bytes.
        let selected = if id.entry_type() == EntryType::FilePhysicalSeries {
            MetadataCandidate::live_content(&candidates)
                .next_back()
                .or(candidates.first())
        } else {
            candidates.first()
        };
        let Some(selected) = selected else {
            return Err(tinyfs::Error::not_found(format!("Node {id}")));
        };
        if let Some(index) = selected.pending_index {
            return Ok((self.records[index].metadata(), candidates));
        }

        // Fetch the selected outboard, never the history's contents/outboards.
        let records: Vec<crate::schema::NodeMetadataRecord> = self
            .query_oplog_rows(&format!(
                "SELECT file_type, timestamp, version, blake3, size, bao_outboard \
                 FROM delta_table WHERE {} LIMIT 1",
                selected.predicate(id)
            ))
            .await
            .map_err(error_utils::to_tinyfs_error)?;
        let metadata = records
            .into_iter()
            .next()
            .map(crate::schema::NodeMetadataRecord::into_metadata)
            .ok_or_else(|| {
                tinyfs::Error::Other(format!(
                    "Selected metadata revision ({}, {}) for node {id} disappeared from the snapshot",
                    selected.version, selected.timestamp
                ))
            })?;
        Ok((metadata, candidates))
    }

    // Versioning operations implementation

    pub(super) async fn list_file_versions(
        &mut self,
        id: FileID,
    ) -> TinyFSResult<Vec<FileVersionInfo>> {
        debug!("list_file_versions called for id={id}");
        assert_listable(id);
        let records = self
            .query_committed_version_metadata(id, VersionFilter::All)
            .await?;
        self.finish_version_listing(id, records).await
    }

    pub(super) async fn latest_version_candidates(
        &mut self,
        id: FileID,
    ) -> TinyFSResult<Vec<FileVersionInfo>> {
        if id.entry_type() != EntryType::TablePhysicalSeries {
            return self.list_file_versions(id).await;
        }
        let floor = latest_version_floor(
            &self.table,
            &id.pond_id().to_string(),
            &id.part_id().to_string(),
            &id.node_id().to_string(),
        )
        .map_err(error_utils::to_tinyfs_error)?
        .filter(|&floor| floor > 0);
        self.record_table_read(id, TableReadPlan::LatestVersion(floor));
        let Some(floor) = floor else {
            return self.list_file_versions(id).await;
        };
        let records = self
            .query_committed_version_metadata(id, VersionFilter::LiveSuffix(floor))
            .await?;
        check_version_floor(id, floor, records.iter().map(|row| row.version))?;

        // A physical version can be empty or superseded. Only a live payload
        // at or above the floor proves that no omitted version can win.
        let candidates = self.finish_version_listing(id, records).await?;
        if candidates
            .iter()
            .any(|v| v.size > 0 && v.version >= floor as u64)
        {
            return Ok(candidates);
        }
        debug!("No live payload from version {floor} for {id}; reading full metadata");
        self.record_table_read(id, TableReadPlan::RetryFull(floor));
        self.list_file_versions(id).await
    }

    /// List several files' versions with one committed-metadata query per
    /// partition instead of one per file.
    pub(super) async fn list_files_versions(
        &mut self,
        ids: &[FileID],
    ) -> TinyFSResult<Vec<Vec<FileVersionInfo>>> {
        #[derive(Deserialize)]
        struct Owner {
            node_id: String,
        }

        let mut committed: Vec<Vec<VersionMetadata>> = ids.iter().map(|_| Vec::new()).collect();
        let mut partitions: std::collections::BTreeMap<
            (String, String),
            HashMap<String, Vec<usize>>,
        > = std::collections::BTreeMap::new();
        for (index, id) in ids.iter().enumerate() {
            assert_listable(*id);
            partitions
                .entry((id.pond_id().to_string(), id.part_id().to_string()))
                .or_default()
                .entry(id.node_id().to_string())
                .or_default()
                .push(index);
        }

        for ((pond_id, part_id), nodes) in &partitions {
            let node_ids: Vec<&String> = nodes.keys().collect();
            for chunk in node_ids.chunks(LIST_VERSIONS_BATCH_NODES) {
                let in_list = chunk
                    .iter()
                    .map(|node_id| format!("'{node_id}'"))
                    .collect::<Vec<_>>()
                    .join(", ");
                let batches = self
                    .session_context
                    .sql(&format!(
                        "SELECT node_id, {VERSION_METADATA_COLUMNS} FROM delta_table \
                         WHERE pond_id = '{pond_id}' AND part_id = '{part_id}' \
                         AND node_id IN ({in_list})"
                    ))
                    .await
                    .map_err(|e| error_utils::to_tinyfs_error(TLogFSError::DataFusion(e)))?
                    .collect()
                    .await
                    .map_err(|e| error_utils::to_tinyfs_error(TLogFSError::DataFusion(e)))?;
                for batch in batches {
                    let owners: Vec<Owner> = serde_arrow::from_record_batch(&batch)
                        .map_other_context("decode version owners")?;
                    let rows: Vec<VersionMetadata> = serde_arrow::from_record_batch(&batch)
                        .map_other_context("decode version metadata")?;
                    for (owner, row) in owners.into_iter().zip(rows) {
                        let indices = nodes.get(&owner.node_id).ok_or_else(|| {
                            tinyfs::Error::Other(format!(
                                "version listing returned unrequested node {}",
                                owner.node_id
                            ))
                        })?;
                        for index in indices {
                            committed[*index].push(row.clone());
                        }
                    }
                }
            }
        }

        let mut listed = Vec::with_capacity(ids.len());
        for (id, records) in ids.iter().zip(committed) {
            listed.push(self.finish_version_listing(*id, records).await?);
        }
        Ok(listed)
    }

    /// Merge pending rows into a node's committed version metadata and
    /// select its live versions in version order.
    async fn finish_version_listing(
        &self,
        id: FileID,
        mut records: Vec<VersionMetadata>,
    ) -> TinyFSResult<Vec<FileVersionInfo>> {
        records.extend(self.pending_node_records(id).map(VersionMetadata::from));

        let record_count = records.len();
        debug!("list_file_versions found {record_count} records for node {id}");

        records.sort_by_key(|record| (record.version, std::cmp::Reverse(record.timestamp)));

        // Hide versions superseded by a collapse merge row: a merged
        // FilePhysicalSeries row covers the closed version range
        // [collapsed_from, collapsed_through], so rows inside that range are no
        // longer independently readable. Rows of other entry types carry no
        // range and are left unchanged.
        let ranges: Vec<_> = records
            .iter()
            .map(|record| {
                (
                    record.version,
                    crate::schema::CollapseRange::new(
                        record.version,
                        record.collapsed_from,
                        record.collapsed_through,
                    ),
                )
            })
            .collect();
        let live: HashSet<i64> = crate::schema::live_series_versions(&ranges)
            .into_iter()
            .collect();

        let mut version_infos = Vec::new();
        for record in records
            .into_iter()
            .filter(|record| live.contains(&record.version))
        {
            version_infos.push(self.resolve_version_info(id, record).await?);
        }
        tinyfs::persistence::number_occurrences(&mut version_infos);
        Ok(version_infos)
    }

    pub(super) async fn file_version_info(
        &self,
        id: FileID,
        name: RecordName,
    ) -> TinyFSResult<Option<FileVersionInfo>> {
        // As in `records_with_number`, a pending number has no committed rows.
        let mut candidates: Vec<VersionMetadata> = self
            .pending_records_with_number(id, name.version)
            .map(VersionMetadata::from)
            .collect();
        if candidates.is_empty() {
            candidates = self
                .query_committed_version_metadata(id, VersionFilter::Exact(name.version))
                .await?;
        }
        let Some(record) = tinyfs::persistence::select_record(name, candidates, |record| {
            (record.timestamp, record.blake3.as_deref())
        }) else {
            return Ok(None);
        };
        Ok(Some(FileVersionInfo {
            occurrence: name.occurrence,
            ..self.resolve_version_info(id, record).await?
        }))
    }

    async fn query_committed_version_metadata(
        &self,
        id: FileID,
        filter: VersionFilter,
    ) -> TinyFSResult<Vec<VersionMetadata>> {
        let selection = match filter {
            VersionFilter::All => String::new(),
            VersionFilter::Exact(version) => format!(" AND version = {version}"),
            VersionFilter::After(version) => format!(" AND version > {version}"),
            VersionFilter::LiveSuffix(floor) => live_suffix_predicate(floor),
        };
        self.query_oplog_rows(&format!(
            "SELECT {VERSION_METADATA_COLUMNS} \
             FROM delta_table WHERE pond_id = '{}' AND part_id = '{}' AND node_id = '{}'{selection}",
            id.pond_id(), id.part_id(), id.node_id()
        ))
        .await
        .map_err(error_utils::to_tinyfs_error)
    }

    async fn resolve_version_info(
        &self,
        id: FileID,
        mut record: VersionMetadata,
    ) -> TinyFSResult<FileVersionInfo> {
        if record.size.is_none() {
            if record.file_type.is_file() {
                warn!(
                    "Version {} of file {id} has no stored size; reading its record to recover inline size",
                    record.version
                );
            }
            let full = self
                .records_with_number(id, record.version as u64)
                .await?
                .into_iter()
                .find(|full| full.timestamp == record.timestamp && full.blake3 == record.blake3)
                .ok_or_else(|| {
                    tinyfs::Error::NotFound(PathBuf::from(format!(
                        "Version {} of file {id} at {} not found",
                        record.version, record.timestamp
                    )))
                })?;
            record.size = full.content.as_ref().map(|content| content.len() as i64);
        }
        file_version_info_from_metadata(id, record)
    }
}

#[cfg(test)]
mod tests {
    use super::single_node_floor;
    use serde_json::json;

    #[test]
    fn a_mixed_empty_or_unknown_file_cannot_establish_a_version() {
        let stats = json!({
            "numRecords": 2,
            "minValues": {"node_id": "log", "version": 4},
            "maxValues": {"node_id": "log", "version": 100},
            "nullCount": {"node_id": 0, "version": 0}
        });
        assert_eq!(single_node_floor(&stats), Some(("log", 4)));
        for (path, value) in [
            ("/numRecords", json!(0)),
            ("/minValues/node_id", json!("index")),
            ("/maxValues/node_id", json!("other")),
            ("/nullCount/node_id", json!(1)),
            ("/nullCount/version", json!(null)),
            ("/minValues/version", json!(null)),
        ] {
            let mut uncertain = stats.clone();
            *uncertain.pointer_mut(path).expect("fixture field") = value;
            assert_eq!(single_node_floor(&uncertain), None, "{path}");
        }
    }
}
