// SPDX-FileCopyrightText: 2025 Caspar Water Company
//
// SPDX-License-Identifier: Apache-2.0

use super::directory::OpLogDirectory;
use super::error::TLogFSError;
use super::schema::{DirectoryEntry, ForArrow, OplogEntry};
use super::symlink::OpLogSymlink;
use super::transaction_guard::TransactionGuard;
use crate::txn_metadata::{PondTxnMetadata, PondUserMetadata};
use arrow::array::{Array, DictionaryArray};
use arrow::array::{Int64Array, LargeStringArray, StringArray, StringViewArray};
use arrow::datatypes::UInt16Type;
use async_trait::async_trait;
use bytes::Bytes;
use chrono::Utc;
use datafusion::execution::context::{SessionConfig, SessionContext};
use deltalake::DeltaTable;
use deltalake::kernel::CommitInfo;
use deltalake::protocol::SaveMode;
use futures::TryStreamExt;
use log::{debug, info, warn};
use object_store::ObjectStoreExt;
use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
use provider::{FactoryContext, FactoryRegistry};
use serde::{Deserialize, Serialize};
use std::collections::{HashMap, HashSet};
use std::ops::Range;
use std::path::{Path, PathBuf};
use std::pin::Pin;
use std::sync::Arc;
use tinyfs::ResultExt;
use tinyfs::{
    EntryType, FS, FileID, FileVersionInfo, Node, NodeMetadata, NodeType, Result as TinyFSResult,
    persistence::PersistenceLayer, transaction_guard::TransactionState as TinyFsTransactionState,
};
use tokio::sync::Mutex;
use url::Url;

pub struct OpLogPersistence {
    pub(crate) path: PathBuf,
    pub(crate) table: DeltaTable,
    pub(crate) fs: Option<FS>,
    pub(crate) state: Option<State>,
    /// Per-pond_id transaction-sequence allocator: `pond_id` -> last
    /// committed `txn_seq` for that pond.  Each pond_id has its own seq
    /// space.  Only the LOCAL pond (`self.pond_id`) is advanced by
    /// `begin_write`/`commit`; foreign pond_ids appear here only via
    /// cross-pond import (`sync_last_txn_seq`).  This realizes the
    /// design's per-pond_id namespaced seq spaces at the data-table
    /// layer: importing a fast foreign producer no longer inflates the
    /// local pond's own seq numbering or leaves gaps in its history.
    pub(crate) seqs: HashMap<String, i64>,
    /// Transaction state for enforcing single-writer pattern (shared with tinyfs)
    pub(crate) txn_state: Arc<TinyFsTransactionState>,
    /// Options for large file storage (compression, etc.)
    large_file_options: crate::large_files::LargeFileOptions,
    /// Pond identity UUID - stamped into every OplogEntry at commit time.
    /// For locally-created records, this is the local pond's UUID.
    /// Set at create/open time and never changes.
    pub(crate) pond_id: String,
}

/// In-memory directory state during a transaction
/// Tracks loaded directory content and whether it has been modified
pub struct DirectoryState {
    /// Whether this directory has been modified during this transaction
    pub modified: bool,
    /// Map of child name -> DirectoryEntry for O(1) lookups and duplicate detection
    pub mapping: HashMap<String, tinyfs::DirectoryEntry>,
}

impl DirectoryState {
    /// Create a new unmodified directory state from entries
    fn new_unmodified(entries: Vec<tinyfs::DirectoryEntry>) -> Self {
        let mapping = entries
            .into_iter()
            .map(|entry| (entry.name.clone(), entry))
            .collect();
        Self {
            modified: false,
            mapping,
        }
    }

    /// Create a new empty unmodified directory state
    fn new_empty() -> Self {
        Self {
            modified: false,
            mapping: HashMap::new(),
        }
    }
}

pub struct InnerState {
    path: PathBuf,
    table: DeltaTable,        // The Delta table for this transaction
    records: Vec<OplogEntry>, // @@@ LINEAR SEARCH
    directories: HashMap<FileID, DirectoryState>,
    /// Track files that exist in directories but haven't been written yet (pending write)
    pending_files: HashMap<FileID, EntryType>,
    /// Explicit mtimes to adopt for nodes created but not yet persisted.
    ///
    /// A symlink is built in memory by `create_symlink_node` and written by a
    /// later `store_node`, so a replicated mtime has to survive the gap; it is
    /// consumed when the row is written.
    pending_mtimes: HashMap<FileID, i64>,
    /// Version allocation state for the lifetime of this Delta snapshot.
    versions: HashMap<FileID, VersionWatermark>,
    /// Pending rows already reflected in `versions`, including explicit imports.
    indexed_records: usize,
    /// The last series writer's partial Bao block. The pending-row count
    /// invalidates it on any intervening append, including explicit imports.
    series_tail: Option<(FileID, usize, Vec<u8>)>,
    /// Reason the transaction was poisoned by a failed write, if any. Commit
    /// must fail while this is set, and it carries the originating message so
    /// the commit error can say what actually went wrong rather than only that
    /// something did.
    poisoned: Option<String>,
    session_context: Arc<SessionContext>,
    txn_seq: i64,
    /// Options for large file storage (compression, etc.)
    large_file_options: crate::large_files::LargeFileOptions,
    /// External parquet files to include as Delta Add actions at commit time.
    /// Used by cross-pond import to register imported files in the same
    /// Delta commit as the normal OpLog records. Each entry is (path, size, part_id).
    external_add_actions: Vec<ExternalAddAction>,
}

#[derive(Default)]
struct VersionWatermark {
    pending_or_reserved: i64,
    committed: Option<i64>,
    /// An imported merge can occupy a range other than its physical version.
    max_collapse_bound: i64,
}

fn pending_record_owner(row: &OplogEntry) -> Result<FileID, TLogFSError> {
    let pond = row.pond_id.parse().map_err(|e| {
        TLogFSError::Internal(format!(
            "invalid pending pond_id {:?} for node {} version {}: {e}",
            row.pond_id, row.node_id, row.version
        ))
    })?;
    Ok(FileID::new_from_ids(row.part_id, row.node_id, pond))
}

pub(crate) struct WriterHead {
    pub entry_type: EntryType,
    pub previous: Option<utilities::bao_outboard::SeriesOutboard>,
    pub pending_bytes: Vec<u8>,
    pub version: i64,
    pub store_path: PathBuf,
    pub record_count: usize,
}

#[derive(Deserialize)]
struct MetadataCandidate {
    version: i64,
    timestamp: i64,
    size: Option<i64>,
    collapsed_from: Option<i64>,
    collapsed_through: Option<i64>,
    #[serde(skip)]
    pending_index: Option<usize>,
}

impl MetadataCandidate {
    fn live_content(rows: &[Self]) -> impl DoubleEndedIterator<Item = &Self> {
        let ranges: Vec<_> = rows
            .iter()
            .map(|row| {
                (
                    row.version,
                    crate::schema::CollapseRange::new(
                        row.version,
                        row.collapsed_from,
                        row.collapsed_through,
                    ),
                )
            })
            .collect();
        crate::schema::live_series_indices(&ranges)
            .into_iter()
            .map(move |index| &rows[index])
            .filter(|row| row.size.unwrap_or(0) > 0)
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

/// An external parquet file to register as a Delta Add action at commit time.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ExternalAddAction {
    /// Relative path in the object store, e.g.
    /// `"pond_id=<uuid>/part_id=<uuid>/file.parquet"` (D5+).
    pub path: String,
    /// File size in bytes
    pub size: i64,
    /// `pond_id` partition value (UUID of the owning pond; may differ
    /// from the local pond for cross-pond import).
    pub pond_id: String,
    /// `part_id` partition value (UUID of the parent directory).
    pub part_id: String,
}

#[derive(Clone)]
pub struct State {
    inner: Arc<Mutex<InnerState>>,
    /// TinyFS ObjectStore instance - shared with SessionContext
    object_store: Arc<tokio::sync::OnceCell<Arc<crate::TinyFsObjectStore<Self>>>>,
    /// The DataFusion SessionContext - stored outside the lock to avoid deadlocks
    /// This is the same instance stored in inner.session_context
    session_context: Arc<SessionContext>,
    /// Cache for TableProvider instances to avoid repeated ListingTable creation and schema inference
    /// Key: (node_id, part_id, version_selection) -> TableProvider with temporal filtering
    table_provider_cache: Arc<
        std::sync::Mutex<HashMap<TableProviderKey, Arc<dyn datafusion::catalog::TableProvider>>>,
    >,
    query_lineage_cache: tinyfs::QueryLineageCache,
    transaction_memo: tinyfs::TransactionMemo,
    /// Transaction state for enforcing single-writer pattern (shared with tinyfs)
    txn_state: Arc<TinyFsTransactionState>,
    /// Shared transaction lifecycle and provider-cache generation.
    coherence: Arc<tinyfs::CoherenceState>,
    /// Options for large file storage (compression, etc.)
    large_file_options: crate::large_files::LargeFileOptions,
    /// Format provider cache directory ({POND}/cache/), computed from data path
    cache_dir: Option<PathBuf>,
    /// Pond root directory ({POND}/), computed from data path
    pond_path: Option<PathBuf>,
    /// Pond identity UUID for this persistence layer
    pond_id: String,
}

/// Columns decoded into [`VersionMetadata`]; never the payload.
const VERSION_METADATA_COLUMNS: &str = "file_type, timestamp, version, blake3, size, \
     min_event_time, max_event_time, extended_attributes, collapsed_from, collapsed_through, \
     logical_leaf_hash, logical_count, series_schema_fingerprint";

/// Upper bound on node ids in one batched version-listing predicate.
const LIST_VERSIONS_BATCH_NODES: usize = 512;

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
struct VersionMetadata {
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

struct ResolvedVersion {
    state: State,
    record: OplogEntry,
    info: FileVersionInfo,
}

#[async_trait]
impl tinyfs::ResolvedFileVersion for ResolvedVersion {
    fn info(&self) -> &FileVersionInfo {
        &self.info
    }

    async fn open(self: Box<Self>) -> TinyFSResult<Pin<Box<dyn tinyfs::AsyncReadSeek>>> {
        let Self { state, record, .. } = *self;
        state.coherence.ensure_open()?;
        let inner = state.inner.lock().await;
        inner.open_file_record(record).await
    }

    async fn read_range(self: Box<Self>, range: Range<u64>) -> TinyFSResult<Bytes> {
        let Self { state, record, .. } = *self;
        state.coherence.ensure_open()?;
        let inner = state.inner.lock().await;
        inner.read_file_record_range(record, range).await
    }
}

fn file_version_info_from_metadata(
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
            let mut metadata = HashMap::new();
            if let (Some(minimum), Some(maximum)) = (record.min_event_time, record.max_event_time) {
                _ = metadata.insert("min_event_time".to_string(), minimum.to_string());
                _ = metadata.insert("max_event_time".to_string(), maximum.to_string());
            }
            if let Some(attributes) = &record.extended_attributes {
                _ = metadata.insert("extended_attributes".to_string(), attributes.clone());
            }
            if let Some(through) = record.collapsed_through {
                // A merged row has a fresh physical version but contributes bytes
                // at the original range position, including for format-cache reads.
                _ = metadata.insert(
                    "collapsed_from".to_string(),
                    record.collapsed_from.unwrap_or(0).to_string(),
                );
                _ = metadata.insert("collapsed_through".to_string(), through.to_string());
            }
            if let Some(fingerprint) = &record.series_schema_fingerprint {
                _ = metadata.insert("series_schema_fingerprint".to_string(), fingerprint.clone());
            }
            if let Some(hash) = &record.logical_leaf_hash {
                _ = metadata.insert("logical_leaf_hash".to_string(), hash.clone());
            }
            if let Some(count) = record.logical_count {
                _ = metadata.insert("logical_count".to_string(), count.to_string());
            }
            Some(metadata)
        } else {
            None
        };
    Ok(FileVersionInfo {
        version: record.version as u64,
        timestamp: record.timestamp,
        size,
        blake3: record.blake3,
        entry_type: record.file_type,
        extended_metadata,
    })
}

// Re-export TableProviderKey from provider for backward compatibility
pub use provider::TableProviderKey;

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

/// A series that collapse would merge, with the cost of merging it.
///
/// Collapse rewrites every live version into one merged run, so `total_bytes`
/// is both the payload a push must then carry and the storage the remote gains
/// permanently -- the superseded blobs are never deleted remotely.  Reporting
/// it is what lets an operator see the bill before it arrives rather than
/// after (see `docs/rate-limiter-design.md`, Decision L15).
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
/// -- and still covered by its own unit tests below -- as the pure
/// window-selection policy a future pack-level streaming repacker would reuse.
#[allow(dead_code)]
fn choose_collapse_window(live: &[&OplogEntry], max_live: usize) -> Option<Range<usize>> {
    let sizes: Vec<u64> = live
        .iter()
        .map(|r| r.size.unwrap_or(0).max(0) as u64)
        .collect();
    provider::size_tier::choose_merge_window(&sizes, max_live)
}

/// One reconstructed write transaction recovered from the data Delta
/// table's commit history by [`OpLogPersistence::reconstruct_txn_history`].
///
/// Carries enough to rebuild the control table's lifecycle records:
/// the original `pond_txn` metadata (txn_seq, txn_id, CLI args,
/// pond_id), the Delta version the commit landed at, and the commit
/// timestamp in microseconds.
#[derive(Debug, Clone)]
pub struct ReconstructedTxn {
    /// The `pond_txn` metadata stamped on the Delta commit.
    pub meta: PondTxnMetadata,
    /// The Delta Lake version at which this commit landed.
    pub delta_version: i64,
    /// Commit timestamp in microseconds since the Unix epoch.
    pub timestamp_micros: i64,
}

/// Decide whether a `FilePhysicalSeries` version is retained by the supplied
/// [`SeriesReadBounds`]. Delegates to [`tinyfs::SeriesReadBounds::retains`] so
/// the read-path filter and the cached-`ListingTable` prune share one predicate.
fn series_version_retained(
    max_event_time: Option<i64>,
    version: i64,
    bounds: &tinyfs::SeriesReadBounds,
) -> bool {
    bounds.retains(max_event_time, version)
}

impl OpLogPersistence {
    /// Get the Delta table for query operations
    #[must_use]
    pub fn table(&self) -> &DeltaTable {
        &self.table
    }

    /// Replace the underlying Delta table (used after maintenance operations
    /// that produce a new table, e.g. vacuum/optimize).
    pub fn set_table(&mut self, table: DeltaTable) {
        self.table = table;
    }

    /// Local pond's last committed transaction sequence (0 if none).
    fn local_seq(&self) -> i64 {
        self.seqs.get(&self.pond_id).copied().unwrap_or(0)
    }

    /// Set the local pond's last committed transaction sequence.
    fn set_local_seq(&mut self, seq: i64) {
        let _ = self.seqs.insert(self.pond_id.clone(), seq);
    }

    /// Get the last committed transaction sequence number for the LOCAL
    /// pond.
    ///
    /// This is the authoritative source for the current transaction sequence.
    /// Use this to determine the next sequence number: `last_txn_seq() + 1`
    #[must_use]
    pub fn last_txn_seq(&self) -> i64 {
        self.local_seq()
    }

    /// Get the last committed transaction sequence number for an arbitrary
    /// `pond_id` (0 if that pond has no committed rows here).  Foreign
    /// pond_ids are populated by cross-pond import.
    #[must_use]
    pub fn last_txn_seq_for(&self, pond_id: &str) -> i64 {
        self.seqs.get(pond_id).copied().unwrap_or(0)
    }

    /// Advance the in-memory per-pond seq allocator for `pond_id` to `seq`
    /// if it is greater than the current value.  No-op otherwise.  Used by
    /// the sync-remote adapter after `apply_pulled_bundle` mirrors a Delta
    /// commit into the local data table: the on-disk commit metadata
    /// carries the new `txn_seq` (and is picked up by the next
    /// `open_or_create`), but the in-memory value must be advanced too.
    ///
    /// Because the allocator is per-pond_id, advancing a FOREIGN pond's
    /// seq (cross-pond import) does not disturb the LOCAL pond's seq
    /// space: local writes continue from `last_txn_seq()` with no gaps.
    /// For a mirror restart (`pond_id == self.pond_id`) this advances the
    /// local allocator as required.
    pub fn sync_last_txn_seq(&mut self, pond_id: &str, seq: i64) {
        let entry = self.seqs.entry(pond_id.to_string()).or_insert(0);
        if seq > *entry {
            debug!(
                "Advancing OpLogPersistence seq[{}] {} -> {} (apply_pulled_bundle)",
                pond_id, *entry, seq
            );
            *entry = seq;
        }
    }

    /// Get the pond identity UUID
    #[must_use]
    pub fn pond_id(&self) -> &str {
        &self.pond_id
    }

    /// Read the pond identity from a Delta data table without fully
    /// instantiating an [`OpLogPersistence`].  Returns `Ok(Some(id))`
    /// when the table holds at least one Add action and we can
    /// identify the local pond's id.
    ///
    /// Returns `Ok(None)` when no Delta table exists at `path`, when
    /// the table exists but has no Add actions yet (a restoration
    /// scaffold awaiting its first bundle), or when the table is
    /// present but lacks a `partition.pond_id` column (a pre-D5
    /// layout already refused by [`open_or_create`]; we simply
    /// decline to recover identity from such a table).
    ///
    /// When multiple distinct `pond_id` values are present (the
    /// cross-pond import case, D5.7b), we walk the Delta commit
    /// history to find a commit that was NOT produced by
    /// `apply_pulled_bundle` (i.e., a local-origin commit), and
    /// return that commit's `pond_id`.  This identifies which of the
    /// pond_ids in the data table is the local one.  If only foreign
    /// commits are found (a brand-new restored pond that hasn't yet
    /// done any local writes), we return `Ok(None)` so the caller
    /// can fall back to the control table cache.
    pub async fn peek_pond_id<P: AsRef<Path>>(path: P) -> Result<Option<String>, TLogFSError> {
        let path_str = path.as_ref().to_string_lossy().to_string();
        let url = Url::from_directory_path(path.as_ref())
            .or_else(|_| Url::from_file_path(path.as_ref()))
            .map_err(|_| {
                TLogFSError::Internal(format!("Failed to create URL from path: {}", path_str))
            })?;

        let table = match deltalake::open_table(url).await {
            Ok(t) => t,
            Err(_) => return Ok(None),
        };

        let snapshot = match table.snapshot() {
            Ok(s) => s,
            Err(_) => return Ok(None),
        };

        let batch = snapshot.add_actions_table(true)?;
        if batch.num_rows() == 0 {
            return Ok(None);
        }

        let Some(col_idx) = batch.schema().index_of("partition.pond_id").ok() else {
            return Ok(None);
        };
        let array = batch
            .column(col_idx)
            .as_any()
            .downcast_ref::<StringArray>()
            .ok_or_else(|| {
                TLogFSError::Internal("partition.pond_id column is not a StringArray".to_string())
            })?;

        let mut unique: std::collections::BTreeSet<String> = std::collections::BTreeSet::new();
        for i in 0..array.len() {
            if !array.is_null(i) {
                let _inserted = unique.insert(array.value(i).to_string());
            }
        }

        match unique.len() {
            0 => Ok(None),
            1 => Ok(unique.into_iter().next()),
            _ => {
                // Cross-pond import: multiple pond_ids share this data
                // table.  Walk the Delta commit history (newest first)
                // looking for a commit whose user.args do NOT mark it
                // as `apply_pulled_bundle` -- that's a local-origin
                // commit and its stamped pond_id is the local one.
                let history: Vec<CommitInfo> = table.history(None).try_collect().await?;
                // history is an iterator newest-first; collect so we
                // can scan in reverse order (oldest-first) for the
                // first local-origin commit.
                let mut commits = history;
                commits.reverse();
                for commit in &commits {
                    let Some(meta) = PondTxnMetadata::from_delta_metadata(&commit.info) else {
                        continue;
                    };
                    if meta.pond_id.is_empty() {
                        continue;
                    }
                    let is_apply_pulled = meta.user.args.len() >= 2
                        && meta.user.args[0] == "internal"
                        && meta.user.args[1] == "apply_pulled_bundle";
                    if !is_apply_pulled {
                        return Ok(Some(meta.pond_id));
                    }
                }
                // All commits are foreign-applied (no local writes yet
                // beyond bundle replay).  Let the caller fall back to
                // the control table cache.
                Ok(None)
            }
        }
    }

    /// Reconstruct the write-transaction history of the data Delta table
    /// at `path` from its commit log, for `pond rebuild-control`.
    ///
    /// Walks the Delta commit history (which carries a `pond_txn`
    /// metadata blob on every steward write commit) and returns one
    /// [`ReconstructedTxn`] per commit that carries such metadata,
    /// sorted ascending by `txn_seq`.  Commits without `pond_txn`
    /// (the initial table `CREATE`, compaction/optimize commits, etc.)
    /// are skipped but still consume a version slot, so the derived
    /// `delta_version` stays correct across them.
    ///
    /// `delta_version` is the actual Delta Lake version at which the
    /// commit landed (derived from the table's latest version and the
    /// newest-first ordering of history).  Note that `create_pond`
    /// records the bootstrap txn's `data_delta_version` as `0` even
    /// though its physical commit is version 1; callers that need to
    /// reproduce that convention should special-case the bootstrap.
    ///
    /// Returns an empty vec if the table is missing, unreadable, or
    /// carries no `pond_txn` commits.
    pub async fn reconstruct_txn_history<P: AsRef<Path>>(
        path: P,
    ) -> Result<Vec<ReconstructedTxn>, TLogFSError> {
        let path_str = path.as_ref().to_string_lossy().to_string();
        let url = Url::from_directory_path(path.as_ref())
            .or_else(|_| Url::from_file_path(path.as_ref()))
            .map_err(|_| {
                TLogFSError::Internal(format!("Failed to create URL from path: {}", path_str))
            })?;

        let table = match deltalake::open_table(url).await {
            Ok(t) => t,
            Err(_) => return Ok(Vec::new()),
        };

        let Some(latest) = table.version() else {
            return Ok(Vec::new());
        };

        // `history` is newest-first; the i-th entry is at version
        // `latest - i` (every Delta version has exactly one commit).
        let history: Vec<CommitInfo> = table.history(None).try_collect().await?;
        let mut out = Vec::new();
        for (i, commit) in history.iter().enumerate() {
            let version = latest
                .checked_sub(u64::try_from(i).map_err(|_| {
                    TLogFSError::Internal("Delta history index exceeds u64".to_string())
                })?)
                .ok_or_else(|| {
                    TLogFSError::Internal(format!(
                        "Delta history index {i} exceeds latest version {latest}"
                    ))
                })?;
            let Some(meta) = PondTxnMetadata::from_delta_metadata(&commit.info) else {
                continue;
            };
            // Delta commit timestamps are milliseconds since epoch;
            // OplogEntry / control records use microseconds.
            let timestamp_micros = commit.timestamp.unwrap_or(0).saturating_mul(1000);
            out.push(ReconstructedTxn {
                meta,
                delta_version: i64::try_from(version).map_err(|_| {
                    TLogFSError::Internal(format!("Delta version {version} exceeds i64"))
                })?,
                timestamp_micros,
            });
        }

        out.sort_by_key(|t| t.meta.txn_seq);
        Ok(out)
    }

    /// Creates a new OpLogPersistence instance with a new table and initializes root
    pub async fn create<P: AsRef<Path>>(
        path: P,
        pond_id: String,
        metadata: PondUserMetadata,
    ) -> Result<Self, TLogFSError> {
        debug!("create called with path: {:?}", path.as_ref());

        Self::open_or_create(path, pond_id, true, Some(metadata)).await
    }

    /// Test-only helper: Create a new pond with synthetic metadata.
    #[cfg(test)]
    pub async fn create_test(path: &str) -> Result<Self, TLogFSError> {
        Self::create(
            path,
            uuid7::uuid7().to_string(),
            PondUserMetadata::new(vec!["test".to_string(), "create".to_string()]),
        )
        .await
    }

    /// Test-only helper: Create a new pond with uncompressed large file storage.
    /// Used for corruption testing where we need to modify raw bytes in parquet files.
    #[cfg(test)]
    pub async fn create_test_uncompressed(path: &str) -> Result<Self, TLogFSError> {
        let mut persistence = Self::create(
            path,
            uuid7::uuid7().to_string(),
            PondUserMetadata::new(vec!["test".to_string(), "create".to_string()]),
        )
        .await?;
        persistence.large_file_options = crate::large_files::LargeFileOptions::uncompressed();
        Ok(persistence)
    }

    /// Test-only helper: Begin a transaction with automatic sequence numbering.
    #[cfg(test)]
    pub async fn begin_test(&mut self) -> Result<TransactionGuard<'_>, TLogFSError> {
        let next_seq = self.local_seq() + 1;
        let metadata =
            PondTxnMetadata::new(next_seq, PondUserMetadata::new(vec!["test".to_string()]));
        self.begin_write(&metadata).await // Tests are write transactions
    }

    /// Opens an existing OpLogPersistence instance
    pub async fn open<P: AsRef<Path>>(path: P, pond_id: String) -> Result<Self, TLogFSError> {
        debug!("open called with path: {:?}", path.as_ref());

        Self::open_or_create(path, pond_id, false, None).await
    }

    /// Create an empty Delta table structure for restoration
    /// This creates the table schema but does NOT initialize the root directory.
    /// Used when restoring from bundles - the first bundle will write transaction #1
    /// which initializes the root directory.
    pub async fn create_empty<P: AsRef<Path>>(
        path: P,
        pond_id: String,
    ) -> Result<Self, TLogFSError> {
        let path_str = path.as_ref().to_string_lossy().to_string();
        debug!(
            "Creating empty table structure for restoration at: {}",
            path_str
        );

        // Create the Delta table structure
        let config: HashMap<String, Option<String>> = vec![(
            "delta.dataSkippingStatsColumns".to_string(),
            Some("node_id,name,parent_id,entry_type,file_type,timestamp,version,blake3,size,min_event_time,max_event_time,extended_attributes,factory,txn_seq".to_string())
        )]
        .into_iter()
        .collect();

        let url = Url::from_directory_path(path.as_ref())
            .or_else(|_| Url::from_file_path(path.as_ref()))
            .map_err(|_| {
                TLogFSError::Internal(format!("Failed to create URL from path: {}", path_str))
            })?;
        let table = DeltaTable::try_from_url(url)
            .await?
            .create()
            .with_columns(OplogEntry::for_delta())
            .with_partition_columns(["pond_id", "part_id"])
            .with_configuration(config)
            .with_save_mode(SaveMode::ErrorIfExists)
            .await?;

        debug!("Created empty Delta table at {}", path_str);

        Ok(Self {
            table,
            path: path.as_ref().to_path_buf(),
            fs: None,
            state: None,
            seqs: HashMap::new(), // No transactions yet - bundles will provide them
            txn_state: Arc::new(TinyFsTransactionState::new()),
            large_file_options: Default::default(),
            pond_id,
        })
    }

    /// @@@ UNCLEAR this should not be public
    pub async fn open_or_create<P: AsRef<Path>>(
        path: P,
        pond_id: String,
        create_new: bool,
        root_metadata: Option<PondUserMetadata>,
    ) -> Result<Self, TLogFSError> {
        // Enable RUST_LOG logging configuration for tests
        let _ = env_logger::try_init();

        let mode = if create_new {
            SaveMode::ErrorIfExists
        } else {
            SaveMode::Append
        };

        // First try to open existing table
        let path_str = path.as_ref().to_string_lossy().to_string();

        // Ensure directory exists before trying to create URL
        std::fs::create_dir_all(path.as_ref())
            .map_err(|e| TLogFSError::Internal(format!("Failed to create directory: {}", e)))?;

        let url = Url::from_directory_path(path.as_ref())
            .or_else(|_| Url::from_file_path(path.as_ref()))
            .map_err(|_| {
                TLogFSError::Internal(format!("Failed to create URL from path: {}", path_str))
            })?;

        let table = match deltalake::open_table(url.clone()).await {
            Ok(existing_table) => {
                debug!("Found existing table at {}", path_str);
                // D5: refuse to open tables with the pre-D5 partition layout.
                // Pre-D5: partition_columns = ["part_id"]; D5+: ["pond_id", "part_id"].
                let part_cols: Vec<String> = existing_table
                    .snapshot()
                    .ok()
                    .map(|s| s.metadata().partition_columns().to_vec())
                    .unwrap_or_default();
                if part_cols.as_slice() != ["pond_id".to_string(), "part_id".to_string()] {
                    return Err(TLogFSError::LegacyPartitionLayout {
                        path: path.as_ref().to_path_buf(),
                        found: part_cols.join(", "),
                    });
                }

                // Schema migration: add any OplogEntry columns missing from the
                // on-disk table. add_columns() emits a metadata-only Delta commit
                // with no pond_txn, so it is tolerated by last_txn_seq recovery the
                // same way vacuum/optimize commits are. Pre-existing rows read back
                // the new columns as NULL. Idempotent: re-opening a migrated table
                // finds no missing columns and emits no commit.
                let missing_fields: Vec<deltalake::kernel::StructField> = {
                    let existing_schema = existing_table.snapshot()?.schema();
                    OplogEntry::for_delta()
                        .into_iter()
                        .filter(|f| !existing_schema.contains(&f.name))
                        .collect()
                };
                if missing_fields.is_empty() {
                    existing_table
                } else {
                    info!(
                        "Migrating Delta schema at {}: adding column(s) {:?}",
                        path_str,
                        missing_fields.iter().map(|f| &f.name).collect::<Vec<_>>()
                    );
                    existing_table
                        .add_columns()
                        .with_fields(missing_fields)
                        .await?
                }
            }
            Err(open_err) => {
                debug!("no existing table at {}, will create: {open_err}", path_str);
                // Table doesn't exist, create it
                // Configure stats collection to skip the binary 'content' column to avoid warnings
                let config: HashMap<String, Option<String>> = vec![(
                    "delta.dataSkippingStatsColumns".to_string(),
                    // pond_id and part_id are partition columns (in the file path);
                    // partition columns do not need data-skipping stats.
                    Some("node_id,name,parent_id,entry_type,file_type,timestamp,version,blake3,size,min_event_time,max_event_time,extended_attributes,factory,txn_seq,collapsed_through,collapsed_from".to_string())
                )]
                .into_iter()
                .collect();

                let create_result = DeltaTable::try_from_url(url.clone())
                    .await?
                    .create()
                    .with_columns(OplogEntry::for_delta())
                    .with_partition_columns(["pond_id", "part_id"])
                    .with_configuration(config)
                    .with_save_mode(mode)
                    .await;

                match create_result {
                    Ok(table) => table,
                    Err(create_err) => {
                        debug!("failed to create table at {}: {create_err}", path_str);
                        return Err(create_err.into());
                    }
                }
            }
        };

        let mut persistence = Self {
            table: table.clone(),
            path: path.as_ref().to_path_buf(),
            fs: None,
            state: None,
            seqs: HashMap::new(), // Will be updated below
            txn_state: Arc::new(TinyFsTransactionState::new()),
            large_file_options: Default::default(),
            pond_id,
        };

        // Initialize root directory ONLY when creating a new pond
        if create_new {
            debug!("Initializing root directory for new pond at {}", path_str);

            let metadata = PondTxnMetadata::new(1, root_metadata.expect("metadata when new"));

            let tx = persistence.begin_write(&metadata).await?;

            // Actually create the root directory entry
            // IMPORTANT: initialize_root_directory adds entry to records AFTER begin_impl cleared them
            tx.state()
                .map_err(|e| {
                    TLogFSError::TinyFS(tinyfs::Error::Other(format!("Failed to get state: {}", e)))
                })?
                .initialize_root_directory()
                .await?;

            _ = tx.commit().await.map_err(TLogFSError::TinyFS)?;
        } else {
            // Opening existing table - recover the per-pond_id seq
            // allocator from the data Delta commit history.  This is the
            // authoritative source (not the control table, which is
            // Steward's).
            //
            // We scan ALL commits and bucket each `pond_txn` by its
            // `pond_id`, taking the per-pond MAX `txn_seq` rather than
            // trusting only the single most-recent commit: Delta
            // maintenance operations (vacuum's VACUUM START/END commits,
            // optimize/compaction, checkpoints) append commits that carry
            // no `pond_txn` blob.  After a `pond maintain --compact` the
            // newest commits are vacuum entries, so `history(Some(1))`
            // alone would miss the compaction's `pond_txn`.  Sequences are
            // monotonic per pond, so the per-pond max is the true value.
            //
            // Bucketing per pond_id keeps the LOCAL allocator decoupled
            // from foreign frontiers: a fast cross-pond producer no longer
            // drags `last_txn_seq()` (= local) upward.  A `pond_txn` with
            // an empty pond_id (defensive; current ponds always stamp one)
            // is attributed to the local pond so the local allocator is
            // never under-recovered (which could collide on the next write).
            let history: Vec<CommitInfo> = table.history(None).try_collect().await?;
            let mut seqs: HashMap<String, i64> = HashMap::new();
            for commit in history {
                if let Some(meta) = PondTxnMetadata::from_delta_metadata(&commit.info) {
                    let key = if meta.pond_id.is_empty() {
                        persistence.pond_id.clone()
                    } else {
                        meta.pond_id.clone()
                    };
                    let entry = seqs.entry(key).or_insert(0);
                    *entry = (*entry).max(meta.txn_seq);
                }
            }
            debug!(
                "Loaded per-pond seq allocator {:?} from Delta metadata at {} (local pond_id={})",
                seqs, path_str, persistence.pond_id,
            );
            persistence.seqs = seqs;
        }

        Ok(persistence)
    }

    pub(crate) fn state(&self) -> Result<State, TLogFSError> {
        if self.state.is_none() {
            panic!(
                "[ERR] CRITICAL BUG: state() called but self.state is None! This should never happen during an active transaction."
            );
        }
        self.state.clone().ok_or(TLogFSError::Missing)
    }

    /// Get commit history from Delta table via State
    pub async fn get_commit_history(
        &self,
        limit: Option<usize>,
    ) -> Result<Vec<CommitInfo>, TLogFSError> {
        self.table
            .history(limit)
            .try_collect()
            .await
            .map_err(TLogFSError::Delta)
    }

    /// Get commit metadata for a specific version
    pub async fn get_commit_metadata(
        &self,
        ts: i64,
    ) -> Result<Option<HashMap<String, serde_json::Value>>, TLogFSError> {
        let history = self.get_commit_history(Some(1)).await?;
        for hist in history.iter() {
            if hist.timestamp == Some(ts) {
                return Ok(Some(hist.info.clone()));
            }
        }
        Ok(None)
    }

    /// Get commit metadata for a specific version
    pub async fn get_last_commit_metadata(
        &self,
    ) -> Result<Option<HashMap<String, serde_json::Value>>, TLogFSError> {
        let history = self.get_commit_history(Some(1)).await?;
        Ok(history.first().as_ref().map(|x| x.info.clone()))
    }

    /// Begin a write transaction - allocates next sequence number
    ///
    /// Write transactions must use sequence number last_txn_seq + 1 and will
    /// commit changes to Delta Lake when committed.
    ///
    /// # Arguments
    /// * `txn_seq` - Transaction sequence number (must be last_txn_seq + 1)
    /// * `metadata` - Transaction metadata (txn_id, CLI args, key/value params)
    ///
    /// # Returns
    /// TransactionGuard that must be explicitly committed or will auto-rollback on drop
    pub async fn begin_write(
        &mut self,
        metadata: &PondTxnMetadata,
    ) -> Result<TransactionGuard<'_>, TLogFSError> {
        // Write transactions must be strictly increasing
        if metadata.txn_seq != self.local_seq() + 1 {
            return Err(TLogFSError::Transaction {
                message: format!(
                    "Write transaction sequence must be exactly +1: attempted txn_seq={} but last_txn_seq={} (expected {})",
                    metadata.txn_seq,
                    self.local_seq(),
                    self.local_seq() + 1
                ),
            });
        }

        self.begin_impl(metadata, true).await
    }

    /// Begin a read transaction - reuses last write sequence for read atomicity
    ///
    /// Read transactions use the last committed write sequence to get a consistent
    /// snapshot. They don't modify data or increment sequences.
    ///
    /// # Arguments
    /// * `txn_seq` - Transaction sequence number (must equal last_txn_seq)
    /// * `metadata` - Transaction metadata (txn_id, CLI args, key/value params)
    ///
    /// # Returns
    /// TransactionGuard that should NOT be committed (drop it to rollback)
    pub async fn begin_read(
        &mut self,
        txn_meta: &PondTxnMetadata,
    ) -> Result<TransactionGuard<'_>, TLogFSError> {
        // Read transactions reuse the last write sequence
        if txn_meta.txn_seq != self.local_seq() {
            return Err(TLogFSError::Transaction {
                message: format!(
                    "Read transaction must use last write sequence: attempted txn_seq={} but last_txn_seq={}",
                    txn_meta.txn_seq,
                    self.local_seq()
                ),
            });
        }

        self.begin_impl(txn_meta, false).await
    }

    /// Internal implementation for begin - shared by begin_write and begin_read
    async fn begin_impl(
        &mut self,
        metadata: &PondTxnMetadata,
        is_write: bool,
    ) -> Result<TransactionGuard<'_>, TLogFSError> {
        // Sanity check - state/fs should be None between transactions
        if self.state.is_some() || self.fs.is_some() {
            panic!("[ALERT] INTERNAL ERROR: state/fs is Some at begin_impl start");
        }

        let inner_state = InnerState::new(
            self.path.clone(),
            self.table.clone(),
            metadata.txn_seq,
            self.large_file_options.clone(),
        )
        .await?;
        let session_context = inner_state.session_context.clone();

        // Compute the format provider cache directory: {POND}/cache/
        // self.path is {POND}/data, so parent is {POND}
        let pond_root = self.path.parent().map(|p| p.to_path_buf());
        let cache_dir = pond_root.as_ref().map(|p| p.join("cache"));

        let state = State {
            inner: Arc::new(Mutex::new(inner_state)),
            object_store: Arc::new(tokio::sync::OnceCell::new()),
            session_context,
            table_provider_cache: Arc::new(std::sync::Mutex::new(HashMap::new())),
            query_lineage_cache: Arc::new(std::sync::Mutex::new(HashMap::new())),
            transaction_memo: Arc::new(std::sync::Mutex::new(HashMap::new())),
            txn_state: self.txn_state.clone(),
            coherence: Arc::new(tinyfs::CoherenceState::default()),
            large_file_options: self.large_file_options.clone(),
            cache_dir,
            pond_path: pond_root,
            pond_id: self.pond_id.clone(),
        };

        // Complete SessionContext setup with ObjectStore registration
        {
            let inner = state.inner.lock().await;
            inner.complete_session_setup(&state).await?;
        }

        state.begin_impl().await?;

        let fs = FS::new(state.clone()).await?;
        self.fs = Some(fs.clone());
        self.state = Some(state);

        // Create the tinyfs transaction guard (this marks the transaction as active)
        let tinyfs_guard = self
            .txn_state
            .begin(fs, Some(metadata.txn_seq))
            .map_err(|e| TLogFSError::Transaction {
                message: format!("Failed to begin tinyfs transaction: {}", e),
            })?;

        Ok(TransactionGuard::new(
            tinyfs_guard,
            self,
            metadata,
            is_write,
        ))
    }

    /// Commit a transaction with metadata and return the committed version
    pub(crate) async fn commit(
        &mut self,
        mut metadata: PondTxnMetadata,
    ) -> Result<Option<i64>, TLogFSError> {
        // Stamp pond_id into commit metadata
        let pond_id = self.pond_id.clone();
        metadata.pond_id = pond_id.clone();

        let new_seq = metadata.txn_seq;
        self.fs = None;
        let res = self
            .state
            .take()
            .ok_or(TLogFSError::Missing)?
            .commit_impl(metadata, self.table.clone(), pond_id)
            .await?;

        let version = match res {
            Some(finalized) => {
                // Install the post-commit snapshot directly into our table
                // handle.  This avoids re-scanning the Delta log from disk
                // and — combined with the steward write lock (D5.7a.1) —
                // guarantees subsequent reads see exactly the state we
                // just wrote, not some racing peer's view.
                let version = finalized.version;
                self.table.state = Some(finalized.snapshot);
                debug!(
                    "[SYNC] Installed post-commit snapshot, version: {}",
                    version
                );
                Some(i64::try_from(version).map_err(|_| {
                    TLogFSError::Internal(format!("Delta version {version} exceeds i64"))
                })?)
            }
            None => None,
        };
        self.set_local_seq(new_seq);

        // Note: txn_state clearing is handled by tinyfs::TransactionGuard drop

        Ok(version)
    }

    /// Get the store path for this persistence layer
    #[must_use]
    pub fn store_path(&self) -> &PathBuf {
        &self.path
    }

    /// Read the full content of an externalized large file by its BLAKE3 hash.
    ///
    /// Returns the reconstructed bytes from `_large_files/`. Errors if no
    /// externalized blob with the given hash exists or if it cannot be read.
    pub async fn read_large_file_bytes(&self, blake3: &str) -> Result<Vec<u8>, TLogFSError> {
        crate::large_files::read_external_bytes(&self.path, blake3).await
    }

    /// Open a streaming reader for an externalized large file by BLAKE3 hash.
    ///
    /// Yields raw bytes (the file content, not the parquet wrapper) without
    /// loading the whole blob into memory.  Errors if no externalized blob with
    /// the given hash exists.
    pub async fn open_large_file_reader_by_hash(
        &self,
        blake3: &str,
    ) -> Result<crate::large_files::ParquetFileReader, TLogFSError> {
        let path = crate::large_files::find_large_file_path(&self.path, blake3)
            .await
            .map_err(|e| TLogFSError::ArrowMessage(format!("locate large file {blake3}: {e}")))?
            .ok_or_else(|| TLogFSError::LargeFileNotFound {
                blake3: blake3.to_string(),
                path: format!("_large_files/blake3={blake3}"),
                source: std::io::Error::new(std::io::ErrorKind::NotFound, "large file not found"),
            })?;
        crate::large_files::ParquetFileReader::new(path.clone())
            .await
            .map_err(|e| TLogFSError::LargeFileNotFound {
                blake3: blake3.to_string(),
                path: path.display().to_string(),
                source: e,
            })
    }

    /// Query OpLog records by transaction sequence for testing
    ///
    /// Returns tuples of (node_id_hex, part_id_hex, version) for verification purposes.
    /// This is a simplified testing API that doesn't return full OplogEntry structs.
    ///
    /// # Arguments
    /// * `txn_seq` - Optional transaction sequence number to filter by
    ///
    /// # Returns
    /// Vector of tuples containing (node_id, part_id, version) as hex strings and i64
    pub async fn query_oplog_by_txn_seq(
        &self,
        txn_seq: Option<i64>,
    ) -> Result<Vec<(String, String, i64)>, TLogFSError> {
        // Create SessionContext and register the oplog table
        let ctx = SessionContext::new();
        let provider = self.table.table_provider().await?;
        _ = ctx.register_table("oplog", provider).map_err(|e| {
            TLogFSError::ArrowMessage(format!("Failed to register oplog table: {}", e))
        })?;

        // Build query - select node_id, part_id, version
        let sql = if let Some(seq) = txn_seq {
            format!(
                "SELECT node_id, part_id, version FROM oplog WHERE txn_seq = {} ORDER BY node_id, version",
                seq
            )
        } else {
            "SELECT node_id, part_id, version FROM oplog ORDER BY node_id, version".to_string()
        };

        // Execute query
        let df = ctx
            .sql(&sql)
            .await
            .map_err(|e| TLogFSError::ArrowMessage(format!("Failed to execute query: {}", e)))?;

        let batches = df
            .collect()
            .await
            .map_err(|e| TLogFSError::ArrowMessage(format!("Failed to collect results: {}", e)))?;

        let mut records = Vec::new();

        for batch in batches.iter() {
            fn get_string_value(column: &dyn Array, row_idx: usize) -> Result<String, TLogFSError> {
                if column.is_null(row_idx) {
                    return Err(TLogFSError::ArrowMessage(
                        "String column contains a null value".to_string(),
                    ));
                }
                if let Some(string_array) = column.as_any().downcast_ref::<StringArray>() {
                    return Ok(string_array.value(row_idx).to_string());
                }
                if let Some(string_array) = column.as_any().downcast_ref::<StringViewArray>() {
                    return Ok(string_array.value(row_idx).to_string());
                }
                if let Some(string_array) = column.as_any().downcast_ref::<LargeStringArray>() {
                    return Ok(string_array.value(row_idx).to_string());
                }
                if let Some(dict_array) = column
                    .as_any()
                    .downcast_ref::<DictionaryArray<UInt16Type>>()
                {
                    let key = dict_array.keys().value(row_idx) as usize;
                    return get_string_value(dict_array.values().as_ref(), key);
                }

                Err(TLogFSError::ArrowMessage(format!(
                    "Unsupported column type: {:?}",
                    column.data_type()
                )))
            }

            let version_array = batch
                .column(2)
                .as_any()
                .downcast_ref::<Int64Array>()
                .ok_or_else(|| {
                    TLogFSError::ArrowMessage(format!(
                        "Failed to downcast version, actual type: {:?}",
                        batch.column(2).data_type()
                    ))
                })?;

            for row_idx in 0..batch.num_rows() {
                let node_id = get_string_value(batch.column(0).as_ref(), row_idx)?;
                let part_id = get_string_value(batch.column(1).as_ref(), row_idx)?;
                let version = version_array.value(row_idx);

                records.push((node_id, part_id, version));
            }
        }

        Ok(records)
    }
}

impl State {
    // Memoized factory values can own file handles pointing back to this State.
    // Release them once the transaction no longer accepts new memo entries.
    fn release_transaction_memo(&self) {
        let entries = std::mem::take(
            &mut *self
                .transaction_memo
                .lock()
                .expect("transaction memo mutex poisoned"),
        );
        drop(entries);
    }

    pub(crate) fn close(&self) {
        self.coherence.close();
        self.release_transaction_memo();
    }

    #[must_use]
    pub fn coherence_state(&self) -> Arc<tinyfs::CoherenceState> {
        self.coherence.clone()
    }

    pub fn begin_writer(&self, id: FileID) -> TinyFSResult<tinyfs::WriterGuard> {
        self.coherence.begin_writer(id)
    }

    fn begin_mutation(&self) -> Result<tinyfs::MutationGuard, TLogFSError> {
        self.coherence.begin_mutation().map_err(Into::into)
    }

    fn mark_mutated(&self) -> Result<(), TLogFSError> {
        self.coherence.advance().map(|_| ()).map_err(Into::into)
    }

    /// Get the Delta table for this transaction
    /// This allows factories to access the table for operations like reading Parquet files
    pub async fn table(&self) -> DeltaTable {
        self.inner.lock().await.table.clone()
    }

    /// Get the store path for this transaction
    /// This is used for large file external storage
    pub async fn store_path(&self) -> PathBuf {
        self.inner.lock().await.path.clone()
    }

    /// Query directory entries for a given FileID.
    /// Used by cross-pond import to discover child partition IDs
    /// from directory entries created at mknod time.
    pub async fn query_directory_entries_by_id(
        &self,
        id: &FileID,
    ) -> Result<Vec<DirectoryEntry>, TLogFSError> {
        self.coherence.ensure_open().map_other()?;
        self.inner.lock().await.query_directory_entries(*id).await
    }

    /// Register a foreign directory in the in-memory directory cache.
    /// This makes the directory immediately usable within the current
    /// transaction (for inserting child entries) without requiring a
    /// commit+reload cycle. The directory is NOT marked as modified,
    /// so it won't be flushed as an empty OpLog record — the real
    /// directory content comes from the imported foreign parquet files.
    pub async fn register_empty_directory(&self, id: FileID) -> Result<(), TLogFSError> {
        let _mutation = self.begin_mutation()?;
        let mut inner = self.inner.lock().await;
        let _ = inner.directories.insert(id, DirectoryState::new_empty());
        // NOT marked as modified — the foreign parquet files contain the
        // real directory records. We only need this in the cache so child
        // insertions work during mknod.
        drop(inner);
        self.mark_mutated()
    }

    /// Register an external parquet file for inclusion as a Delta Add action
    /// at commit time. This ensures imported parquet files are part of the
    /// same Delta commit as the normal OpLog records, maintaining the
    /// single-transaction invariant.
    pub async fn add_external_parquet(&self, action: ExternalAddAction) -> Result<(), TLogFSError> {
        let _mutation = self.begin_mutation()?;
        self.inner.lock().await.external_add_actions.push(action);
        self.mark_mutated()
    }

    /// Get the large file storage options (compression settings, etc.)
    #[must_use]
    pub fn large_file_options(&self) -> &crate::large_files::LargeFileOptions {
        &self.large_file_options
    }

    /// Collapse one contiguous window of live versions of a
    /// `FilePhysicalSeries` node into a single merged run, bounding the number
    /// of segments a reader must open.
    ///
    /// Uses size-tiered (LSM-style) compaction: only [`COLLAPSE_FANOUT`]
    /// adjacent runs of the same size class are merged, and the merged row
    /// records the closed version range `[collapsed_from, collapsed_through]` it
    /// supersedes. Merging a bounded window rather than the whole series is what
    /// makes total write volume `O(N log N)` instead of `O(N^2)`: previously
    /// every collapse rewrote the entire accumulated history to absorb one
    /// window's worth of new bytes.
    ///
    /// The newest versions are deliberately left un-merged. That keeps
    /// per-version `max_event_time` and version numbers intact at the tail,
    /// where bounded readers ([`tinyfs::SeriesReadBounds`]) prune, and it means
    /// the latest row's cumulative bao outboard -- which the append path resumes
    /// from -- is never disturbed.
    ///
    /// Bytes read back from the file are identical before and after, which this
    /// method verifies over the merged window, failing the transaction on any
    /// mismatch.
    ///
    /// Must be called inside an open write transaction; the merged row is
    /// committed with the surrounding transaction. Returns a no-op result when
    /// no window qualifies.
    ///
    /// # Errors
    /// Returns an error if `id` is not a `FilePhysicalSeries`, if reading or
    /// writing the merged content fails, or if the post-collapse content does
    /// not match the pre-collapse content.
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
        // invariant (`docs/logical-series-identity-design.md`): every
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
                .get_extended_attributes()
                .map(|a| a.timestamp_column().to_string())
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
                    let mut ea = crate::schema::ExtendedAttributes::default();
                    _ = ea.set_timestamp_column(col);
                    OplogEntry::new_file_series(id, now, version, content, *min, *max, ea, txn_seq)
                }
                (crate::file_writer::ContentRef::Small(content), None) => {
                    OplogEntry::new_small_file(id, now, version, content, txn_seq)
                }
                (crate::file_writer::ContentRef::Large(b3, size), Some((min, max, col))) => {
                    let mut ea = crate::schema::ExtendedAttributes::default();
                    _ = ea.set_timestamp_column(col);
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

    /// Collapse all live versions of a `TablePhysicalSeries` node into a single
    /// merged version so that subsequent reads are O(1) instead of O(versions).
    ///
    /// A table series is read as a DataFusion `ListingTable` with one parquet
    /// file per live version, so every read pays per-version object listing and
    /// footer schema inference. That cost is independent of row count: a 1.9 KB
    /// series with 85 versions reads far slower than an 8.5 KB series with 20.
    /// Collapsing re-encodes the whole series as one parquet file, which turns
    /// that per-version cost into a constant.
    ///
    /// Unlike [`State::collapse_file_series`], which byte-concatenates chained
    /// versions, parquet files cannot be concatenated: the merged version is
    /// produced by reading every live version back through the table provider
    /// (which unions them) and re-encoding the result through a single
    /// `ArrowWriter`. The merged row records `collapsed_through = M - 1`, so the
    /// read path hides every superseded version.
    ///
    /// Because re-encoding legitimately changes the bytes, the post-condition
    /// verified here is logical rather than byte-identity: the merged version
    /// must expose the same row count and the same event-time bounds as the
    /// versions it replaces.
    ///
    /// Must be called inside an open write transaction; the merged row is
    /// committed with the surrounding transaction. Returns a no-op result when
    /// fewer than two live versions exist.
    ///
    /// # Errors
    /// Returns an error if `id` is not a `TablePhysicalSeries`, if the series
    /// carries no timestamp column, if reading or re-encoding fails, or if the
    /// post-collapse row count or temporal bounds do not match the input.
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
        // invariant (`docs/logical-series-identity-design.md`): every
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

    /// Discover series nodes with more than `threshold` live versions, the
    /// candidates worth passing to [`State::collapse_file_series`] (for
    /// `FilePhysicalSeries`) or [`State::collapse_table_series`] (for
    /// `TablePhysicalSeries`).
    ///
    /// Both physical series kinds are returned because both store append-only
    /// deltas whose versions are disjoint, so both can be merged safely, and
    /// both pay a per-version read cost that grows without bound.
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

    /// Map every node in the pond to its path, reading directory rows only.
    ///
    /// This deliberately does NOT walk the filesystem.  A glob walk has to
    /// instantiate each node it passes, which for a dynamic node means running
    /// its factory and expanding its config -- so naming files would fail on a
    /// pond whose `/sys/remotes/*` config references an environment variable
    /// that is not set, which is most real ponds.  Reporting must not be able
    /// to fail for a reason unrelated to what it reports, so this descends the
    /// stored directory entries and touches no node.
    ///
    /// Dynamic directories are not descended: their children are produced by a
    /// factory at read time and have no stored rows to name.
    ///
    /// # Errors
    /// Returns an error if a directory's entries cannot be loaded.
    pub async fn node_paths(&self) -> Result<HashMap<FileID, String>, TLogFSError> {
        let root = FileID::root_for(self.pond_uuid());
        let mut paths: HashMap<FileID, String> = HashMap::new();
        let mut queue = vec![(root, String::new())];
        let mut seen: HashSet<FileID> = HashSet::new();
        _ = seen.insert(root);

        while let Some((dir_id, prefix)) = queue.pop() {
            self.ensure_directory_loaded(dir_id).await?;
            for entry in self.get_all_directory_entries(dir_id).await? {
                let child_pond_id = entry
                    .pond_id
                    .as_ref()
                    .and_then(|s| s.parse::<uuid7::Uuid>().ok())
                    .unwrap_or_else(|| dir_id.pond_id());
                // Same rule the directory itself uses to form a child's
                // identity; sharing it is what keeps these paths addressing
                // the same nodes the rest of the system does.
                let child_id = if entry.entry_type == EntryType::DirectoryPhysical {
                    FileID::from_physical_dir_node_id(entry.child_node_id, child_pond_id)
                } else {
                    FileID::new_from_ids(dir_id.part_id(), entry.child_node_id, child_pond_id)
                };

                let path = format!("{prefix}/{}", entry.name);
                _ = paths.insert(child_id, path.clone());

                if entry.entry_type == EntryType::DirectoryPhysical && seen.insert(child_id) {
                    queue.push((child_id, path));
                }
            }
        }

        Ok(paths)
    }

    /// Discover collapse candidates *and* what collapsing each would cost.
    ///
    /// This is the same discovery `list_collapsible_series` uses -- it is the
    /// single implementation of both -- so a dry-run report cannot describe a
    /// different set of candidates than the collapse that follows it.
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

    /// Initialize root directory - delegates to inner StateImpl
    ///
    /// Should only be called during pond bootstrap from steward or tests
    pub async fn initialize_root_directory(&self) -> Result<(), TLogFSError> {
        let _mutation = self.begin_mutation()?;
        let pond_id = self.pond_uuid();
        self.inner
            .lock()
            .await
            .initialize_root_directory(pond_id)
            .await?;
        self.mark_mutated()
    }

    async fn begin_impl(&self) -> Result<(), TLogFSError> {
        self.inner.lock().await.begin_impl().await
    }

    async fn commit_impl(
        &mut self,
        metadata: PondTxnMetadata,
        table: DeltaTable,
        pond_id: String,
    ) -> Result<Option<deltalake::kernel::transaction::FinalizedCommit>, TLogFSError> {
        // begin_commit has closed reads. Do this before awaiting storage I/O
        // so cancellation also releases transaction-owned handles.
        self.release_transaction_memo();
        self.inner
            .lock()
            .await
            .commit_impl(metadata, table, pond_id)
            .await
    }

    /// Create an async reader for a file without loading entire content into memory
    pub(crate) async fn async_file_reader(
        &self,
        id: FileID,
    ) -> Result<Pin<Box<dyn tinyfs::AsyncReadSeek>>, TLogFSError> {
        self.coherence.ensure_open().map_other()?;
        self.inner.lock().await.async_file_reader(id).await
    }

    /// As [`Self::async_file_reader`], but prunes `FilePhysicalSeries` versions
    /// per the supplied [`tinyfs::SeriesReadBounds`] (event-time lower bound
    /// and/or version watermark). See [`InnerState::async_file_reader_bounded`].
    pub(crate) async fn async_file_reader_bounded(
        &self,
        id: FileID,
        bounds: tinyfs::SeriesReadBounds,
    ) -> Result<Pin<Box<dyn tinyfs::AsyncReadSeek>>, TLogFSError> {
        self.coherence.ensure_open().map_other()?;
        self.inner
            .lock()
            .await
            .async_file_reader_bounded(id, bounds)
            .await
    }

    /// Add an arbitrary OplogEntry record to pending transaction state
    /// This is used for metadata-only operations like temporal bounds setting
    ///
    /// Routed through [`InnerState::push_stamped_entry`] rather than pushing
    /// to `records` directly: this is a public entry point, so it must go
    /// through the same stamp/validate choke point every internal write path
    /// uses, or a caller could silently commit a `FilePhysicalSeries`/
    /// `TablePhysicalSeries` row with no logical leaf identity (item 5,
    /// `docs/logical-series-identity-design.md`).
    pub async fn add_oplog_entry(&self, mut entry: OplogEntry) -> Result<(), TLogFSError> {
        let _mutation = self.begin_mutation()?;
        // Commit assigns unstamped rows to the local pond. Make that identity
        // visible immediately to subsequent same-transaction write allocation.
        if entry.pond_id.is_empty() {
            entry.pond_id.clone_from(&self.pond_id);
        }
        self.inner.lock().await.push_stamped_entry(entry).await?;
        self.mark_mutated()?;
        Ok(())
    }

    /// Get count of pending operations (records + modified directories)
    ///
    /// This is used for diagnostics when a transaction is dropped without commit.
    /// Returns (pending_records, modified_directories) counts.
    #[must_use]
    pub fn pending_operation_counts(&self) -> (usize, usize) {
        // Use try_lock to avoid blocking in Drop - if locked, return (0,0) as unknown
        match self.inner.try_lock() {
            Ok(guard) => {
                let record_count = guard.records.len();
                let modified_dirs = guard.directories.values().filter(|d| d.modified).count();
                (record_count, modified_dirs)
            }
            Err(_) => (0, 0), // Can't get counts if lock is held
        }
    }

    /// Get the exact count of pending operations while an async caller can
    /// wait for the transaction-state lock.
    pub async fn pending_operation_counts_exact(&self) -> (usize, usize) {
        let guard = self.inner.lock().await;
        let record_count = guard.records.len();
        let modified_dirs = guard.directories.values().filter(|d| d.modified).count();
        (record_count, modified_dirs)
    }

    /// Synthesize the uncommitted live rows of the current transaction: every
    /// pending file/series record plus a full-snapshot row for each in-memory
    /// directory modified this transaction.  Combined with the committed Delta
    /// rows, this is exactly the post-commit live state, so the steward content
    /// fold can run before the transaction is finalized (design
    /// `docs/incremental-content-tree-design.md` Section 4, Approach A).
    ///
    /// Read-only: it neither flushes, allocates versions, nor mutates any
    /// transaction state.  Synthesized directory rows carry `version = i64::MAX`
    /// so a latest-wins fold prefers them over any committed row for the same
    /// node; the value is otherwise unused because the fold hashes directory
    /// content, not version numbers.
    pub async fn uncommitted_live_rows(&self) -> Result<Vec<OplogEntry>, TLogFSError> {
        self.coherence.ensure_open().map_other()?;
        let inner = self.inner.lock().await;
        let mut rows: Vec<OplogEntry> = inner.records.clone();
        let now = Utc::now().timestamp_micros();
        for (dir_id, dir_state) in &inner.directories {
            if !dir_state.modified {
                continue;
            }
            let entries: Vec<DirectoryEntry> = dir_state.mapping.values().cloned().collect();
            let content = inner.serialize_directory_entries(&entries)?;
            rows.push(OplogEntry::new_directory_full_snapshot(
                *dir_id,
                now,
                i64::MAX,
                content,
                inner.txn_seq,
            ));
        }
        Ok(rows)
    }

    /// Get the factory name for a specific node from the oplog
    /// Returns None if the node has no associated factory (static files/directories)
    pub async fn get_factory_for_node(&self, id: FileID) -> Result<Option<String>, TLogFSError> {
        self.coherence.ensure_open().map_other()?;
        self.inner.lock().await.get_factory_for_node(id).await
    }

    /// Get the factory name and config bytes for a dynamic node.
    ///
    /// Works for both file-based and directory-based dynamic nodes.
    pub async fn get_dynamic_node_config(
        &self,
        id: FileID,
    ) -> Result<Option<(String, Vec<u8>)>, TLogFSError> {
        self.coherence.ensure_open().map_other()?;
        self.inner.lock().await.get_dynamic_node_config(id).await
    }

    /// Create a ProviderContext from this State
    ///
    /// This allows State to be used with factories that expect a ProviderContext.
    /// Create a ProviderContext from this State with concrete values (no trait objects!)
    /// This is synchronous and lock-free - it accesses session_context directly
    #[must_use]
    pub fn as_provider_context(&self) -> provider::ProviderContext {
        // Create provider context with State as the persistence layer
        let mut ctx = provider::ProviderContext::new(
            self.session_context.clone(),
            Arc::new(self.clone()) as Arc<dyn PersistenceLayer>,
        );
        // Attach cache_dir if available (tlogfs has a real filesystem)
        if let Some(ref cache_dir) = self.cache_dir {
            ctx = ctx.with_cache_dir(cache_dir.clone());
        }
        // Attach pond_path if available
        if let Some(ref pond_path) = self.pond_path {
            ctx = ctx.with_pond_path(pond_path.clone());
        }
        ctx.with_query_lineage_cache(self.query_lineage_cache.clone())
            .with_transaction_memo(self.transaction_memo.clone())
    }
}

#[async_trait]
impl PersistenceLayer for State {
    fn as_any(&self) -> &dyn std::any::Any {
        self
    }

    fn transaction_state(&self) -> Arc<TinyFsTransactionState> {
        self.txn_state.clone()
    }

    fn coherence_state(&self) -> Option<Arc<tinyfs::CoherenceState>> {
        Some(self.coherence.clone())
    }

    fn pond_uuid(&self) -> uuid7::Uuid {
        self.pond_id
            .parse::<uuid7::Uuid>()
            .expect("pond_id must be a valid UUID")
    }

    async fn load_node(&self, id: FileID) -> TinyFSResult<Node> {
        self.coherence.ensure_open()?;
        self.inner.lock().await.load_node(id, self.clone()).await
    }

    async fn store_node(&self, node: &Node) -> TinyFSResult<()> {
        let _mutation = self.coherence.begin_mutation()?;
        self.inner.lock().await.store_node(node).await?;
        self.mark_mutated().map_err(error_utils::to_tinyfs_error)
    }

    async fn create_file_node(&self, id: FileID) -> TinyFSResult<Node> {
        self.coherence.ensure_open()?;
        self.inner
            .lock()
            .await
            .create_file_node(id, self.clone())
            .await
    }

    async fn create_directory_node(&self, id: FileID) -> TinyFSResult<Node> {
        self.coherence.ensure_open()?;
        self.inner
            .lock()
            .await
            .create_directory_node(id, self.clone())
            .await
    }

    async fn initialize_foreign_root(&self, pond_id: uuid7::Uuid) -> TinyFSResult<()> {
        let _mutation = self.coherence.begin_mutation()?;
        self.inner
            .lock()
            .await
            .initialize_root_directory(pond_id)
            .await
            .map_err(error_utils::to_tinyfs_error)?;
        self.mark_mutated().map_err(error_utils::to_tinyfs_error)
    }

    async fn create_symlink_node(
        &self,
        id: FileID,
        target: &Path,
        mtime: Option<i64>,
    ) -> TinyFSResult<Node> {
        let _mutation = self.coherence.begin_mutation()?;
        let node = self
            .inner
            .lock()
            .await
            .create_symlink_node(id, target, self.clone(), mtime)
            .await?;
        self.mark_mutated().map_err(error_utils::to_tinyfs_error)?;
        Ok(node)
    }

    async fn create_dynamic_node(
        &self,
        id: FileID,
        factory_type: &str,
        config_content: Vec<u8>,
        mtime: Option<i64>,
    ) -> TinyFSResult<Node> {
        let _mutation = self.coherence.begin_mutation()?;
        let node = self
            .inner
            .lock()
            .await
            .create_dynamic_node(id, factory_type, config_content, self.clone(), mtime)
            .await
            .map_err(error_utils::to_tinyfs_error)?;
        self.mark_mutated().map_err(error_utils::to_tinyfs_error)?;
        Ok(node)
    }

    async fn get_dynamic_node_config(&self, id: FileID) -> TinyFSResult<Option<(String, Vec<u8>)>> {
        self.coherence.ensure_open()?;
        self.inner
            .lock()
            .await
            .get_dynamic_node_config(id)
            .await
            .map_err(error_utils::to_tinyfs_error)
    }

    async fn update_dynamic_node_config(
        &self,
        id: FileID,
        factory_type: &str,
        config_content: Vec<u8>,
    ) -> TinyFSResult<()> {
        let _mutation = self.coherence.begin_mutation()?;
        self.inner
            .lock()
            .await
            .update_dynamic_node_config(id, factory_type, config_content)
            .await
            .map_err(error_utils::to_tinyfs_error)?;
        self.mark_mutated().map_err(error_utils::to_tinyfs_error)
    }

    async fn metadata(&self, id: FileID) -> TinyFSResult<NodeMetadata> {
        self.coherence.ensure_open()?;
        self.inner.lock().await.metadata(id).await
    }

    async fn list_file_versions(&self, id: FileID) -> TinyFSResult<Vec<FileVersionInfo>> {
        self.coherence.ensure_open()?;
        self.inner.lock().await.list_file_versions(id).await
    }

    async fn list_files_versions(&self, ids: &[FileID]) -> TinyFSResult<Vec<Vec<FileVersionInfo>>> {
        self.coherence.ensure_open()?;
        self.inner.lock().await.list_files_versions(ids).await
    }

    async fn snapshot_identity(&self) -> TinyFSResult<Option<String>> {
        self.coherence.ensure_open()?;
        let (path, version) = {
            let inner = self.inner.lock().await;
            let has_pending = !inner.records.is_empty()
                || !inner.pending_files.is_empty()
                || !inner.pending_mtimes.is_empty()
                || inner.versions.values().any(|v| v.pending_or_reserved > 0)
                || !inner.external_add_actions.is_empty()
                || inner
                    .directories
                    .values()
                    .any(|directory| directory.modified);
            if has_pending {
                return Ok(None);
            }
            let Some(version) = inner.table.version() else {
                return Ok(None);
            };
            (inner.path.clone(), version)
        };
        let commit_path = path.join("_delta_log").join(format!("{version:020}.json"));
        let commit = match tokio::fs::read(&commit_path).await {
            Ok(commit) => commit,
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(None),
            Err(error) => {
                return Err(error).map_other_context(format!(
                    "read Delta snapshot identity '{}'",
                    commit_path.display()
                ));
            }
        };
        Ok(Some(format!(
            "tlogfs:{}:{version}:{}",
            path.display(),
            blake3::hash(&commit).to_hex()
        )))
    }

    async fn file_version_info(
        &self,
        id: FileID,
        version: u64,
    ) -> TinyFSResult<Option<FileVersionInfo>> {
        self.coherence.ensure_open()?;
        self.inner.lock().await.file_version_info(id, version).await
    }

    async fn read_file_version(&self, id: FileID, version: u64) -> TinyFSResult<Vec<u8>> {
        self.coherence.ensure_open()?;
        self.inner.lock().await.read_file_version(id, version).await
    }

    async fn resolve_file_version(
        &self,
        id: FileID,
        version: u64,
    ) -> TinyFSResult<Option<Box<dyn tinyfs::ResolvedFileVersion + '_>>> {
        self.coherence.ensure_open()?;
        let record = match self
            .inner
            .lock()
            .await
            .load_file_version_record(id, version)
            .await
        {
            Ok(record) => record,
            Err(tinyfs::Error::NotFound(_)) => return Ok(None),
            Err(error) => return Err(error),
        };
        let info = file_version_info_from_metadata(id, VersionMetadata::from(&record))?;
        Ok(Some(Box::new(ResolvedVersion {
            state: self.clone(),
            record,
            info,
        })))
    }

    async fn open_file_version(
        &self,
        id: FileID,
        version: u64,
    ) -> TinyFSResult<Pin<Box<dyn tinyfs::AsyncReadSeek>>> {
        self.coherence.ensure_open()?;
        self.inner.lock().await.open_file_version(id, version).await
    }

    async fn read_file_version_range(
        &self,
        id: FileID,
        version: u64,
        range: Range<u64>,
    ) -> TinyFSResult<Bytes> {
        self.coherence.ensure_open()?;
        self.inner
            .lock()
            .await
            .read_file_version_range(id, version, range)
            .await
    }

    async fn set_extended_attributes(
        &self,
        id: FileID,
        attributes: HashMap<String, String>,
    ) -> TinyFSResult<()> {
        let _mutation = self.coherence.begin_mutation()?;
        self.inner
            .lock()
            .await
            .set_extended_attributes(id, attributes)
            .await?;
        self.mark_mutated().map_err(error_utils::to_tinyfs_error)
    }
}

impl State {
    /// Load symlink target path
    pub async fn load_symlink_target(&self, id: FileID) -> TinyFSResult<PathBuf> {
        self.coherence.ensure_open()?;
        self.inner.lock().await.load_symlink_target(id).await
    }

    /// Load the node a directory entry names.
    ///
    /// The entry's `NodeID` carries its entry type, and a physical node is
    /// built from its id alone, so the directory entry is sufficient evidence
    /// for it. Looking up the latest record would cost two Delta queries per
    /// child (one reading the payload) and change nothing; on a glob over a
    /// large directory that lookup dominated path resolution. Dynamic nodes
    /// still need their persisted factory config.
    pub async fn load_directory_child(&self, id: FileID) -> TinyFSResult<Node> {
        self.coherence.ensure_open()?;
        match id.entry_type() {
            EntryType::DirectoryPhysical => node_factory::create_directory_node(id, self.clone()),
            EntryType::Symlink => {
                let symlink = OpLogSymlink::new_from_persistence(id, self.clone());
                Ok(Node::new(
                    id,
                    NodeType::Symlink(OpLogSymlink::create_handle(symlink)),
                ))
            }
            EntryType::FilePhysicalVersion
            | EntryType::FilePhysicalSeries
            | EntryType::TablePhysicalVersion
            | EntryType::TablePhysicalSeries => node_factory::create_file_node(id, self.clone()),
            EntryType::DirectoryDynamic | EntryType::FileDynamic | EntryType::TableDynamic => {
                self.load_node(id).await
            }
        }
    }

    /// Query oplog records for a node (used by directory operations)
    pub async fn query_records(&self, id: FileID) -> Result<Vec<OplogEntry>, TLogFSError> {
        self.coherence.ensure_open().map_other()?;
        self.inner.lock().await.query_records(id).await
    }

    /// Update directory content (used by OpLogDirectory::insert)
    /// DEPRECATED: This writes immediately. Use ensure_directory_loaded + insert_directory_entry instead.
    pub async fn update_directory_content(
        &self,
        id: FileID,
        content: Vec<u8>,
    ) -> Result<(), TLogFSError> {
        let _mutation = self.begin_mutation()?;
        self.inner
            .lock()
            .await
            .update_directory_content(id, content)
            .await?;
        self.mark_mutated()
    }

    /// Ensure directory is loaded into in-memory state
    /// If not present, loads from OpLog and caches with modified: false
    pub async fn ensure_directory_loaded(&self, id: FileID) -> Result<(), TLogFSError> {
        self.coherence.ensure_open().map_other()?;
        self.inner.lock().await.ensure_directory_loaded(id).await
    }

    /// Get a directory entry from in-memory state
    /// Directory must be loaded first via ensure_directory_loaded
    pub async fn get_directory_entry(
        &self,
        dir_id: FileID,
        entry_name: &str,
    ) -> Result<Option<tinyfs::DirectoryEntry>, TLogFSError> {
        self.coherence.ensure_open().map_other()?;
        Ok(self
            .inner
            .lock()
            .await
            .get_directory_entry(dir_id, entry_name))
    }

    /// Get all directory entries for a directory
    /// Directory must be loaded first via ensure_directory_loaded
    pub async fn get_all_directory_entries(
        &self,
        dir_id: FileID,
    ) -> Result<Vec<tinyfs::DirectoryEntry>, TLogFSError> {
        self.coherence.ensure_open().map_other()?;
        Ok(self.inner.lock().await.get_all_directory_entries(dir_id))
    }

    /// Pre-allocate a version number for an async write
    /// This reserves the version so that concurrent writes get sequential versions
    /// The actual content write happens later in shutdown()
    pub async fn allocate_version_for_write(&self, id: FileID) -> Result<i64, TLogFSError> {
        self.coherence.ensure_open().map_other()?;
        self.inner.lock().await.allocate_version_for_write(id).await
    }

    /// Reserve a version and capture its Bao baseline from the same view of
    /// pending rows, including its partial block on a cold append.
    pub(crate) async fn writer_head(
        &self,
        id: FileID,
        collapse_prior: bool,
    ) -> TinyFSResult<WriterHead> {
        use utilities::bao_outboard::{BLOCK_SIZE, SeriesOutboard};

        self.coherence.ensure_open()?;
        let mut inner = self.inner.lock().await;
        let record_count = inner.records.len();
        let cached = inner
            .series_tail
            .take_if(|(file, count, _)| *file == id && *count == record_count);
        let (metadata, candidates, tail) = match cached {
            Some((_, _, pending)) if !inner.pending_files.contains_key(&id) => (
                inner
                    .records
                    .last()
                    .expect("cached series append")
                    .metadata(),
                Vec::new(),
                Some(pending),
            ),
            _ => {
                let (meta, rows) = inner.metadata_and_candidates(id).await?;
                (meta, rows, None)
            }
        };
        let version = inner.allocate_version_for_write(id).await.map_other()?;
        let previous = if !collapse_prior
            && metadata.entry_type == EntryType::FilePhysicalSeries
            && version > 1
        {
            if metadata.bao_outboard.is_none() {
                warn!(
                    "FilePhysicalSeries {id} has no previous bao_outboard, cumulative_blake3 may be incorrect"
                );
            }
            metadata
                .bao_outboard
                .as_deref()
                .map(SeriesOutboard::from_bytes)
                .transpose()
                .map_other_context("Failed to deserialize previous bao_outboard")?
        } else {
            None
        };
        let pending_bytes = match (&previous, tail) {
            (Some(_), Some(bytes)) => bytes,
            (Some(prev), None) => {
                let size = (prev.cumulative_size % BLOCK_SIZE as u64) as usize;
                inner
                    .read_series_tail(id, version, size, &candidates)
                    .await?
            }
            (None, _) => Vec::new(),
        };
        Ok(WriterHead {
            entry_type: metadata.entry_type,
            previous,
            pending_bytes,
            version,
            store_path: inner.path.clone(),
            record_count,
        })
    }

    pub(crate) async fn remember_series_tail(
        &self,
        id: FileID,
        version: i64,
        before: usize,
        pending: Vec<u8>,
    ) {
        let mut inner = self.inner.lock().await;
        // Only a new, nonempty loose row beyond every prior version/range
        // is necessarily the live tail. Overrides and intervening imports
        // must go through the ordinary content-order selection instead.
        if inner.records.len() == before + 1
            && let Some(row) = inner.records.last()
            && row.node_id == id.node_id()
            && row.part_id == id.part_id()
            && row.pond_id == id.pond_id().to_string()
            && row.file_type == EntryType::FilePhysicalSeries
            && row.version == version
            && row.size.is_some_and(|size| size > 0)
            && row.collapsed_through.is_none()
            && version > inner.versions[&id].max_collapse_bound
        {
            inner.series_tail = Some((id, before + 1, pending));
        }
    }

    #[cfg(test)]
    pub(crate) async fn read_series_tail(
        &self,
        id: FileID,
        before_version: i64,
        size: usize,
    ) -> TinyFSResult<Vec<u8>> {
        self.coherence.ensure_open()?;
        let inner = self.inner.lock().await;
        let rows = inner.metadata_candidates(id).await?;
        inner
            .read_series_tail(id, before_version, size, &rows)
            .await
    }

    /// Mark transaction as poisoned (failed write)
    /// A poisoned transaction cannot be committed
    pub async fn poison_transaction(&self, reason: String) {
        self.inner.lock().await.poison_transaction(reason).await
    }

    /// Store file content reference (called from OpLogFileWriter::shutdown)
    /// If pre_allocated_version is provided, uses that instead of calculating a new version
    pub async fn store_file_content_ref(
        &self,
        id: FileID,
        content_ref: crate::file_writer::ContentRef,
        metadata: crate::file_writer::FileMetadata,
        pre_allocated_version: Option<i64>,
        bao_outboard: Option<Vec<u8>>,
        collapsed_through: Option<i64>,
        mtime: Option<i64>,
        exact_logical_attributes: Option<Vec<u8>>,
    ) -> Result<(), TLogFSError> {
        let _mutation = self.begin_mutation()?;
        self.inner
            .lock()
            .await
            .store_file_content_ref(
                id,
                content_ref,
                metadata,
                pre_allocated_version,
                bao_outboard,
                collapsed_through,
                mtime,
                exact_logical_attributes,
            )
            .await?;
        self.mark_mutated()
    }

    /// Store a FileSeries directly from Parquet bytes, extracting temporal
    /// metadata (and, per BLOCKER 3, stamping v2 logical-series identity)
    /// before queuing the row.
    pub async fn store_file_series_from_parquet(
        &self,
        id: FileID,
        content: &[u8],
        timestamp_column: Option<&str>,
    ) -> Result<(i64, i64), TLogFSError> {
        let _mutation = self.begin_mutation()?;
        let bounds = self
            .inner
            .lock()
            .await
            .store_file_series_from_parquet(id, content, timestamp_column)
            .await?;
        self.mark_mutated()?;
        Ok(bounds)
    }

    /// Insert a directory entry into in-memory state
    /// Directory must be loaded first via ensure_directory_loaded
    /// Checks for duplicates and marks directory as modified
    pub async fn insert_directory_entry(
        &self,
        dir_id: FileID,
        entry: tinyfs::DirectoryEntry,
    ) -> Result<(), TLogFSError> {
        let _mutation = self.begin_mutation()?;
        self.inner
            .lock()
            .await
            .insert_directory_entry(dir_id, entry)?;
        self.mark_mutated()
    }

    /// Remove a directory entry by name
    /// Returns the removed entry if it existed, None if not found
    /// Marks directory as modified
    pub async fn remove_directory_entry(
        &self,
        dir_id: FileID,
        name: &str,
    ) -> Result<Option<tinyfs::DirectoryEntry>, TLogFSError> {
        let _mutation = self.begin_mutation()?;
        let removed = self
            .inner
            .lock()
            .await
            .remove_directory_entry(dir_id, name)?;
        if removed.is_some() {
            self.mark_mutated()?;
        }
        Ok(removed)
    }

    /// Get the shared DataFusion SessionContext
    ///
    /// This method ensures a single SessionContext across all operations using this State,
    /// preventing ObjectStore registry conflicts and ensuring consistent configuration.
    /// This is the method SqlDerived should use instead of creating its own SessionContext.
    pub async fn session_context(&self) -> Result<Arc<SessionContext>, TLogFSError> {
        self.coherence.ensure_open().map_other()?;
        let inner = self.inner.lock().await;
        Ok(inner.session_context.clone())
    }

    /// Get the TinyFS ObjectStore instance if it has been created
    /// This provides direct access to the same ObjectStore that DataFusion uses
    #[must_use]
    pub fn object_store(&self) -> Option<Arc<crate::TinyFsObjectStore<Self>>> {
        self.object_store.get().cloned()
    }

    /// Get cached TableProvider by key (for TLogFS query optimization)
    #[must_use]
    pub fn get_table_provider_cache(
        &self,
        key: &TableProviderKey,
    ) -> Option<Arc<dyn datafusion::catalog::TableProvider>> {
        self.table_provider_cache
            .lock()
            .expect("Failed to acquire table provider cache lock")
            .get(key)
            .cloned()
    }

    /// Set cached TableProvider by key (for TLogFS query optimization)
    pub fn set_table_provider_cache(
        &self,
        key: TableProviderKey,
        value: Arc<dyn datafusion::catalog::TableProvider>,
    ) {
        _ = self
            .table_provider_cache
            .lock()
            .expect("Failed to acquire table provider cache lock")
            .insert(key, value);
    }
}

/// Parse Parquet `content`, resolve the timestamp column (explicit or
/// auto-detected), and compute the global (min, max) timestamp across all row
/// batches. Returns the extended attributes carrying the timestamp column name
/// alongside the temporal bounds, normalized to microseconds.
///
/// Shared by the FileSeries write paths so they don't each re-open the Parquet
/// reader and re-scan batches.
fn extract_series_temporal_metadata(
    content: &[u8],
    timestamp_column: Option<&str>,
) -> Result<(super::schema::ExtendedAttributes, i64, i64), TLogFSError> {
    use super::schema::{
        ExtendedAttributes, detect_timestamp_column, extract_temporal_range_from_batch,
    };
    use tokio_util::bytes::Bytes;

    let bytes = Bytes::from(content.to_vec());
    let reader = ParquetRecordBatchReaderBuilder::try_new(bytes)
        .map_err(|e| TLogFSError::ArrowMessage(format!("Failed to create Parquet reader: {e}")))?
        .build()
        .map_err(|e| TLogFSError::ArrowMessage(format!("Failed to build Parquet reader: {e}")))?;

    let mut all_batches = Vec::new();
    for batch_result in reader {
        all_batches.push(
            batch_result
                .map_err(|e| TLogFSError::ArrowMessage(format!("Failed to read batch: {e}")))?,
        );
    }

    let schema = all_batches
        .first()
        .ok_or_else(|| TLogFSError::ArrowMessage("No data in Parquet file".to_string()))?
        .schema();

    let time_col = match timestamp_column {
        Some(col) => col.to_string(),
        None => detect_timestamp_column(&schema)?,
    };

    let mut global_min = i64::MAX;
    let mut global_max = i64::MIN;
    for batch in &all_batches {
        let (batch_min, batch_max) = extract_temporal_range_from_batch(batch, &time_col)?;
        global_min = global_min.min(batch_min);
        global_max = global_max.max(batch_max);
    }

    let mut extended_attrs = ExtendedAttributes::default();
    _ = extended_attrs.set_timestamp_column(&time_col);

    Ok((extended_attrs, global_min, global_max))
}

impl InnerState {
    async fn new<P: AsRef<Path>>(
        path: P,
        table: DeltaTable,
        txn_seq: i64,
        large_file_options: crate::large_files::LargeFileOptions,
    ) -> Result<Self, TLogFSError> {
        // Create the SessionContext with caching enabled (64MiB limit)
        use datafusion::execution::{
            cache::cache_manager::CacheManagerConfig, memory_pool::FairSpillPool,
            runtime_env::RuntimeEnvBuilder,
        };

        // Enable DataFusion file statistics and list files caching (64MiB total)
        let cache_config = CacheManagerConfig::default()
            .with_file_statistics_cache_limit(32 * 1024 * 1024)
            .with_list_files_cache_limit(32 * 1024 * 1024);

        // Use FairSpillPool instead of GreedyMemoryPool: divides memory fairly
        // among all spillable consumers, triggering spill-to-disk instead of OOM
        // when any consumer exceeds its fair share.  POND_MEMORY_LIMIT_MB lets an
        // operator raise the cap on roomy hosts or lower it on small boards like
        // the 2GB BeaglePlay; unset or unparseable falls back to 512 MiB.
        let pool_mb = std::env::var("POND_MEMORY_LIMIT_MB")
            .ok()
            .and_then(|v| v.parse::<usize>().ok())
            .filter(|m| *m >= 64)
            .unwrap_or(512);
        let pool = Arc::new(FairSpillPool::new(pool_mb * 1024 * 1024));

        let runtime_env = RuntimeEnvBuilder::new()
            .with_cache_manager(cache_config)
            .with_memory_pool(pool)
            .build_arc()
            .map_err(|e| {
                TLogFSError::ArrowMessage(format!("Failed to create runtime environment: {}", e))
            })?;

        let mut session_config = SessionConfig::default()
            .with_target_partitions(2) // Limit parallelism to reduce memory pressure
            .with_information_schema(true);

        // Enable late-materialization filter pushdown in Parquet reader.
        // Filters are evaluated during decode: timestamp column decoded first,
        // non-matching rows skipped before decoding remaining columns.
        // Critical for time-scoped queries (WHERE timestamp >= cutoff).
        session_config
            .options_mut()
            .execution
            .parquet
            .pushdown_filters = true;
        session_config
            .options_mut()
            .execution
            .parquet
            .reorder_filters = true;

        // Per-version cache files have non-overlapping time ranges.
        // This enables bin-packing that groups files with non-overlapping
        // statistics into ordered streams, eliminating merge-sort.
        session_config
            .options_mut()
            .execution
            .split_file_groups_by_statistics = true;

        // Read Parquet footer in a single I/O (last 64KB) instead of two
        // separate reads (8-byte footer length, then metadata).
        session_config
            .options_mut()
            .execution
            .parquet
            .metadata_size_hint = Some(64 * 1024);

        let ctx = Arc::new(SessionContext::new_with_config_rt(
            session_config,
            runtime_env,
        ));

        debug!(
            "[LIST] ENABLED DataFusion: FairSpillPool {pool_mb} MiB, pushdown_filters, reorder_filters, split_file_groups_by_statistics, metadata_size_hint=64KB, parallelism=2"
        );

        // Register the fundamental delta_table for direct DeltaTable queries
        debug!(
            "[LIST] REGISTERING fundamental table 'delta_table' in State constructor, Delta table version={:?}",
            table.version()
        );
        let provider = table.table_provider().await?;
        _ = ctx.register_table("delta_table", provider).map_err(|e| {
            TLogFSError::ArrowMessage(format!("Failed to register delta_table: {}", e))
        })?;

        // Note: TinyFS ObjectStore registration will be done later when State is available

        Ok(Self {
            path: path.as_ref().to_path_buf(),
            table,
            records: Vec::new(),
            directories: HashMap::new(),
            pending_files: HashMap::new(),
            pending_mtimes: HashMap::new(),
            versions: HashMap::new(),
            indexed_records: 0,
            series_tail: None,
            poisoned: None,
            session_context: ctx,
            txn_seq,
            large_file_options,
            external_add_actions: Vec::new(),
        })
    }

    /// Complete SessionContext setup after State is available
    /// This registers the TinyFS ObjectStore which requires a State reference
    async fn complete_session_setup(&self, state: &State) -> Result<(), TLogFSError> {
        // Register the TinyFS ObjectStore with the context
        let _object_store =
            provider::register_tinyfs_object_store(&self.session_context, state.clone()).map_err(
                |e| TLogFSError::ArrowMessage(format!("Failed to register object store: {}", e)),
            )?;
        debug!("[OK] Completed SessionContext setup with TinyFS ObjectStore");
        Ok(())
    }

    /// Initialize root directory - should only be called during pond bootstrap
    ///
    /// This is a special operation that creates the root directory entry.
    /// Should only be called from:
    /// - Steward layer during pond initialization (with proper metadata)
    /// - Tests (with test metadata)
    pub async fn initialize_root_directory(
        &mut self,
        pond_id: uuid7::Uuid,
    ) -> Result<(), TLogFSError> {
        let root_id = FileID::root_for(pond_id);

        // Initialize root directory in memory as empty (will be written to OpLog at commit)
        _ = self
            .directories
            .insert(root_id, DirectoryState::new_empty());
        // Mark as modified so flush writes it
        if let Some(dir_state) = self.directories.get_mut(&root_id) {
            dir_state.modified = true;
        }

        debug!(
            "Initialized root directory {} in memory, marked as modified",
            root_id
        );

        Ok(())
    }

    /// Ensure directory is loaded into in-memory state
    /// If not present, loads from OpLog and caches with modified: false
    async fn ensure_directory_loaded(&mut self, id: FileID) -> Result<(), TLogFSError> {
        // Check if already loaded
        if self.directories.contains_key(&id) {
            return Ok(());
        }

        // Load from OpLog
        let entries = self.query_directory_entries(id).await?;

        // Cache in memory with modified: false
        _ = self
            .directories
            .insert(id, DirectoryState::new_unmodified(entries));
        Ok(())
    }

    /// Get a directory entry from in-memory state
    /// Directory must be loaded first via ensure_directory_loaded
    fn get_directory_entry(
        &self,
        dir_id: FileID,
        entry_name: &str,
    ) -> Option<tinyfs::DirectoryEntry> {
        self.directories
            .get(&dir_id)
            .and_then(|dir_state| dir_state.mapping.get(entry_name).cloned())
    }

    /// Get all directory entries from in-memory state
    /// Directory must be loaded first via ensure_directory_loaded
    fn get_all_directory_entries(&self, dir_id: FileID) -> Vec<tinyfs::DirectoryEntry> {
        self.directories
            .get(&dir_id)
            .map(|dir_state| dir_state.mapping.values().cloned().collect())
            .unwrap_or_default()
    }

    /// Insert a directory entry into in-memory state
    /// Directory must be loaded first via ensure_directory_loaded
    /// Checks for duplicates and marks directory as modified
    fn insert_directory_entry(
        &mut self,
        dir_id: FileID,
        entry: tinyfs::DirectoryEntry,
    ) -> Result<(), TLogFSError> {
        let dir_state = self
            .directories
            .get_mut(&dir_id)
            .ok_or_else(|| TLogFSError::Internal(format!("Directory {} not loaded", dir_id)))?;

        // Check for duplicate entry (O(1) lookup)
        if dir_state.mapping.contains_key(&entry.name) {
            return Err(TLogFSError::Internal(format!(
                "Directory entry '{}' already exists in directory {}",
                entry.name, dir_id
            )));
        }

        // Insert new entry and mark as modified
        _ = dir_state.mapping.insert(entry.name.clone(), entry);
        dir_state.modified = true;

        debug!(
            "Inserted entry into directory {}, marked as modified",
            dir_id
        );
        Ok(())
    }

    /// Remove a directory entry from in-memory state
    /// Directory must be loaded first via ensure_directory_loaded
    /// Returns the removed entry if found, marks directory as modified
    fn remove_directory_entry(
        &mut self,
        dir_id: FileID,
        name: &str,
    ) -> Result<Option<tinyfs::DirectoryEntry>, TLogFSError> {
        let dir_state = self
            .directories
            .get_mut(&dir_id)
            .ok_or_else(|| TLogFSError::Internal(format!("Directory {} not loaded", dir_id)))?;

        // Remove entry if it exists
        let removed = dir_state.mapping.remove(name);

        if removed.is_some() {
            dir_state.modified = true;
            debug!(
                "Removed entry '{}' from directory {}, marked as modified",
                name, dir_id
            );
        }

        Ok(removed)
    }

    /// Begin a new transaction
    fn take_records(&mut self) -> Vec<OplogEntry> {
        self.versions.clear();
        self.indexed_records = 0;
        self.series_tail = None;
        std::mem::take(&mut self.records)
    }

    async fn begin_impl(&mut self) -> Result<(), TLogFSError> {
        drop(self.take_records());
        self.directories.clear();

        debug!("Started transaction");
        Ok(())
    }

    /// Create a hybrid writer for streaming file content
    async fn create_hybrid_writer(&self) -> crate::large_files::HybridWriter {
        crate::large_files::HybridWriter::with_options(
            self.path.clone(),
            self.large_file_options.clone(),
        )
    }

    /// Store file content from hybrid writer result
    async fn store_file_from_hybrid_writer(
        &mut self,
        id: FileID,
        result: crate::large_files::HybridWriterResult,
    ) -> Result<(), TLogFSError> {
        // Get proper version number immediately - no placeholders
        let version = self.get_next_version_for_node(id).await?;
        let entry = if result.size < crate::large_files::LARGE_FILE_THRESHOLD {
            // Small file: store content directly in Delta Lake
            let now = Utc::now().timestamp_micros();
            OplogEntry::new_small_file(id, now, version, result.content, self.txn_seq)
        } else {
            // Large file: content already stored, just create OplogEntry with BLAKE3
            let size = result.size;
            debug!("Storing large file: {size} bytes");
            let now = Utc::now().timestamp_micros();

            match id.entry_type() {
                EntryType::TablePhysicalSeries | EntryType::TableDynamic => {
                    // For FileSeries, extract temporal metadata from Parquet content
                    let (extended_attrs, global_min, global_max) =
                        extract_series_temporal_metadata(&result.content, None)?;

                    // Create large FileSeries entry with temporal metadata and size
                    OplogEntry::new_large_file_series(
                        id,
                        now,
                        version,
                        result.blake3,
                        result.size as i64, // Cast to i64 to match Delta Lake protocol
                        global_min,
                        global_max,
                        extended_attrs,
                        self.txn_seq,
                    )
                }
                _ => {
                    // For other entry types, use generic large file constructor
                    OplogEntry::new_large_file(
                        id,
                        now,
                        version,
                        result.blake3,
                        result.size as i64, // Cast to i64 to match Delta Lake protocol
                        self.txn_seq,
                    )
                }
            }
        };
        // v2 logical-series identity (BLOCKER 3): stamp/validate before
        // queuing so this path can never commit an unstamped
        // FilePhysicalSeries/TablePhysicalSeries row (no-op for other kinds).
        self.push_stamped_entry(entry).await?;
        Ok(())
    }

    /// Store file content with automatic size-based strategy (small inline vs large external)
    pub async fn store_file_content_with_type(
        &mut self,
        id: FileID,
        content: &[u8],
    ) -> Result<(), TLogFSError> {
        use crate::large_files::should_store_as_large_file;

        if should_store_as_large_file(content) {
            // Use hybrid writer for large files
            let mut writer = self.create_hybrid_writer().await;
            use tokio::io::AsyncWriteExt;
            writer.write_all(content).await?;
            writer.shutdown().await?;
            let result = writer.finalize().await?;
            self.store_file_from_hybrid_writer(id, result).await
        } else {
            // For small files, always use direct storage regardless of type
            // This avoids Parquet parsing issues for small FileSeries test files
            self.store_small_file_with_type(id, content).await
        }
    }

    /// Store small file directly in Delta Lake with specific entry type
    async fn store_small_file_with_type(
        &mut self,
        id: FileID,
        content: &[u8],
    ) -> Result<(), TLogFSError> {
        // Get proper version number immediately - no placeholders
        let version = self.get_next_version_for_node(id).await?;
        let now = Utc::now().timestamp_micros();
        let entry = OplogEntry::new_small_file(id, now, version, content.to_vec(), self.txn_seq);

        self.push_stamped_entry(entry).await?;
        Ok(())
    }

    async fn allocate_version_for_write(&mut self, id: FileID) -> Result<i64, TLogFSError> {
        let next = self.get_next_version_for_node(id).await?;
        self.versions
            .get_mut(&id)
            .expect("seeded watermark")
            .pending_or_reserved = next;
        Ok(next)
    }

    /// Get the next version number for a specific node (current max + 1)
    async fn get_next_version_for_node(&mut self, id: FileID) -> Result<i64, TLogFSError> {
        for row in &self.records[self.indexed_records..] {
            let owner = pending_record_owner(row)?;
            let watermark = self.versions.entry(owner).or_default();
            watermark.pending_or_reserved = watermark.pending_or_reserved.max(row.version);
            if let Some(hi) = row.collapsed_through {
                watermark.max_collapse_bound = watermark
                    .max_collapse_bound
                    .max(hi)
                    .max(row.collapsed_from.unwrap_or(0));
            }
        }
        self.indexed_records = self.records.len();
        let committed = if let Some(version) = self.versions.get(&id).and_then(|v| v.committed) {
            version
        } else {
            #[derive(Deserialize)]
            struct Maxima {
                version: Option<i64>,
                range_start: Option<i64>,
                range_end: Option<i64>,
            }
            let rows: Vec<Maxima> = self
                .query_oplog_rows(&format!(
                    "SELECT MAX(version) AS version, MAX(collapsed_from) AS range_start, \
                 MAX(collapsed_through) AS range_end FROM delta_table \
                 WHERE pond_id = '{}' AND part_id = '{}' AND node_id = '{}'",
                    id.pond_id(),
                    id.part_id(),
                    id.node_id()
                ))
                .await?;
            let maxima = rows.first().ok_or_else(|| {
                TLogFSError::Internal(format!("missing version aggregate for {id}"))
            })?;
            let committed = maxima.version.unwrap_or(0);
            let watermark = self.versions.entry(id).or_default();
            watermark.committed = Some(committed);
            watermark.max_collapse_bound = watermark
                .max_collapse_bound
                .max(maxima.range_start.unwrap_or(0))
                .max(maxima.range_end.unwrap_or(0));
            committed
        };
        committed
            .max(self.versions[&id].pending_or_reserved)
            .checked_add(1)
            .ok_or_else(|| TLogFSError::Internal(format!("version overflow for node {id}")))
    }

    /// Poison the transaction due to write failure
    async fn poison_transaction(&mut self, reason: String) {
        if self.poisoned.is_none() {
            warn!("[TEST] TRANSACTION POISONED: {reason}");
            self.poisoned = Some(reason);
        }
    }

    /// Store FileSeries with temporal metadata extraction from Parquet data
    /// This method extracts min/max timestamps from the specified time column
    pub async fn store_file_series_from_parquet(
        &mut self,
        id: FileID,
        content: &[u8],
        timestamp_column: Option<&str>,
    ) -> Result<(i64, i64), TLogFSError> {
        // Get the next version number for this node
        let next_version = self.get_next_version_for_node(id).await?;

        // Extract temporal metadata (timestamp column + global min/max) from the
        // Parquet content.
        let (extended_attrs, global_min, global_max) =
            extract_series_temporal_metadata(content, timestamp_column)?;

        // Store the FileSeries using the unified hybrid writer pattern
        use crate::large_files::should_store_as_large_file;

        let content_len = content.len();
        let is_large_file = should_store_as_large_file(content);
        debug!(
            "store_file_series_from_parquet decision: content_len={content_len}, is_large_file={is_large_file}"
        );

        if is_large_file {
            // Use hybrid writer for large files (same pattern as store_file_content_with_type)
            let mut writer = self.create_hybrid_writer().await;
            use tokio::io::AsyncWriteExt;
            writer.write_all(content).await?;
            writer.shutdown().await?;
            let result = writer.finalize().await?;

            // Extract hybrid writer result data
            let sha256 = result.blake3.clone();
            let size = result.size as i64;
            let now = Utc::now().timestamp_micros();

            debug!("Stored large FileSeries via HybridWriter: {size} bytes, BLAKE3: {sha256}");

            let entry = OplogEntry::new_large_file_series(
                id,
                now,
                next_version, // Use proper version counter
                sha256,
                size,
                global_min,
                global_max,
                extended_attrs,
                self.txn_seq,
            );

            // Store metadata in pending records (content is external). Stamp
            // the v2 logical-series identity before queuing (BLOCKER 3) so
            // this path can never commit an unstamped TablePhysicalSeries row.
            self.push_stamped_entry(entry).await?;
        } else {
            // Store as small FileSeries
            let now = Utc::now().timestamp_micros();
            let content_size = content.len();

            debug!(
                "store_file_series_from_parquet - storing as small FileSeries with {content_size} bytes content"
            );

            let entry = OplogEntry::new_file_series(
                id,
                now,
                next_version, // Use proper version counter
                content.to_vec(),
                global_min,
                global_max,
                extended_attrs,
                self.txn_seq,
            );

            let entry_content_size = entry.content.as_ref().map(|c| c.len()).unwrap_or(0);
            debug!(
                "store_file_series_from_parquet - created OplogEntry with content size: {entry_content_size}"
            );

            // Stamp the v2 logical-series identity before queuing (BLOCKER 3)
            // so this path can never commit an unstamped TablePhysicalSeries row.
            self.push_stamped_entry(entry).await?;
        }

        Ok((global_min, global_max))
    }

    /// Create an async reader for a file without loading entire content into memory
    /// Resolve a large-file [`OplogEntry`] to a streaming, BLAKE3-verified
    /// parquet reader by locating the externalized blob under `_large_files/`.
    async fn open_large_file_reader(
        &self,
        record: &OplogEntry,
    ) -> Result<crate::large_files::ParquetFileReader, TLogFSError> {
        let sha256 = record.blake3.as_ref().ok_or_else(|| {
            TLogFSError::ArrowMessage("Large file entry missing BLAKE3".to_string())
        })?;

        // Find the file in either flat or hierarchical structure
        let large_file_path = crate::large_files::find_large_file_path(&self.path, sha256)
            .await
            .map_err(|e| TLogFSError::ArrowMessage(format!("Error searching for large file: {e}")))?
            .ok_or_else(|| TLogFSError::LargeFileNotFound {
                blake3: sha256.clone(),
                path: format!("_large_files/blake3={sha256}"),
                source: std::io::Error::new(
                    std::io::ErrorKind::NotFound,
                    "Large file not found in any location",
                ),
            })?;

        debug!("Reading large file from parquet: {large_file_path:?}");

        crate::large_files::ParquetFileReader::new(large_file_path.clone())
            .await
            .map_err(|e| TLogFSError::LargeFileNotFound {
                blake3: sha256.clone(),
                path: large_file_path.display().to_string(),
                source: e,
            })
    }

    pub async fn async_file_reader(
        &mut self,
        id: FileID,
    ) -> Result<Pin<Box<dyn tinyfs::AsyncReadSeek>>, TLogFSError> {
        self.async_file_reader_bounded(id, tinyfs::SeriesReadBounds::NONE)
            .await
    }

    /// As [`Self::async_file_reader`], but for `FilePhysicalSeries` nodes the
    /// supplied [`tinyfs::SeriesReadBounds`] prune versions before
    /// concatenation, so a windowed reader never opens old history. Versions
    /// lacking recorded event-time bounds are always retained by the event-time
    /// predicate (a missing bound must never drop data).
    /// [`tinyfs::SeriesReadBounds::NONE`] reads the full series, unchanged.
    pub async fn async_file_reader_bounded(
        &mut self,
        id: FileID,
        bounds: tinyfs::SeriesReadBounds,
    ) -> Result<Pin<Box<dyn tinyfs::AsyncReadSeek>>, TLogFSError> {
        let records = self.query_records(id).await?;

        // Check if this is a FilePhysicalSeries - concatenate all versions oldest-to-newest
        if let Some(first_record) = records.first()
            && first_record.file_type == EntryType::FilePhysicalSeries
        {
            return self.async_file_reader_series(&records, bounds).await;
        }

        // Find the latest record with actual content (skip empty temporal override versions)
        let record = records
            .iter()
            .find(|r| r.size.unwrap_or(0) > 0) // Skip 0-byte versions
            .ok_or_else(|| {
                TLogFSError::ArrowMessage(format!("No non-empty versions found for file {id}"))
            })?;

        if record.is_large_file() {
            // Large file: stream from the verified parquet blob
            let reader = self.open_large_file_reader(record).await?;
            debug!("Created streaming verified reader for large file");
            Ok(Box::pin(reader))
        } else {
            // Small file: use verified content accessor which checks BLAKE3 hash
            let content = record.verified_content_required()?.to_vec();
            debug!("Verified small file ({} bytes)", content.len());

            Ok(Box::pin(std::io::Cursor::new(content)))
        }
    }

    /// Create an async reader for a FilePhysicalSeries that concatenates all versions
    ///
    /// FilePhysicalSeries entries have "all-version" semantics where each version
    /// appends data. When reading, all versions are concatenated in oldest-to-newest order.
    async fn async_file_reader_series(
        &self,
        records: &[OplogEntry],
        bounds: tinyfs::SeriesReadBounds,
    ) -> Result<Pin<Box<dyn tinyfs::AsyncReadSeek>>, TLogFSError> {
        use tinyfs::chained_reader::ChainedReader;

        // Rows inside a merged collapse row's [collapsed_from, collapsed_through]
        // range have been superseded and must be skipped; otherwise their bytes
        // would be double-counted alongside the merged row that replaced them.
        // `live_series_entries` returns rows in series byte order (by range
        // start), which for merged rows is *not* their version number.
        let mut valid_records: Vec<&OplogEntry> = crate::schema::live_series_entries(records)
            .into_iter()
            .filter(|r| r.size.unwrap_or(0) > 0) // Skip 0-byte versions
            // Bounded pruning: skip versions below the event-time lower bound
            // and/or at-or-below the version watermark. Versions without a
            // recorded `max_event_time` are retained by the event-time
            // predicate (a missing bound must never drop data). A merged row is
            // pruned on the newest version it covers, so a run is retained
            // whenever any version inside it would have been.
            .filter(|r| {
                series_version_retained(
                    r.max_event_time,
                    crate::schema::CollapseRange::of(r).hi,
                    &bounds,
                )
            })
            .collect();
        valid_records.sort_by_key(|r| crate::schema::CollapseRange::of(r).sort_key());

        if valid_records.is_empty() {
            // Return empty reader for empty series
            return Ok(Box::pin(ChainedReader::from_bytes(vec![])));
        }

        // Collect readers and sizes for each version
        let mut readers: Vec<Pin<Box<dyn tinyfs::AsyncReadSeek>>> =
            Vec::with_capacity(valid_records.len());
        let mut sizes: Vec<u64> = Vec::with_capacity(valid_records.len());

        for record in valid_records {
            if record.is_large_file() {
                // Large file: stream from the verified parquet blob
                let reader = self.open_large_file_reader(record).await?;
                sizes.push(record.size.unwrap_or(0) as u64);
                readers.push(Box::pin(reader));
            } else {
                // Small file: use verified content accessor
                let content = record.verified_content_required()?.to_vec();
                sizes.push(content.len() as u64);
                readers.push(Box::pin(std::io::Cursor::new(content)));
            }
        }

        debug!(
            "Created ChainedReader for FilePhysicalSeries with {} versions, total {} bytes",
            readers.len(),
            sizes.iter().sum::<u64>()
        );

        Ok(Box::pin(ChainedReader::new(readers, sizes)))
    }

    /// Commit pending records to Delta Lake
    async fn commit_impl(
        &mut self,
        metadata: PondTxnMetadata,
        table: DeltaTable,
        pond_id: String,
    ) -> Result<Option<deltalake::kernel::transaction::FinalizedCommit>, TLogFSError> {
        // Check if transaction is poisoned (failed write)
        if let Some(reason) = &self.poisoned {
            return Err(TLogFSError::Transaction {
                message: format!(
                    "Cannot commit poisoned transaction - a write operation failed: {reason}"
                ),
            });
        }

        self.flush_directory_operations().await?;

        let mut records = self.take_records();

        if records.is_empty() && self.external_add_actions.is_empty() {
            debug!("Committing read-only transaction");
            return Ok(None);
        }

        // Collect external add actions before any writing
        let external_actions = std::mem::take(&mut self.external_add_actions);
        let _has_external = !external_actions.is_empty();
        let has_records = !records.is_empty();

        if has_records {
            for record in &mut records {
                if record.pond_id.is_empty() {
                    record.pond_id = pond_id.clone();
                }
            }
        }

        let record_count = records.len();
        let external_count = external_actions.len();
        info!(
            "Committing {} record(s) + {} external file(s) in {:?}",
            record_count, external_count, self.path
        );

        // Build all Add actions for a single Delta commit
        use deltalake::kernel::Action;
        use deltalake::kernel::models::Add;
        use deltalake::kernel::transaction::CommitBuilder;
        use deltalake::protocol::SaveMode;

        let mut all_actions: Vec<Action> = Vec::new();
        let now_ms = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap_or_default()
            .as_millis() as i64;

        // Phase 1: Write OpLog records as parquet to the object store
        if has_records {
            let batch = serde_arrow::to_record_batch(&OplogEntry::for_arrow(), &records)?;
            drop(records);

            let store = table.object_store();

            // Write one physical object per node within each Delta partition.
            // The table remains partitioned by (pond_id, part_id), while
            // single-node file statistics let exact-node queries prune every
            // unrelated commit in the same directory.
            let part_id_col = batch.column_by_name("part_id").expect("part_id column");
            let part_id_arr = part_id_col
                .as_any()
                .downcast_ref::<StringArray>()
                .expect("part_id is StringArray");
            let pond_id_col = batch.column_by_name("pond_id").expect("pond_id column");
            let pond_id_arr = pond_id_col
                .as_any()
                .downcast_ref::<StringArray>()
                .expect("pond_id is StringArray");
            let node_id_col = batch.column_by_name("node_id").expect("node_id column");
            let node_id_arr = node_id_col
                .as_any()
                .downcast_ref::<StringArray>()
                .expect("node_id is StringArray");

            let mut groups = std::collections::BTreeSet::new();
            for i in 0..batch.num_rows() {
                let pond = pond_id_arr.value(i).to_string();
                let part = part_id_arr.value(i).to_string();
                let node = node_id_arr.value(i).to_string();
                _ = groups.insert((pond, part, node));
            }

            for (pond, part, node) in &groups {
                let mask: arrow::array::BooleanArray = (0..batch.num_rows())
                    .map(|i| {
                        Some(
                            pond_id_arr.value(i) == pond.as_str()
                                && part_id_arr.value(i) == part.as_str()
                                && node_id_arr.value(i) == node.as_str(),
                        )
                    })
                    .collect();
                let filtered = arrow::compute::filter_record_batch(&batch, &mask)?;

                // Remove pond_id and part_id columns (partition columns, stored in path).
                let indices: Vec<usize> = filtered
                    .schema()
                    .fields()
                    .iter()
                    .enumerate()
                    .filter(|(_, f)| f.name() != "part_id" && f.name() != "pond_id")
                    .map(|(i, _)| i)
                    .collect();
                let filtered = filtered.project(&indices)?;
                let versions = filtered
                    .column_by_name("version")
                    .expect("version column")
                    .as_any()
                    .downcast_ref::<Int64Array>()
                    .expect("version is Int64Array");
                let minimum_version = (0..versions.len())
                    .map(|index| versions.value(index))
                    .min()
                    .expect("node group is non-empty");
                let maximum_version = (0..versions.len())
                    .map(|index| versions.value(index))
                    .max()
                    .expect("node group is non-empty");

                let mut parquet_buf = Vec::new();
                let mut writer = parquet::arrow::ArrowWriter::try_new(
                    &mut parquet_buf,
                    filtered.schema(),
                    None,
                )?;
                writer.write(&filtered)?;
                let _file_metadata = writer.close()?;

                let file_name = format!(
                    "pond_id={}/part_id={}/node-{}-{}-c000.snappy.parquet",
                    pond,
                    part,
                    node,
                    uuid7::uuid7()
                );
                let file_size = parquet_buf.len() as i64;
                let stats = serde_json::json!({
                    "numRecords": filtered.num_rows(),
                    "minValues": {
                        "node_id": node,
                        "version": minimum_version
                    },
                    "maxValues": {
                        "node_id": node,
                        "version": maximum_version
                    },
                    "nullCount": {
                        "node_id": 0,
                        "version": 0
                    }
                })
                .to_string();

                let obj_path = object_store::path::Path::from(file_name.as_str());
                _ = store
                    .put(&obj_path, parquet_buf.into())
                    .await
                    .map_err(|e| {
                        TLogFSError::Internal(format!("Failed to write parquet: {}", e))
                    })?;

                all_actions.push(Action::Add(Add {
                    path: file_name,
                    partition_values: HashMap::from([
                        ("pond_id".to_string(), Some(pond.clone())),
                        ("part_id".to_string(), Some(part.clone())),
                    ]),
                    size: file_size,
                    modification_time: now_ms,
                    data_change: true,
                    stats: Some(stats),
                    tags: None,
                    deletion_vector: None,
                    base_row_id: None,
                    default_row_commit_version: None,
                    clustering_provider: None,
                }));
            }
        } else {
            drop(records);
        }

        // Phase 2: Add external parquet files (already in object store)
        for ea in &external_actions {
            all_actions.push(Action::Add(Add {
                path: ea.path.clone(),
                partition_values: HashMap::from([
                    ("pond_id".to_string(), Some(ea.pond_id.clone())),
                    ("part_id".to_string(), Some(ea.part_id.clone())),
                ]),
                size: ea.size,
                modification_time: now_ms,
                data_change: true,
                stats: None,
                tags: None,
                deletion_vector: None,
                base_row_id: None,
                default_row_commit_version: None,
                clustering_provider: None,
            }));
        }

        // Phase 3: Single Delta commit with all actions
        let operation = deltalake::protocol::DeltaOperation::Write {
            mode: SaveMode::Append,
            partition_by: Some(vec!["pond_id".to_string(), "part_id".to_string()]),
            predicate: None,
        };

        let snapshot_ref: Option<&dyn deltalake::kernel::transaction::TableReference> = table
            .snapshot()
            .ok()
            .map(|s| s as &dyn deltalake::kernel::transaction::TableReference);

        // Build commit metadata (pond_txn)
        let commit_metadata = metadata.to_delta_metadata();

        let finalized = CommitBuilder::default()
            .with_actions(all_actions)
            .with_app_metadata(commit_metadata)
            .build(snapshot_ref, table.log_store().clone(), operation)
            .await?;

        debug!(
            "[OK] Single Delta commit at version {}: {} record(s) + {} external file(s)",
            finalized.version, record_count, external_count,
        );

        self.directories.clear();

        Ok(Some(finalized))
    }

    /// Serialize DirectoryEntry records as Arrow IPC bytes
    fn serialize_directory_entries(
        &self,
        entries: &[DirectoryEntry],
    ) -> Result<Vec<u8>, TLogFSError> {
        // For empty directories, use truly empty content (0 bytes) instead of Arrow IPC with schema
        if entries.is_empty() {
            return Ok(Vec::new());
        }
        serialization::serialize_to_arrow_ipc(entries)
    }

    /// Deserialize DirectoryEntry records from Arrow IPC bytes into HashMap by name
    fn deserialize_directory_entries(
        &self,
        content: &[u8],
    ) -> Result<HashMap<String, DirectoryEntry>, TLogFSError> {
        // Handle empty directories (0 bytes of content)
        if content.is_empty() {
            return Ok(HashMap::new());
        }
        debug!(
            "deserialize_directory_entries: processing {} bytes for directory entries",
            content.len()
        );
        let entries: Vec<DirectoryEntry> = serialization::deserialize_from_arrow_ipc(content)?;
        let map: HashMap<String, DirectoryEntry> =
            entries.into_iter().map(|e| (e.name.clone(), e)).collect();
        debug!(
            "deserialize_directory_entries: successfully deserialized {} directory entries",
            map.len()
        );
        Ok(map)
    }

    /// Stamp the v2 logical-series identity onto a freshly-constructed
    /// `OplogEntry` and enforce the persisted-leaf invariant before it is
    /// queued for commit (BLOCKER 3,
    /// `docs/logical-series-identity-design.md`). This is the single choke
    /// point every write path that can construct a `FilePhysicalSeries` /
    /// `TablePhysicalSeries` row must go through -- `self.records.push`
    /// must never be called directly with such an entry, or a future write
    /// path could silently commit a series row with no logical leaf, which
    /// `watertown.series.v3` (steward's content fold) cannot detect after the fact.
    ///
    /// Also enforces item 5: a `TablePhysicalSeries` append's schema
    /// fingerprint must match every existing committed-or-pending logical
    /// leaf of the same series node, checked here (before commit) rather
    /// than left for steward's fold to discover after the incompatible row
    /// is already durable.
    ///
    /// No-op (stamps nothing, validates nothing) for every other
    /// `EntryType`, matching [`crate::series_identity::stamp_logical_leaf`].
    ///
    /// # Errors
    /// Returns [`TLogFSError::Internal`] if, after stamping, a row that is
    /// physically nonempty (or already row-decoded as nonempty) is still
    /// missing its logical leaf hash/count (or, for `TablePhysicalSeries`,
    /// its schema fingerprint) -- a corrupt row must never reach `push`
    /// silently. A genuinely empty (zero-byte) `FilePhysicalSeries` append
    /// is exempt when it is the node's very first version: it is allowed to
    /// remain leafless. Returns
    /// [`TLogFSError::SeriesLeaflessAppendAfterFirstVersion`] if a
    /// genuinely empty `FilePhysicalSeries` append targets a LATER version
    /// (`version > 1`) of an already-existing series -- unlike the
    /// first-version case, that state cannot be reproduced by the v2
    /// replication fold (release blocker item 2,
    /// `docs/logical-series-identity-design.md`). Returns
    /// [`TLogFSError::SeriesTableRequiresSchemaBearingFirstVersion`] if a
    /// `TablePhysicalSeries` append is genuinely empty at ANY version
    /// (including the first): unlike a file series, a table series can
    /// never obtain the schema fingerprint `SeriesManifest::new`
    /// unconditionally requires for `PayloadKind::Table`, so this state
    /// would durably commit a node steward's own fold could never later
    /// represent. Returns [`TLogFSError::SeriesZeroRowAppend`] if a
    /// `TablePhysicalSeries` append carries nonempty Parquet bytes that
    /// decode to zero rows.
    async fn stamp_and_validate_series_entry(
        &mut self,
        entry: &mut OplogEntry,
    ) -> Result<(), TLogFSError> {
        crate::series_identity::stamp_logical_leaf(&self.path, entry).await?;

        match entry.file_type {
            EntryType::FilePhysicalSeries => {
                let physically_nonempty = entry.size.unwrap_or(0) > 0;
                if !physically_nonempty && entry.version > 1 {
                    return Err(TLogFSError::SeriesLeaflessAppendAfterFirstVersion {
                        node_id: entry.node_id.to_string(),
                        version: entry.version,
                    });
                }
                if physically_nonempty
                    && (entry.logical_leaf_hash.is_none()
                        || entry.logical_count.is_none_or(|c| c <= 0))
                {
                    return Err(TLogFSError::Internal(format!(
                        "logical-leaf invariant violated: nonempty FilePhysicalSeries append \
                         for node {} version {} (size={:?}) has no valid logical leaf hash/count \
                         after stamping -- refusing to commit a corrupt row",
                        entry.node_id, entry.version, entry.size
                    )));
                }
            }
            EntryType::TablePhysicalSeries => {
                let physically_nonempty = entry.size.unwrap_or(0) > 0;
                // Unlike `FilePhysicalSeries`, a table series has no
                // legitimate leafless state at ANY version: `SeriesManifest::
                // new` unconditionally requires a schema fingerprint for
                // `PayloadKind::Table`, and the only way to obtain one is a
                // real, nonempty Parquet append (`SeriesZeroRowAppend`
                // rejects a nonempty-but-zero-row one) -- a genuinely empty
                // first version would durably commit a node steward's own
                // source-side fold can never later represent as a valid
                // `watertown.series.v3` manifest. Reject here, before the row is
                // ever durable, rather than let that surface as an opaque
                // fold failure at the next commit.
                if !physically_nonempty {
                    return Err(TLogFSError::SeriesTableRequiresSchemaBearingFirstVersion {
                        node_id: entry.node_id.to_string(),
                        version: entry.version,
                    });
                }
                // A nonempty leaf always requires a schema fingerprint too;
                // `decode_parquet_batches` yields a schema whenever the
                // Parquet bytes are nonempty, even at zero rows, so a
                // physically nonempty row missing its fingerprint means
                // stamping was skipped or failed silently upstream.
                if physically_nonempty && entry.series_schema_fingerprint.is_none() {
                    return Err(TLogFSError::Internal(format!(
                        "schema-fingerprint invariant violated: nonempty TablePhysicalSeries \
                         append for node {} version {} (size={:?}) has no schema fingerprint \
                         after stamping -- refusing to commit a corrupt row",
                        entry.node_id, entry.version, entry.size
                    )));
                }
                // Item 5: a physically nonempty (real Parquet bytes present)
                // append that decodes to zero rows is rejected here, at the
                // write choke point, rather than allowed through leafless
                // and left for steward's fold to fail on later. A row with
                // no leaf hash despite carrying real Parquet bytes is
                // exactly this case (`stamp_logical_leaf` only leaves a
                // physically nonempty row leafless when its decoded row
                // count is zero); a truly empty append never reaches this
                // branch because `physically_nonempty` is false for it.
                if physically_nonempty && entry.logical_leaf_hash.is_none() {
                    return Err(TLogFSError::SeriesZeroRowAppend {
                        node_id: entry.node_id.to_string(),
                        version: entry.version,
                        byte_count: entry.size.unwrap_or(0),
                    });
                }
                if entry.logical_leaf_hash.is_some() != entry.logical_count.is_some_and(|c| c > 0) {
                    return Err(TLogFSError::Internal(format!(
                        "logical-leaf invariant violated: TablePhysicalSeries append for node {} \
                         version {} has an inconsistent logical_leaf_hash/logical_count pair \
                         after stamping ({:?}, {:?}) -- refusing to commit a corrupt row",
                        entry.node_id, entry.version, entry.logical_leaf_hash, entry.logical_count
                    )));
                }
            }
            _ => {}
        }
        Ok(())
    }

    /// Stamp, validate, then queue `entry` for commit. The single call site
    /// every write path that can construct a `FilePhysicalSeries` /
    /// `TablePhysicalSeries` row must use in place of `self.records.push`
    /// directly (see [`Self::stamp_and_validate_series_entry`]).
    async fn push_stamped_entry(&mut self, mut entry: OplogEntry) -> Result<(), TLogFSError> {
        let owner = pending_record_owner(&entry)?;
        self.stamp_and_validate_series_entry(&mut entry).await?;
        _ = self.pending_files.remove(&owner);
        self.records.push(entry);
        Ok(())
    }

    /// Store file content reference with transaction context (used by transaction guard NewFileWriter)
    /// If pre_allocated_version is Some, uses that version instead of calculating a new one
    pub async fn store_file_content_ref(
        &mut self,
        id: FileID,
        content_ref: crate::file_writer::ContentRef,
        metadata: crate::file_writer::FileMetadata,
        pre_allocated_version: Option<i64>,
        bao_outboard: Option<Vec<u8>>,
        collapsed_through: Option<i64>,
        mtime: Option<i64>,
        exact_logical_attributes: Option<Vec<u8>>,
    ) -> Result<(), TLogFSError> {
        debug!("store_file_content_ref_transactional called for node_id={id}");
        if collapsed_through.is_some() && !id.node_id().is_index() {
            return Err(TLogFSError::CollapseUnsupported {
                reason: format!(
                    "collapsed rows are reserved for .pond-node-index; user node {} is \
                     append-only and replacement requires a verified pondcapsule.4 reset",
                    id.node_id()
                ),
            });
        }

        // Create OplogEntry from content reference.  Replication supplies the
        // source's mtime so a mirrored version keeps the timestamp it was
        // originally written with; a local write stamps the wall clock.
        let now = mtime.unwrap_or_else(|| Utc::now().timestamp_micros());

        // Use pre-allocated version if provided, otherwise calculate next version
        let version = if let Some(allocated) = pre_allocated_version {
            debug!("Using pre-allocated version {allocated} for file {id}");
            allocated
        } else {
            self.get_next_version_for_node(id).await?
        };

        let txn_seq = self.txn_seq; // Capture for use in match arms

        let entry = match content_ref {
            crate::file_writer::ContentRef::Small(content) => {
                // Small file: store content inline
                match id.entry_type() {
                    EntryType::TablePhysicalSeries | EntryType::TableDynamic => {
                        // FileSeries needs temporal metadata
                        match metadata {
                            crate::file_writer::FileMetadata::Series {
                                min_timestamp,
                                max_timestamp,
                                timestamp_column,
                            } => {
                                use crate::schema::ExtendedAttributes;
                                let mut extended_attrs = ExtendedAttributes::default();
                                _ = extended_attrs.set_timestamp_column(&timestamp_column);

                                OplogEntry::new_file_series(
                                    id,
                                    now,
                                    version, // Use proper version counter
                                    content,
                                    min_timestamp,
                                    max_timestamp,
                                    extended_attrs,
                                    txn_seq,
                                )
                            }
                            _ => {
                                return Err(TLogFSError::Transaction {
                                    message: "FileSeries requires Series metadata".to_string(),
                                });
                            }
                        }
                    }
                    EntryType::FilePhysicalSeries => {
                        // FilePhysicalSeries: store temporal metadata if provided,
                        // otherwise store as a regular small file.
                        match metadata {
                            crate::file_writer::FileMetadata::Series {
                                min_timestamp,
                                max_timestamp,
                                timestamp_column,
                            } => {
                                use crate::schema::ExtendedAttributes;
                                let mut extended_attrs = ExtendedAttributes::default();
                                _ = extended_attrs.set_timestamp_column(&timestamp_column);

                                OplogEntry::new_file_series(
                                    id,
                                    now,
                                    version,
                                    content,
                                    min_timestamp,
                                    max_timestamp,
                                    extended_attrs,
                                    txn_seq,
                                )
                            }
                            _ => OplogEntry::new_small_file(id, now, version, content, txn_seq),
                        }
                    }
                    _ => {
                        // Regular small file
                        OplogEntry::new_small_file(
                            id, now, version, // Use proper version counter
                            content, txn_seq,
                        )
                    }
                }
            }
            crate::file_writer::ContentRef::Large(sha256, size) => {
                // Large file: store reference
                match id.entry_type() {
                    EntryType::TablePhysicalSeries | EntryType::TableDynamic => {
                        // Large FileSeries needs temporal metadata
                        match metadata {
                            crate::file_writer::FileMetadata::Series {
                                min_timestamp,
                                max_timestamp,
                                timestamp_column,
                            } => {
                                use crate::schema::ExtendedAttributes;
                                let mut extended_attrs = ExtendedAttributes::default();
                                _ = extended_attrs.set_timestamp_column(&timestamp_column);

                                OplogEntry::new_large_file_series(
                                    id,
                                    now,
                                    version, // Use proper version counter
                                    sha256,
                                    size as i64,
                                    min_timestamp,
                                    max_timestamp,
                                    extended_attrs,
                                    txn_seq,
                                )
                            }
                            _ => {
                                return Err(TLogFSError::Transaction {
                                    message: "Large FileSeries requires Series metadata"
                                        .to_string(),
                                });
                            }
                        }
                    }
                    EntryType::FilePhysicalSeries => {
                        // Large FilePhysicalSeries: store temporal metadata
                        // if provided, otherwise store as a regular large file.
                        match metadata {
                            crate::file_writer::FileMetadata::Series {
                                min_timestamp,
                                max_timestamp,
                                timestamp_column,
                            } => {
                                use crate::schema::ExtendedAttributes;
                                let mut extended_attrs = ExtendedAttributes::default();
                                _ = extended_attrs.set_timestamp_column(&timestamp_column);

                                OplogEntry::new_large_file_series(
                                    id,
                                    now,
                                    version,
                                    sha256,
                                    size as i64,
                                    min_timestamp,
                                    max_timestamp,
                                    extended_attrs,
                                    txn_seq,
                                )
                            }
                            _ => OplogEntry::new_large_file(
                                id,
                                now,
                                version,
                                sha256,
                                size as i64,
                                txn_seq,
                            ),
                        }
                    }
                    _ => {
                        // Regular large file
                        OplogEntry::new_large_file(
                            id,
                            now,
                            version, // Use proper version counter
                            sha256,
                            size as i64,
                            txn_seq,
                        )
                    }
                }
            }
        };

        // IMMUTABLE LOG: ALWAYS append, never replace
        // Every write creates a new version, even multiple writes in the same transaction
        debug!(
            "Appending new version {} for node {id} (immutable log - no replacements)",
            entry.version
        );

        // Set bao_outboard if provided
        let mut entry = entry;
        if let Some(outboard) = bao_outboard {
            entry.set_bao_outboard(outboard);
        }
        // The validated reserved-index writer stamps the replacement pointer so
        // the read path drops its superseded predecessors.
        if let Some(sentinel) = collapsed_through {
            entry.collapsed_through = Some(sentinel);
        }

        // Release blocker item 2 (`docs/logical-series-identity-design.md`):
        // adopt exact canonical logical-attributes bytes, when the caller
        // supplied them, in place of whatever `metadata`'s
        // `timestamp_column`-only reconstruction above produced -- done
        // before `push_stamped_entry` below so identity stamping computes
        // the hash from the exact bytes the caller committed to.
        apply_exact_logical_attributes(&mut entry, exact_logical_attributes)?;

        // v2 logical-series identity (`docs/logical-series-identity-design.md`,
        // BLOCKER 3): every write path that can construct a
        // FilePhysicalSeries/TablePhysicalSeries row must go through the
        // shared stamp-then-validate choke point rather than pushing
        // directly, so a corrupt (nonempty-but-leafless) row can never reach
        // commit silently. No-op for every other EntryType and for a
        // genuinely empty append of either series kind.
        self.push_stamped_entry(entry).await?;

        debug!("Stored file content reference for node {id}");
        Ok(())
    }

    /// Query directory entries for a parent node (OPTIMIZED: LATEST VERSION ONLY)
    ///
    /// [GO] MAJOR PERFORMANCE IMPROVEMENT: This function now reads ONLY the latest version
    /// instead of iterating through all historical versions. This is O(1) instead of O(N)
    /// where N = number of transactions that modified the directory.
    ///
    /// Uses SQL "ORDER BY version DESC LIMIT 1" to fetch exactly one record from Delta Lake.
    async fn query_directory_entries(
        &mut self,
        id: FileID,
    ) -> Result<Vec<DirectoryEntry>, TLogFSError> {
        // [GO] CRITICAL: Use specialized query that fetches ONLY latest record via SQL LIMIT 1
        let latest_record = self
            .query_latest_directory_record(id)
            .await?
            .ok_or_else(|| TLogFSError::NodeNotFound {
                path: PathBuf::from(format!("Directory {}", id)),
            })?;

        debug!(
            "[GO] query_directory_entries: read ONLY version {} for part_id={} (SQL LIMIT 1)",
            latest_record.version, id
        );

        // Validate format field (future-proofing)
        use super::schema::StorageFormat;
        if latest_record.format != StorageFormat::FullDir {
            warn!(
                "Directory {} has unexpected format {:?}, expected FullDir",
                id, latest_record.format
            );
            // Don't fail - allow Inline format for backward compatibility during transition
        }

        // [OK] Single record fetched via SQL LIMIT 1
        // [OK] Single deserialize - complete directory state as HashMap
        // [OK] No iteration through history
        // [OK] No deduplication across versions
        // [OK] Constant time regardless of transaction count
        if let Some(content) = &latest_record.content {
            debug!(
                "query_directory_entries: deserializing {} bytes for directory {}",
                content.len(),
                id
            );
            let entries_map = self.deserialize_directory_entries(content).map_err(|e| {
                TLogFSError::ArrowMessage(format!(
                    "Failed to deserialize directory content for part_id={}, version={}: {}",
                    id, latest_record.version, e
                ))
            })?;
            debug!(
                "[OK] query_directory_entries: loaded {} entries from snapshot (version {})",
                entries_map.len(),
                latest_record.version
            );
            Ok(entries_map.into_values().collect())
        } else {
            // Empty directory
            Ok(Vec::new())
        }
    }

    /// Flush all pending directory operations to the oplog
    ///
    /// New architecture: In-memory directory state with commit-time flush.
    /// Only writes directories that have been modified during this transaction.
    async fn flush_directory_operations(&mut self) -> Result<(), TLogFSError> {
        let modified_count = self.directories.values().filter(|ds| ds.modified).count();
        debug!(
            "flush_directory_operations: starting, txn_seq={}, directories.len()={}, modified={}",
            self.txn_seq,
            self.directories.len(),
            modified_count
        );

        let pending_dirs = std::mem::take(&mut self.directories);

        // Iterate all directories and write only those marked as modified
        for (dir_id, dir_state) in pending_dirs {
            if !dir_state.modified {
                continue; // Skip unmodified directories
            }

            debug!(
                "flush_directory_operations: writing modified directory {} with {} entries",
                dir_id,
                dir_state.mapping.len()
            );

            // Get next version for this directory
            let next_version = self.get_next_version_for_node(dir_id).await?;

            // Convert HashMap to Vec for serialization, updating version_last_modified
            let all_entries: Vec<DirectoryEntry> = dir_state
                .mapping
                .values()
                .map(|entry| {
                    // Update version_last_modified to current version,
                    // preserving pond_id for cross-pond import entries.
                    let mut new_entry = DirectoryEntry::new(
                        entry.name.clone(),
                        entry.child_node_id,
                        entry.entry_type,
                        next_version,
                    );
                    new_entry.pond_id = entry.pond_id.clone();
                    new_entry
                })
                .collect();

            debug!(
                "Serializing {} entries for directory {} at version {}",
                all_entries.len(),
                dir_id,
                next_version
            );

            // Serialize full snapshot
            let content_bytes = self.serialize_directory_entries(&all_entries)?;

            // Create full snapshot OplogEntry
            let now = Utc::now().timestamp_micros();
            let mut record = OplogEntry::new_directory_full_snapshot(
                dir_id,
                now,
                next_version,
                content_bytes,
                self.txn_seq,
            );
            // Stamp the row's pond_id from the directory's own FileID so a
            // cross-pond import's foreign-rooted rows persist under the foreign
            // pond_id partition rather than the local committing pond.
            record.pond_id = dir_id.pond_id().to_string();
            debug!(
                "[NOTE] FLUSH CREATING RECORD: part_id={}, node_id={}, file_type={:?}, version={}, content_len={}, format={:?}",
                record.part_id,
                record.node_id,
                record.file_type,
                record.version,
                record.content.as_ref().map(|c| c.len()).unwrap_or(0),
                record.format
            );

            self.records.push(record);
        }

        debug!(
            "flush_directory_operations: complete, wrote {} modified directories",
            modified_count
        );

        Ok(())
    }
    /// Create a dynamic directory node with factory configuration
    /// Create a dynamic node with factory configuration (used by `mknod` command)
    ///
    /// NOTE: Most dynamic nodes (created by DynamicDirDirectory, TemplateDirectory, etc.)
    /// do NOT need this method - they are created on-the-fly from configuration when
    /// their parent directory is accessed. This method is only for explicitly creating
    /// persistent dynamic nodes via `mknod`.
    ///
    /// TODO: Complete implementation - for now, callers should use FactoryRegistry directly
    async fn create_dynamic_node(
        &mut self,
        id: FileID,
        factory_type: &str,
        config_content: Vec<u8>,
        state: State,
        mtime: Option<i64>,
    ) -> Result<Node, TLogFSError> {
        debug!(
            "create_dynamic_node: id={}, entry_type={:?}, factory_type='{}', txn_seq={}",
            id,
            id.entry_type(),
            factory_type,
            self.txn_seq
        );

        let now = mtime.unwrap_or_else(|| Utc::now().timestamp_micros());
        let next_version = self.get_next_version_for_node(id).await?;

        // Create dynamic node OplogEntry with factory field
        let oplog_entry = OplogEntry::new_dynamic_node(
            id,
            now,
            next_version,
            factory_type,
            config_content.clone(),
            self.txn_seq,
        );

        debug!(
            "[NOTE] CREATING DYNAMIC NODE OPLOG ENTRY: part_id={}, node_id={}, file_type={:?}, version={}, factory={:?}, content_len={:?}, extended_attrs={:?}, format={:?}, txn_seq={}",
            oplog_entry.part_id,
            oplog_entry.node_id,
            oplog_entry.file_type,
            oplog_entry.version,
            oplog_entry.factory,
            oplog_entry.content.as_ref().map(|c| c.len()),
            oplog_entry
                .extended_attributes
                .as_ref()
                .map(|s| &s[0..s.len().min(100)]),
            oplog_entry.format,
            oplog_entry.txn_seq
        );

        // Add to pending records
        self.records.push(oplog_entry);

        // Create in-memory node - dynamic nodes are treated as regular files/directories
        // with factory metadata attached. Don't initialize factory here - that's done
        // by post-commit discovery or explicit FactoryRegistry calls.
        //
        // Note: OpLog entry created above contains:
        // - FileDynamic: config in content field
        // - DirectoryDynamic: config in extended_attributes, empty content for directory entries
        let node = match id.entry_type() {
            EntryType::FileDynamic | EntryType::TableDynamic => {
                // Create as regular file node - factory metadata in OpLog
                // FileDynamic: non-queryable factory files (templates, configs)
                // TableDynamic: SQL-queryable factory files (synthetic-timeseries, timeseries-join, etc.)
                node_factory::create_file_node(id, state)
            }
            EntryType::DirectoryDynamic => {
                // For dynamic directories, the OpLog entry was created with empty content
                // (which represents an empty directory). We still need to track it in
                // the directories HashMap so subsequent operations (adding children) work.
                debug!(
                    "create_dynamic_node: tracking empty dynamic directory {} in memory",
                    id
                );
                let dir_state = DirectoryState::new_empty();
                // Don't mark as modified - OpLog entry already created above with empty content
                _ = self.directories.insert(id, dir_state);

                // Create directory node
                node_factory::create_directory_node(id, state)
            }
            _ => {
                return Err(TLogFSError::Transaction {
                    message: format!(
                        "create_dynamic_node called with non-dynamic EntryType: {:?}",
                        id.entry_type()
                    ),
                });
            }
        };

        node.map_err(TLogFSError::TinyFS)
    }

    /// Get dynamic node configuration if the node is dynamic
    /// Uses the same query pattern as the rest of the persistence layer
    pub async fn get_dynamic_node_config(
        &mut self,
        id: FileID,
    ) -> Result<Option<(String, Vec<u8>)>, TLogFSError> {
        // First check pending records (for nodes created in current transaction)
        for record in &self.records {
            if record.node_id == id.node_id()
                && record.part_id == id.part_id()
                && let Some(factory_type) = &record.factory
            {
                // Config is stored in content field for all dynamic node types
                // (new_dynamic_node stores config in content for both files and directories)
                let config_content = record.verified_content_required()?.to_vec();
                return Ok(Some((factory_type.clone(), config_content)));
            }
        }

        // Then check committed records (for existing nodes)
        let records = self.query_records(id).await?;

        if let Some(record) = records.first()
            && let Some(factory_type) = &record.factory
        {
            let config_content = record.verified_content_required()?.to_vec();
            Ok(Some((factory_type.clone(), config_content)))
        } else {
            Ok(None)
        }
    }

    /// Update the configuration of an existing dynamic node
    /// This creates a new OplogEntry with the updated configuration
    pub async fn update_dynamic_node_config(
        &mut self,
        id: FileID,
        factory_type: &str,
        config_content: Vec<u8>,
    ) -> Result<(), TLogFSError> {
        let now = Utc::now().timestamp_micros();

        // Verify the node exists and is a dynamic node by checking if it has a factory field
        // We don't try to parse the existing config since it might be malformed (that's why we're overwriting)
        let has_factory = self
            .records
            .iter()
            .any(|r| r.node_id == id.node_id() && r.part_id == id.part_id() && r.factory.is_some());

        if !has_factory {
            // Check committed records
            let records = self.query_records(id).await?;
            if !records
                .first()
                .map(|r| r.factory.is_some())
                .unwrap_or(false)
            {
                return Err(TLogFSError::NodeNotFound {
                    path: format!("id:{}", id).into(),
                });
            }
        }

        let new_version = self.get_next_version_for_node(id).await?;

        let entry = OplogEntry::new_dynamic_node(
            id,
            now,
            new_version,
            factory_type,
            config_content,
            self.txn_seq,
        );

        // Add to pending records
        self.records.push(entry);

        Ok(())
    }

    /// Query the latest logical version, with pending writes taking precedence.
    async fn query_latest_record(&mut self, id: FileID) -> Result<OplogEntry, TLogFSError> {
        let pond_id_str = id.pond_id().to_string();

        // Step 1: Check pending records in memory FIRST
        // A transaction may import more than one foreign pond, whose reserved
        // root/index ids intentionally collide. Pending rows are stamped from
        // their FileID at construction, so pond identity is part of the key.
        let pending_record = self
            .records
            .iter()
            .filter(|r| {
                // @@@ Linear!
                r.part_id == id.part_id() && r.node_id == id.node_id() && r.pond_id == pond_id_str
            })
            .max_by_key(|r| r.version)
            .cloned();

        // If a record is found pending, it must be later than persistence storage.
        if let Some(pending) = pending_record {
            return Ok(pending);
        }

        self.query_latest_committed_record(id, false)
            .await?
            .ok_or_else(|| TLogFSError::PartitionNotFound {
                part_id: id.part_id().to_string(),
                node_id: id.node_id().to_string(),
                hint: "Node not found in this partition.".to_string(),
            })
    }

    /// Query the latest directory record without loading historical contents.
    ///
    /// IMPORTANT: This function checks BOTH committed (Delta Lake) and pending (self.records) state.
    /// During a transaction, pending directory records in self.records take precedence over committed ones.
    async fn query_latest_directory_record(
        &mut self,
        id: FileID,
    ) -> Result<Option<OplogEntry>, TLogFSError> {
        let pond_id_str = id.pond_id().to_string();

        // Step 1: Check pending records in memory FIRST
        // During flush_directory_operations, newly created directory snapshots are in self.records
        let pending_record = self
            .records
            .iter()
            .filter(|r| {
                r.part_id == id.part_id() && r.node_id == id.node_id() && r.pond_id == pond_id_str
            })
            .max_by_key(|r| r.version)
            .cloned();

        let committed_record = self.query_latest_committed_record(id, true).await?;

        // Step 3: Return the latest between committed and pending (pending wins if both exist)
        match (committed_record, pending_record) {
            (Some(c), Some(p)) => Ok(Some(if p.version > c.version { p } else { c })),
            (Some(c), None) => Ok(Some(c)),
            (None, Some(p)) => Ok(Some(p)),
            (None, None) => Ok(None),
        }
    }

    async fn query_latest_committed_record(
        &self,
        id: FileID,
        directory_only: bool,
    ) -> Result<Option<OplogEntry>, TLogFSError> {
        #[derive(Deserialize)]
        struct Revision {
            version: i64,
            timestamp: i64,
        }

        let mut predicate = format!(
            "pond_id = '{}' AND part_id = '{}' AND node_id = '{}'",
            id.pond_id(),
            id.part_id(),
            id.node_id()
        );
        if directory_only {
            predicate.push_str(&format!(
                " AND file_type IN ('{}', '{}')",
                EntryType::DirectoryPhysical,
                EntryType::DirectoryDynamic
            ));
        }
        // A LIMIT on SELECT * can still scan payload columns while finding
        // the winning row. Resolve its identity first within this snapshot.
        let revisions: Vec<Revision> = self
            .query_oplog_rows(&format!(
                "SELECT version, timestamp FROM delta_table WHERE {predicate} \
                 ORDER BY version DESC, timestamp DESC LIMIT 1"
            ))
            .await?;
        let Some(revision) = revisions.into_iter().next() else {
            return Ok(None);
        };
        let records = self
            .query_oplog_rows(&format!(
                "SELECT * FROM delta_table WHERE {predicate} AND version = {} \
                 AND timestamp = to_timestamp_micros({}) LIMIT 1",
                revision.version, revision.timestamp
            ))
            .await?;
        Ok(records.into_iter().next())
    }

    /// Query committed records for one exact node using Delta predicates.
    async fn query_committed_node_records(
        &self,
        id: FileID,
    ) -> Result<Vec<OplogEntry>, TLogFSError> {
        let sql = format!(
            "SELECT * FROM delta_table WHERE pond_id = '{}' AND part_id = '{}' AND node_id = '{}' \
             ORDER BY version DESC, timestamp DESC",
            id.pond_id(),
            id.part_id(),
            id.node_id()
        );
        self.query_oplog_rows(&sql).await
    }

    async fn query_oplog_rows<T: serde::de::DeserializeOwned>(
        &self,
        sql: &str,
    ) -> Result<Vec<T>, TLogFSError> {
        let batches = self
            .session_context
            .sql(sql)
            .await
            .map_err(TLogFSError::DataFusion)?
            .collect()
            .await
            .map_err(TLogFSError::DataFusion)?;
        let mut records = Vec::new();
        for batch in batches {
            let batch_records: Vec<T> = serde_arrow::from_record_batch(&batch)?;
            records.extend(batch_records);
        }
        Ok(records)
    }

    /// Query records from both committed (Delta Lake) and pending (in-memory) data
    /// This ensures TinyFS operations can see pending data before commit
    ///
    /// SECURITY: Always requires node_id to enforce proper data isolation between nodes
    async fn query_records(&mut self, id: FileID) -> Result<Vec<OplogEntry>, TLogFSError> {
        // Performance tracing - enable with RUST_LOG=trace and redirect stderr
        let mut trace = utilities::perf_trace::PerfTrace::start("query_records");
        let caller = utilities::perf_trace::extract_caller(
            "tlogfs::persistence::InnerState::",
            "query_records",
        );
        trace.param("caller", &caller);
        trace.param("id", id);

        let pond_id_str = id.pond_id().to_string();

        // Step 1: Get committed records, scoped by pond_id
        let query_start = std::time::Instant::now();

        let committed_records = self.query_committed_node_records(id).await?;

        trace.metric("query_ms", query_start.elapsed().as_millis() as u64);
        trace.metric("committed_count", committed_records.len() as u64);

        // Step 2: Get pending records from memory (node-scoped)
        let pending_start = std::time::Instant::now();
        let records = {
            self.records
                .iter()
                .filter(|record| {
                    record.part_id == id.part_id()
                        && record.node_id == id.node_id()
                        && record.pond_id == pond_id_str
                })
                .cloned()
                .collect::<Vec<_>>()
        };
        trace.metric("memory_scan_us", pending_start.elapsed().as_micros() as u64);
        trace.metric("pending_count", records.len() as u64);

        // Step 3: Combine and sort by logical version. Imported records may
        // retain equal or non-monotonic mtimes, while version is the node's
        // ordering authority.
        let mut all_records = committed_records;
        all_records.extend(records);
        all_records.sort_by_key(|r| std::cmp::Reverse((r.version, r.timestamp)));

        trace.metric("total_count", all_records.len() as u64);

        Ok(all_records)
    }

    async fn load_node(&mut self, id: FileID, state: State) -> TinyFSResult<Node> {
        debug!("load_node {id:?}");

        // [SEARCH] CRITICAL FIX: Check if this is a directory in self.directories first
        // During a transaction, directories created by store_node() exist in self.directories
        // but don't have OpLog records in self.records until flush_directory_operations() is called at commit
        if self.directories.contains_key(&id) {
            debug!(
                "load_node: found directory {} in self.directories (not yet flushed to OpLog)",
                id
            );
            // Create directory node directly - it exists in memory
            return node_factory::create_directory_node(id, state);
        }

        // A newly created file is inserted into its parent directory before
        // its writer is shut down. Reconstruct it from the transaction's
        // pending-file registry so a second TinyFS handle observes the same
        // node and reaches the transaction-global writer guard.
        if self.pending_files.contains_key(&id) {
            debug!(
                "load_node: found file {} in pending_files (not yet flushed to OpLog)",
                id
            );
            return node_factory::create_file_node(id, state);
        }

        // [GO] OPTIMIZATION: Query only the latest record (O(1) instead of O(N))
        match self.query_latest_record(id).await {
            Ok(record) => {
                debug!("load_node: found latest record version {}", record.version);
                // Use node factory to create the appropriate node type
                node_factory::create_node_from_oplog_entry(&record, id, state).await
            }
            Err(e) => {
                let error_msg = e.to_string();
                debug!("query_latest_record failed with error: {error_msg}");
                Err(error_utils::to_tinyfs_error(e))
            }
        }
    }

    async fn get_factory_for_node(&mut self, id: FileID) -> Result<Option<String>, TLogFSError> {
        debug!("get_factory_for_node {id}");

        // Query Delta Lake for the most recent record for this node
        let records = self
            .query_records(id)
            .await
            .map_err(|e| TLogFSError::TinyFS(error_utils::to_tinyfs_error(e)))?;

        if let Some(record) = records.first() {
            // Return the factory from the most recent oplog record
            Ok(record.factory.clone())
        } else {
            // Check pending records
            let pending_record = self
                .records
                .iter()
                .find(|entry| entry.node_id == id.node_id() && entry.part_id == id.part_id())
                .cloned();

            if let Some(record) = pending_record {
                Ok(record.factory.clone())
            } else {
                // Node doesn't exist
                Err(TLogFSError::TinyFS(tinyfs::Error::NotFound(PathBuf::from(
                    format!("Node {} not found", id),
                ))))
            }
        }
    }

    async fn store_node(&mut self, node: &Node) -> TinyFSResult<()> {
        debug!(
            "TRANSACTION: OpLogPersistence::store_node() - node: {}",
            node.id
        );

        let id = node.id();

        // Create OplogEntry based on node type
        let content = match &node.node_type {
            NodeType::File(_file_handle) => {
                // Files should NOT create empty placeholder records
                // Track the file as pending - it exists in the directory but has no content yet
                // When shutdown() writes actual content, it will create the first version
                debug!(
                    "TRANSACTION: store_node() - file {} registered as pending, no oplog record yet",
                    id
                );
                _ = self.pending_files.insert(id, id.entry_type());
                return Ok(());
            }
            NodeType::Directory(_) => {
                // Check if directory already loaded in memory
                // If present, skip - will be written by flush_directory_operations if modified
                if self.directories.contains_key(&id) {
                    debug!(
                        "TRANSACTION: store_node() - directory {} already tracked in memory, skipping",
                        id
                    );
                    return Ok(());
                }

                // Directory not yet tracked - initialize empty directory in memory and mark as modified
                // This ensures flush_directory_operations will write the directory to OpLog
                debug!(
                    "TRANSACTION: store_node() - initializing empty directory {} in memory, marked as modified",
                    id
                );
                let mut dir_state = DirectoryState::new_empty();
                dir_state.modified = true; // Mark as modified so it gets written at commit
                _ = self.directories.insert(id, dir_state);
                return Ok(());
            }
            NodeType::Symlink(symlink_handle) => {
                let target = symlink_handle
                    .readlink()
                    .await
                    .map_other_context("Symlink readlink error")?;
                target.to_string_lossy().as_bytes().to_vec()
            }
        };

        let now = self
            .pending_mtimes
            .remove(&id)
            .unwrap_or_else(|| Utc::now().timestamp_micros());

        let next_version = self
            .get_next_version_for_node(id)
            .await
            .map_err(error_utils::to_tinyfs_error)?;

        let oplog_entry = OplogEntry::new_inline(id, now, next_version, content, self.txn_seq);

        self.records.push(oplog_entry);
        Ok(())
    }

    async fn load_symlink_target(&mut self, id: FileID) -> TinyFSResult<PathBuf> {
        let records = self
            .query_records(id)
            .await
            .map_err(error_utils::to_tinyfs_error)?;

        if let Some(record) = records.first() {
            if record.file_type == EntryType::Symlink {
                let content = record
                    .verified_content_required()
                    .map_err(error_utils::to_tinyfs_error)?;
                let target_str = String::from_utf8(content.to_vec())
                    .map_other_context("Invalid UTF-8 in symlink target")?;
                Ok(PathBuf::from(target_str))
            } else {
                Err(tinyfs::Error::Other(
                    "Expected symlink node type".to_string(),
                ))
            }
        } else {
            Err(tinyfs::Error::NotFound(PathBuf::from(format!(
                "Symlink {id} not found"
            ))))
        }
    }

    /// Update directory content with new encoded entries
    /// Called by OpLogDirectory::insert to persist directory changes
    async fn update_directory_content(
        &mut self,
        id: FileID,
        content: Vec<u8>,
    ) -> Result<(), TLogFSError> {
        let now = Utc::now().timestamp_micros();

        let next_version = self.get_next_version_for_node(id).await?;

        let oplog_entry = OplogEntry::new_inline(id, now, next_version, content, self.txn_seq);

        self.records.push(oplog_entry);
        Ok(())
    }

    async fn create_file_node(&mut self, id: FileID, state: State) -> TinyFSResult<Node> {
        // Create file node in memory only - no immediate persistence
        // The caller (create_file_path_streaming_with_type) will call store_node() to persist
        // NO double-write: don't call store_file_content_with_type here!
        node_factory::create_file_node(id, state)
    }

    async fn create_directory_node(&self, id: FileID, state: State) -> TinyFSResult<Node> {
        node_factory::create_directory_node(id, state)
    }

    async fn create_symlink_node(
        &mut self,
        id: FileID,
        target: &Path,
        state: State,
        mtime: Option<i64>,
    ) -> TinyFSResult<Node> {
        // Create symlink node in memory only - store_node will persist it,
        // consuming any explicit mtime recorded here.
        if let Some(mtime) = mtime {
            _ = self.pending_mtimes.insert(id, mtime);
        }
        node_factory::create_symlink_node(id, target, state)
    }

    async fn metadata_candidates(&self, id: FileID) -> TinyFSResult<Vec<MetadataCandidate>> {
        let pond_id = id.pond_id().to_string();
        let predicate = format!(
            "pond_id = '{pond_id}' AND part_id = '{}' AND node_id = '{}'",
            id.part_id(),
            id.node_id()
        );
        let byte_series = id.entry_type() == EntryType::FilePhysicalSeries;
        let limit = if byte_series { "" } else { " LIMIT 1" };
        let mut candidates: Vec<MetadataCandidate> = self
            .query_oplog_rows(&format!(
                "SELECT version, timestamp, size, collapsed_from, collapsed_through \
                 FROM delta_table WHERE {predicate} ORDER BY version DESC, timestamp DESC{limit}"
            ))
            .await
            .map_err(error_utils::to_tinyfs_error)?;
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
    async fn read_series_tail(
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

    async fn metadata(&self, id: FileID) -> TinyFSResult<NodeMetadata> {
        self.metadata_and_candidates(id).await.map(|(meta, _)| meta)
    }

    async fn metadata_and_candidates(
        &self,
        id: FileID,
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

        let candidates = self.metadata_candidates(id).await?;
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

    async fn list_file_versions(&mut self, id: FileID) -> TinyFSResult<Vec<FileVersionInfo>> {
        debug!("list_file_versions called for id={id}");
        assert_listable(id);
        let records = self.query_committed_version_metadata(id, None).await?;
        self.finish_version_listing(id, records).await
    }

    /// List several files' versions with one committed-metadata query per
    /// partition instead of one per file.
    async fn list_files_versions(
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
        let pond_id = id.pond_id().to_string();
        records.extend(
            self.records
                .iter()
                .filter(|record| {
                    record.part_id == id.part_id()
                        && record.node_id == id.node_id()
                        && record.pond_id == pond_id
                })
                .map(VersionMetadata::from),
        );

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
        Ok(version_infos)
    }

    async fn file_version_info(
        &self,
        id: FileID,
        version: u64,
    ) -> TinyFSResult<Option<FileVersionInfo>> {
        let pond_id = id.pond_id().to_string();
        let pending = self.records.iter().find(|record| {
            record.part_id == id.part_id()
                && record.node_id == id.node_id()
                && record.pond_id == pond_id
                && record.version == version as i64
        });
        let record = match pending {
            Some(record) => Some(VersionMetadata::from(record)),
            None => self
                .query_committed_version_metadata(id, Some(version))
                .await?
                .into_iter()
                .next(),
        };
        match record {
            Some(record) => self.resolve_version_info(id, record).await.map(Some),
            None => Ok(None),
        }
    }

    async fn query_committed_version_metadata(
        &self,
        id: FileID,
        version: Option<u64>,
    ) -> TinyFSResult<Vec<VersionMetadata>> {
        let selection = version.map_or_else(String::new, |version| {
            format!(" AND version = {version} LIMIT 1")
        });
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
                .load_file_version_record(id, record.version as u64)
                .await?;
            record.size = full.content.as_ref().map(|content| content.len() as i64);
        }
        file_version_info_from_metadata(id, record)
    }

    async fn load_file_version_record(&self, id: FileID, version: u64) -> TinyFSResult<OplogEntry> {
        let pond_id = id.pond_id().to_string();
        if let Some(record) = self.records.iter().find(|record| {
            record.part_id == id.part_id()
                && record.node_id == id.node_id()
                && record.pond_id == pond_id
                && record.version == version as i64
        }) {
            return Ok(record.clone());
        }

        // OPTIMIZATION: Query for specific version instead of fetching all versions
        // Query for specific version only
        let sql = format!(
            "SELECT * FROM delta_table WHERE pond_id = '{}' AND part_id = '{}' AND node_id = '{}' AND version = {} LIMIT 1",
            id.pond_id(),
            id.part_id(),
            id.node_id(),
            version
        );

        let records = match self.session_context.sql(&sql).await {
            Ok(df) => match df.collect().await {
                Ok(batches) => {
                    let mut records = Vec::new();
                    for batch in batches {
                        let batch_records: Vec<OplogEntry> = serde_arrow::from_record_batch(&batch)
                            .map_other_context("Failed to deserialize record")?;
                        records.extend(batch_records);
                    }
                    records
                }
                Err(e) => {
                    return Err(tinyfs::Error::Other(format!(
                        "Query execution failed: {}",
                        e
                    )));
                }
            },
            Err(e) => {
                return Err(tinyfs::Error::Other(format!("SQL parse failed: {}", e)));
            }
        };

        records.into_iter().next().ok_or_else(|| {
            tinyfs::Error::NotFound(PathBuf::from(format!(
                "Version {version} of file {id} not found",
            )))
        })
    }

    async fn large_file_reader(
        &self,
        target_record: &OplogEntry,
    ) -> TinyFSResult<crate::large_files::ParquetFileReader> {
        let blake3 = target_record
            .blake3
            .as_ref()
            .ok_or_else(|| tinyfs::Error::Other("Large file entry missing BLAKE3".to_string()))?;

        let large_file_path = crate::large_files::find_large_file_path(&self.path, blake3)
            .await
            .map_other_context("Error searching for large file")?
            .ok_or_else(|| {
                tinyfs::Error::NotFound(PathBuf::from(format!(
                    "Large file with BLAKE3 {} not found",
                    blake3
                )))
            })?;

        let stored_size = target_record.size.ok_or_else(|| {
            tinyfs::Error::Other("Large file entry missing logical size".to_string())
        })?;
        let logical_size = u64::try_from(stored_size).map_err(|_| {
            tinyfs::Error::Other(format!(
                "Large file entry has invalid logical size {}",
                stored_size
            ))
        })?;
        Ok(crate::large_files::ParquetFileReader::with_total_size(
            large_file_path,
            logical_size,
        ))
    }

    async fn open_file_version(
        &self,
        id: FileID,
        version: u64,
    ) -> TinyFSResult<Pin<Box<dyn tinyfs::AsyncReadSeek>>> {
        let target_record = self.load_file_version_record(id, version).await?;
        self.open_file_record(target_record).await
    }

    async fn open_file_record(
        &self,
        target_record: OplogEntry,
    ) -> TinyFSResult<Pin<Box<dyn tinyfs::AsyncReadSeek>>> {
        // Load content based on file type
        if target_record.is_large_file() {
            Ok(Box::pin(self.large_file_reader(&target_record).await?))
        } else {
            let content = target_record.content.ok_or_else(|| {
                tinyfs::Error::Other("Small file entry missing content".to_string())
            })?;
            Ok(Box::pin(std::io::Cursor::new(content)))
        }
    }

    async fn read_file_version(&self, id: FileID, version: u64) -> TinyFSResult<Vec<u8>> {
        use tokio::io::AsyncReadExt;

        let mut reader = self.open_file_version(id, version).await?;
        let mut content = Vec::new();
        let _ = reader
            .read_to_end(&mut content)
            .await
            .map_other_context("Failed to read file version")?;
        Ok(content)
    }

    async fn read_file_version_range(
        &self,
        id: FileID,
        version: u64,
        range: Range<u64>,
    ) -> TinyFSResult<Bytes> {
        let target_record = self.load_file_version_record(id, version).await?;
        self.read_file_record_range(target_record, range).await
    }

    async fn read_file_record_range(
        &self,
        target_record: OplogEntry,
        range: Range<u64>,
    ) -> TinyFSResult<Bytes> {
        use tokio::io::{AsyncReadExt, AsyncSeekExt};

        if target_record.is_large_file() {
            let mut reader = self.large_file_reader(&target_record).await?;
            let range =
                tinyfs::persistence::validate_file_version_range(range, reader.total_size())?;
            _ = reader
                .seek(std::io::SeekFrom::Start(range.start as u64))
                .await
                .map_other_context("Failed to seek large file version")?;
            let mut content = vec![0; range.len()];
            _ = reader
                .read_exact(&mut content)
                .await
                .map_other_context("Failed to read large file version range")?;
            Ok(Bytes::from(content))
        } else {
            let content = target_record.content.ok_or_else(|| {
                tinyfs::Error::Other("Small file entry missing content".to_string())
            })?;
            let range =
                tinyfs::persistence::validate_file_version_range(range, content.len() as u64)?;
            Ok(Bytes::copy_from_slice(&content[range]))
        }
    }

    async fn set_extended_attributes(
        &mut self,
        id: FileID,
        attributes: HashMap<String, String>,
    ) -> TinyFSResult<()> {
        debug!("set_extended_attributes searching for node_id={id}");
        let records_count = self.records.len();
        debug!("set_extended_attributes current pending records count: {records_count}");

        // Find the pending record with max version for this node/part in current transaction
        let mut max_version = -1;
        let mut target_index = None;

        for (index, record) in self.records.iter().enumerate() {
            let record_node = &record.node_id;
            let record_part = &record.part_id;
            let record_version = record.version;
            debug!(
                "set_extended_attributes checking record[{index}]: node_id={record_node}, part_id={record_part}, version={record_version}"
            );

            if record.node_id == id.node_id() && record.part_id == id.part_id() {
                debug!(
                    "set_extended_attributes found matching record at index {index} with version {record_version}"
                );
                if record.version > max_version {
                    max_version = record.version;
                    target_index = Some(index);
                }
            }
        }

        let index = target_index.ok_or_else(|| {
            tinyfs::Error::Other(format!(
                "No pending version found for node {} - extended attributes can only be set on files created in the current transaction",
                id
            ))
        })?;

        let attrs_count = attributes.len();
        info!(
            "set_extended_attributes processing attributes for node {id} at index {index}, attrs_count: {attrs_count}"
        );

        // Store remaining attributes as JSON (if any)
        if !attributes.is_empty() {
            let attributes_json = serde_json::to_string(&attributes)
                .map_other_context("Failed to serialize extended attributes")?;
            self.records[index].extended_attributes = Some(attributes_json);

            // BLOCKER item 2 (`docs/logical-series-identity-design.md`): a
            // nonempty `FilePhysicalSeries`/`TablePhysicalSeries` row's
            // `logical_leaf_hash` commits to its `extended_attributes`
            // (`crate::series_identity::hash_file_series_content`/
            // `stamp_logical_leaf`'s table branch). Mutating the attributes
            // in place above without recomputing that hash would leave the
            // still-pending row internally inconsistent -- its persisted
            // `logical_leaf_hash` would no longer match what a reader (or
            // this pond's own later fold) independently recomputes from the
            // row's own persisted fields. Re-stamp here, before this
            // transaction can commit, so the invariant holds; a no-op for
            // every non-series `EntryType` and for a leafless row (content
            // is unchanged, so re-stamping the same leafless row that was
            // already empty stays leafless).
            let pond_path = self.path.clone();
            crate::series_identity::stamp_logical_leaf(&pond_path, &mut self.records[index])
                .await
                .map_other_context(
                    "Failed to re-stamp logical leaf identity after extended attribute change",
                )?;
        }

        Ok(())
    }
}

/// Adopt `exact_attributes` (already-canonical logical-attributes bytes, as
/// [`sync_store::content::encode_canonical_attributes`] would produce them)
/// onto `entry`'s `extended_attributes` field verbatim, in place of whatever
/// [`FileMetadata::Series`]'s `timestamp_column`-only reconstruction already
/// wrote there -- release blocker item 2
/// (`docs/logical-series-identity-design.md`): a writer that only calls
/// [`tinyfs::FileMetadataWriter::set_temporal_metadata`] can round-trip
/// exactly one attribute key (the timestamp column); any other key a source
/// leaf carried via a raw attribute setter would otherwise be silently
/// dropped when reconstructing a replicated version's attributes.
///
/// A no-op when `exact_attributes` is `None` (the ordinary write path, which
/// never sets it).
///
/// [`FileMetadata::Series`]: crate::file_writer::FileMetadata::Series
///
/// # Errors
///
/// Returns an error if `exact_attributes` is `Some` but `entry.file_type` is
/// not `FilePhysicalSeries`/`TablePhysicalSeries` (only these carry v2
/// logical-series identity, so this parameter is caller-internal misuse for
/// any other kind), if the bytes are not valid UTF-8 or not exactly
/// canonical logical-attributes JSON (byte-identical to what
/// `encode_canonical_attributes` would produce for the same content), or if
/// they name a `watertown.timestamp_column` that disagrees with whatever
/// `metadata` already established for this write -- an ambiguous conflict
/// between two sources of truth for the same column, rejected rather than
/// silently preferring one.
fn apply_exact_logical_attributes(
    entry: &mut OplogEntry,
    exact_attributes: Option<Vec<u8>>,
) -> Result<(), TLogFSError> {
    let Some(bytes) = exact_attributes else {
        return Ok(());
    };
    if !matches!(
        entry.file_type,
        EntryType::FilePhysicalSeries | EntryType::TablePhysicalSeries
    ) {
        return Err(TLogFSError::Internal(format!(
            "exact logical attributes were supplied for node {} but its entry type is {:?}, not \
             a v2 logical series -- caller error",
            entry.node_id, entry.file_type
        )));
    }
    let json = String::from_utf8(bytes).map_err(|e| {
        TLogFSError::ArrowMessage(format!("exact logical attributes are not valid utf-8: {e}"))
    })?;
    let canonical = sync_store::content::encode_canonical_attributes(&json).map_err(|e| {
        TLogFSError::ArrowMessage(format!("exact logical attributes are not valid JSON: {e}"))
    })?;
    if canonical.as_slice() != json.as_bytes() {
        return Err(TLogFSError::ArrowMessage(
            "exact logical attributes bytes are not already canonical (sorted keys, no \
             insignificant whitespace)"
                .to_string(),
        ));
    }
    // A conflict check against whatever `timestamp_column` the ordinary
    // metadata path already wrote: both name the same well-known key, and
    // disagreeing would mean the writer told two different code paths two
    // different truths about which column is authoritative. Read the raw
    // key rather than `ExtendedAttributes::timestamp_column()`'s
    // default-fallback accessor, so an existing attributes blob that simply
    // never mentioned the column (e.g. a synthesized empty-content stamp)
    // is not mistaken for an explicit, conflicting claim.
    if let Some(existing_json) = &entry.extended_attributes {
        let existing_column: Option<String> =
            crate::schema::ExtendedAttributes::from_json(existing_json)
                .ok()
                .and_then(|attrs| {
                    attrs
                        .attributes
                        .get(crate::schema::watertown::TIMESTAMP_COLUMN)
                        .cloned()
                });
        let new_column: Option<String> = serde_json::from_str::<serde_json::Value>(&json)
            .ok()
            .and_then(|v| {
                v.get(crate::schema::watertown::TIMESTAMP_COLUMN)
                    .and_then(|c| c.as_str())
                    .map(str::to_string)
            });
        if let (Some(existing_column), Some(new_column)) = (&existing_column, &new_column)
            && existing_column != new_column
        {
            return Err(TLogFSError::ArrowMessage(format!(
                "exact logical attributes name timestamp column {new_column:?} but this write \
                 already established column {existing_column:?}; ambiguous conflict"
            )));
        }
    }
    entry.extended_attributes = Some(json);
    Ok(())
}

/// Serialization utilities for Arrow IPC format
mod serialization {
    use super::*;
    use arrow::ipc::reader::StreamReader;
    use arrow::ipc::writer::{IpcWriteOptions, StreamWriter};

    /// Generic serialization function for Arrow IPC format
    pub fn serialize_to_arrow_ipc<T>(items: &[T]) -> Result<Vec<u8>, TLogFSError>
    where
        T: Clone + ForArrow + Serialize,
    {
        let batch = serde_arrow::to_record_batch(&T::for_arrow(), &items.to_vec())?;

        let mut buffer = Vec::new();
        let options = IpcWriteOptions::default();
        let mut writer =
            StreamWriter::try_new_with_options(&mut buffer, batch.schema().as_ref(), options)
                .map_err(|e| TLogFSError::ArrowMessage(e.to_string()))?;
        writer
            .write(&batch)
            .map_err(|e| TLogFSError::ArrowMessage(e.to_string()))?;
        writer
            .finish()
            .map_err(|e| TLogFSError::ArrowMessage(e.to_string()))?;

        Ok(buffer)
    }

    /// Generic deserialization function for Arrow IPC format
    pub fn deserialize_from_arrow_ipc<T>(content: &[u8]) -> Result<Vec<T>, TLogFSError>
    where
        for<'de> T: Deserialize<'de>,
    {
        // Debug logging with size validation - catch corrupted IPC streams early
        let content_size = content.len();
        debug!(
            "deserialize_from_arrow_ipc: processing {} bytes of IPC data",
            content_size
        );

        // Fail fast on unreasonably large content for directory entries
        const MAX_REASONABLE_DIRECTORY_SIZE: usize = 10 * 1024 * 1024; // 10MB should be plenty for directory metadata
        if content_size > MAX_REASONABLE_DIRECTORY_SIZE {
            return Err(TLogFSError::ArrowMessage(format!(
                "[ALERT] CORRUPTED IPC DATA: Content size {} bytes exceeds reasonable limit of {} bytes. \
                This indicates corrupted Arrow IPC stream data. \
                Directory metadata should never be this large.",
                content_size, MAX_REASONABLE_DIRECTORY_SIZE
            )));
        }

        // Log first few bytes for corruption diagnosis
        if content_size >= 8 {
            let header_bytes = &content[0..8];
            debug!(
                "deserialize_from_arrow_ipc: IPC header bytes: {:02x?}",
                header_bytes
            );
        } else {
            warn!(
                "deserialize_from_arrow_ipc: Content too small ({} bytes) for valid IPC stream",
                content_size
            );
        }

        let mut reader =
            StreamReader::try_new(std::io::Cursor::new(content), None).map_err(|e| {
                TLogFSError::ArrowMessage(format!(
                    "Failed to create IPC StreamReader for {} bytes: {}. \
                This may indicate corrupted Arrow IPC stream data.",
                    content_size, e
                ))
            })?;

        if let Some(batch) = reader.next() {
            let batch = batch.map_err(|e| {
                TLogFSError::ArrowMessage(format!(
                    "Failed to read IPC batch from {} bytes: {}. \
                This may indicate corrupted Arrow IPC stream data.",
                    content_size, e
                ))
            })?;

            debug!(
                "deserialize_from_arrow_ipc: Successfully read batch with {} rows, {} columns",
                batch.num_rows(),
                batch.num_columns()
            );

            let entries: Vec<T> = serde_arrow::from_record_batch(&batch)?;
            Ok(entries)
        } else {
            debug!("deserialize_from_arrow_ipc: No batches found in IPC stream");
            Ok(Vec::new())
        }
    }

    // This function is no longer needed after Phase 2 abstraction consolidation
    // It was part of the old Record-based approach that caused double-nesting issues
}

/// Error handling utilities to reduce boilerplate
mod error_utils {
    use super::*;

    /// Convert TLogFSError to TinyFSResult
    pub fn to_tinyfs_error(e: TLogFSError) -> tinyfs::Error {
        // @@@ No
        tinyfs::Error::Other(e.to_string())
    }
}

/// Node creation utilities to reduce duplication
mod node_factory {
    use super::*;

    /// Create a file node
    pub fn create_file_node(id: FileID, state: State) -> Result<Node, tinyfs::Error> {
        let oplog_file = crate::file::OpLogFile::new(id, state);
        let file_handle = crate::file::OpLogFile::create_handle(oplog_file);
        Ok(Node::new(id, NodeType::File(file_handle)))
    }

    /// Create a directory node
    pub fn create_directory_node(id: FileID, state: State) -> Result<Node, tinyfs::Error> {
        debug!("create directory {id}");
        let oplog_dir = OpLogDirectory::new(id, state);
        let dir_handle = OpLogDirectory::create_handle(oplog_dir);
        Ok(Node::new(id, NodeType::Directory(dir_handle)))
    }

    /// Create a symlink node with the given target
    pub fn create_symlink_node(
        id: FileID,
        target: &Path,
        state: State,
    ) -> Result<Node, tinyfs::Error> {
        let oplog_symlink = OpLogSymlink::new(id, target.to_path_buf(), state);
        let symlink_handle = OpLogSymlink::create_handle(oplog_symlink);
        Ok(Node::new(id, NodeType::Symlink(symlink_handle)))
    }

    /// Create a node from an OplogEntry
    pub async fn create_node_from_oplog_entry(
        oplog_entry: &OplogEntry,
        id: FileID,
        state: State,
    ) -> Result<Node, tinyfs::Error> {
        // Handle static nodes (traditional TLogFS nodes)
        match oplog_entry.file_type {
            EntryType::DirectoryDynamic | EntryType::FileDynamic | EntryType::TableDynamic => {
                assert!(id.entry_type().is_dynamic());
                assert!(oplog_entry.factory.is_some());

                let factory_type = oplog_entry.factory.as_ref().expect("factory");
                return create_dynamic_node_from_oplog_entry(oplog_entry, id, state, factory_type)
                    .await;
            }
            EntryType::FilePhysicalVersion
            | EntryType::FilePhysicalSeries
            | EntryType::TablePhysicalVersion
            | EntryType::TablePhysicalSeries => {
                let oplog_file = crate::file::OpLogFile::new(id, state);
                let file_handle = crate::file::OpLogFile::create_handle(oplog_file);
                Ok(Node::new(id, NodeType::File(file_handle)))
            }
            EntryType::DirectoryPhysical => {
                let oplog_dir = OpLogDirectory::new(id, state);
                let dir_handle = OpLogDirectory::create_handle(oplog_dir);
                Ok(Node::new(id, NodeType::Directory(dir_handle)))
            }
            EntryType::Symlink => {
                let oplog_symlink = OpLogSymlink::new_from_persistence(id, state);
                let symlink_handle = OpLogSymlink::create_handle(oplog_symlink);
                Ok(Node::new(id, NodeType::Symlink(symlink_handle)))
            }
        }
    }

    /// Create a dynamic node from an OplogEntry with factory type
    async fn create_dynamic_node_from_oplog_entry(
        oplog_entry: &OplogEntry,
        // @@@ Unclear about this, used to pass a name, need the parent ??
        // @@@ OH parent_id has parent identity, maybe, below node_id.to_string()
        id: FileID,
        state: State,
        factory_type: &str,
    ) -> Result<Node, tinyfs::Error> {
        // Note: Node caching is now handled by CachingPersistence decorator in tinyfs
        // No need for manual caching here

        // Get verified configuration from the oplog entry
        // For ALL dynamic nodes, config is stored as-is in content field (original YAML bytes)
        let config_content = oplog_entry
            .verified_content_required()
            .map_err(error_utils::to_tinyfs_error)?;

        // Create context with all template variables (vars, export, and any other keys)
        let mut context = FactoryContext::new(state.as_provider_context(), id)
            .with_node_mtime(oplog_entry.timestamp);

        // For cross-pond imports: if this node belongs to a foreign pond,
        // set the effective_root so factory path resolution stays within
        // the imported tree. Without this, absolute paths like
        // /sensors/station_a would resolve from the consumer's root.
        //
        // We construct a synthetic NodePath for the foreign root rather
        // than loading it via state.load_node() — that would deadlock
        // because we are called from within the inner lock.
        if id.pond_id() != state.pond_uuid() {
            let foreign_root_id = FileID::root_for(id.pond_id());
            let root_node = create_directory_node(foreign_root_id, state.clone())?;
            let root_np = tinyfs::NodePath {
                node: root_node,
                path: "/".into(),
            };
            context = context.with_effective_root(root_np);
        }

        debug!(
            "[SEARCH] create_dynamic_node_from_oplog_entry: factory='{}', entry_type={:?}, config_len={}",
            factory_type,
            oplog_entry.file_type,
            config_content.len()
        );

        // Use context-aware factory registry to create the appropriate node type
        let node_type = match oplog_entry.file_type {
            EntryType::DirectoryDynamic => {
                debug!(
                    "[SEARCH] Calling FactoryRegistry::create_directory for '{}'",
                    factory_type
                );
                let dir_handle = FactoryRegistry::create_directory(
                    factory_type,
                    config_content,
                    context.clone(),
                )
                .map_err(|e| {
                    debug!("[ERR] FactoryRegistry::create_directory failed: {}", e);
                    e
                })?;
                debug!("[OK] FactoryRegistry::create_directory succeeded");
                NodeType::Directory(dir_handle)
            }
            EntryType::FileDynamic | EntryType::TableDynamic => {
                // Check if this is an executable factory
                if let Some(factory) = FactoryRegistry::get_factory(factory_type) {
                    if factory.create_file.is_some() {
                        // File factory - call create_file
                        debug!(
                            "[SEARCH] Calling FactoryRegistry::create_file for '{}'",
                            factory_type
                        );
                        let file_handle = FactoryRegistry::create_file(
                            factory_type,
                            config_content,
                            context.clone(),
                        )
                        .await
                        .map_err(|e| {
                            debug!("[ERR] FactoryRegistry::create_file failed: {}", e);
                            e
                        })?;
                        debug!("[OK] FactoryRegistry::create_file succeeded");
                        NodeType::File(file_handle)
                    } else {
                        // Executable factory - config IS the file content
                        debug!(
                            "[SEARCH] Executable factory '{}' - using config as file content",
                            factory_type
                        );
                        let config_file = provider::ConfigFile::new(config_content.to_vec());
                        NodeType::File(config_file.create_handle())
                    }
                } else {
                    return Err(tinyfs::Error::Other(format!(
                        "Unknown factory: {}",
                        factory_type
                    )));
                }
            }
            _ => {
                // Unknown entry type - shouldn't happen
                let config_file = provider::ConfigFile::new(config_content.to_vec());
                let file_handle = config_file.create_handle();
                NodeType::File(file_handle)
            }
        };

        let node = Node::new(id, node_type);

        // Note: Node caching is now handled by CachingPersistence decorator in tinyfs
        // The node will be automatically cached when returned

        Ok(node)
    }
}

#[cfg(test)]
mod metadata_query_tests {
    use super::*;
    use datafusion::catalog::Session;
    use datafusion::datasource::{TableProvider, TableType};
    use datafusion::error::Result as DataFusionResult;
    use datafusion::logical_expr::{Expr, TableProviderFilterPushDown};
    use datafusion::physical_plan::ExecutionPlan;

    #[derive(Debug)]
    struct Scan {
        columns: Vec<String>,
        filters: String,
    }

    #[derive(Debug)]
    struct RecordingTable {
        inner: Arc<dyn TableProvider>,
        scans: Arc<std::sync::Mutex<Vec<Scan>>>,
    }

    #[async_trait]
    impl TableProvider for RecordingTable {
        fn schema(&self) -> arrow::datatypes::SchemaRef {
            self.inner.schema()
        }

        fn table_type(&self) -> TableType {
            self.inner.table_type()
        }

        fn supports_filters_pushdown(
            &self,
            filters: &[&Expr],
        ) -> DataFusionResult<Vec<TableProviderFilterPushDown>> {
            self.inner.supports_filters_pushdown(filters)
        }

        async fn scan(
            &self,
            state: &dyn Session,
            projection: Option<&Vec<usize>>,
            filters: &[Expr],
            limit: Option<usize>,
        ) -> DataFusionResult<Arc<dyn ExecutionPlan>> {
            let schema = self.schema();
            let columns = projection.map_or_else(
                || schema.fields().iter().map(|f| f.name().clone()).collect(),
                |indices| {
                    indices
                        .iter()
                        .map(|i| schema.field(*i).name().clone())
                        .collect()
                },
            );
            self.scans.lock().expect("scans").push(Scan {
                columns,
                filters: filters
                    .iter()
                    .map(ToString::to_string)
                    .collect::<Vec<_>>()
                    .join(" AND "),
            });
            self.inner.scan(state, projection, filters, limit).await
        }
    }

    async fn record_scans(state: &State) -> Arc<std::sync::Mutex<Vec<Scan>>> {
        let session = &state.session_context;
        let inner = session
            .table_provider("delta_table")
            .await
            .expect("Delta provider");
        let scans = Arc::new(std::sync::Mutex::new(Vec::new()));
        _ = session
            .deregister_table("delta_table")
            .expect("replace Delta provider");
        _ = session
            .register_table(
                "delta_table",
                Arc::new(RecordingTable {
                    inner,
                    scans: scans.clone(),
                }),
            )
            .expect("record Delta scans");
        scans
    }

    async fn fixture() -> (tempfile::TempDir, OpLogPersistence, FileID) {
        let dir = tempfile::tempdir().expect("tempdir");
        let persistence = OpLogPersistence::create_test(dir.path().join("pond").to_str().unwrap())
            .await
            .expect("create");
        let pond = persistence.pond_id().parse().expect("pond UUID");
        let id = FileID::new_in_partition(
            FileID::root_for(pond).part_id(),
            EntryType::FilePhysicalVersion,
            pond,
        );
        (dir, persistence, id)
    }

    async fn commit_rows(persistence: &mut OpLogPersistence, rows: Vec<OplogEntry>) {
        let tx = persistence.begin_test().await.expect("begin fixture");
        tx.state()
            .expect("state")
            .inner
            .lock()
            .await
            .records
            .extend(rows);
        tx.commit_test().await.expect("commit fixture");
    }

    fn row(id: FileID, version: i64) -> OplogEntry {
        // Decreasing mtimes must not override logical version ordering.
        OplogEntry::new_small_file(id, 1000 - version, version, vec![version as u8; 4096], 2)
    }

    #[tokio::test]
    async fn latest_reads_only_selected_payload_and_preserves_identity() {
        let (_dir, mut persistence, id) = fixture().await;
        let directory =
            FileID::new_in_partition(id.part_id(), EntryType::DirectoryPhysical, id.pond_id());
        let mut rows: Vec<_> = (1..=16).map(|version| row(id, version)).collect();
        let mut tied = row(id, 16);
        tied.timestamp += 1;
        tied.content = Some(b"newer timestamp".to_vec());
        tied.size = Some(15);
        rows.push(tied);
        let mut foreign = row(id, 100);
        foreign.pond_id = uuid7::uuid7().to_string();
        rows.push(foreign.clone());
        rows.extend(
            (1..=8).map(|v| OplogEntry::new_inline(directory, 1000 - v, v, vec![v as u8; 4096], 2)),
        );
        let mut not_directory = row(directory, 50);
        not_directory.file_type = EntryType::FilePhysicalVersion;
        rows.push(not_directory);
        commit_rows(&mut persistence, rows).await;

        let tx = persistence.begin_test().await.expect("begin read");
        let state = tx.state().expect("state");
        let scans = record_scans(&state).await;
        let mut inner = state.inner.lock().await;
        inner.records.push(foreign);
        let latest = inner.query_latest_record(id).await.expect("latest");
        assert_eq!(latest.version, 16);
        assert_eq!(
            latest.content.as_deref(),
            Some(b"newer timestamp".as_slice())
        );
        let latest_dir = inner
            .query_latest_directory_record(directory)
            .await
            .expect("directory")
            .expect("directory exists");
        assert_eq!(latest_dir.version, 8);
        {
            let scans = scans.lock().expect("scans");
            let payloads: Vec<_> = scans
                .iter()
                .filter(|s| s.columns.iter().any(|c| c == "content"))
                .collect();
            assert_eq!(payloads.len(), 2, "{scans:?}");
            for scan in payloads {
                assert!(
                    scan.filters.contains("version = Int64(16)")
                        || scan.filters.contains("version = Int64(8)"),
                    "payload scans must select an exact version, not sort all historical content: {scan:?}"
                );
            }
        }
        inner.records.push(row(id, 17));
        assert_eq!(
            inner
                .query_latest_record(id)
                .await
                .expect("pending latest")
                .version,
            17
        );
        inner.records.push(OplogEntry::new_inline(
            directory,
            1,
            9,
            b"pending".to_vec(),
            3,
        ));
        assert_eq!(
            inner
                .query_latest_directory_record(directory)
                .await
                .expect("pending dir")
                .unwrap()
                .version,
            9
        );
    }

    #[tokio::test]
    async fn version_metadata_excludes_payload_and_preserves_live_membership() {
        let (_dir, mut persistence, file) = fixture().await;
        let id = FileID::new_in_partition(
            file.part_id(),
            EntryType::FilePhysicalSeries,
            file.pond_id(),
        );
        let mut rows: Vec<_> = (1..=16)
            .map(|v| {
                let mut r = row(id, v);
                r.min_event_time = Some(v * 10);
                r.max_event_time = Some(v * 10 + 1);
                r.extended_attributes = Some(r#"{"timestamp_column":"ts"}"#.to_string());
                r.logical_leaf_hash = Some(format!("leaf-{v}"));
                r.logical_count = Some(4096);
                r.series_schema_fingerprint = Some("schema".to_string());
                r
            })
            .collect();
        rows[15].collapsed_from = Some(4);
        rows[15].collapsed_through = Some(12);
        let mut foreign = rows[0].clone();
        foreign.pond_id = uuid7::uuid7().to_string();
        foreign.version = 100;
        rows.push(foreign.clone());
        commit_rows(&mut persistence, rows).await;

        let tx = persistence.begin_test().await.expect("begin metadata");
        let state = tx.state().expect("state");
        let scans = record_scans(&state).await;
        state
            .inner
            .lock()
            .await
            .records
            .extend([row(id, 17), foreign]);
        let versions = state.list_file_versions(id).await.expect("versions");
        assert_eq!(
            versions.iter().map(|v| v.version).collect::<Vec<_>>(),
            vec![1, 2, 3, 13, 14, 15, 16, 17]
        );
        for info in &versions {
            assert_eq!(info.size, 4096);
            assert_eq!(
                info.blake3.as_deref(),
                Some(
                    blake3::hash(&vec![info.version as u8; 4096])
                        .to_hex()
                        .as_str()
                )
            );
        }
        let exact = state
            .file_version_info(id, 4)
            .await
            .expect("superseded exact version")
            .unwrap();
        let metadata = exact.extended_metadata.expect("extended metadata");
        assert_eq!(metadata["min_event_time"], "40");
        assert_eq!(metadata["max_event_time"], "41");
        assert_eq!(metadata["logical_leaf_hash"], "leaf-4");
        assert_eq!(metadata["logical_count"], "4096");
        assert_eq!(metadata["series_schema_fingerprint"], "schema");
        assert_eq!(
            metadata["extended_attributes"],
            r#"{"timestamp_column":"ts"}"#
        );
        assert!(
            state
                .file_version_info(id, 999)
                .await
                .expect("missing version")
                .is_none()
        );
        {
            let scans = scans.lock().expect("scans");
            assert!(!scans.is_empty());
            for scan in scans.iter() {
                assert!(
                    !scan
                        .columns
                        .iter()
                        .any(|c| c == "content" || c == "bao_outboard"),
                    "metadata query must not load payload columns: {scan:?}"
                );
            }
        }
        scans.lock().expect("scans").clear();
        assert_eq!(
            state
                .file_version_info(id, 17)
                .await
                .expect("pending version")
                .unwrap()
                .size,
            4096
        );
        assert!(
            scans.lock().expect("scans").is_empty(),
            "pending exact version needs no committed query"
        );
    }

    #[tokio::test]
    async fn version_metadata_handles_legacy_sizes_and_rejects_invalid_sizes() {
        let (_dir, mut persistence, id) = fixture().await;
        let mut legacy = row(id, 1);
        legacy.size = None;
        let large = OplogEntry::new_large_file(id, 2, 2, "large".to_string(), 131072, 2);
        let mut invalid = row(id, 3);
        invalid.size = Some(-1);
        let mut missing = row(id, 4);
        missing.size = None;
        missing.content = None;
        commit_rows(&mut persistence, vec![legacy, large, invalid, missing]).await;
        let tx = persistence.begin_test().await.expect("begin sizes");
        let state = tx.state().expect("state");
        let scans = record_scans(&state).await;
        assert_eq!(
            state
                .file_version_info(id, 1)
                .await
                .expect("legacy")
                .unwrap()
                .size,
            4096
        );
        scans.lock().expect("scans").clear();
        assert_eq!(
            state
                .file_version_info(id, 2)
                .await
                .expect("large")
                .unwrap()
                .size,
            131072
        );
        assert!(
            scans
                .lock()
                .expect("scans")
                .iter()
                .all(|s| !s.columns.iter().any(|c| c == "content"))
        );
        assert!(
            state
                .file_version_info(id, 3)
                .await
                .expect_err("negative size")
                .to_string()
                .contains("size")
        );
        assert!(
            state
                .file_version_info(id, 4)
                .await
                .expect_err("missing size and content")
                .to_string()
                .contains("size")
        );
    }

    #[tokio::test]
    async fn object_store_version_reads_resolve_record_once() {
        use object_store::{GetOptions, GetRange, ObjectStore, ObjectStoreExt, path::Path};

        let (_dir, mut persistence, id) = fixture().await;
        let content: Vec<u8> = (0..4096).map(|i| (i % 251) as u8).collect();
        let mut rows: Vec<_> = (1..=16).map(|version| row(id, version)).collect();
        rows[15].content = Some(content.clone());
        rows[15].blake3 = Some(blake3::hash(&content).to_hex().to_string());
        let mut foreign = row(id, 16);
        foreign.pond_id = uuid7::uuid7().to_string();
        rows.push(foreign.clone());
        commit_rows(&mut persistence, rows).await;

        let tx = persistence.begin_test().await.expect("begin object reads");
        let state = tx.state().expect("state");
        let scans = record_scans(&state).await;
        let store = provider::TinyFsObjectStore::new(state.clone());
        let path = Path::from(provider::TinyFsPathBuilder::specific_version(&id, 16));
        for (range, expected) in [
            (GetRange::Bounded(10..27), 10..27),
            (GetRange::Offset(4080), 4080..4096),
            (GetRange::Suffix(9), 4087..4096),
            (GetRange::Bounded(4090..5000), 4090..4096),
        ] {
            scans.lock().expect("scans").clear();
            let result = store
                .get_opts(
                    &path,
                    GetOptions {
                        range: Some(range),
                        ..Default::default()
                    },
                )
                .await
                .expect("range");
            assert_eq!(result.range, expected);
            assert_eq!(result.meta.size, content.len() as u64);
            assert_eq!(
                result.bytes().await.expect("range bytes").as_ref(),
                &content[expected.start as usize..expected.end as usize]
            );
            assert_eq!(
                scans.lock().expect("scans").len(),
                1,
                "version metadata and content must share one lookup"
            );
        }
        scans.lock().expect("scans").clear();
        assert_eq!(
            store
                .get(&path)
                .await
                .expect("full get")
                .bytes()
                .await
                .expect("full bytes")
                .as_ref(),
            content
        );
        assert_eq!(scans.lock().expect("scans").len(), 1);

        scans.lock().expect("scans").clear();
        let conditional = store
            .get_opts(
                &path,
                GetOptions {
                    if_match: Some("*".to_string()),
                    range: Some(GetRange::Bounded(10..27)),
                    ..Default::default()
                },
            )
            .await
            .expect("satisfied precondition");
        assert_eq!(
            conditional
                .bytes()
                .await
                .expect("conditional body")
                .as_ref(),
            &content[10..27]
        );
        assert!(
            !scans.lock().expect("scans")[0]
                .columns
                .iter()
                .any(|column| column == "content")
        );
        let latest = Path::from(provider::TinyFsPathBuilder::all_versions(&id));
        assert_eq!(
            store
                .get(&latest)
                .await
                .expect("latest get")
                .bytes()
                .await
                .expect("latest bytes")
                .as_ref(),
            content
        );

        let pending_content = b"pending version contents";
        let pending = OplogEntry::new_small_file(id, 1, 17, pending_content.to_vec(), 3);
        state.inner.lock().await.records.extend([pending, foreign]);
        scans.lock().expect("scans").clear();
        let pending_path = Path::from(provider::TinyFsPathBuilder::specific_version(&id, 17));
        assert_eq!(
            store
                .get_range(&pending_path, 3..10)
                .await
                .expect("pending range")
                .as_ref(),
            &pending_content[3..10]
        );
        assert!(
            scans.lock().expect("scans").is_empty(),
            "pending content must not query committed rows"
        );

        let missing = Path::from(provider::TinyFsPathBuilder::specific_version(&id, 999));
        assert!(matches!(
            store.get_range(&missing, 0..1).await,
            Err(object_store::Error::NotFound { .. })
        ));
    }

    #[tokio::test]
    async fn object_store_metadata_checks_precede_content_access() {
        use object_store::{GetOptions, GetRange, ObjectStore, path::Path};

        let (_dir, mut persistence, id) = fixture().await;
        // The metadata exists, but the external content deliberately does not.
        commit_rows(
            &mut persistence,
            vec![OplogEntry::new_large_file(
                id,
                1,
                1,
                "missing-content".to_string(),
                100,
                2,
            )],
        )
        .await;
        let tx = persistence
            .begin_test()
            .await
            .expect("begin conditional reads");
        let state = tx.state().expect("state");
        let scans = record_scans(&state).await;
        let store = provider::TinyFsObjectStore::new(state);
        let path = Path::from(provider::TinyFsPathBuilder::specific_version(&id, 1));
        let head = store
            .get_opts(
                &path,
                GetOptions {
                    head: true,
                    range: Some(GetRange::Offset(1000)),
                    ..Default::default()
                },
            )
            .await
            .expect("HEAD must not open content or validate a body range");
        assert_eq!(head.range, 0..100);
        assert!(head.bytes().await.expect("HEAD bytes").is_empty());

        for options in [
            GetOptions {
                if_none_match: Some("*".to_string()),
                ..Default::default()
            },
            GetOptions {
                if_match: Some("absent".to_string()),
                ..Default::default()
            },
            GetOptions {
                if_modified_since: Some(chrono::DateTime::<Utc>::MAX_UTC),
                ..Default::default()
            },
            GetOptions {
                if_unmodified_since: Some(chrono::DateTime::<Utc>::MIN_UTC),
                ..Default::default()
            },
        ] {
            let error = store
                .get_opts(&path, options)
                .await
                .expect_err("precondition");
            assert!(
                matches!(
                    error,
                    object_store::Error::NotModified { .. }
                        | object_store::Error::Precondition { .. }
                ),
                "{error}"
            );
        }
        assert!(
            scans.lock().expect("scans").iter().all(|scan| !scan
                .columns
                .iter()
                .any(|column| column == "content" || column == "bao_outboard")),
            "HEAD and rejected conditions must remain metadata-only"
        );

        let error = store
            .get_opts(
                &path,
                GetOptions {
                    range: Some(GetRange::Offset(101)),
                    ..Default::default()
                },
            )
            .await
            .expect_err("invalid range");
        assert!(error.to_string().contains("Invalid range"), "{error}");
    }

    #[tokio::test]
    async fn object_store_large_ranges_reuse_resolved_record() {
        use object_store::{ObjectStoreExt, path::Path};

        let (_dir, mut persistence, _) = fixture().await;
        let content: Vec<u8> = (0..crate::large_files::LARGE_FILE_THRESHOLD + 50000)
            .map(|i| (i % 251) as u8)
            .collect();
        let tx = persistence.begin_test().await.expect("begin large write");
        let root = tx.root().await.expect("root");
        root.write_file_path_from_slice("/large.dat", &content)
            .await
            .expect("write large");
        let id = root
            .get_node_path("/large.dat")
            .await
            .expect("large node")
            .id();
        tx.commit_test().await.expect("commit large");

        let tx = persistence.begin_test().await.expect("begin large read");
        let state = tx.state().expect("state");
        let version = state.list_file_versions(id).await.expect("versions")[0].version;
        let scans = record_scans(&state).await;
        let store = provider::TinyFsObjectStore::new(state);
        let path = Path::from(provider::TinyFsPathBuilder::specific_version(&id, version));
        let middle = (content.len() / 2) as u64;
        assert_eq!(
            store
                .get_range(&path, middle..middle + 257)
                .await
                .expect("large range")
                .as_ref(),
            &content[middle as usize..middle as usize + 257]
        );
        assert_eq!(
            scans.lock().expect("scans").len(),
            1,
            "large range must use one record lookup"
        );
    }

    #[tokio::test]
    async fn resolved_versions_preserve_wrapper_and_transaction_contracts() {
        let (_dir, mut persistence, id) = fixture().await;
        commit_rows(&mut persistence, vec![row(id, 1)]).await;
        let tx = persistence.begin_test().await.expect("begin resolved read");
        let state = tx.state().expect("state");
        let scans = record_scans(&state).await;
        let cached = tinyfs::CachingPersistence::new(state.clone());
        let resolved = cached
            .resolve_file_version(id, 1)
            .await
            .expect("resolve through wrapper")
            .unwrap();
        assert_eq!(resolved.info().size, 4096);
        assert_eq!(
            resolved
                .read_range(3..10)
                .await
                .expect("resolved range")
                .as_ref(),
            &[1; 7]
        );
        assert_eq!(
            scans.lock().expect("scans").len(),
            1,
            "wrapper must preserve backend resolution"
        );

        let ranged = state
            .resolve_file_version(id, 1)
            .await
            .expect("resolve range")
            .unwrap();
        let streamed = cached
            .resolve_file_version(id, 1)
            .await
            .expect("resolve stream")
            .unwrap();
        tx.commit_test().await.expect("close transaction");
        scans.lock().expect("scans").clear();
        assert!(
            ranged
                .read_range(0..1)
                .await
                .expect_err("closed range")
                .to_string()
                .contains("closed")
        );
        assert!(
            streamed
                .open()
                .await
                .err()
                .expect("closed stream")
                .to_string()
                .contains("closed")
        );
        assert!(
            scans.lock().expect("scans").is_empty(),
            "closed handles must not query storage"
        );
    }

    async fn materialize(
        root_id: FileID,
        context: &tinyfs::ProviderContext,
        source: &str,
        target: &str,
    ) {
        provider::factory::materialize_series::execute(
            serde_json::json!({"source": source, "target": target, "time_column": "timestamp"}),
            FactoryContext::new(context.clone(), root_id),
            provider::ExecutionContext::pond_readwriter(Vec::new()),
        )
        .await
        .unwrap_or_else(|error| panic!("materialize {source} -> {target}: {error}"));
    }

    #[tokio::test]
    async fn materialization_selfmon_format_axes_prune_before_execution() {
        use datafusion::physical_plan::display::DisplayableExecutionPlan;
        use datafusion::prelude::{col, lit};
        use datafusion::scalar::ScalarValue;
        use tokio::io::AsyncWriteExt;

        for (field, unit, grouped, joined) in [
            ("ts", "rfc3339", false, true),
            ("timestamp", "rfc3339", true, false),
            ("__REALTIME_TIMESTAMP", "microseconds", false, false),
        ] {
            let (_dir, mut persistence, _) = fixture().await;
            let tx = persistence.begin_test().await.unwrap();
            let root = tx.root().await.unwrap();
            for second in 1..=3 {
                let timestamp = if unit == "rfc3339" {
                    format!("1970-01-01T00:00:0{second}Z")
                } else {
                    (second * 1_000_000).to_string()
                };
                let row = format!("{{\"{field}\":\"{timestamp}\",\"value\":1}}\n");
                // Exercise multiset semantics on the legacy journal chunk.
                let bytes = row.repeat(if unit == "microseconds" && second == 2 {
                    2
                } else {
                    1
                });
                let mut writer = root
                    .async_writer_path_with_type("/events.jsonl", EntryType::FilePhysicalSeries)
                    .await
                    .unwrap();
                writer.write_all(bytes.as_bytes()).await.unwrap();
                // Unknown-bound legacy versions must survive pruning.
                if second != 1 {
                    writer.set_temporal_metadata(
                        second * 1_000_000,
                        second * 1_000_000,
                        field.to_owned(),
                    );
                    // The pre-unit journal writer stored bounds but not the
                    // complete time-axis attributes. A later version is labeled.
                    if unit != "microseconds" || second != 2 {
                        writer.set_exact_logical_attributes(
                            serde_json::to_vec(&serde_json::json!({
                                "watertown.timestamp_column": field,
                                "watertown.timestamp_unit": unit,
                            }))
                            .unwrap(),
                        );
                    } else {
                        writer.set_exact_logical_attributes(b"{}".to_vec());
                    }
                }
                writer.shutdown().await.unwrap();
            }
            let expression = if unit == "rfc3339" {
                format!("CAST(\"{field}\" AS TIMESTAMP)")
            } else {
                format!("to_timestamp_micros(CAST(\"{field}\" AS BIGINT))")
            };
            let query = if grouped {
                format!(
                    "WITH typed AS (SELECT {expression} AS timestamp FROM source) \
                    SELECT timestamp, COUNT(*) AS count FROM typed GROUP BY timestamp ORDER BY timestamp"
                )
            } else {
                format!(
                    "SELECT {expression} AS timestamp, CAST(value AS BIGINT) AS value FROM source ORDER BY timestamp"
                )
            };
            let paths: &[&str] = if joined {
                &["/typed", "/typed-other"]
            } else {
                &["/typed"]
            };
            for path in paths {
                _ = root
                    .create_dynamic_path(
                        path,
                        EntryType::TableDynamic,
                        "sql-derived-series",
                        serde_json::to_vec(&serde_json::json!({
                            "patterns": {"source": "jsonlogs:///events.jsonl"},
                            "locality": {
                                "type": if grouped { "timestamp-grouped" } else { "timestamp-local" },
                                "event_time": "timestamp", "input_event_time": field,
                            },
                            "query": query,
                        }))
                        .unwrap(),
                    )
                    .await
                    .unwrap();
            }
            if joined {
                _ = root
                    .create_dynamic_path(
                        "/joined",
                        EntryType::TableDynamic,
                        "timeseries-join",
                        serde_json::to_vec(&serde_json::json!({
                            "time_column": "timestamp",
                            "inputs": [
                                {"pattern": "series:///typed", "scope": "left"},
                                {"pattern": "series:///typed-other", "scope": "right"},
                            ],
                        }))
                        .unwrap(),
                    )
                    .await
                    .unwrap();
            }
            tx.commit_test().await.unwrap();
            let tx = persistence.begin_test().await.unwrap();
            let root = tx.root().await.unwrap();
            let context = tx.state().unwrap().as_provider_context();
            let api = provider::Provider::with_context(
                Arc::new(context.filesystem()),
                Arc::new(context.clone()),
            )
            .with_root(root.clone());
            let url = if joined {
                "series:///joined"
            } else {
                "series:///typed"
            };
            let session = &context.datafusion_session;
            let full = api.create_provider_for_url(url, session).await.unwrap();
            for lower in [2_000_000, 3_000_000, 4_000_000] {
                let predicate = col("timestamp")
                    .gt_eq(lit(ScalarValue::TimestampMicrosecond(Some(lower), None)));
                let expected = session
                    .read_table(full.clone())
                    .unwrap()
                    .filter(predicate.clone())
                    .unwrap()
                    .collect()
                    .await
                    .unwrap();
                let bounded = api
                    .create_provider_for_url_bounded(
                        url,
                        session,
                        tinyfs::SeriesReadBounds::from_event_time_lo(lower),
                    )
                    .await
                    .unwrap();
                let frame = session
                    .read_table(bounded)
                    .unwrap()
                    .filter(predicate)
                    .unwrap();
                let plan = frame.clone().create_physical_plan().await.unwrap();
                let display = DisplayableExecutionPlan::new(plan.as_ref())
                    .indent(true)
                    .to_string();
                assert_eq!(
                    display.contains("v2_"),
                    lower <= 2_000_000,
                    "prune the old indexed chunk only above its bound: {display}"
                );
                assert!(
                    display.contains("v1_"),
                    "unknown legacy chunk must remain: {display}"
                );
                assert_eq!(
                    display.contains("v3_"),
                    lower <= 3_000_000,
                    "append/idle bounds must select only relevant indexed chunks: {display}"
                );
                if unit == "microseconds" && lower == 2_000_000 {
                    assert_eq!(expected.iter().map(|b| b.num_rows()).sum::<usize>(), 3);
                }
                assert_eq!(frame.collect().await.unwrap(), expected);
            }
            materialize(root.node_path().id(), &context, url, "/materialized").await;
            tx.commit_test().await.unwrap();

            // After a real commit, an idle tick and a strictly newer append must
            // reuse the checkpoint: no historical verification and no fallback.
            let root_id = root.node_path().id();
            let mut target_versions = Vec::new();
            for (label, append_second) in [("idle", None), ("append", Some(4_i64))] {
                if let Some(second) = append_second {
                    let tx = persistence.begin_test().await.unwrap();
                    let root = tx.root().await.unwrap();
                    let timestamp = if unit == "rfc3339" {
                        format!("1970-01-01T00:00:0{second}Z")
                    } else {
                        (second * 1_000_000).to_string()
                    };
                    let mut writer = root
                        .async_writer_path_with_type("/events.jsonl", EntryType::FilePhysicalSeries)
                        .await
                        .unwrap();
                    writer
                        .write_all(
                            format!("{{\"{field}\":\"{timestamp}\",\"value\":1}}\n").as_bytes(),
                        )
                        .await
                        .unwrap();
                    writer.set_temporal_metadata(
                        second * 1_000_000,
                        second * 1_000_000,
                        field.to_owned(),
                    );
                    writer.set_exact_logical_attributes(
                        serde_json::to_vec(&serde_json::json!({
                            "watertown.timestamp_column": field,
                            "watertown.timestamp_unit": unit,
                        }))
                        .unwrap(),
                    );
                    writer.shutdown().await.unwrap();
                    tx.commit_test().await.unwrap();
                }
                let tx = persistence.begin_test().await.unwrap();
                let context = tx.state().unwrap().as_provider_context();
                materialize(root_id, &context, url, "/materialized").await;
                let metrics = context.plan_visibility_metrics();
                assert_eq!(
                    (
                        metrics.materialization_verifications,
                        metrics.non_incremental_plans
                    ),
                    (0, 0),
                    "{field} {label}: warm checkpoint must avoid historical verification: {metrics:?}"
                );
                target_versions.push(
                    tx.root()
                        .await
                        .unwrap()
                        .list_file_versions("/materialized")
                        .await
                        .unwrap()
                        .len(),
                );
                tx.commit_test().await.unwrap();
            }
            assert_eq!(
                target_versions[1],
                target_versions[0] + 1,
                "{field}: the strictly newer append adds exactly one target version"
            );

            let tx = persistence.begin_test().await.unwrap();
            let root = tx.root().await.unwrap();
            let timestamp = if unit == "rfc3339" {
                "1970-01-01T00:00:03Z"
            } else {
                "3000000"
            };
            let mut writer = root
                .async_writer_path_with_type("/events.jsonl", EntryType::FilePhysicalSeries)
                .await
                .unwrap();
            writer
                .write_all(format!("{{\"{field}\":\"{timestamp}\",\"value\":1}}\n").as_bytes())
                .await
                .unwrap();
            writer.set_temporal_metadata(3_000_000, 3_000_000, field.to_owned());
            writer.set_exact_logical_attributes(
                serde_json::to_vec(&serde_json::json!({
                    "watertown.timestamp_column": field,
                    "watertown.timestamp_unit": unit,
                }))
                .unwrap(),
            );
            writer.shutdown().await.unwrap();
            let context = tx.state().unwrap().as_provider_context();
            let error = provider::factory::materialize_series::execute(
                serde_json::json!({
                    "source": url, "target": "/materialized", "time_column": "timestamp",
                }),
                FactoryContext::new(context, root.node_path().id()),
                provider::ExecutionContext::pond_readwriter(Vec::new()),
            )
            .await
            .unwrap_err();
            assert!(
                error.to_string().contains("rejects retroactive changes"),
                "{field}: {error}"
            );
            tx.commit_test().await.unwrap();
        }
    }

    #[tokio::test]
    async fn materialization_rejects_recovered_join_input_without_advancing_target() {
        use tinyfs::arrow::ParquetExt;
        let (_dir, mut persistence, _) = fixture().await;
        let batch = |timestamp| {
            arrow::record_batch::RecordBatch::try_from_iter([
                (
                    "timestamp",
                    Arc::new(arrow::array::TimestampMicrosecondArray::from(vec![
                        timestamp,
                    ])) as arrow::array::ArrayRef,
                ),
                (
                    "value",
                    Arc::new(Int64Array::from(vec![timestamp])) as arrow::array::ArrayRef,
                ),
            ])
            .unwrap()
        };
        let tx = persistence.begin_test().await.unwrap();
        let root = tx.root().await.unwrap();
        for path in ["/left", "/right"] {
            _ = root
                .write_series_from_batch(path, &batch(1), Some("timestamp"))
                .await
                .unwrap();
        }
        _ = root
            .create_dynamic_path(
                "/joined",
                EntryType::TableDynamic,
                "timeseries-join",
                serde_yaml::to_string(&serde_json::json!({
                    "time_column": "timestamp",
                    "inputs": [
                        {"pattern": "series:///left", "scope": "left"},
                        {"pattern": "series:///right", "scope": "right"},
                    ]
                }))
                .unwrap()
                .into_bytes(),
            )
            .await
            .unwrap();
        let root_id = root.node_path().id();
        tx.commit_test().await.unwrap();
        let tx = persistence.begin_test().await.unwrap();
        materialize(
            root_id,
            &tx.state().unwrap().as_provider_context(),
            "series:///joined",
            "/target",
        )
        .await;
        tx.commit_test().await.unwrap();

        // The right input's ingest failed, but the left input and target advance.
        let tx = persistence.begin_test().await.unwrap();
        _ = tx
            .root()
            .await
            .unwrap()
            .write_series_from_batch("/left", &batch(3), Some("timestamp"))
            .await
            .unwrap();
        tx.commit_test().await.unwrap();
        let tx = persistence.begin_test().await.unwrap();
        materialize(
            root_id,
            &tx.state().unwrap().as_provider_context(),
            "series:///joined",
            "/target",
        )
        .await;
        tx.commit_test().await.unwrap();

        // Recovery includes both an older event and a same-time join correction.
        let tx = persistence.begin_test().await.unwrap();
        let root = tx.root().await.unwrap();
        for time in [2, 3] {
            _ = root
                .write_series_from_batch("/right", &batch(time), Some("timestamp"))
                .await
                .unwrap();
        }
        tx.commit_test().await.unwrap();
        for _ in 0..2 {
            let tx = persistence.begin_test().await.unwrap();
            let context = tx.state().unwrap().as_provider_context();
            let error = provider::factory::materialize_series::execute(
                serde_json::json!({"source": "series:///joined", "target": "/target", "time_column": "timestamp"}),
                FactoryContext::new(context, root_id),
                provider::ExecutionContext::pond_readwriter(Vec::new()),
            ).await.expect_err("recovered input must not be silently skipped");
            assert!(
                error.to_string().contains("rejects retroactive changes"),
                "{error}"
            );
            assert_eq!(
                tx.root()
                    .await
                    .unwrap()
                    .list_file_versions("/target")
                    .await
                    .unwrap()
                    .len(),
                2
            );
        }
        let tx = persistence.begin_test().await.unwrap();
        assert_eq!(
            tx.root()
                .await
                .unwrap()
                .list_file_versions("/target")
                .await
                .unwrap()
                .len(),
            2
        );
    }

    #[tokio::test]
    async fn materialization_preserves_columns_from_pruned_native_versions() {
        use arrow::array::{ArrayRef, TimestampMicrosecondArray};
        use arrow::datatypes::{DataType, Field, Schema, TimeUnit};
        use arrow::record_batch::RecordBatch;
        use tinyfs::arrow::ParquetExt;

        let (_dir, mut persistence, _) = fixture().await;
        let batch = |timestamp| {
            let mut fields = vec![Field::new(
                "timestamp",
                DataType::Timestamp(TimeUnit::Microsecond, None),
                false,
            )];
            let mut columns =
                vec![Arc::new(TimestampMicrosecondArray::from(vec![timestamp])) as ArrayRef];
            if timestamp == 1 {
                fields.push(Field::new("retired", DataType::Int64, true));
                columns.push(Arc::new(Int64Array::from(vec![Some(42)])));
            }
            RecordBatch::try_new(Arc::new(Schema::new(fields)), columns).unwrap()
        };
        let tx = persistence.begin_test().await.unwrap();
        let root = tx.root().await.unwrap();
        for timestamp in [1, 2] {
            _ = root
                .write_series_from_batch("/source.series", &batch(timestamp), Some("timestamp"))
                .await
                .unwrap();
        }
        _ = root
            .create_dynamic_path(
                "/local",
                EntryType::TableDynamic,
                "sql-derived-series",
                serde_yaml::to_string(&serde_json::json!({
                    "patterns": {"source": "series:///source.series"},
                    "locality": {"type": "timestamp-local", "event_time": "timestamp"},
                    "query": "SELECT timestamp, retired FROM source",
                }))
                .unwrap()
                .into_bytes(),
            )
            .await
            .unwrap();
        let root_id = root.node_path().id();
        let source_id = root.get_node_path("/source.series").await.unwrap().id();
        tx.commit_test().await.unwrap();

        let sources = [
            ("series:///source.series", "/native.series"),
            ("series:///local", "/derived.series"),
        ];
        for (source, target) in sources {
            let tx = persistence.begin_test().await.unwrap();
            let context = tx.state().unwrap().as_provider_context();
            materialize(root_id, &context, source, target).await;
            tx.commit_test().await.unwrap();
        }
        let tx = persistence.begin_test().await.unwrap();
        _ = tx
            .root()
            .await
            .unwrap()
            .write_series_from_batch("/source.series", &batch(3), Some("timestamp"))
            .await
            .unwrap();
        tx.commit_test().await.unwrap();

        for (source, target) in sources {
            for _ in 0..2 {
                let tx = persistence.begin_test().await.unwrap();
                let context = tx.state().unwrap().as_provider_context();
                materialize(root_id, &context, source, target).await;
                let root = tx.root().await.unwrap();
                assert_eq!(root.list_file_versions(target).await.unwrap().len(), 2);
                let provider = provider::Provider::with_context(
                    Arc::new(context.filesystem()),
                    Arc::new(context.clone()),
                )
                .with_root(root);
                let table = provider
                    .create_provider_for_url(
                        &format!("series://{target}"),
                        &context.datafusion_session,
                    )
                    .await
                    .unwrap();
                let output = context
                    .datafusion_session
                    .read_table(table)
                    .unwrap()
                    .sort(vec![datafusion::prelude::col("timestamp").sort(true, true)])
                    .unwrap()
                    .collect()
                    .await
                    .unwrap();
                let output = arrow::compute::concat_batches(&output[0].schema(), &output).unwrap();
                assert_eq!(output.num_rows(), 3);
                let retired = output
                    .column_by_name("retired")
                    .unwrap()
                    .as_any()
                    .downcast_ref::<Int64Array>()
                    .unwrap();
                assert_eq!(retired.iter().collect::<Vec<_>>(), [Some(42), None, None]);
                tx.commit_test().await.unwrap();
            }
        }

        let tx = persistence.begin_test().await.unwrap();
        let context = tx.state().unwrap().as_provider_context();
        for selection in [
            provider::VersionSelection::LatestVersion,
            provider::VersionSelection::SpecificVersion(2),
        ] {
            let table = provider::create_table_provider(
                source_id,
                &context,
                provider::TableProviderOptions {
                    version_selection: selection,
                    ..Default::default()
                },
            )
            .await
            .unwrap();
            assert!(
                table.schema().field_with_name("retired").is_err(),
                "explicit version selection must not inherit unrelated historical columns"
            );
        }
    }

    #[tokio::test]
    async fn materialization_bounds_native_and_declared_derived_sources_before_construction() {
        use tinyfs::arrow::ParquetExt;

        let (_dir, mut persistence, _) = fixture().await;
        let batch = |time_column, timestamp| {
            arrow::record_batch::RecordBatch::try_from_iter([
                (
                    time_column,
                    Arc::new(arrow::array::TimestampMicrosecondArray::from(vec![
                        timestamp,
                    ])) as arrow::array::ArrayRef,
                ),
                (
                    "value",
                    Arc::new(Int64Array::from(vec![timestamp])) as arrow::array::ArrayRef,
                ),
            ])
            .unwrap()
        };
        let sources = [
            ("series:///source.series", "/native.series"),
            ("series:///local", "/local.series"),
            ("series:///joined", "/joined.series"),
            ("series:///global", "/global.series"),
            ("series:///renamed", "/renamed.series"),
        ];
        let tx = persistence.begin_test().await.expect("begin fixture");
        let root = tx.root().await.expect("root");
        for timestamp in 1..=16 {
            _ = root
                .write_series_from_batch(
                    "/source.series",
                    &batch("timestamp", timestamp),
                    Some("timestamp"),
                )
                .await
                .unwrap();
            _ = root
                .write_series_from_batch(
                    "/other.series",
                    &batch("timestamp", timestamp),
                    Some("timestamp"),
                )
                .await
                .unwrap();
            _ = root
                .write_series_from_batch(
                    "/renamed-source.series",
                    &batch("ts", timestamp),
                    Some("ts"),
                )
                .await
                .unwrap();
        }
        let source_id = root.get_node_path("/source.series").await.unwrap().id();
        let renamed_source_id = root
            .get_node_path("/renamed-source.series")
            .await
            .unwrap()
            .id();
        for (path, pattern, locality, query) in [
            (
                "/local",
                "series:///source.series",
                serde_json::json!({"type": "timestamp-local", "event_time": "timestamp"}),
                "SELECT timestamp, value FROM source ORDER BY timestamp",
            ),
            (
                "/global",
                "series:///source.series",
                serde_json::json!({"type": "global"}),
                "SELECT timestamp, COUNT(*) OVER () AS total FROM source",
            ),
            (
                "/renamed",
                "series:///renamed-source.series",
                serde_json::json!({
                    "type": "timestamp-local", "event_time": "timestamp", "input_event_time": "ts"
                }),
                "WITH renamed AS (SELECT ts AS raw_time, value FROM source)
                 SELECT raw_time AS timestamp, value FROM renamed ORDER BY timestamp",
            ),
        ] {
            _ = root
                .create_dynamic_path(
                    path,
                    EntryType::TableDynamic,
                    "sql-derived-series",
                    serde_yaml::to_string(&serde_json::json!({
                        "patterns": {"source": pattern},
                        "locality": locality, "query": query,
                    }))
                    .unwrap()
                    .into_bytes(),
                )
                .await
                .unwrap();
        }
        _ = root
            .create_dynamic_path(
                "/joined",
                EntryType::TableDynamic,
                "timeseries-join",
                serde_yaml::to_string(&serde_json::json!({
                    "time_column": "timestamp",
                    "inputs": [
                        {"pattern": "series:///local", "scope": "metrics"},
                        {"pattern": "series:///other.series", "scope": "copy"}
                    ],
                }))
                .unwrap()
                .into_bytes(),
            )
            .await
            .unwrap();
        let root_id = root.node_path().id();
        tx.commit_test().await.unwrap();
        for (source, target) in sources {
            let tx = persistence.begin_test().await.unwrap();
            let context = tx.state().unwrap().as_provider_context();
            materialize(root_id, &context, source, target).await;
            tx.commit_test().await.unwrap();
        }

        let tx = persistence.begin_test().await.unwrap();
        _ = tx
            .root()
            .await
            .unwrap()
            .write_series_from_batch("/source.series", &batch("timestamp", 17), Some("timestamp"))
            .await
            .unwrap();
        _ = tx
            .root()
            .await
            .unwrap()
            .write_series_from_batch("/other.series", &batch("timestamp", 17), Some("timestamp"))
            .await
            .unwrap();
        _ = tx
            .root()
            .await
            .unwrap()
            .write_series_from_batch("/renamed-source.series", &batch("ts", 17), Some("ts"))
            .await
            .unwrap();
        tx.commit_test().await.unwrap();

        for (source, target) in sources {
            let tx = persistence.begin_test().await.unwrap();
            let state = tx.state().unwrap();
            let scans = record_scans(&state).await;
            let context = state.as_provider_context();
            if target == "/global.series" {
                let error = provider::factory::materialize_series::execute(
                    serde_json::json!({"source": source, "target": target, "time_column": "timestamp"}),
                    FactoryContext::new(context.clone(), root_id),
                    provider::ExecutionContext::pond_readwriter(Vec::new()),
                )
                .await
                .expect_err("a changed global window must not leave a stale historical prefix");
                assert!(
                    error.to_string().contains("rejects retroactive changes"),
                    "{error}"
                );
                assert_eq!(
                    tx.root()
                        .await
                        .unwrap()
                        .list_file_versions(target)
                        .await
                        .unwrap()
                        .len(),
                    1
                );
                continue;
            }
            materialize(root_id, &context, source, target).await;
            if target != "/global.series" {
                let source_id = if target == "/renamed.series" {
                    renamed_source_id
                } else {
                    source_id
                };
                let scans = scans.lock().expect("scans");
                for scan in scans.iter().filter(|scan| {
                    scan.columns.iter().any(|column| column == "content")
                        && scan.filters.contains(&source_id.node_id().to_string())
                }) {
                    assert!(
                        scan.filters.contains("version = Int64(16)")
                            || scan.filters.contains("version = Int64(17)"),
                        "{source} constructed or read historical source payload before its watermark: {scan:?}"
                    );
                }
            }
            let root = tx.root().await.unwrap();
            let query = provider::Provider::with_context(
                Arc::new(context.filesystem()),
                Arc::new(context.clone()),
            )
            .with_root(root.clone());
            let table = query
                .create_provider_for_url(&format!("series://{target}"), &context.datafusion_session)
                .await
                .unwrap();
            let output = context
                .datafusion_session
                .read_table(table)
                .unwrap()
                .collect()
                .await
                .unwrap();
            assert_eq!(
                output.iter().map(|batch| batch.num_rows()).sum::<usize>(),
                17,
                "{source}"
            );
            tx.commit_test().await.unwrap();
            let tx = persistence.begin_test().await.unwrap();
            let root = tx.root().await.unwrap();
            let context = tx.state().unwrap().as_provider_context();
            materialize(root_id, &context, source, target).await;
            assert_eq!(
                root.list_file_versions(target).await.unwrap().len(),
                2,
                "idle pass must not append"
            );
            tx.commit_test().await.unwrap();
        }
    }

    #[tokio::test]
    async fn materialization_preserves_rows_through_mismatched_and_unknown_input_axes() {
        use tinyfs::arrow::ParquetExt;

        let (_dir, mut persistence, _) = fixture().await;
        let batch = |time| {
            arrow::record_batch::RecordBatch::try_from_iter([
                (
                    "timestamp",
                    Arc::new(arrow::array::TimestampMicrosecondArray::from(vec![
                        time * 100,
                    ])) as arrow::array::ArrayRef,
                ),
                (
                    "ingest_time",
                    Arc::new(arrow::array::TimestampMicrosecondArray::from(vec![time]))
                        as arrow::array::ArrayRef,
                ),
                (
                    "value",
                    Arc::new(Int64Array::from(vec![time])) as arrow::array::ArrayRef,
                ),
            ])
            .unwrap()
        };
        let sources = [
            ("series:///local", "/local-target.series"),
            ("series:///grouped", "/grouped-target.series"),
            ("series:///joined", "/joined-target.series"),
            ("series:///nested", "/nested-target.series"),
            ("series:///unknown", "/unknown-target.series"),
        ];
        let tx = persistence.begin_test().await.unwrap();
        let root = tx.root().await.unwrap();
        for time in 1..=2 {
            for (path, column) in [
                ("/indexed.series", "ingest_time"),
                ("/unknown.series", "ingest_time"),
                ("/matched.series", "timestamp"),
            ] {
                _ = root
                    .write_series_from_batch(path, &batch(time), Some(column))
                    .await
                    .unwrap();
            }
        }
        let unknown_id = root.get_node_path("/unknown.series").await.unwrap().id();
        for record in &mut tx.state().unwrap().inner.lock().await.records {
            if record.node_id == unknown_id.node_id() {
                record.extended_attributes = None;
            }
        }
        for (path, source, locality, query) in [
            (
                "/local",
                "series:///indexed.series",
                "timestamp-local",
                "SELECT timestamp, value FROM source",
            ),
            (
                "/grouped",
                "series:///indexed.series",
                "timestamp-grouped",
                "SELECT timestamp, SUM(value) AS value FROM source GROUP BY timestamp",
            ),
            (
                "/unknown",
                "series:///unknown.series",
                "timestamp-local",
                "SELECT timestamp, value FROM source",
            ),
        ] {
            _ = root
                .create_dynamic_path(
                    path,
                    EntryType::TableDynamic,
                    "sql-derived-series",
                    serde_yaml::to_string(&serde_json::json!({
                        "patterns": {"source": source},
                        "locality": {"type": locality, "event_time": "timestamp"},
                        "query": query,
                    }))
                    .unwrap()
                    .into_bytes(),
                )
                .await
                .unwrap();
        }
        for (path, source) in [
            ("/joined", "series:///indexed.series"),
            ("/nested", "series:///local"),
        ] {
            _ = root
                .create_dynamic_path(
                    path,
                    EntryType::TableDynamic,
                    "timeseries-join",
                    serde_yaml::to_string(&serde_json::json!({
                        "time_column": "timestamp",
                        "inputs": [
                            {"pattern": source, "scope": "metrics"},
                            {"pattern": "series:///matched.series", "scope": "copy"}
                        ],
                    }))
                    .unwrap()
                    .into_bytes(),
                )
                .await
                .unwrap();
        }
        let root_id = root.node_path().id();
        tx.commit_test().await.unwrap();
        for (source, target) in sources {
            let tx = persistence.begin_test().await.unwrap();
            materialize(
                root_id,
                &tx.state().unwrap().as_provider_context(),
                source,
                target,
            )
            .await;
            tx.commit_test().await.unwrap();
        }
        let tx = persistence.begin_test().await.unwrap();
        let root = tx.root().await.unwrap();
        // Two separate chunks ensure keeping only the newest schema fallback
        // cannot conceal an incorrectly pruned input.
        for time in 3..=4 {
            for (path, column) in [
                ("/indexed.series", "ingest_time"),
                ("/unknown.series", "ingest_time"),
                ("/matched.series", "timestamp"),
            ] {
                _ = root
                    .write_series_from_batch(path, &batch(time), Some(column))
                    .await
                    .unwrap();
            }
        }
        for record in &mut tx.state().unwrap().inner.lock().await.records {
            if record.node_id == unknown_id.node_id() {
                record.extended_attributes = None;
            }
        }
        tx.commit_test().await.unwrap();

        for _ in 0..2 {
            for (source, target) in sources {
                let tx = persistence.begin_test().await.unwrap();
                let context = tx.state().unwrap().as_provider_context();
                materialize(root_id, &context, source, target).await;
                let query = provider::Provider::with_context(
                    Arc::new(context.filesystem()),
                    Arc::new(context.clone()),
                );
                let table = query
                    .create_provider_for_url(
                        &format!("series://{target}"),
                        &context.datafusion_session,
                    )
                    .await
                    .unwrap();
                let batches = context
                    .datafusion_session
                    .read_table(table)
                    .unwrap()
                    .collect()
                    .await
                    .unwrap();
                let mut times: Vec<_> = batches
                    .iter()
                    .flat_map(|batch| {
                        batch
                            .column_by_name("timestamp")
                            .unwrap()
                            .as_any()
                            .downcast_ref::<arrow::array::TimestampMicrosecondArray>()
                            .unwrap()
                            .values()
                            .iter()
                            .copied()
                    })
                    .collect();
                times.sort_unstable();
                assert_eq!(times, [100, 200, 300, 400], "{source}");
                assert_eq!(
                    tx.root()
                        .await
                        .unwrap()
                        .list_file_versions(target)
                        .await
                        .unwrap()
                        .len(),
                    2,
                    "idle materialization must not append for {source}"
                );
                tx.commit_test().await.unwrap();
            }
        }
    }

    #[tokio::test]
    async fn materialization_preserves_negative_nanoseconds_with_mixed_legacy_bounds() {
        use tinyfs::arrow::ParquetExt;

        let (_dir, mut persistence, _) = fixture().await;
        let batch = |timestamp| {
            arrow::record_batch::RecordBatch::try_from_iter([(
                "timestamp",
                Arc::new(arrow::array::TimestampNanosecondArray::from(vec![
                    timestamp,
                ])) as arrow::array::ArrayRef,
            )])
            .unwrap()
        };
        let tx = persistence.begin_test().await.unwrap();
        let root = tx.root().await.unwrap();
        let root_id = root.node_path().id();
        _ = root
            .write_series_from_batch("/source.series", &batch(-900), Some("timestamp"))
            .await
            .unwrap();
        let source_id = root.get_node_path("/source.series").await.unwrap().id();
        let state = tx.state().unwrap();
        materialize(
            root_id,
            &state.as_provider_context(),
            "series:///source.series",
            "/target.series",
        )
        .await;
        let target_id = root.get_node_path("/target.series").await.unwrap().id();
        // The old timestamp extractor truncated negative nanoseconds toward zero.
        for record in &mut state.inner.lock().await.records {
            if record.node_id == target_id.node_id() {
                record.max_event_time = Some(0);
            }
        }
        tx.commit_test().await.unwrap();

        let tx = persistence.begin_test().await.unwrap();
        let root = tx.root().await.unwrap();
        for timestamp in [-800, -100] {
            _ = root
                .write_series_from_batch("/source.series", &batch(timestamp), Some("timestamp"))
                .await
                .unwrap();
        }
        // New chunks may instead carry correctly floored microsecond bounds.
        for record in &mut tx.state().unwrap().inner.lock().await.records {
            if record.node_id == source_id.node_id() {
                record.min_event_time = Some(-1);
                record.max_event_time = Some(-1);
            }
        }
        tx.commit_test().await.unwrap();

        for _ in 0..2 {
            let tx = persistence.begin_test().await.unwrap();
            let context = tx.state().unwrap().as_provider_context();
            materialize(
                root_id,
                &context,
                "series:///source.series",
                "/target.series",
            )
            .await;
            let query = provider::Provider::with_context(
                Arc::new(context.filesystem()),
                Arc::new(context.clone()),
            );
            let table = query
                .create_provider_for_url("series:///target.series", &context.datafusion_session)
                .await
                .unwrap();
            let batches = context
                .datafusion_session
                .read_table(table)
                .unwrap()
                .collect()
                .await
                .unwrap();
            let mut values: Vec<_> = batches
                .iter()
                .flat_map(|batch| {
                    batch
                        .column_by_name("timestamp")
                        .unwrap()
                        .as_any()
                        .downcast_ref::<arrow::array::TimestampNanosecondArray>()
                        .unwrap()
                        .values()
                        .iter()
                        .copied()
                })
                .collect();
            values.sort_unstable();
            assert_eq!(values, [-900, -800, -100]);
            assert_eq!(
                tx.root()
                    .await
                    .unwrap()
                    .list_file_versions("/target.series")
                    .await
                    .unwrap()
                    .len(),
                2
            );
            tx.commit_test().await.unwrap();
        }
    }

    #[tokio::test]
    async fn timestamp_grouped_materialization_keeps_complete_groups_and_bounds_reads() {
        use tinyfs::arrow::ParquetExt;

        let (_dir, mut persistence, _) = fixture().await;
        let batch = |timestamp, value| {
            arrow::record_batch::RecordBatch::try_from_iter([
                (
                    "timestamp",
                    Arc::new(arrow::array::TimestampMicrosecondArray::from(vec![
                        timestamp,
                    ])) as arrow::array::ArrayRef,
                ),
                (
                    "value",
                    Arc::new(Int64Array::from(vec![value])) as arrow::array::ArrayRef,
                ),
            ])
            .unwrap()
        };
        let tx = persistence.begin_test().await.unwrap();
        let root = tx.root().await.unwrap();
        for time in 1..=8 {
            _ = root
                .write_series_from_batch("/source.series", &batch(time, time), Some("timestamp"))
                .await
                .unwrap();
        }
        let source_id = root.get_node_path("/source.series").await.unwrap().id();
        _ = root.create_dynamic_path("/grouped", EntryType::TableDynamic, "sql-derived-series",
            serde_yaml::to_string(&serde_json::json!({
                "patterns": {"source": "series:///source.series"},
                "locality": {"type": "timestamp-grouped", "event_time": "timestamp"},
                "query": "SELECT timestamp, MAX(value) AS value, COUNT(*) AS samples FROM source GROUP BY timestamp ORDER BY timestamp",
            })).unwrap().into_bytes()
        ).await.unwrap();
        let root_id = root.node_path().id();
        tx.commit_test().await.unwrap();
        let tx = persistence.begin_test().await.unwrap();
        materialize(
            root_id,
            &tx.state().unwrap().as_provider_context(),
            "series:///grouped",
            "/target.series",
        )
        .await;
        tx.commit_test().await.unwrap();
        let tx = persistence.begin_test().await.unwrap();
        let root = tx.root().await.unwrap();
        for (time, value) in [(9, 10), (9, 90), (10, 110)] {
            _ = root
                .write_series_from_batch("/source.series", &batch(time, value), Some("timestamp"))
                .await
                .unwrap();
        }
        tx.commit_test().await.unwrap();

        for _ in 0..2 {
            let tx = persistence.begin_test().await.unwrap();
            let state = tx.state().unwrap();
            let context = state.as_provider_context();
            let scans = record_scans(&state).await;
            materialize(root_id, &context, "series:///grouped", "/target.series").await;
            {
                let scans = scans.lock().unwrap();
                for scan in scans.iter().filter(|scan| {
                    scan.columns.iter().any(|c| c == "content")
                        && scan.filters.contains(&source_id.node_id().to_string())
                }) {
                    assert!(
                        (8..=11).any(|version| scan
                            .filters
                            .contains(&format!("version = Int64({version})"))),
                        "grouped materialization read old source payload: {scan:?}"
                    );
                }
            }
            let query = provider::Provider::with_context(
                Arc::new(context.filesystem()),
                Arc::new(context.clone()),
            );
            let table = query
                .create_provider_for_url("series:///target.series", &context.datafusion_session)
                .await
                .unwrap();
            let batches = context
                .datafusion_session
                .read_table(table)
                .unwrap()
                .collect()
                .await
                .unwrap();
            let output = arrow::compute::concat_batches(&batches[0].schema(), &batches).unwrap();
            assert_eq!(output.num_rows(), 10);
            let values = output
                .column_by_name("value")
                .unwrap()
                .as_any()
                .downcast_ref::<Int64Array>()
                .unwrap();
            let counts = output
                .column_by_name("samples")
                .unwrap()
                .as_any()
                .downcast_ref::<Int64Array>()
                .unwrap();
            let group = values
                .values()
                .iter()
                .position(|value| *value == 90)
                .expect("both time-9 chunks must contribute");
            assert_eq!(counts.value(group), 2);
            assert_eq!(context.plan_visibility_metrics().global_plans, 0);
            assert_eq!(
                tx.root()
                    .await
                    .unwrap()
                    .list_file_versions("/target.series")
                    .await
                    .unwrap()
                    .len(),
                2
            );
            tx.commit_test().await.unwrap();
        }
    }

    fn assert_node_metadata_projection(
        scans: &Arc<std::sync::Mutex<Vec<Scan>>>,
        committed_version: Option<i64>,
    ) {
        let scans = scans.lock().expect("scans");
        assert!(
            scans
                .iter()
                .all(|scan| !scan.columns.iter().any(|column| column == "content")),
            "node metadata must not read content: {scans:?}"
        );
        let outboards: Vec<_> = scans
            .iter()
            .filter(|scan| scan.columns.iter().any(|column| column == "bao_outboard"))
            .collect();
        if let Some(version) = committed_version {
            assert_eq!(outboards.len(), 1, "{scans:?}");
            assert!(
                outboards[0]
                    .filters
                    .contains(&format!("version = Int64({version})")),
                "only the selected revision's outboard may be read: {scans:?}"
            );
        } else {
            assert!(
                outboards.is_empty(),
                "pending metadata needs no committed outboard: {scans:?}"
            );
        }
    }

    #[tokio::test]
    async fn node_metadata_projects_only_selected_revision_and_merges_pending() {
        let (_dir, mut persistence, id) = fixture().await;
        let mut rows: Vec<_> = (1..=16)
            .map(|version| {
                let mut record = row(id, version);
                record.bao_outboard = Some(vec![version as u8; 1024]);
                record
            })
            .collect();
        let mut foreign = row(id, 100);
        foreign.pond_id = uuid7::uuid7().to_string();
        rows.push(foreign.clone());
        let directory =
            FileID::new_in_partition(id.part_id(), EntryType::DirectoryPhysical, id.pond_id());
        let symlink = FileID::new_in_partition(id.part_id(), EntryType::Symlink, id.pond_id());
        rows.push(OplogEntry::new_inline(
            directory,
            10,
            1,
            b"directory content".to_vec(),
            2,
        ));
        rows.push(OplogEntry::new_inline(
            symlink,
            20,
            1,
            b"/target".to_vec(),
            2,
        ));
        commit_rows(&mut persistence, rows).await;

        let tx = persistence.begin_test().await.expect("begin node metadata");
        let state = tx.state().expect("state");
        let scans = record_scans(&state).await;
        let mut older_pending = row(id, 15);
        older_pending.timestamp = 2000;
        state
            .inner
            .lock()
            .await
            .records
            .extend([older_pending, foreign]);
        let metadata = state.metadata(id).await.expect("committed metadata");
        assert_eq!(metadata.version, 16);
        assert_eq!(metadata.timestamp, 984);
        assert_eq!(metadata.size, Some(4096));
        assert_eq!(metadata.bao_outboard, Some(vec![16; 1024]));
        assert_node_metadata_projection(&scans, Some(16));

        for (node, timestamp) in [(directory, 10), (symlink, 20)] {
            scans.lock().expect("scans").clear();
            let metadata = state.metadata(node).await.expect("non-file metadata");
            assert_eq!(metadata.entry_type, node.entry_type());
            assert_eq!(metadata.size, None);
            assert_eq!(metadata.timestamp, timestamp);
            assert_node_metadata_projection(&scans, Some(1));
        }

        // A newer timestamp at the same logical version must win, but an
        // equal timestamp must retain the committed row's precedence.
        let mut pending = row(id, 16);
        pending.blake3 = Some("pending".to_string());
        state.inner.lock().await.records.push(pending.clone());
        assert_ne!(
            state
                .metadata(id)
                .await
                .expect("equal revision")
                .blake3
                .as_deref(),
            Some("pending")
        );
        pending.timestamp += 1;
        state.inner.lock().await.records.push(pending);
        scans.lock().expect("scans").clear();
        let metadata = state.metadata(id).await.expect("newer pending revision");
        assert_eq!(metadata.blake3.as_deref(), Some("pending"));
        assert_eq!(metadata.timestamp, 985);
        assert_node_metadata_projection(&scans, None);
    }

    #[tokio::test]
    async fn node_metadata_preserves_series_tail_and_reads_only_its_outboard() {
        use utilities::bao_outboard::SeriesOutboard;

        let (_dir, mut persistence, file) = fixture().await;
        let id = FileID::new_in_partition(
            file.part_id(),
            EntryType::FilePhysicalSeries,
            file.pond_id(),
        );
        let mut stream = Vec::new();
        let mut rows = Vec::new();
        for version in 1..=25 {
            let mut record = row(id, version);
            stream.extend_from_slice(record.content.as_ref().unwrap());
            let mut outboard = SeriesOutboard::first_version(&stream);
            outboard.version_size = 4096;
            record.bao_outboard = Some(outboard.to_bytes());
            rows.push(record);
        }
        let tail = rows[24].metadata();
        for (version, lo, hi) in [(26, 1, 10), (27, 11, 20)] {
            let mut merged = rows[hi as usize - 1].clone();
            merged.version = version;
            merged.collapsed_from = Some(lo);
            merged.collapsed_through = Some(hi);
            merged.content = Some(stream[(lo as usize - 1) * 4096..hi as usize * 4096].to_vec());
            merged.size = Some((hi - lo + 1) * 4096);
            rows.push(merged);
        }
        let empty = OplogEntry::new_small_file(id, 0, 28, Vec::new(), 2);
        rows.push(empty.clone());
        commit_rows(&mut persistence, rows).await;

        let tx = persistence.begin_test().await.expect("begin tail metadata");
        let state = tx.state().expect("state");
        let scans = record_scans(&state).await;
        let metadata = state.metadata(id).await.expect("stream tail");
        assert_eq!(metadata, tail);
        assert_eq!(metadata.version, 25);
        assert_eq!(
            SeriesOutboard::from_bytes(metadata.bao_outboard.as_ref().unwrap())
                .unwrap()
                .cumulative_size,
            stream.len() as u64
        );
        assert_node_metadata_projection(&scans, Some(25));

        let mut pending_run = row(id, 29);
        pending_run.collapsed_from = Some(1);
        pending_run.collapsed_through = Some(20);
        let mut pending_empty = empty;
        pending_empty.version = 30;
        state
            .inner
            .lock()
            .await
            .records
            .extend([pending_run, pending_empty]);
        scans.lock().expect("scans").clear();
        assert_eq!(
            state
                .metadata(id)
                .await
                .expect("tail with pending mid-stream merge"),
            tail
        );
        assert_node_metadata_projection(&scans, Some(25));

        let mut appended = row(id, 31);
        stream.extend_from_slice(appended.content.as_ref().unwrap());
        let mut outboard = SeriesOutboard::first_version(&stream);
        outboard.version_size = 4096;
        let expected_hash = blake3::Hash::from_bytes(outboard.cumulative_blake3)
            .to_hex()
            .to_string();
        appended.bao_outboard = Some(outboard.to_bytes());
        state.inner.lock().await.records.push(appended);
        scans.lock().expect("scans").clear();
        let metadata = state.metadata(id).await.expect("pending tail");
        assert_eq!(metadata.version, 31);
        assert_eq!(metadata.blake3.as_deref(), Some(expected_hash.as_str()));
        assert_node_metadata_projection(&scans, None);
    }

    #[tokio::test]
    async fn node_metadata_preserves_empty_missing_and_unwritten_states() {
        let (_dir, mut persistence, file) = fixture().await;
        let id = FileID::new_in_partition(
            file.part_id(),
            EntryType::FilePhysicalSeries,
            file.pond_id(),
        );
        let empty = OplogEntry::new_small_file(id, 10, 1, Vec::new(), 2);
        let mut unknown_size = row(id, 2);
        unknown_size.size = None;
        commit_rows(&mut persistence, vec![empty, unknown_size]).await;

        let tx = persistence
            .begin_test()
            .await
            .expect("begin empty metadata");
        let state = tx.state().expect("state");
        let scans = record_scans(&state).await;
        let metadata = state.metadata(id).await.expect("fallback to latest row");
        assert_eq!(metadata.version, 2);
        assert_eq!(metadata.size, None);
        assert_node_metadata_projection(&scans, Some(2));

        state
            .inner
            .lock()
            .await
            .records
            .push(OplogEntry::new_small_file(id, 1, 3, Vec::new(), 3));
        let metadata = state.metadata(id).await.expect("pending empty fallback");
        assert_eq!(metadata.version, 3);
        assert_eq!(metadata.size, Some(0));
        scans.lock().expect("scans").clear();
        _ = state
            .inner
            .lock()
            .await
            .pending_files
            .insert(file, EntryType::FilePhysicalVersion);
        let metadata = state.metadata(file).await.expect("unwritten node");
        assert_eq!(metadata.version, 0);
        assert_eq!(metadata.size, Some(0));
        assert!(scans.lock().expect("scans").is_empty());

        let missing = FileID::new_in_partition(
            file.part_id(),
            EntryType::FilePhysicalVersion,
            file.pond_id(),
        );
        assert!(matches!(
            state.metadata(missing).await,
            Err(tinyfs::Error::NotFound(_))
        ));
    }

    async fn append_series(root: &tinyfs::WD, path: &str, bytes: &[u8]) {
        use tokio::io::AsyncWriteExt;
        let mut writer = root
            .async_writer_path_with_type(path, EntryType::FilePhysicalSeries)
            .await
            .expect("series writer");
        writer.write_all(bytes).await.expect("write series");
        writer.shutdown().await.expect("close series");
    }

    #[tokio::test]
    async fn reservations_and_imports_share_one_node_scoped_version_watermark() {
        let (_dir, mut persistence, id) = fixture().await;
        commit_rows(&mut persistence, vec![row(id, 9), row(id, 2)]).await;
        let tx = persistence.begin_test().await.expect("begin write");
        let state = tx.state().expect("state");
        let scans = record_scans(&state).await;
        assert_eq!(
            state.allocate_version_for_write(id).await.expect("reserve"),
            10
        );
        assert_eq!(
            state.allocate_version_for_write(id).await.expect("reserve"),
            11
        );

        let foreign = FileID::new_from_ids(id.part_id(), id.node_id(), uuid7::uuid7());
        state
            .add_oplog_entry(row(foreign, 100))
            .await
            .expect("foreign import");
        let mut local = row(id, 40);
        local.pond_id.clear();
        state.add_oplog_entry(local).await.expect("local import");
        state
            .add_oplog_entry(row(id, 15))
            .await
            .expect("older import");
        state
            .store_file_content_ref(
                id,
                crate::file_writer::ContentRef::Small(vec![1]),
                crate::file_writer::FileMetadata::Data,
                None,
                None,
                None,
                None,
                None,
            )
            .await
            .expect("unreserved write");
        assert_eq!(
            state.allocate_version_for_write(id).await.expect("reserve"),
            42
        );
        {
            let scans = scans.lock().expect("scans");
            assert_eq!(scans.len(), 1, "{scans:?}");
            assert!(
                !scans[0]
                    .columns
                    .iter()
                    .any(|c| c == "content" || c == "bao_outboard")
            );
        }
        let mut malformed = row(id, 50);
        malformed.pond_id = "invalid-owner".to_string();
        state.inner.lock().await.records.push(malformed);
        let err = state
            .allocate_version_for_write(id)
            .await
            .expect_err("malformed pending owner");
        assert!(err.to_string().contains("invalid-owner"), "{err}");
    }

    #[tokio::test]
    async fn consecutive_series_writers_preserve_runs_without_history_scans() {
        use tokio::io::AsyncWriteExt;
        use utilities::bao_outboard::{BLOCK_SIZE, SeriesOutboard};

        let (_dir, mut persistence, _) = fixture().await;
        let path = "/series.log";
        let mut stream = vec![b'x'; BLOCK_SIZE - 4];
        let tx = persistence.begin_test().await.expect("begin seed");
        let root = tx.root().await.expect("root");
        append_series(&root, path, &stream).await;
        tx.commit_test().await.expect("commit seed");

        let tx = persistence.begin_test().await.expect("begin append");
        let root = tx.root().await.expect("root");
        let state = tx.state().expect("state");
        let id = root.get_node_path(path).await.expect("file").id();
        append_series(&root, path, b"\n").await;
        stream.push(b'\n');
        let file = root
            .open_file_for_write_with_type(path, EntryType::FilePhysicalSeries)
            .await
            .expect("open destination");
        let scans = record_scans(&state).await;
        for i in 0..8 {
            let (bytes, attrs, time) = if i % 2 == 0 {
                (
                    b"timed\n".as_slice(),
                    r#"{"watertown.timestamp_column":"ts"}"#,
                    Some(i),
                )
            } else {
                (b"empty\n".as_slice(), r#"{"points":"none"}"#, None)
            };
            let mut writer = file.async_writer().await.expect("writer");
            writer.write_all(bytes).await.expect("write");
            if let Some(t) = time {
                writer.set_temporal_metadata(t, t, "ts".to_string());
            }
            writer.set_exact_logical_attributes(attrs.as_bytes().to_vec());
            writer.shutdown().await.expect("shutdown");
            stream.extend_from_slice(bytes);

            let inner = state.inner.lock().await;
            let record = inner.records.last().expect("queued run");
            assert_eq!(record.version, i + 3);
            assert_eq!(record.content.as_deref(), Some(bytes));
            assert_eq!(record.extended_attributes.as_deref(), Some(attrs));
            assert_eq!((record.min_event_time, record.max_event_time), (time, time));
            let leaf =
                sync_store::content::file_leaf_hash(bytes, time, time, Some(attrs)).expect("hash");
            assert_eq!(record.logical_leaf_hash, Some(leaf.to_hex()));
            let outboard =
                SeriesOutboard::from_bytes(record.bao_outboard.as_deref().expect("outboard"))
                    .expect("decode");
            assert_eq!(outboard.cumulative_size, stream.len() as u64);
            assert_eq!(
                outboard.cumulative_blake3,
                SeriesOutboard::first_version(&stream).cumulative_blake3
            );
        }
        assert!(
            scans.lock().expect("scans").is_empty(),
            "reopened writers scanned Delta"
        );

        // An explicitly versioned import between writers must invalidate the
        // hot partial block as well as advance the next version.
        let mut imported = OplogEntry::new_small_file(id, 10, 70, b"import".to_vec(), 3);
        stream.extend_from_slice(b"import");
        let mut outboard = SeriesOutboard::first_version(&stream);
        outboard.version_size = 6;
        imported.set_bao_outboard(outboard.to_bytes());
        state.add_oplog_entry(imported).await.expect("import");
        append_series(&root, path, b"end").await;
        stream.extend_from_slice(b"end");
        let meta = state.metadata(id).await.expect("latest");
        assert_eq!(meta.version, 71);
        assert_eq!(
            SeriesOutboard::from_bytes(&meta.bao_outboard.expect("outboard"))
                .expect("decode")
                .cumulative_blake3,
            SeriesOutboard::first_version(&stream).cumulative_blake3
        );
    }

    #[tokio::test]
    async fn series_writer_only_reuses_a_live_append_as_its_tail() {
        use utilities::bao_outboard::SeriesOutboard;

        let (_dir, mut persistence, _) = fixture().await;
        let path = "/series.log";
        let tx = persistence.begin_test().await.expect("begin seed");
        let root = tx.root().await.expect("root");
        append_series(&root, path, b"").await;
        let id = root.get_node_path(path).await.expect("file").id();
        // A raw import can carry a range beyond its physical version. The
        // next two allocated loose versions will not be the live stream tail.
        let mut merged = OplogEntry::new_small_file(id, 20, 2, b"prefix".to_vec(), 2);
        merged.collapsed_through = Some(4);
        merged.set_bao_outboard(SeriesOutboard::first_version(b"prefix").to_bytes());
        tx.state()
            .expect("state")
            .add_oplog_entry(merged)
            .await
            .expect("import");
        tx.commit_test().await.expect("commit fixture");

        let tx = persistence.begin_test().await.expect("begin append");
        let root = tx.root().await.expect("root");
        for bytes in [b"hidden one".as_slice(), b"hidden two", b"tail"] {
            append_series(&root, path, bytes).await;
        }
        let meta = tx.state().expect("state").metadata(id).await.expect("tail");
        assert_eq!(meta.version, 5);
        let outboard =
            SeriesOutboard::from_bytes(&meta.bao_outboard.expect("outboard")).expect("decode");
        assert_eq!(
            outboard.cumulative_blake3,
            SeriesOutboard::first_version(b"prefixtail").cumulative_blake3
        );
    }

    #[tokio::test]
    async fn glob_loads_physical_children_without_record_scans() {
        let (_dir, mut persistence, _) = fixture().await;
        let tx = persistence.begin_test().await.expect("begin write");
        let root = tx.root().await.expect("root");
        _ = root.create_dir_path("/ingest").await.expect("mkdir");
        for index in 0..6 {
            root.write_file_path_from_slice(
                format!("/ingest/f{index}.json"),
                format!("{{\"n\":{index}}}").as_bytes(),
            )
            .await
            .expect("write");
            append_series(&root, &format!("/ingest/s{index}.json"), b"{\"n\":1}\n").await;
        }
        tx.commit_test().await.expect("commit");

        let tx = persistence.begin_test().await.expect("begin read");
        let state = tx.state().expect("state");
        let root = tx.root().await.expect("root");
        let scans = record_scans(&state).await;
        let matches = root.collect_matches("/ingest/*.json").await.expect("glob");
        assert_eq!(matches.len(), 12);
        {
            let scans = scans.lock().expect("scans");
            for (node_path, _) in &matches {
                let node_id = node_path.id().node_id().to_string();
                assert!(
                    !scans.iter().any(|scan| scan.filters.contains(&node_id)),
                    "child {} was looked up record by record: {scans:?}",
                    node_path.path().display()
                );
            }
        }

        let first = root
            .read_file_path_to_vec("/ingest/f3.json")
            .await
            .expect("read physical child");
        assert_eq!(first, b"{\"n\":3}");
    }

    #[tokio::test]
    async fn batched_version_listing_matches_per_file_listing_in_one_scan_per_partition() {
        let (_dir, mut persistence, _) = fixture().await;
        let tx = persistence.begin_test().await.expect("begin write");
        let root = tx.root().await.expect("root");
        _ = root.create_dir_path("/a").await.expect("mkdir a");
        _ = root.create_dir_path("/b").await.expect("mkdir b");
        for dir in ["a", "b"] {
            for index in 0..3 {
                append_series(&root, &format!("/{dir}/s{index}"), b"one\n").await;
            }
            root.write_file_path_from_slice(format!("/{dir}/v"), b"v1")
                .await
                .expect("write v");
        }
        tx.commit_test().await.expect("commit first");
        let tx = persistence.begin_test().await.expect("begin second");
        let root = tx.root().await.expect("root");
        append_series(&root, "/a/s1", b"two\n").await;
        append_series(&root, "/b/s2", b"two\n").await;
        tx.commit_test().await.expect("commit second");

        let tx = persistence.begin_test().await.expect("begin read");
        let state = tx.state().expect("state");
        let root = tx.root().await.expect("root");
        // A pending version must be merged exactly as the per-file path does.
        append_series(&root, "/a/s0", b"pending\n").await;
        let mut ids = Vec::new();
        for path in ["/a/s0", "/a/s1", "/a/s2", "/a/v", "/b/s0", "/b/s2", "/b/v"] {
            ids.push(root.get_node_path(path).await.expect("node").id());
        }
        ids.push(ids[1]);

        let normalize = |versions: &[FileVersionInfo]| {
            versions
                .iter()
                .map(|info| {
                    let extended = info.extended_metadata.as_ref().map(|metadata| {
                        metadata
                            .iter()
                            .map(|(key, value)| (key.clone(), value.clone()))
                            .collect::<std::collections::BTreeMap<_, _>>()
                    });
                    format!(
                        "{} {} {} {:?} {:?} {extended:?}",
                        info.version, info.timestamp, info.size, info.blake3, info.entry_type
                    )
                })
                .collect::<Vec<_>>()
        };
        let mut expected = Vec::new();
        for id in &ids {
            expected.push(normalize(
                &state.list_file_versions(*id).await.expect("one"),
            ));
        }
        let scans = record_scans(&state).await;
        let listed = state.list_files_versions(&ids).await.expect("batch");
        assert_eq!(
            listed
                .iter()
                .map(|versions| normalize(versions))
                .collect::<Vec<_>>(),
            expected
        );
        assert_eq!(listed[0].len(), 2, "committed plus pending version");
        assert_eq!(listed[1].len(), 2);
        assert_eq!(
            scans.lock().expect("scans").len(),
            2,
            "one metadata scan per partition"
        );
    }
}

#[cfg(test)]
mod series_bounds_tests {
    use super::series_version_retained;
    use tinyfs::SeriesReadBounds;

    // Version number is irrelevant to the event-time predicate; use a fixed one.
    const V: i64 = 1;

    #[test]
    fn no_bound_retains_all_versions() {
        // NONE reads the full series regardless of recorded bounds.
        assert!(series_version_retained(Some(0), V, &SeriesReadBounds::NONE));
        assert!(series_version_retained(
            Some(i64::MAX),
            V,
            &SeriesReadBounds::NONE
        ));
        assert!(series_version_retained(None, V, &SeriesReadBounds::NONE));
    }

    #[test]
    fn event_time_bound_prunes_versions_strictly_below() {
        let b = SeriesReadBounds::from_event_time_lo(1_000);
        // Below the bound: pruned.
        assert!(!series_version_retained(Some(999), V, &b));
        // At the bound: retained (inclusive).
        assert!(series_version_retained(Some(1_000), V, &b));
        // Above the bound: retained.
        assert!(series_version_retained(Some(1_001), V, &b));
    }

    #[test]
    fn null_event_time_versions_are_always_retained() {
        // Critical invariant: a version without a recorded max_event_time must
        // never be pruned by the event-time predicate, or windowed reads would
        // silently drop data.
        assert!(series_version_retained(
            None,
            V,
            &SeriesReadBounds::from_event_time_lo(1_000)
        ));
        assert!(series_version_retained(
            None,
            V,
            &SeriesReadBounds::from_event_time_lo(i64::MAX)
        ));
    }

    #[test]
    fn version_watermark_is_exclusive() {
        let b = SeriesReadBounds::from_version_gt(5);
        // At or below the watermark: pruned (already folded).
        assert!(!series_version_retained(Some(0), 4, &b));
        assert!(!series_version_retained(Some(0), 5, &b));
        // Above the watermark: retained (unseen), even with NULL event time.
        assert!(series_version_retained(Some(0), 6, &b));
        assert!(series_version_retained(None, 6, &b));
    }

    #[test]
    fn bounds_combine_with_and() {
        // Both an event-time floor and a version watermark: a version must
        // satisfy BOTH to be retained.
        let b = SeriesReadBounds {
            event_time_lo: Some(1_000),
            version_gt: Some(5),
        };
        // New enough version but too-old event time -> pruned.
        assert!(!series_version_retained(Some(999), 6, &b));
        // Recent event time but already-folded version -> pruned.
        assert!(!series_version_retained(Some(2_000), 5, &b));
        // Satisfies both -> retained.
        assert!(series_version_retained(Some(2_000), 6, &b));
        // NULL event time is retained by the event-time predicate, so version
        // gate alone decides.
        assert!(series_version_retained(None, 6, &b));
        assert!(!series_version_retained(None, 5, &b));
    }
}

#[cfg(test)]
mod collapse_window_tests {
    use super::{COLLAPSE_FANOUT, choose_collapse_window};
    use crate::schema::OplogEntry;
    use provider::size_tier::size_class;

    /// A live row of the given byte size; only `size` affects window choice.
    fn row(size: i64) -> OplogEntry {
        let mut e = OplogEntry::new_small_file(
            tinyfs::FileID::new_in_partition(
                tinyfs::FileID::root_for(tinyfs::local_pond_uuid()).part_id(),
                tinyfs::EntryType::FilePhysicalSeries,
                tinyfs::local_pond_uuid(),
            ),
            0,
            1,
            Vec::new(),
            0,
        );
        e.size = Some(size);
        e
    }

    fn window(sizes: &[i64], max_live: usize) -> Option<std::ops::Range<usize>> {
        let rows: Vec<OplogEntry> = sizes.iter().map(|s| row(*s)).collect();
        let live: Vec<&OplogEntry> = rows.iter().collect();
        choose_collapse_window(&live, max_live)
    }

    #[test]
    fn fewer_than_two_live_rows_is_a_noop() {
        assert_eq!(window(&[], 1), None);
        assert_eq!(window(&[100], 1), None);
    }

    #[test]
    fn size_classes_are_powers_of_the_fanout() {
        assert_eq!(size_class(0), 0);
        assert_eq!(size_class(COLLAPSE_FANOUT as u64 - 1), 0);
        assert_eq!(size_class(COLLAPSE_FANOUT as u64), 1);
        assert_eq!(size_class((COLLAPSE_FANOUT * COLLAPSE_FANOUT) as u64), 2);
    }

    /// The tiering rule: the oldest run of FANOUT same-class neighbours wins,
    /// even when an older, larger run sits in front of it.
    #[test]
    fn prefers_the_oldest_same_class_group() {
        // One big run, then ten small same-class rows.
        let mut sizes = vec![1_000_000];
        sizes.extend(std::iter::repeat_n(5, COLLAPSE_FANOUT));
        assert_eq!(window(&sizes, usize::MAX), Some(1..1 + COLLAPSE_FANOUT));
    }

    /// Without a same-class group and within `max_live`, nothing is merged:
    /// rewriting bytes to no purpose is worse than a few extra segments.
    #[test]
    fn ragged_classes_within_the_bound_are_left_alone() {
        let sizes: Vec<i64> = (0..6).map(|i| 10i64.pow(i)).collect();
        assert_eq!(window(&sizes, 100), None);
    }

    /// The backstop must NOT anchor at index 0.
    ///
    /// After any previous collapse the oldest row is the large accumulated run,
    /// so merging from index 0 rewrites it to absorb a few small rows -- the
    /// `O(N^2)` behaviour size classes exist to prevent. Callers pass the same
    /// number as both the candidacy threshold and `max_live`, so this path is
    /// reached far more often than "drifted past the bound" suggests.
    #[test]
    fn backstop_merges_the_cheapest_window_not_the_oldest() {
        // A huge accumulated run, then rows whose classes are deliberately
        // ragged so no same-class group of FANOUT exists.
        let mut sizes = vec![100_000_000];
        for i in 0..(COLLAPSE_FANOUT * 2) {
            sizes.push(10i64.pow((i % 5) as u32 + 1));
        }
        let chosen = window(&sizes, 2).expect("backstop must fire past the bound");
        assert_ne!(
            chosen.start, 0,
            "must not rewrite the large accumulated run"
        );
        assert_eq!(chosen.len(), COLLAPSE_FANOUT);

        // And it really is the minimum-cost window.
        let cheapest = (0..=sizes.len() - COLLAPSE_FANOUT)
            .min_by_key(|&s| sizes[s..s + COLLAPSE_FANOUT].iter().sum::<i64>())
            .unwrap();
        assert_eq!(chosen.start, cheapest);
    }

    /// Ties resolve to the oldest window, so a uniform series still compacts
    /// front to back rather than wandering.
    #[test]
    fn equal_cost_windows_resolve_to_the_oldest() {
        let sizes: Vec<i64> = std::iter::repeat_n(7, COLLAPSE_FANOUT + 3).collect();
        // All one class, so the same-class rule fires first -- also at 0.
        assert_eq!(window(&sizes, 2), Some(0..COLLAPSE_FANOUT));
    }

    /// Fewer live rows than the fanout still collapses under the backstop,
    /// merging everything available.
    #[test]
    fn backstop_handles_a_series_shorter_than_the_fanout() {
        let sizes = vec![1, 1_000, 1_000_000];
        assert_eq!(window(&sizes, 1), Some(0..3));
    }
}

/// BLOCKER 3 (`docs/logical-series-identity-design.md`): every write path
/// that can construct a `FilePhysicalSeries`/`TablePhysicalSeries` row must
/// go through [`InnerState::push_stamped_entry`], not `self.records.push`
/// directly, so a corrupt (nonempty-but-leafless) row can never reach
/// commit silently. These tests exercise the two write paths that were
/// found to bypass stamping entirely --
/// [`InnerState::store_file_series_from_parquet`] and
/// [`InnerState::store_small_file_with_type`]/[`InnerState::store_file_from_hybrid_writer`]
/// (via `store_file_content_with_type`) -- end to end through a real
/// `OpLogPersistence`, confirming the persisted row now carries a valid
/// logical leaf (and, for tables, a schema fingerprint) after commit.
#[cfg(test)]
mod stamping_choke_point_tests {
    use super::{EntryType, FileID, OpLogPersistence};
    use arrow::datatypes::{DataType, Field, Schema};
    use arrow_array::{Int64Array, RecordBatch};
    use tempfile::TempDir;

    fn parquet_bytes(values: &[i64]) -> Vec<u8> {
        let schema = std::sync::Arc::new(Schema::new(vec![
            Field::new("timestamp", DataType::Int64, false),
            Field::new("value", DataType::Int64, false),
        ]));
        let batch = RecordBatch::try_new(
            schema.clone(),
            vec![
                std::sync::Arc::new(Int64Array::from(values.to_vec())),
                std::sync::Arc::new(Int64Array::from(values.to_vec())),
            ],
        )
        .expect("record batch");
        let mut buf = Vec::new();
        {
            let mut writer =
                parquet::arrow::ArrowWriter::try_new(&mut buf, schema, None).expect("writer");
            writer.write(&batch).expect("write batch");
            _ = writer.close().expect("close writer");
        }
        buf
    }

    /// A valid, schema-bearing but zero-row Parquet file: nonempty bytes
    /// (footer/magic are still written even with no row groups) that decode
    /// to `total_rows == 0`. Used to exercise the Item 5 write-choke-point
    /// rejection of a physically nonempty append that carries no logical
    /// rows.
    fn parquet_bytes_zero_rows() -> Vec<u8> {
        let schema = std::sync::Arc::new(Schema::new(vec![
            Field::new("timestamp", DataType::Int64, false),
            Field::new("value", DataType::Int64, false),
        ]));
        let mut buf = Vec::new();
        {
            let writer =
                parquet::arrow::ArrowWriter::try_new(&mut buf, schema, None).expect("writer");
            // No `.write()` call: close a writer that never received a
            // batch, producing a structurally valid Parquet file (schema in
            // the footer) with zero row groups.
            _ = writer.close().expect("close writer");
        }
        buf
    }

    /// Same shape as [`parquet_bytes`] but with an extra `extra` column, so
    /// its schema fingerprint necessarily differs.
    fn parquet_bytes_with_extra_column(values: &[i64]) -> Vec<u8> {
        let schema = std::sync::Arc::new(Schema::new(vec![
            Field::new("timestamp", DataType::Int64, false),
            Field::new("value", DataType::Int64, false),
            Field::new("extra", DataType::Int64, false),
        ]));
        let batch = RecordBatch::try_new(
            schema.clone(),
            vec![
                std::sync::Arc::new(Int64Array::from(values.to_vec())),
                std::sync::Arc::new(Int64Array::from(values.to_vec())),
                std::sync::Arc::new(Int64Array::from(values.to_vec())),
            ],
        )
        .expect("record batch");
        let mut buf = Vec::new();
        {
            let mut writer =
                parquet::arrow::ArrowWriter::try_new(&mut buf, schema, None).expect("writer");
            writer.write(&batch).expect("write batch");
            _ = writer.close().expect("close writer");
        }
        buf
    }

    async fn new_test_persistence() -> (TempDir, OpLogPersistence) {
        let dir = TempDir::new().expect("tempdir");
        let path = dir.path().join("pond").to_string_lossy().to_string();
        let persistence = OpLogPersistence::create_test(&path)
            .await
            .expect("create persistence");
        (dir, persistence)
    }

    fn series_id(persistence: &OpLogPersistence, entry_type: EntryType) -> FileID {
        let pond_uuid: uuid7::Uuid = persistence.pond_id().parse().expect("valid pond uuid");
        FileID::new_in_partition(FileID::root_for(pond_uuid).part_id(), entry_type, pond_uuid)
    }

    /// `store_file_series_from_parquet` previously pushed the raw
    /// `OplogEntry` straight to `self.records`, entirely skipping
    /// `stamp_logical_leaf` -- a nonempty `TablePhysicalSeries` row could
    /// commit with no `logical_leaf_hash`/`logical_count`/
    /// `series_schema_fingerprint`. It must now stamp correctly.
    #[tokio::test]
    async fn store_file_series_from_parquet_stamps_logical_leaf() {
        let (_dir, mut persistence) = new_test_persistence().await;
        let id = series_id(&persistence, EntryType::TablePhysicalSeries);
        let bytes = parquet_bytes(&[1, 2, 3]);

        let tx = persistence.begin_test().await.expect("begin");
        let state = tx.state().expect("state");
        let _ = state
            .store_file_series_from_parquet(id, &bytes, Some("timestamp"))
            .await
            .expect("store series from parquet");
        let pending = state.query_records(id).await.expect("query pending");
        tx.commit_test().await.expect("commit");

        assert_eq!(pending.len(), 1);
        let row = &pending[0];
        assert_eq!(row.file_type, EntryType::TablePhysicalSeries);
        assert!(
            row.logical_leaf_hash.is_some(),
            "nonempty TablePhysicalSeries row must carry a logical leaf hash"
        );
        assert!(
            row.logical_count.is_some_and(|c| c > 0),
            "nonempty TablePhysicalSeries row must carry a positive logical count"
        );
        assert!(
            row.series_schema_fingerprint.is_some(),
            "nonempty TablePhysicalSeries row must carry a schema fingerprint"
        );
    }

    /// Item 5: a physically nonempty append (real, schema-bearing Parquet
    /// bytes) that decodes to zero rows must be rejected right here, at the
    /// write choke point (`stamp_and_validate_series_entry`), instead of
    /// being allowed through leafless (as a "no leaf to identify" append is,
    /// per `stamp_logical_leaf`'s doc comment) only to later fail steward's
    /// fold when it finds a nonempty-but-leafless row it cannot reconcile.
    /// Constructs the `OplogEntry` directly (bypassing
    /// `store_file_series_from_parquet`'s own temporal-metadata extraction,
    /// which requires at least one row to detect a timestamp column) so the
    /// choke point itself -- not an earlier, unrelated precondition -- is
    /// what is being exercised.
    #[tokio::test]
    async fn table_series_nonempty_parquet_zero_rows_append_is_rejected_at_write_choke_point() {
        use crate::TLogFSError;
        use crate::schema::{ExtendedAttributes, OplogEntry};

        let (_dir, mut persistence) = new_test_persistence().await;
        let id = series_id(&persistence, EntryType::TablePhysicalSeries);
        let bytes = parquet_bytes_zero_rows();
        assert!(
            !bytes.is_empty(),
            "a structurally valid empty Parquet file still carries footer/magic bytes"
        );

        let tx = persistence.begin_test().await.expect("begin");
        let state = tx.state().expect("state");
        let mut inner = state.inner.lock().await;
        let next_version = inner
            .get_next_version_for_node(id)
            .await
            .expect("next version");
        let entry = OplogEntry::new_file_series(
            id,
            chrono::Utc::now().timestamp_micros(),
            next_version,
            bytes,
            0,
            0,
            ExtendedAttributes::default(),
            inner.txn_seq,
        );
        let err = inner
            .push_stamped_entry(entry)
            .await
            .expect_err("nonempty-but-zero-row TablePhysicalSeries append must be rejected");
        assert!(
            matches!(err, TLogFSError::SeriesZeroRowAppend { .. }),
            "expected SeriesZeroRowAppend, got: {err}"
        );
        drop(inner);
        tx.commit_test().await.expect("commit (nothing pending)");
    }

    /// `store_small_file_with_type` (reached via
    /// `store_file_content_with_type`) previously skipped stamping too. A
    /// small `FilePhysicalSeries` write must now stamp a logical leaf hash
    /// and count.
    #[tokio::test]
    async fn store_small_file_with_type_stamps_logical_leaf() {
        let (_dir, mut persistence) = new_test_persistence().await;
        let id = series_id(&persistence, EntryType::FilePhysicalSeries);
        let content = b"hello logical leaf".to_vec();

        let tx = persistence.begin_test().await.expect("begin");
        let state = tx.state().expect("state");
        state
            .inner
            .lock()
            .await
            .store_small_file_with_type(id, &content)
            .await
            .expect("store small file");
        let pending = state.query_records(id).await.expect("query pending");
        tx.commit_test().await.expect("commit");

        assert_eq!(pending.len(), 1);
        let row = &pending[0];
        assert_eq!(row.file_type, EntryType::FilePhysicalSeries);
        assert!(
            row.logical_leaf_hash.is_some(),
            "nonempty FilePhysicalSeries row must carry a logical leaf hash"
        );
        assert!(
            row.logical_count.is_some_and(|c| c > 0),
            "nonempty FilePhysicalSeries row must carry a positive logical count"
        );
    }

    /// A genuinely empty append must remain leafless -- the invariant is
    /// "nonempty implies stamped", not "always stamped". Exercised via
    /// `store_small_file_with_type` (a `FilePhysicalSeries` write path):
    /// `store_file_series_from_parquet` always requires valid, nonempty
    /// Parquet bytes with a detectable timestamp column to extract temporal
    /// bounds, so an empty call is not a supported input for that path.
    #[tokio::test]
    async fn empty_series_append_stays_leafless_without_erroring() {
        let (_dir, mut persistence) = new_test_persistence().await;
        let id = series_id(&persistence, EntryType::FilePhysicalSeries);

        let tx = persistence.begin_test().await.expect("begin");
        let state = tx.state().expect("state");
        state
            .inner
            .lock()
            .await
            .store_small_file_with_type(id, &[])
            .await
            .expect("store empty small file");
        let pending = state.query_records(id).await.expect("query pending");
        tx.commit_test().await.expect("commit");

        assert_eq!(pending.len(), 1);
        assert!(pending[0].logical_leaf_hash.is_none());
        assert!(pending[0].logical_count.is_none());
    }

    /// Release blocker item 2 (`docs/logical-series-identity-design.md`): a
    /// genuinely empty (leafless) append to a `FilePhysicalSeries` node is
    /// only supported as the node's very first version (release blocker
    /// item 1's empty-series-creation state); a LATER leafless append would
    /// change series-level attributes/mtime independently of the last real
    /// logical leaf, which `build_series_manifest`'s aggregation (steward's
    /// source-side fold) intentionally ignores for every leafless version,
    /// so it could never be reproduced by the v2 replication fold. Rejected
    /// here, at the write choke point, before it could ever commit.
    #[tokio::test]
    async fn leafless_append_after_first_version_is_rejected() {
        use crate::TLogFSError;

        let (_dir, mut persistence) = new_test_persistence().await;
        let id = series_id(&persistence, EntryType::FilePhysicalSeries);

        // Version 1: a real, nonempty leaf.
        let tx = persistence.begin_test().await.expect("begin v1");
        let state = tx.state().expect("state");
        state
            .inner
            .lock()
            .await
            .store_small_file_with_type(id, b"first real leaf")
            .await
            .expect("store first version");
        tx.commit_test().await.expect("commit v1");

        // Version 2: a genuinely empty (leafless) append -- must be
        // rejected before it can ever reach commit.
        let tx = persistence.begin_test().await.expect("begin v2");
        let state = tx.state().expect("state");
        let err = state
            .inner
            .lock()
            .await
            .store_small_file_with_type(id, &[])
            .await
            .expect_err("a leafless append after the first version must be rejected");
        assert!(
            matches!(
                err,
                TLogFSError::SeriesLeaflessAppendAfterFirstVersion { version: 2, .. }
            ),
            "expected SeriesLeaflessAppendAfterFirstVersion{{version: 2}}, got: {err}"
        );
        tx.commit_test().await.expect("commit (nothing pending)");
    }

    /// A `TablePhysicalSeries` has no legitimate leafless state at any
    /// version -- unlike `FilePhysicalSeries`, this is rejected even at
    /// version 1 (see [`TLogFSError::SeriesTableRequiresSchemaBearingFirstVersion`]'s
    /// doc comment: a table series can never obtain a schema fingerprint
    /// without a real, nonempty Parquet append, and `SeriesManifest::new`
    /// always requires one for `PayloadKind::Table`). Exercised via
    /// `store_file_series_from_parquet` for a real first leaf (confirming
    /// the *nonempty* path is unaffected) and a direct zero-byte
    /// `store_small_file_with_type` call (bypassing the Parquet-only path,
    /// which requires nonempty content) for the rejected, leafless second
    /// append.
    #[tokio::test]
    async fn table_series_leafless_append_is_always_rejected() {
        use crate::TLogFSError;

        let (_dir, mut persistence) = new_test_persistence().await;
        let id = series_id(&persistence, EntryType::TablePhysicalSeries);

        let tx = persistence.begin_test().await.expect("begin v1");
        let state = tx.state().expect("state");
        let _ = state
            .store_file_series_from_parquet(id, &parquet_bytes(&[1, 2, 3]), Some("timestamp"))
            .await
            .expect("store first version");
        tx.commit_test().await.expect("commit v1");

        let tx = persistence.begin_test().await.expect("begin v2");
        let state = tx.state().expect("state");
        let err = state
            .inner
            .lock()
            .await
            .store_small_file_with_type(id, &[])
            .await
            .expect_err("a leafless TablePhysicalSeries append must always be rejected");
        assert!(
            matches!(
                err,
                TLogFSError::SeriesTableRequiresSchemaBearingFirstVersion { version: 2, .. }
            ),
            "expected SeriesTableRequiresSchemaBearingFirstVersion{{version: 2}}, got: {err}"
        );
        tx.commit_test().await.expect("commit (nothing pending)");
    }

    /// The genuinely-empty-first-version case too: a brand-new
    /// `TablePhysicalSeries` node's very first append must be rejected if
    /// it carries zero bytes, since (unlike a file series) it could never
    /// be folded into a valid `watertown.series.v3` manifest afterward.
    #[tokio::test]
    async fn table_series_leafless_first_version_is_rejected() {
        use crate::TLogFSError;

        let (_dir, mut persistence) = new_test_persistence().await;
        let id = series_id(&persistence, EntryType::TablePhysicalSeries);

        let tx = persistence.begin_test().await.expect("begin v1");
        let state = tx.state().expect("state");
        let err = state
            .inner
            .lock()
            .await
            .store_small_file_with_type(id, &[])
            .await
            .expect_err("a leafless TablePhysicalSeries first version must be rejected");
        assert!(
            matches!(
                err,
                TLogFSError::SeriesTableRequiresSchemaBearingFirstVersion { version: 1, .. }
            ),
            "expected SeriesTableRequiresSchemaBearingFirstVersion{{version: 1}}, got: {err}"
        );
        tx.commit_test().await.expect("commit (nothing pending)");
    }

    /// Every nonempty table-series version retains its own logical schema
    /// fingerprint. Additive schema evolution is valid: the query layer
    /// derives a merged read schema without changing historical leaf identity.
    #[tokio::test]
    async fn table_series_schema_evolution_against_pending_leaf_preserves_both_fingerprints() {
        let (_dir, mut persistence) = new_test_persistence().await;
        let id = series_id(&persistence, EntryType::TablePhysicalSeries);

        let tx = persistence.begin_test().await.expect("begin");
        let state = tx.state().expect("state");
        let _ = state
            .store_file_series_from_parquet(id, &parquet_bytes(&[1, 2, 3]), Some("timestamp"))
            .await
            .expect("first append (2-column schema)");

        let _ = state
            .store_file_series_from_parquet(
                id,
                &parquet_bytes_with_extra_column(&[4, 5, 6]),
                Some("timestamp"),
            )
            .await
            .expect("additive schema evolution must be accepted before commit");

        let pending = state.query_records(id).await.expect("query pending");
        assert_eq!(pending.len(), 2);
        assert_ne!(
            pending[0].series_schema_fingerprint, pending[1].series_schema_fingerprint,
            "each historical table leaf retains its own schema fingerprint"
        );
        tx.commit_test().await.expect("commit");
    }

    /// Schema evolution remains valid when the earlier table leaf has already
    /// committed in a prior transaction.
    #[tokio::test]
    async fn table_series_schema_evolution_against_committed_leaf_preserves_both_fingerprints() {
        let (_dir, mut persistence) = new_test_persistence().await;
        let id = series_id(&persistence, EntryType::TablePhysicalSeries);

        let tx1 = persistence.begin_test().await.expect("begin 1");
        {
            let state = tx1.state().expect("state 1");
            let _ = state
                .store_file_series_from_parquet(id, &parquet_bytes(&[1, 2, 3]), Some("timestamp"))
                .await
                .expect("first append (2-column schema)");
        }
        tx1.commit_test().await.expect("commit 1");

        let tx2 = persistence.begin_test().await.expect("begin 2");
        let state2 = tx2.state().expect("state 2");
        let _ = state2
            .store_file_series_from_parquet(
                id,
                &parquet_bytes_with_extra_column(&[4, 5, 6]),
                Some("timestamp"),
            )
            .await
            .expect("additive schema evolution must be accepted after commit");
        let committed = state2
            .query_records(id)
            .await
            .expect("query committed and pending");
        assert_eq!(committed.len(), 2);
        assert_ne!(
            committed[0].series_schema_fingerprint, committed[1].series_schema_fingerprint,
            "the committed and new leaves retain distinct schema fingerprints"
        );
    }
}
