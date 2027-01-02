// SPDX-FileCopyrightText: 2025 Caspar Water Company
//
// SPDX-License-Identifier: Apache-2.0

use crate::EntryType;
use crate::error::Result;
use crate::node::{FileID, Node};
use crate::transaction_guard::TransactionState;
use async_trait::async_trait;
use bytes::Bytes;
use std::ops::Range;
use std::path::Path;
use std::pin::Pin;
use std::sync::Arc;

/// Information about a specific version of a file
#[derive(Debug, Clone)]
pub struct FileVersionInfo {
    /// Version number (monotonically increasing)
    pub version: u64,
    /// Timestamp when this version was created (Unix microseconds)
    pub timestamp: i64,
    /// Size of the file content in bytes
    pub size: u64,
    /// BLAKE3 hash of the content (for integrity checking)
    pub blake3: Option<String>,
    /// Entry type for this version
    pub entry_type: EntryType,
    /// Extended metadata for this version
    pub extended_metadata: Option<crate::VersionMetadata>,
    /// This record's rank among the listed records of its file that share
    /// its version number; see [`RecordName`]. Zero unless the file repeats
    /// a version number.
    pub occurrence: u32,
}

/// Translate verified logical membership to records in one open generation.
/// Rebuild a stale mapping once, in live order, even if several leaves moved.
pub struct TableLeafResolver {
    persistence: Arc<dyn PersistenceLayer>,
    id: FileID,
    coherence: Arc<crate::CoherenceState>,
    generation: u64,
    live: tokio::sync::OnceCell<Vec<FileVersionInfo>>,
}

impl TableLeafResolver {
    pub fn new(persistence: Arc<dyn PersistenceLayer>, id: FileID) -> Result<Self> {
        let coherence = persistence.coherence_state().ok_or_else(|| {
            crate::Error::Other(format!(
                "resolving table leaves requires a pinned snapshot for {id}"
            ))
        })?;
        Ok(Self {
            persistence,
            id,
            generation: coherence.generation(),
            coherence,
            live: tokio::sync::OnceCell::new(),
        })
    }

    pub async fn resolve(
        &self,
        position: usize,
        hash: &str,
        hint: RecordName,
    ) -> Result<FileVersionInfo> {
        let matches = |info: &FileVersionInfo| {
            info.entry_type == EntryType::TablePhysicalSeries
                && info
                    .extended_metadata
                    .as_ref()
                    .is_some_and(|m| m.logical_leaf_hash.as_deref() == Some(hash))
        };
        let _query = self.coherence.begin_query(self.generation)?;
        if self.live.get().is_none()
            && let Some(info) = self.persistence.file_version_info(self.id, hint).await?
            && matches(&info)
        {
            self.coherence.ensure_generation(self.generation)?;
            return Ok(info);
        }
        let live = self
            .live
            .get_or_try_init(|| async {
                log::info!(
                    "Rebuilding {}: record {hint} no longer supplies leaf {position}",
                    self.id
                );
                self.persistence.list_file_versions(self.id).await
            })
            .await?;
        self.coherence.ensure_generation(self.generation)?;
        live.get(position)
            .filter(|info| matches(info))
            .cloned()
            .ok_or_else(|| {
                crate::Error::Other(format!(
                    "live table {} disagrees with committed leaf {position} ({hash})",
                    self.id
                ))
            })
    }
}

impl FileVersionInfo {
    #[must_use]
    pub fn event_times(&self) -> (Option<i64>, Option<i64>) {
        self.extended_metadata
            .as_ref()
            .map_or((None, None), |m| (m.min_event_time, m.max_event_time))
    }

    #[must_use]
    pub fn attributes(&self) -> Option<&crate::LogicalAttributes> {
        self.extended_metadata.as_ref()?.attributes.as_ref()
    }

    /// The name a read uses to address this record.
    #[must_use]
    pub fn record_name(&self) -> RecordName {
        RecordName {
            version: self.version,
            occurrence: self.occurrence,
        }
    }

    /// Distinguishes the key of an artifact derived from this record (a
    /// sidecar, a source identity) from those of other records with the
    /// same version number. Empty for the first occurrence, so keys of
    /// unrepeated records do not change.
    #[must_use]
    pub fn occurrence_suffix(&self) -> String {
        match self.occurrence {
            0 => String::new(),
            n => format!("_{n}"),
        }
    }
}

/// Names one live record of a file. A file can hold several live records
/// with the same version number (an imported history can repeat one); they
/// are told apart by their rank among the file's records with that number,
/// ordered by creation timestamp and then content hash ([`rank_records`]).
/// Records equal in all three hold the same bytes. Written `N` for the first
/// record of version `N` and `N_k` for the others. `_` is a character
/// object-store paths and URLs carry without percent-encoding.
#[derive(
    Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord, serde::Serialize, serde::Deserialize,
)]
pub struct RecordName {
    pub version: u64,
    pub occurrence: u32,
}

impl RecordName {
    /// The first record of a version number, which is its only record unless
    /// the file repeats the number.
    #[must_use]
    pub const fn first(version: u64) -> Self {
        Self {
            version,
            occurrence: 0,
        }
    }
}

impl std::fmt::Display for RecordName {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self.occurrence {
            0 => write!(f, "{}", self.version),
            k => write!(f, "{}_{k}", self.version),
        }
    }
}

impl std::str::FromStr for RecordName {
    type Err = String;

    fn from_str(s: &str) -> std::result::Result<Self, String> {
        let invalid = || format!("invalid record name {s:?}");
        let (version, occurrence) = match s.split_once('_') {
            Some((version, occurrence)) => (version, occurrence.parse().map_err(|_| invalid())?),
            None => (s, 0),
        };
        Ok(Self {
            version: version.parse().map_err(|_| invalid())?,
            occurrence,
        })
    }
}

/// Order records that share a version number by creation timestamp and then
/// content hash: the order [`RecordName::occurrence`] counts in. The order does
/// not depend on listing or query order, and a record added later ranks after
/// the existing ones.
pub fn rank_records<T>(records: &mut [T], key: impl Fn(&T) -> (i64, Option<&str>)) {
    records.sort_by(|a, b| key(a).cmp(&key(b)));
}

/// Set each listed record's occurrence. Backends call this on every listing
/// of one file's live records.
pub fn number_occurrences(versions: &mut [FileVersionInfo]) {
    let mut order: Vec<usize> = (0..versions.len()).collect();
    order.sort_by(|&a, &b| {
        let key = |v: &FileVersionInfo| (v.version, v.timestamp, v.blake3.clone());
        key(&versions[a]).cmp(&key(&versions[b]))
    });
    let mut previous = None;
    let mut rank = 0;
    for index in order {
        let version = versions[index].version;
        rank = if previous == Some(version) {
            rank + 1
        } else {
            0
        };
        previous = Some(version);
        versions[index].occurrence = rank;
    }
}

/// The record `name` names among `candidates`, the records carrying its
/// version number.
pub fn select_record<T>(
    name: RecordName,
    candidates: impl IntoIterator<Item = T>,
    key: impl Fn(&T) -> (i64, Option<&str>),
) -> Option<T> {
    let mut candidates: Vec<T> = candidates.into_iter().collect();
    rank_records(&mut candidates, key);
    candidates.into_iter().nth(name.occurrence as usize)
}

/// One request's resolved immutable file version.
///
/// Resolution may load inline bytes, but external content remains unopened
/// until a consuming body operation. Callers should keep the handle
/// request-scoped. Transactional backends must reject new open/range operations
/// after their transaction closes.
#[async_trait]
pub trait ResolvedFileVersion: Send + Sync {
    fn info(&self) -> &FileVersionInfo;

    async fn open(self: Box<Self>) -> Result<Pin<Box<dyn crate::AsyncReadSeek>>>;

    async fn read_range(self: Box<Self>, range: Range<u64>) -> Result<Bytes>;
}

struct DeferredFileVersion<'a, P: PersistenceLayer + ?Sized> {
    persistence: &'a P,
    id: FileID,
    info: FileVersionInfo,
}

#[async_trait]
impl<P: PersistenceLayer + ?Sized> ResolvedFileVersion for DeferredFileVersion<'_, P> {
    fn info(&self) -> &FileVersionInfo {
        &self.info
    }

    async fn open(self: Box<Self>) -> Result<Pin<Box<dyn crate::AsyncReadSeek>>> {
        if let Some(coherence) = self.persistence.coherence_state() {
            coherence.ensure_open()?;
        }
        self.persistence
            .open_file_version(self.id, self.info.record_name())
            .await
    }

    async fn read_range(self: Box<Self>, range: Range<u64>) -> Result<Bytes> {
        if let Some(coherence) = self.persistence.coherence_state() {
            coherence.ensure_open()?;
        }
        self.persistence
            .read_file_version_range(self.id, self.info.record_name(), range)
            .await
    }
}

/// Validate and clamp a logical file-version range.
///
/// The end offset is clamped to the content size. An empty range is accepted
/// only at or before EOF; a start beyond EOF or a reversed range is rejected.
pub fn validate_file_version_range(range: Range<u64>, size: u64) -> Result<Range<usize>> {
    if range.start > range.end
        || range.start > size
        || (range.start == size && range.end > range.start)
    {
        return Err(crate::Error::invalid_range(range.start, range.end, size));
    }

    let end = range.end.min(size);
    let start = usize::try_from(range.start)
        .map_err(|_| crate::Error::invalid_range(range.start, range.end, size))?;
    let end = usize::try_from(end)
        .map_err(|_| crate::Error::invalid_range(range.start, range.end, size))?;
    Ok(start..end)
}

/// Pure persistence layer - no caching, no NodeRef management
#[allow(clippy::double_must_use)]
#[async_trait]
pub trait PersistenceLayer: Send + Sync {
    /// Downcast support for accessing concrete implementation methods
    fn as_any(&self) -> &dyn std::any::Any;

    /// Get the transaction state for this persistence layer
    ///
    /// This allows transaction guards to be created from the persistence layer
    fn transaction_state(&self) -> Arc<TransactionState>;

    /// Shared lifecycle and mutation generation for transaction-scoped
    /// persistence. Backends without transactional cache coherence may return
    /// `None`.
    fn coherence_state(&self) -> Option<Arc<crate::CoherenceState>> {
        None
    }

    /// Get the pond UUID for this persistence layer.
    /// Returns the real pond UUID for OpLog-backed ponds, or a well-known
    /// placeholder for memory/hostmount persistence.
    fn pond_uuid(&self) -> uuid7::Uuid {
        crate::local_pond_uuid()
    }

    async fn load_node(&self, file_id: FileID) -> Result<Node>;

    async fn store_node(&self, node: &Node) -> Result<()>;

    async fn create_file_node(&self, file_id: FileID) -> Result<Node>;

    async fn create_directory_node(&self, id: FileID) -> Result<Node>;

    /// Initialize an empty root directory for a *foreign* pond_id, so a
    /// cross-pond import can rebuild its tree before any rows exist.  The
    /// default is a no-op for persistence layers that have no notion of
    /// foreign ponds (memory, hostmount).
    async fn initialize_foreign_root(&self, _pond_id: uuid7::Uuid) -> Result<()> {
        Ok(())
    }

    /// Create a symlink node pointing at `target`.
    ///
    /// `mtime` sets the node's timestamp explicitly, in microseconds since the
    /// Unix epoch; `None` means now.  Replication passes the source's value so
    /// a mirrored node keeps the time it was originally written rather than
    /// claiming to have been modified at pull time.
    async fn create_symlink_node(
        &self,
        id: FileID,
        target: &Path,
        mtime: Option<i64>,
    ) -> Result<Node>;

    /// Create a dynamic node from its factory type and config.
    ///
    /// `mtime` behaves as in [`create_symlink_node`].
    ///
    /// [`create_symlink_node`]: PersistenceLayer::create_symlink_node
    async fn create_dynamic_node(
        &self,
        id: FileID,
        factory_type: &str,
        config_content: Vec<u8>,
        mtime: Option<i64>,
    ) -> Result<Node>;

    async fn get_dynamic_node_config(&self, id: FileID) -> Result<Option<(String, Vec<u8>)>>; // (factory_type, config)

    async fn update_dynamic_node_config(
        &self,
        id: FileID,
        factory_type: &str,
        config_content: Vec<u8>,
    ) -> Result<()>;

    /// Get consolidated metadata for a node
    /// Requires both node_id and part_id for efficient querying
    async fn metadata(&self, id: FileID) -> Result<crate::NodeMetadata>;

    /// List all versions of a file, returning metadata for each version
    /// Returns versions in chronological order (oldest to newest)
    async fn list_file_versions(&self, id: FileID) -> Result<Vec<FileVersionInfo>>;

    /// Candidates for the greatest live version with nonzero size. Backends
    /// may omit older versions, but must preserve listing order and occurrence
    /// numbers for every record at the winning version, including pending writes.
    async fn latest_version_candidates(&self, id: FileID) -> Result<Vec<FileVersionInfo>> {
        self.list_file_versions(id).await
    }

    /// List the versions of several files, in the order of `ids`.
    ///
    /// Equivalent to calling [`Self::list_file_versions`] for each id.
    /// Backends whose per-call cost is a query should override this to share
    /// one query across files of the same partition.
    async fn list_files_versions(&self, ids: &[FileID]) -> Result<Vec<Vec<FileVersionInfo>>> {
        let mut listed = Vec::with_capacity(ids.len());
        for id in ids {
            listed.push(self.list_file_versions(*id).await?);
        }
        Ok(listed)
    }

    /// Stable identity of the complete readable persistence snapshot.
    ///
    /// Equal identities must mean every node, version, and directory entry
    /// visible through this layer is unchanged. Backends that cannot provide
    /// that guarantee return `None`; callers must then inspect their inputs
    /// conservatively.
    async fn snapshot_identity(&self) -> Result<Option<String>> {
        Ok(None)
    }

    /// Point-read metadata for one exact immutable file version.
    ///
    /// Backends should override this when they can avoid enumerating retained
    /// history. The default preserves compatibility but is not suitable for
    /// history-independent query execution.
    async fn file_version_info(
        &self,
        id: FileID,
        record: RecordName,
    ) -> Result<Option<FileVersionInfo>> {
        Ok(self
            .list_file_versions(id)
            .await?
            .into_iter()
            .find(|info| info.record_name() == record))
    }

    /// Resolve metadata and body access for one exact version.
    ///
    /// The default defers body access to the existing read methods. Backends
    /// may retain a resolved record for this request to avoid looking it up
    /// again. Resolution may read inline content; metadata-only callers should
    /// use [`Self::file_version_info`] instead.
    async fn resolve_file_version(
        &self,
        id: FileID,
        record: RecordName,
    ) -> Result<Option<Box<dyn ResolvedFileVersion + '_>>> {
        if let Some(coherence) = self.coherence_state() {
            coherence.ensure_open()?;
        }
        let Some(info) = self.file_version_info(id, record).await? else {
            return Ok(None);
        };
        Ok(Some(Box::new(DeferredFileVersion {
            persistence: self,
            id,
            info,
        })))
    }

    /// Read the content of one record of a file.
    async fn read_file_version(&self, id: FileID, record: RecordName) -> Result<Vec<u8>>;

    /// Open a streaming, seekable reader for one record of a file.
    async fn open_file_version(
        &self,
        id: FileID,
        record: RecordName,
    ) -> Result<Pin<Box<dyn crate::AsyncReadSeek>>>;

    /// Read a byte range from a specific logical file version.
    ///
    /// Implementations must avoid materializing the complete version when the
    /// backend supports random access.
    async fn read_file_version_range(
        &self,
        id: FileID,
        record: RecordName,
        range: Range<u64>,
    ) -> Result<Bytes>;

    /// Set extended attributes on an existing node
    /// This should modify the pending version of the node in the current transaction
    async fn set_extended_attributes(
        &self,
        id: FileID,
        attributes: crate::LogicalAttributes,
    ) -> Result<()>;
}

#[cfg(test)]
mod tests {
    use super::{PersistenceLayer, validate_file_version_range};
    use crate::Error;

    #[test]
    fn record_names_round_trip_through_their_written_form() {
        for (text, name) in [
            ("7", crate::RecordName::first(7)),
            (
                "7_2",
                crate::RecordName {
                    version: 7,
                    occurrence: 2,
                },
            ),
        ] {
            assert_eq!(text.parse::<crate::RecordName>().unwrap(), name);
            assert_eq!(name.to_string(), text);
        }
        for invalid in ["", "x", "7_", "7_x", "_1", "7~2"] {
            assert!(invalid.parse::<crate::RecordName>().is_err(), "{invalid}");
        }
    }

    #[test]
    fn occurrences_rank_records_sharing_a_number_independently_of_listing_order() {
        let record = |version, timestamp, hash: &str| super::FileVersionInfo {
            version,
            timestamp,
            size: 1,
            blake3: Some(hash.into()),
            entry_type: crate::EntryType::FilePhysicalSeries,
            extended_metadata: None,
            occurrence: 9,
        };
        let listed = [
            record(1, 5, "a"),
            record(2, 7, "b"),
            record(2, 3, "c"),
            record(2, 3, "a"),
        ];
        let ranks = |records: &mut [super::FileVersionInfo]| {
            super::number_occurrences(records);
            let mut ranks: Vec<_> = records
                .iter()
                .map(|r| {
                    (
                        r.version,
                        r.timestamp,
                        r.blake3.clone().unwrap(),
                        r.occurrence,
                    )
                })
                .collect();
            ranks.sort();
            ranks
        };
        let mut forward = listed.clone();
        let mut reversed = listed;
        reversed.reverse();
        assert_eq!(ranks(&mut forward), ranks(&mut reversed));
        assert_eq!(
            ranks(&mut forward).iter().map(|r| r.3).collect::<Vec<_>>(),
            [0, 0, 1, 2]
        );
    }

    #[test]
    fn version_ranges_are_clamped_and_validated() {
        assert_eq!(validate_file_version_range(2..8, 10).unwrap(), 2..8);
        assert_eq!(validate_file_version_range(8..20, 10).unwrap(), 8..10);
        assert_eq!(validate_file_version_range(10..10, 10).unwrap(), 10..10);
        assert_eq!(
            validate_file_version_range(10..11, 10),
            Err(Error::invalid_range(10, 11, 10))
        );
        assert_eq!(
            validate_file_version_range(std::ops::Range { start: 8, end: 7 }, 10,),
            Err(Error::invalid_range(8, 7, 10))
        );
    }

    #[tokio::test]
    async fn records_sharing_a_version_number_read_by_name() {
        let persistence = crate::MemoryPersistence::default();
        let id = crate::FileID::new_in_partition(
            crate::FileID::root().part_id(),
            crate::EntryType::FilePhysicalVersion,
            crate::local_pond_uuid(),
        );
        for content in [b"first".to_vec(), b"second".to_vec()] {
            persistence
                .store_file_version(id, 1, content)
                .await
                .expect("store");
        }
        let records = persistence.list_file_versions(id).await.expect("list");
        let mut read = std::collections::BTreeMap::new();
        for record in &records {
            let content = persistence
                .read_file_version(id, record.record_name())
                .await
                .expect("read");
            _ = read.insert(record.occurrence, content);
        }
        assert_eq!(read.keys().copied().collect::<Vec<_>>(), [0, 1]);
        let mut contents: Vec<_> = read.values().cloned().collect();
        contents.sort();
        assert_eq!(contents, [b"first".to_vec(), b"second".to_vec()]);
        assert_eq!(
            persistence
                .read_file_version(id, crate::RecordName::first(1))
                .await
                .expect("first"),
            read[&0]
        );
    }

    #[tokio::test]
    async fn resolved_versions_defer_body_and_reject_closed_context() {
        let persistence = crate::MemoryPersistence::default();
        let id = crate::FileID::new_in_partition(
            crate::FileID::root().part_id(),
            crate::EntryType::FilePhysicalVersion,
            crate::local_pond_uuid(),
        );
        persistence
            .store_file_version(id, 1, b"0123456789".to_vec())
            .await
            .expect("store");
        persistence.reset_metrics();
        let resolved = persistence
            .resolve_file_version(id, crate::RecordName::first(1))
            .await
            .expect("resolve")
            .unwrap();
        assert_eq!(resolved.info().size, 10);
        assert_eq!(
            persistence.metrics().bytes_read,
            0,
            "default resolution must defer content"
        );
        assert_eq!(
            resolved.read_range(2..5).await.expect("range").as_ref(),
            b"234"
        );
        assert_eq!(persistence.metrics().range_reads, 1);
        assert_eq!(persistence.metrics().bytes_read, 3);

        let ranged = persistence
            .resolve_file_version(id, crate::RecordName::first(1))
            .await
            .expect("range handle")
            .unwrap();
        let streamed = persistence
            .resolve_file_version(id, crate::RecordName::first(1))
            .await
            .expect("stream handle")
            .unwrap();
        persistence.coherence_state().expect("coherence").close();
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
            persistence
                .resolve_file_version(id, crate::RecordName::first(1))
                .await
                .err()
                .expect("closed resolution")
                .to_string()
                .contains("closed")
        );
        assert_eq!(
            persistence.metrics().bytes_read,
            3,
            "closed handles must not read content"
        );
    }
}
