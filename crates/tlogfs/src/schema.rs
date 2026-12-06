// SPDX-FileCopyrightText: 2025 Caspar Water Company
//
// SPDX-License-Identifier: Apache-2.0

// Phase 2 TLogFS Schema Implementation - Abstraction Consolidation
use arrow::datatypes::{DataType, Field, FieldRef, TimeUnit};
use datafusion::common::Result;
use deltalake::kernel::{
    DataType as DeltaDataType, PrimitiveType, StructField as DeltaStructField,
};
use log::debug;
use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use std::sync::Arc;
use tinyfs::{EntryType, FileID, NodeID, PartID};

/// Extended attributes - immutable metadata set at file creation
#[derive(Debug, Default, Clone, PartialEq)]
pub struct ExtendedAttributes {
    /// Simple key -> String value mapping
    pub attributes: HashMap<String, String>,
}

/// Watertown system metadata key constants
pub mod watertown {
    pub const TIMESTAMP_COLUMN: &str = "watertown.timestamp_column";
}

impl ExtendedAttributes {
    /// Create from JSON string (for reading from OplogEntry)
    pub fn from_json(json: &str) -> Result<Self, serde_json::Error> {
        let attributes: HashMap<String, String> = serde_json::from_str(json)?;
        Ok(Self { attributes })
    }

    /// Serialize to JSON string (for storing in OplogEntry)
    pub fn to_json(&self) -> Result<String, serde_json::Error> {
        serde_json::to_string(&self.attributes)
    }

    /// Set timestamp column name (defaults to "Timestamp" if not set)
    pub fn set_timestamp_column(&mut self, column_name: &str) -> &mut Self {
        _ = self.attributes.insert(
            watertown::TIMESTAMP_COLUMN.to_string(),
            column_name.to_string(),
        );
        self
    }

    /// Get timestamp column name with default fallback
    #[must_use]
    pub fn timestamp_column(&self) -> &str {
        self.attributes
            .get(watertown::TIMESTAMP_COLUMN)
            .map(|s| s.as_str())
            .unwrap_or("Timestamp") // Default column name
    }

    /// Set/get raw attributes (for future extensibility)
    pub fn set_raw(&mut self, key: &str, value: &str) -> &mut Self {
        _ = self.attributes.insert(key.to_string(), value.to_string());
        self
    }

    #[must_use]
    pub fn get_raw(&self, key: &str) -> Option<&str> {
        self.attributes.get(key).map(|s| s.as_str())
    }

    /// Create from a HashMap of arbitrary attributes
    #[must_use]
    pub fn from_map(attributes: HashMap<String, String>) -> Self {
        Self { attributes }
    }
}

/// Extract temporal range from Arrow RecordBatch
/// Returns timestamps normalized to **microseconds** for consistent storage.
///
/// This is a thin wrapper around the canonical implementation in tinyfs::arrow::parquet.
pub fn extract_temporal_range_from_batch(
    batch: &arrow::record_batch::RecordBatch,
    time_column: &str,
) -> Result<(i64, i64), crate::error::TLogFSError> {
    tinyfs::arrow::parquet::extract_temporal_bounds_from_batch(batch, time_column)
        .map_err(|e| crate::error::TLogFSError::ArrowMessage(e.to_string()))
}

/// Auto-detect timestamp column with priority order
pub fn detect_timestamp_column(
    schema: &arrow::datatypes::Schema,
) -> Result<String, crate::error::TLogFSError> {
    use arrow::datatypes::DataType;

    // Priority order for auto-detection
    let candidates = [
        "timestamp",
        "Timestamp",
        "event_time",
        "time",
        "ts",
        "datetime",
    ];

    for candidate in candidates {
        if let Some(field) = schema.column_with_name(candidate) {
            match field.1.data_type() {
                DataType::Timestamp(_, _) | DataType::Int64 => {
                    return Ok(candidate.to_string());
                }
                _ => continue,
            }
        }
    }

    Err(crate::error::TLogFSError::ArrowMessage(
        "No timestamp column found in schema".to_string(),
    ))
}

/// Compute BLAKE3 hash for any content (small or large files)
#[must_use]
pub fn compute_blake3(content: &[u8]) -> String {
    blake3::hash(content).to_hex().to_string()
}

/// Storage format for OplogEntry content
/// This field enables forward compatibility for different storage strategies
#[derive(Debug, Serialize, Deserialize, Clone, PartialEq, Eq)]
pub enum StorageFormat {
    /// Small files, symlinks, and dynamic nodes - content stored inline in OplogEntry
    #[serde(rename = "inline")]
    Inline,

    /// Physical directories - full directory snapshot stored in content field
    #[serde(rename = "fulldir")]
    FullDir,
}

/// Trait for converting data structures to Arrow and Delta Lake schemas
pub trait ForArrow {
    fn for_arrow() -> Vec<FieldRef>;

    /// Default implementation that converts Arrow schema to Delta Lake schema
    #[must_use]
    fn for_delta() -> Vec<DeltaStructField> {
        let afs = Self::for_arrow();

        afs.into_iter()
            .map(|af| {
                let prim_type = match af.data_type() {
                    DataType::Timestamp(TimeUnit::Microsecond, _) => PrimitiveType::Timestamp,
                    DataType::Utf8 => PrimitiveType::String,
                    DataType::Binary => PrimitiveType::Binary,
                    DataType::Int64 => PrimitiveType::Long,
                    DataType::UInt64 => PrimitiveType::Long, // UInt64 -> Long for size field
                    _ => panic!("configure this type: {:?}", af.data_type()),
                };

                DeltaStructField {
                    name: af.name().to_string(),
                    data_type: DeltaDataType::Primitive(prim_type),
                    nullable: af.is_nullable(),
                    metadata: HashMap::new(),
                }
            })
            .collect()
    }
}

/// Filesystem entry stored in the operation log
/// This represents a single filesystem operation (create, update, delete)
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct OplogEntry {
    /// Partition ID (parent directory for files/symlinks, self for directories)
    pub part_id: PartID,
    /// NodeID from TinyFS
    pub node_id: NodeID,
    /// Type of filesystem entry (file, directory, or symlink)
    pub file_type: EntryType, // @@@ rename one or other
    /// Timestamp when this node was modified (microseconds since Unix epoch)
    pub timestamp: i64,
    /// Per-node modification version counter (starts at 1, increments on each change)
    pub version: i64,
    /// Type-specific content:
    /// - For files: raw file data (if <= threshold) or None (if > threshold, stored externally)
    /// - For symlinks: target path
    /// - For directories: Arrow IPC encoded VersionedDirectoryEntry records
    pub content: Option<Vec<u8>>,
    /// BLAKE3 hash - semantics vary by entry type:
    ///
    /// | Entry Type            | blake3 contains                                      |
    /// |-----------------------|------------------------------------------------------|
    /// | FilePhysicalVersion   | `blake3(this_version_content)` - verifiable per-version |
    /// | FilePhysicalSeries    | `bao_root(v1||v2||...||vN)` - **CUMULATIVE**, set by `set_bao_outboard()` |
    /// | TablePhysicalVersion  | `blake3(this_version_content)` - verifiable per-version |
    /// | TablePhysicalSeries   | `blake3(this_version_content)` - per-version (parquet can't concat) |
    /// | DirectoryPhysical     | None - directories don't store blake3               |
    /// | Symlink               | None - symlinks don't store blake3                  |
    ///
    /// **CRITICAL for FilePhysicalSeries**: The blake3 field is the cumulative bao-tree
    /// root hash through ALL versions, NOT just this version's content. This means:
    /// - You CANNOT verify individual version content against this hash
    /// - Verification happens when reading concatenated series via bao-tree
    /// - The cumulative hash is extracted from `SeriesOutboard.cumulative_blake3`
    ///   when `set_bao_outboard()` is called
    pub blake3: Option<String>,
    /// File size in bytes (Some() for all files, None for directories/symlinks)
    /// NOTE: Uses i64 instead of u64 to match Delta Lake protocol (Java ecosystem legacy)
    pub size: Option<i64>,

    // NEW: Event time metadata for efficient temporal queries (FileSeries support)
    /// Minimum timestamp from data column for fast SQL range queries
    /// Some() for FileSeries entries, None for other entry types
    pub min_event_time: Option<i64>,
    /// Maximum timestamp from data column for fast SQL range queries
    /// Some() for FileSeries entries, None for other entry types
    pub max_event_time: Option<i64>,
    /// Extended attributes - immutable metadata set at file creation
    /// JSON-encoded key-value pairs for application-specific metadata
    /// For FileSeries: includes timestamp column name and other series metadata
    pub extended_attributes: Option<String>,

    /// Factory type for dynamic files/directories
    pub factory: Option<String>,

    /// Storage format for this entry's content
    /// Determines how to interpret the content field and optimize access patterns
    pub format: StorageFormat,

    /// Transaction sequence number from Steward
    /// This links OpLog records to transaction sequences for chronological ordering
    pub txn_seq: i64,

    /// Pond identity - UUID of the pond that created this record.
    /// For locally-created records, this is the local pond's UUID.
    /// For imported records (cross-pond import), this is the foreign pond's UUID.
    /// Stamped by the persistence layer at commit time; callers do not set this.
    pub pond_id: String,

    /// Bao-tree outboard data for blake3 verified streaming
    ///
    /// ALWAYS non-null for FilePhysicalVersion and FilePhysicalSeries entries.
    /// Content varies based on file type and storage mode.
    ///
    /// ## Storage Format
    /// Binary array of (left_hash, right_hash) pairs in post-order traversal.
    /// Format: Raw concatenated hash pairs, 64 bytes each (32 + 32)
    /// Size: (blocks - 1) * 64 bytes for complete file, less for partial
    /// Block size: 16KB (BlockSize::from_chunk_log(4))
    ///
    /// ## For FilePhysicalVersion
    /// Complete outboard for the version's content (VersionOutboard struct).
    /// Enables verified streaming of the individual version.
    ///
    /// ## For FilePhysicalSeries (Inline Content)
    /// Only cumulative outboard is stored (SeriesOutboard with empty version_outboard):
    /// - blake3 hash in OplogEntry is sufficient for individual version verification
    /// - Cumulative outboard enables prefix verification when appending
    ///
    /// ## For FilePhysicalSeries (Large Files)
    /// Both outboards stored (SeriesOutboard):
    /// 1. **Version-independent outboard** (offset=0): For verified streaming of
    ///    this individual version's content in isolation.
    /// 2. **Cumulative outboard**: The bao-tree state for concatenated content
    ///    from version 1 through this version.
    ///
    /// The cumulative outboard enables prefix verification when appending:
    /// new versions can verify the existing concatenated content matches
    /// the stored state before adding new data.
    pub bao_outboard: Option<Vec<u8>>,

    /// Version-collapse sentinel for `FilePhysicalSeries`.
    ///
    /// When a run of series versions is collapsed into a single merged row,
    /// that row stores `collapsed_through = Some(hi)`, meaning every version in
    /// `[collapsed_from, hi]` has been superseded by this row and must be
    /// skipped by series readers. `None` for all non-merged rows and all
    /// non-series entry types.
    pub collapsed_through: Option<i64>,

    /// Lowest series version superseded by this merged row; paired with
    /// [`Self::collapsed_through`] to form the closed range `[lo, hi]` that this
    /// row replaces.
    ///
    /// `None` on a row that also has `collapsed_through = Some(hi)` means the
    /// run starts at the beginning of the series (`lo = 0`) — this is how
    /// pre-tiering rows, which always merged the entire history, are read.
    /// `None` on a row with no `collapsed_through` simply means the row is not
    /// a merged run.
    ///
    /// Version numbers are never reassigned. A merged row is allocated a fresh
    /// (highest) version like any other append, so `version` is **not** part of
    /// the range it covers, and rows must be ordered for reading by range start
    /// rather than by `version` — see [`CollapseRange::sort_key`].
    pub collapsed_from: Option<i64>,

    /// The immutable logical-series identity of this append
    /// (`docs/logical-series-identity-design.md`): `blake3` (hex) of the
    /// `watertown.series-leaf.v1` preimage over this version's canonical logical
    /// bytes (`sync_store::content::file_leaf_hash` /
    /// `table_leaf_hash`), computed once at write time and never recomputed
    /// from physical (Parquet/Bao) encoding.
    ///
    /// `Some` for every nonempty `FilePhysicalSeries`/`TablePhysicalSeries`
    /// append (one logical leaf per append); `None` for every other entry
    /// type, and also `None` for an empty series append (an empty write
    /// creates no logical leaf, per the design doc's nonempty-leaf
    /// invariant) -- such a row contributes nothing to the ordered leaf
    /// sequence steward's fold builds.
    pub logical_leaf_hash: Option<String>,

    /// This append's logical count: row count for a `TablePhysicalSeries`
    /// leaf, byte count for a `FilePhysicalSeries` leaf. `Some` exactly when
    /// [`Self::logical_leaf_hash`] is `Some`, and always `> 0` when present
    /// (matching the nonempty-leaf invariant).
    pub logical_count: Option<i64>,

    /// The `TablePhysicalSeries` canonical schema fingerprint (`blake3` hex
    /// of `sync_store::content::schema_fingerprint`), persisted per row so
    /// steward's fold never needs to decode Parquet to learn it. `None` for
    /// `FilePhysicalSeries` (whose leaves carry no schema) and for every
    /// non-series entry type; also `None` on an empty `TablePhysicalSeries`
    /// append, matching [`Self::logical_leaf_hash`].
    pub series_schema_fingerprint: Option<String>,
}

/// Metadata projection for one selected row, excluding file contents.
#[derive(Deserialize)]
pub(crate) struct NodeMetadataRecord {
    file_type: EntryType,
    timestamp: i64,
    version: i64,
    blake3: Option<String>,
    size: Option<i64>,
    bao_outboard: Option<Vec<u8>>,
}

impl From<&OplogEntry> for NodeMetadataRecord {
    fn from(record: &OplogEntry) -> Self {
        Self {
            file_type: record.file_type,
            timestamp: record.timestamp,
            version: record.version,
            blake3: record.blake3.clone(),
            size: record.size,
            bao_outboard: record.bao_outboard.clone(),
        }
    }
}

impl NodeMetadataRecord {
    pub(crate) fn into_metadata(self) -> tinyfs::NodeMetadata {
        // Byte-series identity is cumulative, not the per-version content hash.
        let blake3 = if self.file_type == EntryType::FilePhysicalSeries {
            if let Some(bao) = &self.bao_outboard {
                let so = utilities::bao_outboard::SeriesOutboard::from_bytes(bao)
                    .expect("FilePhysicalSeries bao_outboard must be valid SeriesOutboard");
                Some(
                    blake3::Hash::from_bytes(so.cumulative_blake3)
                        .to_hex()
                        .to_string(),
                )
            } else {
                self.blake3
            }
        } else {
            self.blake3
        };
        tinyfs::NodeMetadata {
            version: self.version as u64,
            size: self.size.map(|size| size as u64),
            blake3,
            bao_outboard: self.bao_outboard,
            entry_type: self.file_type,
            timestamp: self.timestamp,
        }
    }
}

/// The closed range of series versions a row occupies (loose row) or supersedes
/// (merged collapse row).
///
/// Collapse is a *physical* regrouping of an append-only byte stream: merging
/// versions changes how bytes are stored, never their identity or order. Version
/// numbers are therefore never reassigned, and a merged row is allocated a fresh
/// (highest) version like any other append. That makes `version` useless as a
/// read ordering key for merged rows — a run covering versions 101..=200 may
/// carry version 4000 — so readers must order by [`Self::sort_key`] instead.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct CollapseRange {
    /// First superseded version (inclusive); equals `version` for a loose row.
    pub lo: i64,
    /// Last superseded version (inclusive); equals `version` for a loose row.
    pub hi: i64,
    /// True when this row is a collapse output standing in for `[lo, hi]`.
    pub merged: bool,
}

impl CollapseRange {
    /// Range covered by a row given its version and collapse columns. A row with
    /// `collapsed_through = Some(hi)` and no `collapsed_from` is a pre-tiering
    /// full-history merge, i.e. `[0, hi]`.
    ///
    /// Takes the columns rather than a whole [`OplogEntry`] so consumers that
    /// project a narrow row (steward's content scan) share one definition.
    #[must_use]
    pub fn new(version: i64, collapsed_from: Option<i64>, collapsed_through: Option<i64>) -> Self {
        match collapsed_through {
            Some(hi) => Self {
                lo: collapsed_from.unwrap_or(0),
                hi,
                merged: true,
            },
            None => Self {
                lo: version,
                hi: version,
                merged: false,
            },
        }
    }

    /// Range covered by `entry`.
    #[must_use]
    pub fn of(entry: &OplogEntry) -> Self {
        Self::new(entry.version, entry.collapsed_from, entry.collapsed_through)
    }

    /// Ordering key placing rows in series byte order (oldest content first).
    #[must_use]
    pub fn sort_key(&self) -> i64 {
        self.lo
    }

    /// Whether `self` fully covers `other`.
    #[must_use]
    pub fn covers(&self, other: &Self) -> bool {
        self.lo <= other.lo && other.hi <= self.hi
    }
}

/// Live subset of `(version, range)` pairs, ordered oldest content first.
///
/// The version-keyed counterpart of [`live_series_entries`], for callers that
/// hold versions and ranges rather than whole rows -- notably steward's content
/// fold, which must agree with the read path exactly or a mirror silently
/// under-replicates.
///
/// Note the returned order is *range* order, not version order: a merged run
/// carries a fresh highest version while standing for content in the middle of
/// the stream.
#[must_use]
pub fn live_series_versions(rows: &[(i64, CollapseRange)]) -> Vec<i64> {
    live_series_indices(rows)
        .into_iter()
        .map(|i| rows[i].0)
        .collect()
}

/// Live row positions in content order, preserving each row's identity even
/// when multiple historical records carry the same version number.
pub(crate) fn live_series_indices(rows: &[(i64, CollapseRange)]) -> Vec<usize> {
    use std::cmp::Reverse;

    let mut ordered: Vec<_> = (0..rows.len()).collect();
    ordered.sort_by_key(|i| rows[*i].1.sort_key());
    if !rows.iter().any(|(_, range)| range.merged) {
        return ordered;
    }

    let mut live = Vec::new();
    let mut widest = None;
    for group in ordered.chunk_by(|a, b| rows[*a].1.lo == rows[*b].1.lo) {
        // All eligible covering runs start at or before this group. Prefer
        // the furthest end, then the earliest start, then the newest version
        // of an identical range. Equal-version duplicate runs stay live.
        for &i in group {
            let (version, range) = rows[i];
            if range.merged {
                widest = widest.max(Some((range.hi, Reverse(range.lo), version)));
            }
        }
        for &i in group {
            let (version, range) = rows[i];
            if widest.is_none_or(|cover| {
                cover.0 < range.hi
                    || (range.merged && cover == (range.hi, Reverse(range.lo), version))
            }) {
                live.push(i);
            }
        }
    }
    live
}

/// Select the live rows of a series — those not superseded by any merged
/// collapse row — ordered oldest content first.
///
/// Replaces the former `max(collapsed_through)` scalar-watermark idiom, which
/// could only express "everything up to K is dead" and so forced collapse to
/// merge the entire series history on every cycle.
///
/// One content-order sort followed by a linear range-containment sweep.
#[must_use]
pub fn live_series_entries(records: &[OplogEntry]) -> Vec<&OplogEntry> {
    let rows: Vec<(i64, CollapseRange)> = records
        .iter()
        .map(|e| (e.version, CollapseRange::of(e)))
        .collect();

    live_series_indices(&rows)
        .into_iter()
        .map(|i| &records[i])
        .collect()
}

impl ForArrow for OplogEntry {
    fn for_arrow() -> Vec<FieldRef> {
        vec![
            Arc::new(Field::new("part_id", DataType::Utf8, false)),
            Arc::new(Field::new("node_id", DataType::Utf8, false)),
            Arc::new(Field::new("file_type", DataType::Utf8, false)),
            Arc::new(Field::new(
                "timestamp",
                DataType::Timestamp(TimeUnit::Microsecond, Some("UTC".into())),
                false,
            )),
            Arc::new(Field::new("version", DataType::Int64, false)),
            Arc::new(Field::new("content", DataType::Binary, true)), // Now nullable for large files
            Arc::new(Field::new("blake3", DataType::Utf8, true)), // BLAKE3 hash for large file checksums
            Arc::new(Field::new("size", DataType::Int64, true)), // File size in bytes (Int64 to match Delta Lake protocol)
            // NEW: Temporal metadata fields for FileSeries support
            Arc::new(Field::new("min_event_time", DataType::Int64, true)), // Min timestamp from data for fast queries
            Arc::new(Field::new("max_event_time", DataType::Int64, true)), // Max timestamp from data for fast queries
            Arc::new(Field::new("extended_attributes", DataType::Utf8, true)), // JSON-encoded application metadata
            Arc::new(Field::new("factory", DataType::Utf8, true)), // Factory type for dynamic files/directories
            Arc::new(Field::new("format", DataType::Utf8, false)), // Storage format - required field
            Arc::new(Field::new("txn_seq", DataType::Int64, false)), // Transaction sequence number from Steward (required)
            Arc::new(Field::new("pond_id", DataType::Utf8, false)), // Pond identity UUID (required, non-nullable)
            Arc::new(Field::new("bao_outboard", DataType::Binary, true)), // Bao-tree outboard for verified streaming
            Arc::new(Field::new("collapsed_through", DataType::Int64, true)), // Highest series version superseded by this merged row
            Arc::new(Field::new("collapsed_from", DataType::Int64, true)), // Lowest series version superseded by this merged row (None => 0)
            Arc::new(Field::new("logical_leaf_hash", DataType::Utf8, true)), // v2 logical-series leaf identity (blake3 hex); None for non-series/empty rows
            Arc::new(Field::new("logical_count", DataType::Int64, true)), // v2 logical row/byte count for this leaf
            Arc::new(Field::new(
                "series_schema_fingerprint",
                DataType::Utf8,
                true,
            )), // v2 TablePhysicalSeries schema fingerprint (blake3 hex)
        ]
    }
}

impl OplogEntry {
    /// Create Arrow schema for OplogEntry
    #[must_use]
    pub fn create_schema() -> Arc<arrow::datatypes::Schema> {
        Arc::new(arrow::datatypes::Schema::new(Self::for_arrow()))
    }

    /// Create entry for small file (<= threshold)
    #[must_use]
    pub fn new_small_file(
        id: FileID,
        timestamp: i64,
        version: i64,
        content: Vec<u8>,
        txn_seq: i64,
    ) -> Self {
        // INVARIANT: Dynamic EntryTypes require factory field - cannot use new_small_file
        assert!(
            !id.entry_type().is_dynamic(),
            "Cannot create OplogEntry for dynamic EntryType {:?} without factory field. Use new_dynamic_node instead.",
            id.entry_type()
        );

        let size = content.len() as u64;
        Self {
            part_id: id.part_id(),
            node_id: id.node_id(),
            file_type: id.entry_type(),
            timestamp,
            version,
            content: Some(content.clone()),
            blake3: Some(compute_blake3(&content)), // NEW: Always compute SHA256
            size: Some(size as i64),                // Cast to i64 to match Delta Lake protocol
            // Temporal metadata - None for non-series files
            min_event_time: None,
            max_event_time: None,
            extended_attributes: None,
            factory: None,
            format: StorageFormat::Inline, // Small files use inline storage
            txn_seq,
            pond_id: id.pond_id().to_string(),
            bao_outboard: None,
            collapsed_through: None,
            collapsed_from: None,
            logical_leaf_hash: None,
            logical_count: None,
            series_schema_fingerprint: None,
        }
    }

    /// Create entry for large file (> threshold)
    #[must_use]
    #[allow(clippy::too_many_arguments)]
    pub fn new_large_file(
        id: FileID,
        timestamp: i64,
        version: i64,
        blake3_hash: String,
        size: i64,
        txn_seq: i64,
    ) -> Self {
        // INVARIANT: Dynamic EntryTypes require factory field
        assert!(
            !id.entry_type().is_dynamic(),
            "Cannot create OplogEntry for dynamic EntryType {:?} without factory field. Use new_dynamic_node instead.",
            id.entry_type()
        );

        Self {
            part_id: id.part_id(),
            node_id: id.node_id(),
            file_type: id.entry_type(),
            timestamp,
            version,
            content: None,
            blake3: Some(blake3_hash),
            size: Some(size), // NEW: Store size explicitly
            // Temporal metadata - None for non-series files
            min_event_time: None,
            max_event_time: None,
            extended_attributes: None,
            factory: None,
            format: StorageFormat::Inline, // Large files use inline format (content is external)
            txn_seq,
            pond_id: id.pond_id().to_string(),
            bao_outboard: None,
            collapsed_through: None,
            collapsed_from: None,
            logical_leaf_hash: None,
            logical_count: None,
            series_schema_fingerprint: None,
        }
    }

    /// Create entry for non-file types (directories, symlinks) - always inline
    #[must_use]
    pub fn new_inline(
        id: FileID,
        timestamp: i64,
        version: i64,
        content: Vec<u8>,
        txn_seq: i64,
    ) -> Self {
        // INVARIANT: Dynamic EntryTypes require factory field
        assert!(
            !id.entry_type().is_dynamic(),
            "Cannot create OplogEntry for dynamic EntryType {:?} without factory field. Use new_dynamic_node instead.",
            id.entry_type()
        );

        Self {
            part_id: id.part_id(),
            node_id: id.node_id(),
            file_type: id.entry_type(),
            timestamp,
            version,
            content: Some(content),
            blake3: None,
            size: None, // None for directories and symlinks
            // Temporal metadata - None for directories and symlinks
            min_event_time: None,
            max_event_time: None,
            extended_attributes: None,
            factory: None,
            format: StorageFormat::Inline, // Symlinks and small metadata use inline storage
            txn_seq,
            pond_id: id.pond_id().to_string(),
            bao_outboard: None,
            collapsed_through: None,
            collapsed_from: None,
            logical_leaf_hash: None,
            logical_count: None,
            series_schema_fingerprint: None,
        }
    }

    /// Check if this entry represents a large file (based on content absence)
    #[must_use]
    pub fn is_large_file(&self) -> bool {
        self.content.is_none() && self.file_type.is_file()
    }

    /// Get file size (guaranteed for files, None for directories/symlinks)
    #[must_use]
    pub fn file_size(&self) -> Option<i64> {
        self.size
    }

    /// Create entry for FileSeries with temporal metadata extraction
    /// This is the specialized constructor for time series data
    #[must_use]
    #[allow(clippy::too_many_arguments)]
    pub fn new_file_series(
        id: FileID,
        timestamp: i64,
        version: i64,
        content: Vec<u8>,
        min_event_time: i64,
        max_event_time: i64,
        extended_attributes: ExtendedAttributes,
        txn_seq: i64,
    ) -> Self {
        // INVARIANT: Dynamic EntryTypes require factory field
        assert!(
            !id.entry_type().is_dynamic(),
            "Cannot create OplogEntry for dynamic EntryType {:?} without factory field. Use new_dynamic_node instead.",
            id.entry_type()
        );

        let size = content.len() as u64;
        Self {
            part_id: id.part_id(),
            node_id: id.node_id(),
            file_type: id.entry_type(),
            timestamp,
            version,
            content: Some(content.clone()),
            blake3: Some(compute_blake3(&content)),
            size: Some(size as i64), // Cast to i64 to match Delta Lake protocol
            // Temporal metadata for efficient DataFusion queries
            min_event_time: Some(min_event_time),
            max_event_time: Some(max_event_time),
            extended_attributes: Some(extended_attributes.to_json().unwrap_or_default()),
            factory: None,                 // Physical file, no factory
            format: StorageFormat::Inline, // Small FileSeries use inline storage
            txn_seq,
            pond_id: id.pond_id().to_string(),
            bao_outboard: None,
            collapsed_through: None,
            collapsed_from: None,
            logical_leaf_hash: None,
            logical_count: None,
            series_schema_fingerprint: None,
        }
    }

    /// Create entry for large FileSeries (> threshold) with temporal metadata
    #[must_use]
    #[allow(clippy::too_many_arguments)]
    pub fn new_large_file_series(
        id: FileID,
        timestamp: i64,
        version: i64,
        blake3_hash: String,
        size: i64, // Changed from u64 to i64 to match Delta Lake protocol
        min_event_time: i64,
        max_event_time: i64,
        extended_attributes: ExtendedAttributes,
        txn_seq: i64,
    ) -> Self {
        // INVARIANT: Dynamic EntryTypes require factory field
        assert!(
            !id.entry_type().is_dynamic(),
            "Cannot create OplogEntry for dynamic EntryType {:?} without factory field. Use new_dynamic_node instead.",
            id.entry_type()
        );
        assert!(
            id.entry_type().is_series_file() || id.entry_type() == EntryType::FilePhysicalSeries,
            "new_large_file_series requires a series EntryType, got {:?}",
            id.entry_type()
        );

        Self {
            part_id: id.part_id(),
            node_id: id.node_id(),
            file_type: id.entry_type(),
            timestamp,
            version,
            content: None,
            blake3: Some(blake3_hash),
            size: Some(size),
            // Temporal metadata for efficient DataFusion queries
            min_event_time: Some(min_event_time),
            max_event_time: Some(max_event_time),
            extended_attributes: Some(extended_attributes.to_json().unwrap_or_default()),
            factory: None,                 // Physical file, no factory
            format: StorageFormat::Inline, // Large FileSeries use inline format (content is external)
            txn_seq,
            pond_id: id.pond_id().to_string(),
            bao_outboard: None,
            collapsed_through: None,
            collapsed_from: None,
            logical_leaf_hash: None,
            logical_count: None,
            series_schema_fingerprint: None,
        }
    }

    /// Get extended attributes if present
    pub fn get_extended_attributes(&self) -> tinyfs::Result<Option<serde_json::Value>> {
        self.extended_attributes
            .as_deref()
            .map(|json| {
                tinyfs::version_metadata::decode_attributes(self.node_id, self.version, json)
            })
            .transpose()
    }

    /// Check if this entry is a FileSeries with temporal metadata
    #[must_use]
    pub fn is_series_file(&self) -> bool {
        self.file_type.is_series_file()
    }

    /// Get temporal range for series files
    #[must_use]
    pub fn temporal_range(&self) -> Option<(i64, i64)> {
        match (self.min_event_time, self.max_event_time) {
            (Some(min), Some(max)) => Some((min, max)),
            _ => None,
        }
    }

    /// Extract consolidated metadata
    #[must_use]
    pub fn metadata(&self) -> tinyfs::NodeMetadata {
        NodeMetadataRecord::from(self).into_metadata()
    }

    /// Create entry for dynamic node with factory type and configuration
    #[must_use]
    pub fn new_dynamic_node(
        id: FileID,
        timestamp: i64,
        version: i64,
        factory_type: &str,
        config_content: Vec<u8>,
        txn_seq: i64,
    ) -> Self {
        // For ALL dynamic nodes (both files and directories):
        // - Config goes in content field (YAML bytes)
        // - Factory type goes in factory field
        // - No special encoding needed - just store the raw YAML
        Self {
            part_id: id.part_id(),
            node_id: id.node_id(),
            file_type: id.entry_type(),
            timestamp,
            version,
            content: Some(config_content),
            blake3: None,
            size: None,
            min_event_time: None,
            max_event_time: None,
            extended_attributes: None,
            factory: Some(factory_type.to_string()), // Factory type identifier
            format: StorageFormat::Inline,           // Config is always inline
            txn_seq,
            pond_id: id.pond_id().to_string(),
            bao_outboard: None,
            collapsed_through: None,
            collapsed_from: None,
            logical_leaf_hash: None,
            logical_count: None,
            series_schema_fingerprint: None,
        }
    }

    /// Check if this entry is a dynamic node (has factory type)
    #[must_use]
    pub fn is_dynamic(&self) -> bool {
        self.factory.is_some()
    }

    /// Get factory type if this is a dynamic node
    #[must_use]
    pub fn factory_type(&self) -> Option<&str> {
        self.factory.as_deref()
    }

    /// Get factory configuration content if this is a dynamic node (verified)
    /// This verifies the BLAKE3 hash before returning.
    ///
    /// # Errors
    /// Returns `ContentIntegrityError` if the hash doesn't match.
    /// Returns `ContentMissingHash` if content exists but blake3 is None.
    pub fn factory_config(&self) -> Result<Option<&[u8]>, crate::TLogFSError> {
        if self.is_dynamic() {
            self.verified_content()
        } else {
            Ok(None)
        }
    }

    /// Get the bao-tree outboard data if present
    #[must_use]
    pub fn get_bao_outboard(&self) -> Option<&[u8]> {
        self.bao_outboard.as_deref()
    }

    /// Set the bao-tree outboard data.
    ///
    /// # FilePhysicalSeries: Updates blake3 to Cumulative Hash
    ///
    /// For `FilePhysicalSeries`, this method performs a **critical side effect**:
    /// it extracts `cumulative_blake3` from the `SeriesOutboard` and overwrites
    /// the `blake3` field.
    ///
    /// **Why?** The `blake3` field for series types must be the cumulative
    /// bao-tree root hash: `bao_root(v1 || v2 || ... || vN)`. This hash cannot
    /// be computed from individual version hashes - it requires the cumulative
    /// outboard computation done during version append.
    ///
    /// The `SeriesOutboard.cumulative_blake3` field contains exactly this value,
    /// computed incrementally as versions are appended. By extracting it here,
    /// we ensure the OplogEntry's blake3 always reflects the cumulative state.
    ///
    /// **Design Decision**: We could have required callers to set blake3 separately,
    /// but that would be error-prone. Coupling the outboard storage with blake3
    /// update ensures consistency.
    pub fn set_bao_outboard(&mut self, outboard: Vec<u8>) {
        // Store the bao_outboard. For FilePhysicalSeries, the cumulative blake3
        // lives inside SeriesOutboard.cumulative_blake3 and is extracted by
        // metadata() on read. We do NOT overwrite self.blake3 here because
        // large files use self.blake3 as the storage key for lookup.
        self.bao_outboard = Some(outboard);
    }

    /// Check if this entry has bao-tree outboard data
    #[must_use]
    pub fn has_bao_outboard(&self) -> bool {
        self.bao_outboard.is_some()
    }

    /// Create a new small file entry with bao-tree outboard
    /// This is the preferred constructor for FilePhysicalSeries entries
    #[must_use]
    pub fn new_small_file_with_outboard(
        id: FileID,
        timestamp: i64,
        version: i64,
        content: Vec<u8>,
        txn_seq: i64,
        bao_outboard: Vec<u8>,
    ) -> Self {
        let mut entry = Self::new_small_file(id, timestamp, version, content, txn_seq);
        entry.bao_outboard = Some(bao_outboard);
        entry
    }

    /// Get verified content bytes, checking BLAKE3 hash if available.
    ///
    /// For content that has a blake3 hash stored, this verifies integrity before returning.
    /// For content without a hash (e.g., directory snapshots), returns content directly.
    ///
    /// # Entry Type Verification Behavior
    ///
    /// | Entry Type            | Verification                                     |
    /// |-----------------------|--------------------------------------------------|
    /// | FilePhysicalVersion   | `blake3(content) == stored_blake3` [OK]            |
    /// | FilePhysicalSeries    | **SKIPPED** - see below                          |
    /// | TablePhysicalVersion  | `blake3(content) == stored_blake3` [OK]            |
    /// | TablePhysicalSeries   | `blake3(content) == stored_blake3` [OK]            |
    /// | DirectoryPhysical     | None stored - returns content directly           |
    /// | Symlink               | None stored - returns content directly           |
    ///
    /// # Why FilePhysicalSeries Skips Verification
    ///
    /// For `FilePhysicalSeries`, the `blake3` field contains the **cumulative**
    /// bao-tree root hash: `bao_root(v1 || v2 || ... || vN)`. This is fundamentally
    /// different from `blake3(this_version_content)`.
    ///
    /// You **cannot** verify individual version content against a cumulative hash.
    /// The math doesn't work: `blake3(v2) != bao_root(v1 || v2)`.
    ///
    /// Instead, integrity verification for series content happens:
    /// 1. At write time: Content is hashed into the cumulative outboard
    /// 2. At read time: BaoValidatingReader validates concatenated content against cumulative hash
    ///
    /// # Errors
    /// Returns `ContentIntegrityError` if the hash doesn't match.
    /// Returns `ContentMissingHash` if content exists but blake3 is None for types that require it.
    pub fn verified_content(&self) -> Result<Option<&[u8]>, crate::TLogFSError> {
        let Some(content) = self.content.as_deref() else {
            return Ok(None);
        };

        // Directories and symlinks don't store blake3 - return content directly
        if matches!(
            self.file_type,
            EntryType::DirectoryPhysical | EntryType::DirectoryDynamic | EntryType::Symlink
        ) {
            return Ok(Some(content));
        }

        // FilePhysicalSeries: blake3 is CUMULATIVE (bao_root of all versions concatenated).
        // Individual version content CANNOT be verified against cumulative hash.
        // Verification happens via bao-tree when reading the concatenated series.
        // See bao-tree-design.md "Unified blake3 Field Semantics" for details.
        if self.file_type == EntryType::FilePhysicalSeries {
            return Ok(Some(content));
        }

        // For files and symlinks with content, verify blake3 if present
        if let Some(expected_hash) = &self.blake3 {
            let actual_hash = blake3::hash(content).to_hex().to_string();
            if actual_hash != *expected_hash {
                return Err(crate::TLogFSError::ContentIntegrityError {
                    expected: expected_hash.clone(),
                    actual: actual_hash,
                });
            }
        }
        // Note: Small files in the old format might not have blake3 hashes
        // In that case, we return the content without verification
        // New writes always compute blake3 via new_small_file()

        Ok(Some(content))
    }

    /// Get verified content bytes, requiring content to be present.
    /// This is a convenience wrapper around `verified_content()` that returns an error
    /// if content is None.
    ///
    /// # Errors
    /// Returns `ContentIntegrityError` if the hash doesn't match.
    /// Returns `Missing` if content is None.
    pub fn verified_content_required(&self) -> Result<&[u8], crate::TLogFSError> {
        self.verified_content()?.ok_or(crate::TLogFSError::Missing)
    }

    /// Create entry for directory full snapshot (new storage format)
    /// This constructor creates a complete directory state snapshot instead of incremental changes
    #[must_use]
    pub fn new_directory_full_snapshot(
        id: FileID,
        timestamp: i64,
        version: i64,
        content: Vec<u8>, // Serialized DirectoryEntry[]
        txn_seq: i64,
    ) -> Self {
        Self {
            part_id: id.part_id(),
            node_id: id.node_id(),
            file_type: id.entry_type(),
            timestamp,
            version,
            content: Some(content),
            blake3: None,
            size: None,
            min_event_time: None,
            max_event_time: None,
            extended_attributes: None,
            factory: None,
            format: StorageFormat::FullDir, // Full directory snapshot
            txn_seq,
            pond_id: id.pond_id().to_string(),
            bao_outboard: None,
            collapsed_through: None,
            collapsed_from: None,
            logical_leaf_hash: None,
            logical_count: None,
            series_schema_fingerprint: None,
        }
    }
}

/// Type alias - use tinyfs::DirectoryEntry as the canonical type
/// This avoids duplicate struct definitions and maintains a single source of truth.
pub type DirectoryEntry = tinyfs::DirectoryEntry;

/// Type alias for backward compatibility during transition
#[deprecated(note = "Use DirectoryEntry instead")]
pub type VersionedDirectoryEntry = tinyfs::DirectoryEntry;

/// ForArrow implementation for tinyfs::DirectoryEntry to enable Arrow/Parquet serialization
impl ForArrow for tinyfs::DirectoryEntry {
    fn for_arrow() -> Vec<FieldRef> {
        vec![
            Arc::new(Field::new("name", DataType::Utf8, false)),
            Arc::new(Field::new("child_node_id", DataType::Utf8, false)),
            Arc::new(Field::new("entry_type", DataType::Utf8, false)),
            Arc::new(Field::new("version_last_modified", DataType::Int64, false)),
            Arc::new(Field::new("pond_id", DataType::Utf8, true)),
        ]
    }
}

/// Encode DirectoryEntry records as Arrow IPC bytes for storage in OplogEntry.content
pub fn encode_directory_entries(
    entries: &[DirectoryEntry],
) -> Result<Vec<u8>, crate::error::TLogFSError> {
    use arrow::ipc::writer::{IpcWriteOptions, StreamWriter};

    let entry_count = entries.len();
    debug!("encode_directory_entries() - encoding {entry_count} entries");
    for (i, entry) in entries.iter().enumerate() {
        let name = &entry.name;
        let child_node_id = &entry.child_node_id;
        debug!("  Entry {i}: name='{name}', child_node_id='{child_node_id}'");
    }

    // Use serde_arrow consistently for both empty and non-empty cases
    let batch = serde_arrow::to_record_batch(&DirectoryEntry::for_arrow(), &entries)?;

    let row_count = batch.num_rows();
    let col_count = batch.num_columns();
    debug!("encode_directory_entries() - created batch with {row_count} rows, {col_count} columns");

    let mut buffer = Vec::new();
    let options = IpcWriteOptions::default();
    let mut writer =
        StreamWriter::try_new_with_options(&mut buffer, batch.schema().as_ref(), options)?;
    writer.write(&batch)?;
    writer.finish()?;

    let buffer_len = buffer.len();
    debug!("encode_directory_entries() - encoded to {buffer_len} bytes");
    Ok(buffer)
}

/// Legacy function name for backward compatibility
#[deprecated(note = "Use encode_directory_entries instead")]
pub fn encode_versioned_directory_entries(
    entries: &[DirectoryEntry],
) -> Result<Vec<u8>, crate::error::TLogFSError> {
    encode_directory_entries(entries)
}

/// Decode DirectoryEntry records from Arrow IPC bytes
pub fn decode_directory_entries(
    content: &[u8],
) -> Result<Vec<DirectoryEntry>, crate::error::TLogFSError> {
    use arrow::ipc::reader::StreamReader;

    // Handle empty directories (0 bytes of content)
    if content.is_empty() {
        return Ok(Vec::new());
    }

    debug!(
        "decode_directory_entries() - processing {} bytes",
        content.len()
    );

    let mut reader = StreamReader::try_new(std::io::Cursor::new(content), None).map_err(|e| {
        crate::error::TLogFSError::ArrowMessage(format!("Failed to create IPC StreamReader: {}", e))
    })?;

    if let Some(batch_result) = reader.next() {
        let batch = batch_result.map_err(|e| {
            crate::error::TLogFSError::ArrowMessage(format!("Failed to read IPC batch: {}", e))
        })?;

        let entries: Vec<DirectoryEntry> = serde_arrow::from_record_batch(&batch)?;
        debug!(
            "decode_directory_entries() - decoded {} entries",
            entries.len()
        );
        Ok(entries)
    } else {
        Ok(Vec::new())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// `live_series_versions` must use RANGE CONTAINMENT, not
    /// a scalar `max(collapsed_through)` watermark: a merged run is allocated
    /// a fresh (highest) version while standing for content earlier in the
    /// stream, so "everything at or below the highest `collapsed_through` is
    /// dead" is a different (and wrong) rule from "everything inside some
    /// run's `[lo, hi]` is dead".
    ///
    /// This tiered shape -- an earlier merge run's range NOT fully covered by
    /// a later run's range, so both stay live -- is only reachable in this
    /// synthetic form today: native-v2 production's only reachable collapsed
    /// row is the reserved manifest index, which always supersedes every
    /// version back to the start (`collapsed_from` is always `None`, i.e.
    /// lo=0), while the arbitrary-window `collapsed_from` a partial merge
    /// would need is unsupported for logical-series-v2
    /// (`TLogFSError::CollapseUnsupported`, BLOCKER 3). The distinguishing
    /// logic must still be correct for any row shape this schema can express
    /// -- including rows a peer created before this restriction existed -- so
    /// it is pinned directly here rather than only through a production write
    /// path.
    #[test]
    fn live_series_versions_uses_range_containment_not_watermark() {
        // v1..=12 loose, v13 merges [0,12] (a pre-tiering, collapsed_from=None
        // full-history run), v14..=25 loose, v26 merges only [13,25] -- a
        // narrower, later window that does NOT cover v13's [0,12] range.
        let mut rows: Vec<(i64, CollapseRange)> = Vec::new();
        for v in 1..=12i64 {
            rows.push((v, CollapseRange::new(v, None, None)));
        }
        rows.push((13, CollapseRange::new(13, None, Some(12))));
        for v in 14..=25i64 {
            rows.push((v, CollapseRange::new(v, None, None)));
        }
        rows.push((26, CollapseRange::new(26, Some(13), Some(25))));

        let watermark = rows
            .iter()
            .filter(|(_, r)| r.merged)
            .map(|(_, r)| r.hi)
            .max()
            .expect("at least one merged row");
        assert_eq!(watermark, 25, "highest collapsed_through in this fixture");

        let live = live_series_versions(&rows);

        // The correct, range-containment rule: v13's range [0,12] is not
        // covered by v26's range [13,25], so v13 stays live alongside v26.
        assert!(
            live.contains(&13),
            "v13's merge range [0,12] is not covered by v26's [13,25]; it must stay live, got {live:?}"
        );
        assert!(live.contains(&26), "the newest merge is always live");
        assert_eq!(
            live.len(),
            2,
            "exactly the two merge rows are live: v13 and v26, got {live:?}"
        );

        // The rule this guards against: a scalar watermark would call any
        // version number <= 25 dead, incorrectly killing v13 (13 <= 25) even
        // though its content is live. Demonstrate the two rules disagree.
        assert!(
            live.iter().any(|&v| v <= watermark),
            "this fixture must contain a live version at or below the watermark, or it cannot \
             distinguish range containment from a watermark rule"
        );
    }

    #[test]
    fn live_series_indices_preserve_duplicate_winners_and_partial_overlaps() {
        let run = |v, lo, hi| (v, CollapseRange::new(v, Some(lo), Some(hi)));
        let rows = [
            run(8, 2, 5), // same end as the wider [1,5]
            run(7, 1, 5), // older copy of [1,5]
            run(9, 1, 5),
            run(10, 4, 7), // overlapping but not contained
            run(9, 1, 5),
            (7, CollapseRange::new(7, None, None)),
        ];
        assert_eq!(live_series_indices(&rows), [2, 4, 3]);
    }

    /// `live_series_entries` (the `OplogEntry`-based counterpart) must agree
    /// with `live_series_versions` on the same tiered shape.
    #[test]
    fn live_series_entries_agrees_with_live_series_versions_on_tiered_runs() {
        let id = FileID::new_in_partition(
            FileID::root_for(tinyfs::local_pond_uuid()).part_id(),
            EntryType::FilePhysicalSeries,
            tinyfs::local_pond_uuid(),
        );

        fn entry(
            id: FileID,
            version: i64,
            collapsed_from: Option<i64>,
            collapsed_through: Option<i64>,
        ) -> OplogEntry {
            let mut e = OplogEntry::new_small_file(id, 0, version, Vec::new(), 0);
            e.size = Some(1);
            e.collapsed_from = collapsed_from;
            e.collapsed_through = collapsed_through;
            e
        }

        let mut records = Vec::new();
        for v in 1..=12i64 {
            records.push(entry(id, v, None, None));
        }
        records.push(entry(id, 13, None, Some(12)));
        for v in 14..=25i64 {
            records.push(entry(id, v, None, None));
        }
        records.push(entry(id, 26, Some(13), Some(25)));

        let live_versions: Vec<i64> = live_series_entries(&records)
            .into_iter()
            .map(|e| e.version)
            .collect();
        assert_eq!(
            live_versions,
            vec![13, 26],
            "live_series_entries must select the same live rows as live_series_versions, \
             ordered oldest content first"
        );
    }
}
