// SPDX-FileCopyrightText: 2025 Caspar Water Company
//
// SPDX-License-Identifier: Apache-2.0

//! `pond fsck` -- local, offline filesystem-check.
//!
//! Computes a single deterministic **root hash** that commits to the live
//! content of every `pond_id` in the data table (including cross-pond
//! imports).  Post-Decision-D9 the structural check is the pond's own
//! content tree -- the same lineage-independent `tree_hash` that drives
//! replication (Decision D9, step 5b: "checksum subsumption").  There is no
//! longer a separate `row_leaf_digest` partition Merkle:
//!
//! ```text
//! root                                  <- tree_hash over per-pond roots
//! |- pond_id -> root_tree_hash          (that pond's content tree)
//! |  |- directory (part_id) -> tree_hash
//! |  |  |- child_hash of each entry (recursive)
//! |  |  +- ...
//! |  +- ...
//! +- ...
//! ```
//!
//! A directory *is* a partition, and its `tree_hash` commits recursively to
//! everything the partition holds, so two replicas are byte-identical in
//! content iff their roots match -- the same guarantee remote verification
//! uses (see [`crate::content_tree::compute_content_tree`]), reachable with a
//! single hex string.  The reserved INDEX/LOG nodes are fold-excluded, so the
//! structural root is a pure content check independent of the disposable
//! caches.
//!
//! ## Content-checksum pass
//!
//! The row Merkle commits to each file's *recorded* `blake3`, but not to
//! the bytes it points at.  When [`FsckOptions::verify_content`] is set
//! (the default), fsck additionally:
//!
//! - re-hashes inline file content via [`OplogEntry::verified_content`],
//! - re-reads every external `_large_files/blake3=<hash>.parquet` blob
//!   through [`ChunkedReader`], which validates the blob's embedded hash
//!   chain,
//! - recomputes logical series identities with the write-time codec, and
//! - verifies retained local pack indexes and their physical objects.
//!
//! Collect content failures so a corrupt blob does not hide later errors.
//!
//! ## Repeated version numbers
//!
//! Steward manifests name series records by version number. Before building
//! content trees, fsck lists every series version number held by more than
//! one live record; when there are any, it fails with that list, because the
//! structural root cannot be computed for such a pond.

use std::collections::{BTreeMap, BTreeSet};
use std::path::Path;

use bytes::Bytes;
use futures::StreamExt;
use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;

use sync_store::content::{SeriesManifest, verify_complete_pack_against_manifest};
use sync_store::{ObjectHash, TreeEntry, tree_hash};
use tinyfs::EntryType;
use tlogfs::large_files::find_large_file_path;
use tlogfs::schema::OplogEntry;
use utilities::chunked_files::ChunkedReader;

use crate::content_tree::build_content_tree_for_table;
use crate::{Ship, StewardError, get_data_path, local_content::LocalContentStore, pack_store};

/// Options controlling an [`fsck`] run.
#[derive(Debug, Clone, Copy)]
pub struct FsckOptions {
    /// Verify source content, series leaves and locally maintained packs.
    /// When `false` (`--quick`), compute only the structural checksum.
    pub verify_content: bool,
}

impl Default for FsckOptions {
    fn default() -> Self {
        Self {
            verify_content: true,
        }
    }
}

/// The content `tree_hash` of one directory `(pond_id, part_id)`.
///
/// A partition is a directory; its `tree_hash` commits recursively to every
/// entry it holds, so this subsumes the retired per-partition row checksum
/// (Decision D9, step 5b).
#[derive(Debug, Clone)]
pub struct PartitionDigest {
    /// Owning pond UUID (the pond that created the rows).
    pub pond_id: String,
    /// Partition UUID -- the directory node's own `node_id`.
    pub part_id: String,
    /// Number of live child entries in this directory.
    pub rows: usize,
    /// The directory's recursive content `tree_hash`.
    pub tree_hash: ObjectHash,
}

/// A single content-verification failure found by [`fsck`].
#[derive(Debug, Clone)]
pub struct FsckError {
    /// Owning pond UUID of the offending row.
    pub pond_id: String,
    /// Partition UUID of the offending row.
    pub part_id: String,
    /// Node UUID of the offending row.
    pub node_id: String,
    /// Version of the offending row.
    pub version: i64,
    /// Human-readable description of the failure.
    pub detail: String,
}

/// Result of an [`fsck`] run.
#[derive(Debug, Clone)]
pub struct FsckReport {
    /// Single root hash committing to the live content of every pond.
    /// Two replicas are content-identical iff their roots match (and both
    /// pass content verification).
    pub root: ObjectHash,
    /// Per-directory content digests, sorted by `(pond_id, part_id)`.
    pub partitions: Vec<PartitionDigest>,
    /// Total live child entries folded into the root.
    pub rows_checked: usize,
    /// Number of external large-file blobs re-read and validated.
    pub blobs_checked: usize,
    /// Number of inline-content rows re-hashed.
    pub inline_checked: usize,
    /// Distinct physical objects verified across all retained local pack indexes.
    pub pack_objects_checked: usize,
    /// Errors in local packs, which can be shared by multiple nodes.
    pub pack_errors: Vec<String>,
    /// Content-verification failures (empty on a clean pond).
    pub errors: Vec<FsckError>,
}

impl FsckReport {
    /// `true` iff no content-verification errors were found.
    #[must_use]
    pub fn ok(&self) -> bool {
        self.error_count() == 0
    }

    /// Total source and maintained pack failures.
    #[must_use]
    pub fn error_count(&self) -> usize {
        self.errors.len() + self.pack_errors.len()
    }

    /// Hex-encoded root hash.
    #[must_use]
    pub fn root_hex(&self) -> String {
        self.root.to_hex()
    }
}

/// Run a filesystem check over `ship`'s data table.
///
/// Builds the per-directory content `tree_hash`es and the single content
/// root (over every `pond_id`). The optional content pass also checks the
/// original series bytes and retained local packs independently of that root.
pub async fn fsck(ship: &Ship, opts: FsckOptions) -> Result<FsckReport, StewardError> {
    let table = ship.data_persistence().table().clone();
    let data_dir = get_data_path(ship.pond_path());

    let ctx = utilities::query_session::pond_session()?;
    let provider = table
        .table_provider()
        .await
        .map_err(|e| StewardError::DeltaLake(e.to_string()))?;
    let _previous = ctx
        .register_table("fsck_live", provider)
        .map_err(|e| StewardError::DeltaLake(e.to_string()))?;

    // The set of ponds whose live content this check commits to: the local
    // pond plus every cross-pond import mirrored row-for-row.  Each has its
    // own root directory row and content tree.
    let pond_batches = ctx
        .sql("SELECT DISTINCT pond_id FROM fsck_live")
        .await
        .map_err(|e| StewardError::DeltaLake(e.to_string()))?
        .collect()
        .await
        .map_err(|e| StewardError::DeltaLake(e.to_string()))?;
    let mut pond_ids: BTreeSet<String> = BTreeSet::new();
    for batch in &pond_batches {
        #[derive(serde::Deserialize)]
        struct PondRow {
            pond_id: String,
        }
        let rows: Vec<PondRow> = serde_arrow::from_record_batch(batch)
            .map_err(|e| StewardError::DeltaLake(e.to_string()))?;
        for row in rows {
            let _ = pond_ids.insert(row.pond_id);
        }
    }

    // Steward manifests name series records by version number, so the content
    // tree cannot be built while a series has live records sharing a number.
    let repeated = repeated_live_series_versions(&ctx).await?;
    if !repeated.is_empty() {
        return Err(StewardError::Content(format!(
            "fsck: {} series version number(s) name more than one live record, which \
             steward manifests cannot represent:\n{}",
            repeated.len(),
            repeated.join("\n")
        )));
    }

    // Structural check: per-pond content tree.  A directory is a partition,
    // and its recursive `tree_hash` (fold-excluding the reserved INDEX/LOG
    // nodes) subsumes the retired per-partition row checksum (step 5b).
    let mut partitions: Vec<PartitionDigest> = Vec::new();
    let mut pond_root_entries: Vec<TreeEntry> = Vec::with_capacity(pond_ids.len());
    let mut rows_checked = 0usize;

    for pond_id in &pond_ids {
        let index = build_content_tree_for_table(table.clone(), pond_id).await?;

        // Each physical directory's own `tree_hash`: the root's is
        // `root_tree_hash`; every other directory appears exactly once as a
        // child entry whose `child_hash` is its `tree_hash`.
        let mut dir_hash: BTreeMap<(String, String), ObjectHash> = BTreeMap::new();
        let _ = dir_hash.insert(index.root_key.clone(), index.root_tree_hash);
        for children in index.dirs.values() {
            for child in children {
                if let Some(key) = &child.child_dir_key {
                    let _ = dir_hash.insert(key.clone(), child.child_hash);
                }
            }
        }

        let mut dir_keys: Vec<&(String, String)> = index.dirs.keys().collect();
        dir_keys.sort();
        for key in dir_keys {
            let th = dir_hash.get(key).copied().ok_or_else(|| {
                StewardError::DeltaLake(format!(
                    "fsck: directory {}/{} has no computed tree_hash",
                    key.0, key.1
                ))
            })?;
            let rows = index.dirs.get(key).map(Vec::len).unwrap_or(0);
            rows_checked += rows;
            partitions.push(PartitionDigest {
                pond_id: key.0.clone(),
                part_id: key.1.clone(),
                rows,
                tree_hash: th,
            });
        }

        pond_root_entries.push(TreeEntry::bare(
            pond_id.clone(),
            EntryType::DirectoryPhysical,
            index.root_tree_hash,
        ));
    }

    let root = tree_hash(&pond_root_entries).map_err(StewardError::DeltaLake)?;

    // Content-verification pass: re-hash inline content and re-read every
    // external large-file blob.  Independent of the structural root above,
    // so a corrupt blob is reported without hiding the rest of the check.
    let mut errors: Vec<FsckError> = Vec::new();
    let mut blobs_checked = 0usize;
    let mut inline_checked = 0usize;
    let mut pack_objects_checked = 0;
    let mut pack_errors = Vec::new();

    if opts.verify_content {
        // Only failures need ordering. Sorting the payload column would retain
        // the entire pond's inline history during the content check.
        let mut batches = ctx
            .sql("SELECT * FROM fsck_live")
            .await
            .map_err(|e| StewardError::DeltaLake(e.to_string()))?
            .execute_stream()
            .await
            .map_err(|e| StewardError::DeltaLake(e.to_string()))?;

        while let Some(batch) = batches.next().await {
            let batch = batch.map_err(|e| StewardError::DeltaLake(e.to_string()))?;
            let rows: Vec<OplogEntry> = serde_arrow::from_record_batch(&batch)
                .map_err(|e| StewardError::DeltaLake(e.to_string()))?;
            for mut row in rows {
                if let Err(detail) =
                    verify_row_content(&mut row, &data_dir, &mut blobs_checked, &mut inline_checked)
                        .await
                {
                    errors.push(FsckError {
                        pond_id: row.pond_id.clone(),
                        part_id: row.part_id.to_string(),
                        node_id: row.node_id.to_string(),
                        version: row.version,
                        detail,
                    });
                }
            }
            errors.sort_unstable_by(|a, b| {
                (&a.pond_id, &a.part_id, &a.node_id, a.version)
                    .cmp(&(&b.pond_id, &b.part_id, &b.node_id, b.version))
            });
            pack_objects_checked = verify_local_packs(ship.pond_path(), &mut pack_errors).await?;
        }
    }

    Ok(FsckReport {
        root,
        partitions,
        rows_checked,
        blobs_checked,
        inline_checked,
        pack_objects_checked,
        pack_errors,
        errors,
    })
}

/// Every series version number held by more than one live record, as
/// `pond/part node vN (K records)` lines in a stable order.
async fn repeated_live_series_versions(
    ctx: &datafusion::prelude::SessionContext,
) -> Result<Vec<String>, StewardError> {
    #[derive(serde::Deserialize)]
    struct Repeat {
        pond_id: String,
        part_id: String,
        node_id: String,
    }
    #[derive(serde::Deserialize)]
    struct Row {
        file_type: EntryType,
        version: i64,
        collapsed_from: Option<i64>,
        collapsed_through: Option<i64>,
    }
    let query = |sql: String| async move {
        ctx.sql(&sql)
            .await
            .map_err(|e| StewardError::DeltaLake(e.to_string()))?
            .collect()
            .await
            .map_err(|e| StewardError::DeltaLake(e.to_string()))
    };
    let mut nodes: BTreeSet<(String, String, String)> = BTreeSet::new();
    for batch in &query(
        "SELECT pond_id, part_id, node_id FROM fsck_live \
         GROUP BY pond_id, part_id, node_id, version HAVING COUNT(*) > 1"
            .to_string(),
    )
    .await?
    {
        let repeats: Vec<Repeat> = serde_arrow::from_record_batch(batch)
            .map_err(|e| StewardError::DeltaLake(e.to_string()))?;
        nodes.extend(
            repeats
                .into_iter()
                .map(|r| (r.pond_id, r.part_id, r.node_id)),
        );
    }
    let mut found = Vec::new();
    for (pond_id, part_id, node_id) in nodes {
        let mut rows: Vec<Row> = Vec::new();
        for batch in &query(format!(
            "SELECT file_type, version, collapsed_from, collapsed_through FROM fsck_live \
             WHERE pond_id = '{pond_id}' AND part_id = '{part_id}' AND node_id = '{node_id}'"
        ))
        .await?
        {
            rows.extend(
                serde_arrow::from_record_batch::<Vec<Row>>(batch)
                    .map_err(|e| StewardError::DeltaLake(e.to_string()))?,
            );
        }
        rows.retain(|row| {
            matches!(
                row.file_type,
                EntryType::FilePhysicalSeries | EntryType::TablePhysicalSeries
            )
        });
        let ranges: Vec<_> = rows
            .iter()
            .map(|row| {
                (
                    row.version,
                    tlogfs::schema::CollapseRange::new(
                        row.version,
                        row.collapsed_from,
                        row.collapsed_through,
                    ),
                )
            })
            .collect();
        let mut live: BTreeMap<i64, usize> = BTreeMap::new();
        for version in tlogfs::schema::live_series_versions(&ranges) {
            *live.entry(version).or_default() += 1;
        }
        for (version, records) in live.into_iter().filter(|(_, n)| *n > 1) {
            found.push(format!(
                "{pond_id}/{part_id} node {node_id} v{version} ({records} records)"
            ));
        }
    }
    Ok(found)
}

/// Include previous advertisements in their reader grace period, but not
/// orphaned objects. Shared content only needs one physical verification.
async fn verify_local_packs(root: &Path, errors: &mut Vec<String>) -> Result<usize, StewardError> {
    let store = LocalContentStore::new(root);
    let mut objects = BTreeMap::new();
    for (series, hash, index) in pack_store::all_local_pack_indexes(root).await? {
        let bytes = store.read(series)?;
        let manifest = SeriesManifest::decode(&bytes)
            .map_err(|e| StewardError::Content(format!("decode pack manifest {series}: {e}")))?;
        if let Err(e) = verify_complete_pack_against_manifest(series, &manifest, &index) {
            errors.push(format!("pack {hash} for series {series}: {e}"));
        }
        for span in index.object_spans() {
            let object = span.object_hash();
            if let Some(previous) = objects.insert(object, span.physical_len())
                && previous != span.physical_len()
            {
                errors.push(format!("conflicting lengths for pack object {object}"));
            }
        }
    }
    let mut checked = 0;
    for (hash, expected) in objects {
        match pack_store::verify_pack_object(root, hash).await {
            Ok(length) if length == expected => checked += 1,
            Ok(length) => errors.push(format!(
                "pack object {hash} has {length} bytes, expected {expected}"
            )),
            Err(e) => errors.push(format!("pack object {hash}: {e}")),
        }
    }
    Ok(checked)
}

/// The row belongs to this scan batch. Reuse its decoded content for leaf
/// verification rather than opening the external blob a second time.
async fn verify_row_content(
    row: &mut OplogEntry,
    data_dir: &Path,
    blobs_checked: &mut usize,
    inline_checked: &mut usize,
) -> Result<(), String> {
    if row.is_large_file() {
        let blake3 = row
            .blake3
            .as_deref()
            .ok_or_else(|| "large-file row missing blake3".to_string())?;

        let path = find_large_file_path(data_dir, blake3)
            .await
            .map_err(|e| format!("locating blob for blake3={blake3}: {e}"))?
            .ok_or_else(|| format!("large-file blob missing for blake3={blake3}"))?;

        let bytes = tokio::fs::read(&path)
            .await
            .map_err(|e| format!("reading blob {}: {e}", path.display()))?;

        let reader = ParquetRecordBatchReaderBuilder::try_new(Bytes::from(bytes))
            .map_err(|e| format!("opening blob parquet for blake3={blake3}: {e}"))?
            .build()
            .map_err(|e| format!("building blob reader for blake3={blake3}: {e}"))?;

        let mut blob_batches = Vec::new();
        for b in reader {
            blob_batches
                .push(b.map_err(|e| format!("reading blob batch for blake3={blake3}: {e}"))?);
        }

        // ChunkedReader validates the blob's embedded chunk-hash chain
        // and reassembles the content bytes.
        let mut sink: Vec<u8> = Vec::new();
        ChunkedReader::new(blob_batches)
            .read_to_writer(&mut sink)
            .await
            .map_err(|e| format!("blob integrity check failed for blake3={blake3}: {e}"))?;
        *blobs_checked += 1;

        if row.file_type != EntryType::FilePhysicalSeries {
            let actual = blake3::hash(&sink).to_hex().to_string();
            if actual != blake3 {
                return Err(format!(
                    "blob content hash {actual} does not match recorded blake3 {blake3}"
                ));
            }
        }
        row.content = Some(sink);
    } else if row.content.is_some() && row.file_type.is_file() {
        let _verified = row.verified_content().map_err(|e| e.to_string())?;
        *inline_checked += 1;
    }
    if matches!(
        row.file_type,
        EntryType::FilePhysicalSeries | EntryType::TablePhysicalSeries
    ) {
        let hash = row.logical_leaf_hash.take();
        let count = row.logical_count.take();
        let schema = row.series_schema_fingerprint.take();
        tlogfs::series_identity::stamp_logical_leaf(data_dir, row)
            .await
            .map_err(|error| format!("recompute logical leaf: {error}"))?;
        if row.logical_leaf_hash != hash
            || row.logical_count != count
            || row.series_schema_fingerprint != schema
        {
            return Err(
                "series content disagrees with its recorded logical leaf hash, count or schema"
                    .into(),
            );
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use tlogfs::schema::ForArrow;

    #[tokio::test]
    async fn full_check_recomputes_inline_series_identity() {
        let series = tinyfs::FileID::root().new_child_id(EntryType::FilePhysicalSeries);
        let mut row = OplogEntry::new_small_file(series, 1, 1, b"old".to_vec(), 1);
        let root = Path::new("/unused");
        tlogfs::series_identity::stamp_logical_leaf(root, &mut row)
            .await
            .expect("stamp");
        let mut damaged = row.clone();
        damaged.content = Some(b"new".to_vec());
        let mut wrong_count = row.clone();
        wrong_count.logical_count = Some(4);
        let mut wrong_bounds = row.clone();
        wrong_bounds.min_event_time = Some(10);
        let (mut blobs, mut inline) = (0, 0);
        verify_row_content(&mut row, root, &mut blobs, &mut inline)
            .await
            .expect("original");
        for mut input in [damaged, wrong_count, wrong_bounds] {
            let err = verify_row_content(&mut input, root, &mut blobs, &mut inline)
                .await
                .expect_err("changed source or metadata");
            assert!(err.contains("logical leaf"), "{err}");
        }
    }

    #[tokio::test]
    async fn lists_live_series_versions_held_by_more_than_one_record() {
        let pond = tinyfs::local_pond_uuid();
        let dir_id = tinyfs::FileID::root_for(pond);
        let series =
            tinyfs::FileID::new_in_partition(dir_id.part_id(), EntryType::FilePhysicalSeries, pond);
        let row = |version: i64, timestamp: i64, range: Option<(i64, i64)>| {
            let mut row =
                OplogEntry::new_small_file(series, timestamp, version, vec![timestamp as u8], 1);
            if let Some((from, through)) = range {
                row.collapsed_from = Some(from);
                row.collapsed_through = Some(through);
            }
            row
        };
        let rows = vec![
            row(1, 1, None),
            // Two live records with version 2.
            row(2, 2, None),
            row(2, 3, None),
            // Two records with version 3, both superseded by a merged run.
            row(3, 4, None),
            row(3, 5, None),
            row(9, 6, Some((3, 3))),
        ];
        let batch = serde_arrow::to_record_batch(&OplogEntry::for_arrow(), &rows).unwrap();
        let ctx = utilities::query_session::pond_session().unwrap();
        let _ = ctx.register_batch("fsck_live", batch).unwrap();

        let found = repeated_live_series_versions(&ctx).await.unwrap();
        assert_eq!(found.len(), 1, "{found:?}");
        assert!(
            found[0].contains(&format!("node {} v2 (2 records)", series.node_id())),
            "{found:?}"
        );
    }
}
