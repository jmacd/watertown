// SPDX-FileCopyrightText: 2025 Caspar Water Company
//
// SPDX-License-Identifier: Apache-2.0

//! Read the reserved index and commit log, build commit spines, and publish missing log tiles.

use crate::{StewardError, control_table::CommitSpine};
use datafusion::execution::context::SessionContext;
use std::collections::HashMap;
use sync_store::content::{
    Commit, ContentModelVersion, ManifestChange, ObjectDescriptor, ObjectHash, PackDescriptor,
    Provenance,
};

/// Reconcile a pond's transparency-log tiles with its committed leaf sequence
/// and re-emit the checkpoint (design Decision D5/D9).
///
/// The authoritative leaf sequence is the pond-resident commit-log node's
/// ordered `commit_object` bytes; the tile log is a derived, re-materializable
/// export.  The writer drives its next leaf position from the committed leaf
/// count, replaying every leaf the export is missing in commit order, so a
/// dropped append self-heals on the next commit.
///
/// Failures are logged and swallowed: the transparency log is a derived
/// publishing artifact and must not unwind an already-committed transaction.
/// Shared by the guard's write commit and [`crate::Ship::compact`].
pub(crate) async fn materialize_tlog(
    pond_path: &std::path::Path,
    table: deltalake::DeltaTable,
    pond_id: uuid::Uuid,
) {
    let start = std::time::Instant::now();
    let dir = crate::get_tlog_path(pond_path);
    let origin = format!("watertown/{pond_id}");
    let exported = match sync_store::Checkpoint::read(&dir) {
        Ok(Some(cp)) if cp.origin != origin => {
            log::error!(
                "transparency-log checkpoint belongs to {}, expected {origin}",
                cp.origin
            );
            return;
        }
        Ok(cp) => cp.map_or(0, |cp| cp.size),
        Err(e) => {
            log::error!("failed to read transparency-log checkpoint: {e}");
            return;
        }
    };

    let data_path = crate::get_data_path(pond_path);
    let missing = match read_log_suffix(table, &data_path, &pond_id.to_string(), exported).await {
        Ok(leaves) => leaves,
        Err(e) => {
            log::error!("failed to read transparency-log leaf sequence: {e}");
            return;
        }
    };
    if missing.is_empty() {
        log::debug!(
            "transparency log caught up (size={exported}, elapsed_ms={})",
            start.elapsed().as_millis()
        );
        return;
    }

    let log = sync_store::TileLog::new(dir, origin);
    let appended = missing.len();
    match log.append_leaf_data(missing) {
        Ok(checkpoint) => log::debug!(
            "transparency log checkpoint emitted (size={}, root={}, appended={appended}, elapsed_ms={})",
            checkpoint.size,
            checkpoint.root.to_hex(),
            start.elapsed().as_millis()
        ),
        Err(e) => log::error!("failed to materialize transparency-log tiles: {e}"),
    }
}

/// Read the reserved commit-log node's leaves from `table` in commit order:
/// each element is the raw encoded `commit_object` bytes of one leaf, ordered
/// by ascending series version (design Decision D9).  Returns an empty vector
/// when the log node does not exist yet (genesis, before the first
/// content-changing commit).
///
/// The log node is a raw byte series; each version stores exactly one leaf, so
/// leaves are read at version granularity rather than through the merged series
/// read (which would concatenate every leaf).
pub(crate) async fn read_log_leaves(
    table: deltalake::DeltaTable,
    data_path: &std::path::Path,
    pond_id: &str,
) -> Result<Vec<Vec<u8>>, StewardError> {
    read_log_suffix(table, data_path, pond_id, 0).await
}

async fn read_log_suffix(
    table: deltalake::DeltaTable,
    data_path: &std::path::Path,
    pond_id: &str,
    exported: u64,
) -> Result<Vec<Vec<u8>>, StewardError> {
    let ctx = utilities::query_session::pond_session()?;
    let provider = table
        .table_provider()
        .await
        .map_err(|e| StewardError::DeltaLake(e.to_string()))?;
    let _previous = ctx
        .register_table("log_live", provider)
        .map_err(|e| StewardError::DeltaLake(e.to_string()))?;
    let source = format!(
        "FROM log_live WHERE pond_id = '{pond_id}' AND node_id = '{log}'",
        log = tinyfs::LOG_NODE_UUID,
    );
    let bound = if exported == 0 {
        String::new() // Missing export or explicit full replay.
    } else {
        #[derive(serde::Deserialize)]
        struct LogHead {
            leaf_count: i64,
            tip: Option<i64>,
        }
        let heads: Vec<LogHead> = log_query(
            &ctx,
            &format!("SELECT COUNT(*) AS leaf_count, MAX(version) AS tip {source}"),
        )
        .await?;
        let [head] = heads.as_slice() else {
            return Err(StewardError::Content("missing commit-log aggregate".into()));
        };
        let count = u64::try_from(head.leaf_count)
            .map_err(|e| StewardError::Content(format!("invalid commit-log count: {e}")))?;
        let missing = count.checked_sub(exported).ok_or_else(|| {
            StewardError::Content(format!(
                "exported {exported} leaves but only {count} committed"
            ))
        })?;
        let first = match missing {
            0 => return Ok(Vec::new()),
            1 => head
                .tip
                .ok_or_else(|| StewardError::Content("missing commit-log tip".into()))?,
            _ => {
                // A checkpoint counts leaves, not Delta versions or txn sequences.
                // Resolve its ordinal on version metadata before fetching any payloads.
                #[derive(serde::Deserialize)]
                struct LogVersion {
                    version: i64,
                }
                let rows: Vec<LogVersion> = log_query(
                    &ctx,
                    &format!("SELECT version {source} ORDER BY version LIMIT 1 OFFSET {exported}"),
                )
                .await?;
                let [row] = rows.as_slice() else {
                    return Err(StewardError::Content(
                        "missing commit-log suffix boundary".into(),
                    ));
                };
                row.version
            }
        };
        format!(" AND version >= {first}")
    };
    let rows: Vec<LogLeaf> = log_query(
        &ctx,
        &format!("SELECT version, content, blake3 {source}{bound} ORDER BY version"),
    )
    .await?;
    let mut leaves = Vec::with_capacity(rows.len());
    for row in rows {
        let bytes = match (row.content, row.blake3) {
            (Some(bytes), _) => bytes,
            (None, Some(blake3)) => tlogfs::large_files::read_external_bytes(data_path, &blake3)
                .await
                .map_err(|error| {
                    StewardError::Content(format!(
                        "read external commit-log leaf at version {} ({blake3}): {error}",
                        row.version
                    ))
                })?,
            (None, None) => {
                return Err(StewardError::Content(format!(
                    "commit-log leaf at version {} has neither inline content nor an external blob hash",
                    row.version
                )));
            }
        };
        leaves.push(bytes);
    }
    Ok(leaves)
}

async fn log_query<T: serde::de::DeserializeOwned>(
    ctx: &SessionContext,
    sql: &str,
) -> Result<Vec<T>, StewardError> {
    let batches = ctx
        .sql(sql)
        .await
        .map_err(|e| StewardError::DeltaLake(e.to_string()))?
        .collect()
        .await
        .map_err(|e| StewardError::DeltaLake(e.to_string()))?;
    let mut rows = Vec::new();
    for batch in &batches {
        let parsed: Vec<T> = serde_arrow::from_record_batch(batch)
            .map_err(|e| StewardError::DeltaLake(e.to_string()))?;
        rows.extend(parsed);
    }
    Ok(rows)
}

/// One commit-log leaf row: its series version plus the inline commit-object
/// bytes.  Matches the `version, content` projection in [`read_log_leaves`].
#[derive(serde::Deserialize)]
struct LogLeaf {
    version: i64,
    content: Option<Vec<u8>>,
    blake3: Option<String>,
}

async fn latest_reserved_row<T: serde::de::DeserializeOwned>(
    table: deltalake::DeltaTable,
    pond_id: &str,
    node: &str,
    projection: &str,
) -> Result<Option<T>, StewardError> {
    let floor =
        tlogfs::persistence::latest_version_floor(&table, pond_id, tinyfs::ROOT_UUID, node)?;
    let predicate = floor.map_or_else(String::new, |v| format!(" AND version >= {v}"));
    let ctx = utilities::query_session::pond_session()?;
    let provider = table
        .table_provider()
        .await
        .map_err(|error| StewardError::DeltaLake(error.to_string()))?;
    let _ = ctx
        .register_table("reserved_tip", provider)
        .map_err(|error| StewardError::DeltaLake(error.to_string()))?;
    // Keep the top-one query: a newer file can lack statistics altogether.
    let sql = format!(
        "SELECT {projection} FROM reserved_tip WHERE pond_id = '{pond_id}' \
         AND node_id = '{node}'{predicate} ORDER BY version DESC LIMIT 1"
    );
    let mut rows: Vec<T> = log_query(&ctx, &sql).await?;
    match (rows.len(), floor) {
        (0, None) => Ok(None),
        (0, Some(version)) => Err(StewardError::Content(format!(
            "pond {pond_id} node {node}: Delta statistics require a version >= {version}, but the snapshot returned none"
        ))),
        (1, _) => Ok(rows.pop()),
        _ => Err(StewardError::Content(format!(
            "pond {pond_id} node {node}: latest-version query returned multiple rows"
        ))),
    }
}

/// Read the latest committed reserved manifest-index pointer for one pond.
pub(crate) async fn index_root_pointer_bytes(
    table: deltalake::DeltaTable,
    pond_id: &str,
) -> Result<Option<Vec<u8>>, StewardError> {
    #[derive(serde::Deserialize)]
    struct IndexPointer {
        version: i64,
        content: Option<Vec<u8>>,
    }
    let row: Option<IndexPointer> =
        latest_reserved_row(table, pond_id, tinyfs::INDEX_NODE_UUID, "version, content").await?;
    row.map(|row| {
        row.content.ok_or_else(|| {
            StewardError::Content(format!(
                "manifest-index pointer at version {} has no content",
                row.version
            ))
        })
    })
    .transpose()
}

/// The current tip of the commit-log node -- the hash of its last leaf's commit
/// object -- to use as the `parent_commit_hash` of the next commit.  `None`
/// when the log node is empty (genesis).
pub(crate) async fn log_tip_commit_hash(
    table: deltalake::DeltaTable,
    data_path: &std::path::Path,
    pond_id: &str,
) -> Result<Option<ObjectHash>, StewardError> {
    let row: Option<LogLeaf> = latest_reserved_row(
        table,
        pond_id,
        tinyfs::LOG_NODE_UUID,
        "version, content, blake3",
    )
    .await?;
    let Some(row) = row else {
        return Ok(None);
    };
    match (&row.content, &row.blake3) {
        (Some(bytes), _) => log_tip_hash(bytes),
        (None, Some(blake3)) => {
            let bytes = tlogfs::large_files::read_external_bytes(data_path, blake3)
                .await
                .map_err(|error| {
                    StewardError::Content(format!(
                        "read external commit-log tip at version {} ({blake3}): {error}",
                        row.version
                    ))
                })?;
            log_tip_hash(&bytes)
        }
        (None, None) => Err(StewardError::Content(format!(
            "commit-log tip at version {} has neither inline content nor an external blob hash",
            row.version
        ))),
    }
}

fn log_tip_hash(bytes: &[u8]) -> Result<Option<ObjectHash>, StewardError> {
    let commit = Commit::decode(bytes)
        .map_err(|e| StewardError::Content(format!("decode commit-log tip: {e}")))?;
    Ok(Some(commit.hash()))
}

/// Read the commit spines from a pond's log node, keyed by transaction `seq`.
///
/// Each log leaf is a `commit_object` whose provenance carries the `seq` of the
/// transaction that stamped it; this decodes every leaf into a [`CommitSpine`]
/// (the four hex fields the control table caches) so a control-table rebuild
/// can restore the spine from the authoritative, pond-resident log rather than
/// leaving it empty.  Returns an empty map for a pond with no content-changing
/// commits.
///
/// # Errors
///
/// Returns an error if the log node cannot be read or a leaf cannot be decoded.
pub(crate) async fn read_log_spines(
    table: deltalake::DeltaTable,
    data_path: &std::path::Path,
    pond_id: &str,
) -> Result<HashMap<i64, CommitSpine>, StewardError> {
    let leaves = read_log_leaves(table, data_path, pond_id).await?;
    let mut spines = HashMap::with_capacity(leaves.len());
    for bytes in leaves {
        let commit = Commit::decode(&bytes)
            .map_err(|e| StewardError::Content(format!("decode commit-log leaf: {e}")))?;
        let spine = CommitSpine {
            root_tree_hash: commit.root_tree_hash.to_hex(),
            parent_commit_hash: commit.parent_commit_hash.map(|h| h.to_hex()),
            commit_hash: commit.hash().to_hex(),
            commit_object: hex::encode(&bytes),
        };
        let _ = spines.insert(commit.provenance.seq, spine);
    }
    Ok(spines)
}

/// Build a commit spine from precomputed roots and an explicit parent, without
/// consulting the control table.  Used by the guard to stamp the
/// pond-resident, authoritative commit-log leaf in-transaction (Decision D9);
/// the parent comes from the log node's tip, not the control-table cache.
pub(crate) fn build_commit_spine(
    parent_commit_hash: Option<ObjectHash>,
    root_tree_hash: ObjectHash,
    manifest_root: ObjectHash,
    manifest_changes: Vec<ManifestChange>,
    introduced_objects: Vec<ObjectDescriptor>,
    introduced_packs: Vec<PackDescriptor>,
    pond_id_str: &str,
    txn_seq: i64,
    request: String,
) -> Result<CommitSpine, StewardError> {
    let provenance = Provenance {
        pond_id: pond_id_str.to_string(),
        seq: txn_seq,
        time_micros: chrono::Utc::now().timestamp_micros(),
        author: String::new(),
        request,
    };
    let commit = Commit::new_with_delta(
        ContentModelVersion::PublicationV2,
        root_tree_hash,
        parent_commit_hash,
        manifest_root,
        manifest_changes,
        introduced_objects,
        introduced_packs,
        provenance,
    )
    .map_err(StewardError::Content)?;
    Ok(CommitSpine {
        root_tree_hash: root_tree_hash.to_hex(),
        parent_commit_hash: parent_commit_hash.map(|h| h.to_hex()),
        commit_hash: commit.hash().to_hex(),
        commit_object: hex::encode(commit.encode()),
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::Ship;

    #[tokio::test]
    async fn commit_log_reads_externalized_leaves_only_in_requested_suffix() {
        let temp_dir = tempfile::TempDir::new().expect("tempdir");
        let pond_path = temp_dir.path().join("pond");
        let mut ship = Ship::create_pond(&pond_path, "test-host")
            .await
            .expect("create pond");
        let metadata = crate::PondUserMetadata::new(vec![
            "large-commit".to_string(),
            "x".repeat(tlogfs::large_files::LARGE_FILE_THRESHOLD + 4096),
        ]);

        ship.write_transaction(&metadata, async |fs| {
            let root = fs.root().await?;
            let _ = root.create_dir_path("/changed").await?;
            Ok(())
        })
        .await
        .expect("commit with externalized commit object");

        let pond_id = ship.control_table().pond_id_uuid().to_string();
        let leaves = read_log_leaves(
            ship.data_persistence().table().clone(),
            ship.data_persistence().store_path(),
            &pond_id,
        )
        .await
        .expect("read externalized commit-log leaf");
        assert_eq!(leaves.len(), 1);
        assert!(
            leaves[0].len() > tlogfs::large_files::LARGE_FILE_THRESHOLD,
            "test must force the commit object out of line"
        );
        let commit = Commit::decode(&leaves[0]).expect("decode externalized commit");
        let tip = log_tip_commit_hash(
            ship.data_persistence().table().clone(),
            ship.data_persistence().store_path(),
            &pond_id,
        )
        .await
        .expect("read externalized tip")
        .expect("tip exists");
        assert_eq!(tip, commit.hash());

        for dir in ["/second", "/third"] {
            ship.write_transaction(
                &crate::PondUserMetadata::new(vec![dir.into()]),
                async |fs| {
                    let _ = fs.root().await?.create_dir_path(dir).await?;
                    Ok(())
                },
            )
            .await
            .unwrap();
        }
        let table = ship.data_persistence().table().clone();
        let all = read_log_leaves(
            table.clone(),
            ship.data_persistence().store_path(),
            &pond_id,
        )
        .await
        .unwrap();
        assert_eq!(all.len(), 3);
        let expected = Commit::decode(all.last().expect("latest leaf")).unwrap();
        assert_eq!(
            log_tip_commit_hash(table.clone(), &pond_path.join("no-blobs"), &pond_id)
                .await
                .unwrap(),
            Some(expected.hash()),
        );
        let pointer = index_root_pointer_bytes(table.clone(), &pond_id)
            .await
            .unwrap()
            .expect("index");
        assert_eq!(
            sync_store::content::decode_manifest_root(&pointer).unwrap(),
            expected.manifest_root
        );
        // The first leaf cannot be read from this path. Reading all payloads and
        // slicing afterward would fail even on a caught-up or one-leaf export.
        let no_blobs = temp_dir.path().join("no-blobs");
        assert!(
            read_log_suffix(table.clone(), &no_blobs, &pond_id, 0)
                .await
                .is_err()
        );
        for exported in 1..=3 {
            let missing = read_log_suffix(table.clone(), &no_blobs, &pond_id, exported)
                .await
                .unwrap();
            assert_eq!(missing, all[exported as usize..]);
        }
        assert!(
            read_log_suffix(table, &no_blobs, &pond_id, 4)
                .await
                .is_err()
        );
    }

    #[test]
    fn obsolete_commit_tip_is_rejected() {
        let obsolete = b"dp.commit.3\nintentionally-not-a-current-commit";
        assert!(log_tip_hash(obsolete).is_err());
    }
}
