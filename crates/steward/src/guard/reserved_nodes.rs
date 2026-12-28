// SPDX-FileCopyrightText: 2025 Caspar Water Company
//
// SPDX-License-Identifier: Apache-2.0

//! Stamp the reserved manifest index and commit log in the data transaction they describe.

use super::{ExpectedContentRoots, PreparedCommit};
use crate::content_tree::LogUpdate;
use crate::{PondTxnMetadata, StewardError};
use std::path::Path;
use tlogfs::transaction_guard::TransactionGuard;

/// Reserved directory-entry name of the pond's authoritative commit-log node
/// under the root.  Paired with the reserved [`tinyfs::LOG_NODE_UUID`]; each
/// version is one transparency-log leaf (one encoded commit object).  Excluded
/// from the content-tree fold and hidden from enumeration (design
/// `docs/planning/0084-incremental-content-tree/incremental-content-tree-design.md` Section 10, Decision D9).
const LOG_NODE_NAME: &str = ".pond-commit-log";

/// Persist the pond's node manifest into the reserved index node as part of
/// this write transaction, before it is finalized (design
/// `docs/planning/0084-incremental-content-tree/incremental-content-tree-design.md` Phase 2, Approach A).
///
/// Write the pond's two reserved nodes -- the derived node-manifest INDEX
/// node and the authoritative commit-LOG node -- as part of this
/// transaction, and return the commit spine stamped into the log.
///
/// A single in-transaction fold of the live state (committed rows plus this
/// transaction's pending records and modified directories) yields the node
/// manifest and the two content roots at once.  The manifest is written as
/// a new (collapsing) version of the INDEX node; the commit object -- built
/// from those roots and chained to the LOG node's current tip -- is appended
/// as a new version of the LOG node.  Both reserved nodes are excluded from
/// the fold, so writing them never changes `root_tree_hash`.
///
/// Because the LOG node lands in the same Delta transaction as the data
/// rows, the pond is self-describing at every committed version: the
/// authoritative spine lives in the pond, not the disposable control table
/// (Decision D9).
pub(super) async fn write_reserved_nodes(
    data_tx: &TransactionGuard<'_>,
    pond_path: &Path,
    pond_id: uuid::Uuid,
    txn_meta: &PondTxnMetadata,
    snapshot: &super::series_identity::ParentSnapshot,
) -> Result<PreparedCommit, StewardError> {
    use tokio::io::AsyncWriteExt;

    let pond_id_str = pond_id.to_string();
    let uncommitted = data_tx.state()?.uncommitted_live_rows().await?;
    let committed_table = data_tx.persistence().table().clone();

    let root = data_tx.root().await?;
    let local_store = crate::local_content::LocalContentStore::new(pond_path);
    let parent = snapshot
        .roots(&data_tx.state()?, pond_path, &pond_id_str)
        .await?;
    let parent_commit_hash = parent.map(|(tip, _)| tip);

    // The fixed local cursor is the normal baseline. Recover it from one
    // bounded latest-index query after a crash/cache loss, validating it
    // against the authoritative parent commit before use.
    let prior_manifest_bytes = match parent {
        None => None,
        Some((parent_hash, expected_root)) => {
            let cursor = local_store
                .read_manifest_root_cursor(&pond_id_str)?
                .filter(|bytes| {
                    sync_store::content::decode_manifest_root(bytes)
                        .is_ok_and(|root| root == expected_root)
                });
            match cursor {
                Some(bytes) => Some(bytes),
                None => {
                    let bytes = crate::content_tree::index_root_pointer_bytes(
                        committed_table.clone(),
                        &pond_id_str,
                    )
                    .await?
                    .ok_or_else(|| {
                        StewardError::Content(format!(
                            "parent commit {parent_hash} names manifest {expected_root}, but \
                             the reserved index pointer is absent"
                        ))
                    })?;
                    let actual = sync_store::content::decode_manifest_root(&bytes)
                        .map_err(StewardError::Content)?;
                    if actual != expected_root {
                        return Err(StewardError::Content(format!(
                            "reserved index points to {actual}, parent commit {parent_hash} \
                             names {expected_root}"
                        )));
                    }
                    local_store.write_manifest_root_cursor(&pond_id_str, &bytes)?;
                    Some(bytes)
                }
            }
        }
    };

    let inputs = crate::content_tree::incremental_spine_inputs_v2(
        committed_table.clone(),
        prior_manifest_bytes,
        uncommitted.clone(),
        &pond_id_str,
        pond_path,
    )
    .await?;

    // Design step 4b oracle: when the explicit POND_VERIFY_FOLD diagnostic
    // is enabled, the incremental roots must match a full fold of the same
    // live state. Ordinary runs in every build pay only O(change).
    if crate::content_tree::fold_verification_enabled() {
        let oracle = crate::content_tree::in_txn_content_state(
            committed_table.clone(),
            uncommitted,
            &pond_id_str,
        )
        .await?;
        assert_eq!(
            inputs.root_tree_hash, oracle.root_tree_hash,
            "incremental root_tree_hash diverged from full fold"
        );
        let (oracle_manifest_root, _) =
            sync_store::content::build_manifest_map(&oracle.manifest_records)
                .map_err(StewardError::Content)?;
        assert_eq!(
            inputs.manifest_root, oracle_manifest_root,
            "incremental manifest root diverged from full fold"
        );
    }

    local_store.put_batch(&inputs.object_bytes)?;
    local_store.put_batch(&inputs.pack_bytes)?;

    // Index node: one fixed-size manifest-root pointer per version,
    // collapsing so routine local lookup remains bounded.
    let mut index_writer = if root.exists(tinyfs::INDEX_NODE_NAME).await {
        root.async_writer_reserved_index().await?
    } else {
        let node_id = tinyfs::NodeID::from_hex_string(tinyfs::INDEX_NODE_UUID)
            .map_err(|e| StewardError::Content(format!("reserved index node id: {e}")))?;
        root.create_file_with_id(tinyfs::INDEX_NODE_NAME, node_id)
            .await?
    };
    index_writer.write_all(&inputs.index_bytes).await?;
    index_writer.shutdown().await?;

    // Commit-log node: the parent is the current log tip read from the
    // committed table (this transaction's leaf is not written yet), so the
    // new leaf chains onto the previous commit.  Each version is a distinct,
    // permanent leaf, so this is a plain (non-collapsing) append.
    let spine = crate::content_tree::build_commit_spine(
        parent_commit_hash,
        inputs.root_tree_hash,
        inputs.manifest_root,
        inputs.manifest_changes,
        inputs.introduced_objects,
        inputs.introduced_packs,
        &pond_id_str,
        txn_meta.txn_seq,
        txn_meta.user.args.join(" "),
    )?;
    let commit_object = hex::decode(&spine.commit_object)
        .map_err(|e| StewardError::Content(format!("encode commit-log leaf: {e}")))?;
    let commit_hash = sync_store::content::ObjectHash::from_hex(&spine.commit_hash)
        .map_err(StewardError::Content)?;
    let _ = local_store.put(commit_hash, &commit_object)?;
    let mut log_writer = if root.entry(LOG_NODE_NAME).await?.is_some() {
        root.async_writer_path_with_type(LOG_NODE_NAME, tinyfs::EntryType::FilePhysicalSeries)
            .await?
    } else {
        let node_id = tinyfs::NodeID::from_hex_string(tinyfs::LOG_NODE_UUID)
            .map_err(|e| StewardError::Content(format!("reserved log node id: {e}")))?;
        root.create_file_with_id(LOG_NODE_NAME, node_id).await?
    };
    log_writer.write_all(&commit_object).await?;
    log_writer.shutdown().await?;

    let log_update = if let (Some(previous_delta), Some(parent)) =
        (committed_table.version(), parent_commit_hash)
        && data_tx
            .state()?
            .is_single_log_append(&spine.commit_hash)
            .await?
    {
        LogUpdate::Append {
            previous_delta,
            parent,
            bytes: commit_object,
        }
    } else {
        LogUpdate::Reconcile
    };
    Ok(PreparedCommit {
        spine,
        log_update,
        index_bytes: inputs.index_bytes,
        content_roots: ExpectedContentRoots {
            root_tree_hash: inputs.root_tree_hash.to_hex(),
            manifest_root: inputs.manifest_root.to_hex(),
        },
    })
}
