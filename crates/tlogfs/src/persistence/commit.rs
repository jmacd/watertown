// SPDX-FileCopyrightText: 2025 Caspar Water Company
//
// SPDX-License-Identifier: Apache-2.0

//! Publish pending records and external Parquet files in one Delta commit,
//! then install the snapshot and version returned by that commit.

use super::{InnerState, OpLogPersistence, State, startup::SINGLE_POND_BASE};
use crate::error::TLogFSError;
use crate::schema::{DirectoryEntry, ForArrow, OplogEntry};
use crate::txn_metadata::PondTxnMetadata;
use arrow::array::{Array, Int64Array, StringArray};
use arrow::record_batch::RecordBatch;
use chrono::Utc;
use deltalake::DeltaTable;
use log::{debug, info};
use object_store::ObjectStoreExt;
use serde::{Deserialize, Serialize};
use std::collections::HashMap;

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

fn node_stats(node: &str, batch: &RecordBatch) -> String {
    let mut stats = serde_json::json!({
        "numRecords": batch.num_rows(),
        "minValues": { "node_id": node },
        "maxValues": { "node_id": node },
        "nullCount": { "node_id": 0 }
    });
    for name in ["version", "size", "collapsed_from", "collapsed_through"] {
        let column = batch
            .column_by_name(name)
            .expect("oplog column")
            .as_any()
            .downcast_ref::<Int64Array>()
            .expect("Int64 oplog column");
        stats["nullCount"][name] = column.null_count().into();
        if let Some(min) = arrow::compute::min(column) {
            stats["minValues"][name] = min.into();
            stats["maxValues"][name] = arrow::compute::max(column).expect("non-null value").into();
        }
    }
    stats.to_string()
}

impl OpLogPersistence {
    /// Commit a transaction with metadata and return the committed version
    pub(crate) async fn commit(
        &mut self,
        mut metadata: PondTxnMetadata,
    ) -> Result<Option<i64>, TLogFSError> {
        metadata.pond_id.clone_from(&self.pond_id);
        let new_seq = metadata.txn_seq;
        let base = self
            .single_pond_base
            .filter(|_| metadata.is_local_origin() && new_seq > self.local_seq());
        self.fs = None;
        let res = self
            .state
            .take()
            .ok_or(TLogFSError::Missing)?
            .commit_impl(metadata, self.table.clone(), base)
            .await?;

        let version = match res {
            Some(finalized) => {
                // Install the post-commit snapshot directly into our table
                // handle.  This avoids re-scanning the Delta log from disk
                // and — combined with the steward write lock (D5.7a.1) —
                // guarantees subsequent reads see exactly the state we
                // just wrote, not some racing peer's view.
                let version = finalized.version;
                self.single_pond_base = base
                    .and_then(|base| base.checked_add(1))
                    .filter(|next| *next == version);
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
}

impl State {
    /// Register an external parquet file for inclusion as a Delta Add action
    /// at commit time. This ensures imported parquet files are part of the
    /// same Delta commit as the normal OpLog records, maintaining the
    /// single-transaction invariant.
    pub async fn add_external_parquet(&self, action: ExternalAddAction) -> Result<(), TLogFSError> {
        let _mutation = self.begin_mutation()?;
        self.inner.lock().await.external_add_actions.push(action);
        self.mark_mutated()
    }

    async fn commit_impl(
        &mut self,
        metadata: PondTxnMetadata,
        table: DeltaTable,
        single_pond_base: Option<u64>,
    ) -> Result<Option<deltalake::kernel::transaction::FinalizedCommit>, TLogFSError> {
        // begin_commit has closed reads. Do this before awaiting storage I/O
        // so cancellation also releases transaction-owned handles.
        self.release_transaction_memo();
        self.inner
            .lock()
            .await
            .commit_impl(metadata, table, single_pond_base)
            .await
    }
}

impl InnerState {
    /// Commit pending records to Delta Lake
    async fn commit_impl(
        &mut self,
        metadata: PondTxnMetadata,
        table: DeltaTable,
        single_pond_base: Option<u64>,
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
                    record.pond_id.clone_from(&metadata.pond_id);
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
        use deltalake::kernel::transaction::{CommitBuilder, CommitProperties};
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
                let stats = node_stats(node, &filtered);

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

        let mut info = metadata.to_delta_metadata();
        if let Some(base) = single_pond_base {
            _ = info.insert(SINGLE_POND_BASE.into(), base.into());
        }
        // Delta otherwise attempts expired-log cleanup even with no checkpoint
        // hook. Steward owns checkpoint publication and explicit retention.
        let properties = CommitProperties::default()
            .with_metadata(info)
            .with_create_checkpoint(false)
            .with_cleanup_expired_logs(Some(false));
        let finalized = CommitBuilder::from(properties)
            .with_actions(all_actions)
            .build(
                Some(table.snapshot()?),
                table.log_store().clone(),
                operation,
            )
            .await?;

        debug!(
            "[OK] Single Delta commit at version {}: {} record(s) + {} external file(s)",
            finalized.version, record_count, external_count,
        );

        self.directories.clear();

        Ok(Some(finalized))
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
}
