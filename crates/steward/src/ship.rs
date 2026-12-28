// SPDX-FileCopyrightText: 2025 Caspar Water Company
//
// SPDX-License-Identifier: Apache-2.0

//! Ship - Transaction coordinator managing data filesystem and control table

mod bootstrap;
mod maintenance;
mod recovery;
#[cfg(test)]
mod tests;

pub use maintenance::{CollapseReport, CompactOutcome};

use crate::{
    StewardError, StewardTransactionGuard,
    control_table::{ControlTable, TransactionType},
    get_control_path, get_data_path,
    write_lock::WriteLockGuard,
};
use anyhow::Result;
use log::{debug, warn};
use std::ops::AsyncFnOnce;
use std::path::{Path, PathBuf};
use tlogfs::{OpLogPersistence, PondTxnMetadata, PondUserMetadata};

/// Ship manages the data filesystem (OpLogPersistence) and control table (ControlTable)
/// providing transaction coordination, audit logging, and post-commit action sequencing
pub struct Ship {
    data_persistence: OpLogPersistence,
    control_table: ControlTable,
    last_write_seq: i64,
    pond_path: PathBuf,
}

enum WriteOrigin {
    Local,
    Replay,
}

impl Ship {
    fn acquire_write_lock(&self, meta: &PondTxnMetadata) -> Result<WriteLockGuard, StewardError> {
        WriteLockGuard::try_acquire_for_write(&get_control_path(&self.pond_path), meta)
    }

    fn data_delta_version(&self) -> Result<i64, StewardError> {
        let version = self.data_persistence.table().version().ok_or_else(|| {
            StewardError::DeltaLake("data table has no committed Delta version".to_string())
        })?;
        i64::try_from(version)
            .map_err(|_| StewardError::DeltaLake("Delta table version exceeds i64".to_string()))
    }

    /// Execute operations within a scoped write transaction.
    ///
    /// Runs the async closure with `&FS` access, auto-commits on `Ok`,
    /// auto-aborts on `Err`. The closure's error type must convert into
    /// `StewardError` (which `tinyfs::Error` and `tlogfs::TLogFSError` do
    /// via `#[from]` impls -- just use `?`).
    pub async fn write_transaction<F>(
        &mut self,
        meta: &PondUserMetadata,
        f: F,
    ) -> Result<(), StewardError>
    where
        F: for<'a> AsyncFnOnce(&'a tinyfs::FS) -> Result<(), StewardError>,
    {
        debug!("Beginning write transaction {:?}", meta);
        let tx = self.begin_write(meta).await?;
        let result = f(&tx).await;
        finish_scoped_write(tx, result).await
    }

    /// Apply a backup transaction using the source sequence and metadata.
    pub async fn replay_transaction<F, R>(
        &mut self,
        txn_meta: &PondTxnMetadata,
        f: F,
    ) -> Result<R, StewardError>
    where
        F: for<'a> FnOnce(
            &'a StewardTransactionGuard<'a>,
            &'a tinyfs::FS,
        ) -> std::pin::Pin<
            Box<dyn Future<Output = Result<R, StewardError>> + Send + 'a>,
        >,
    {
        debug!(
            "Replaying transaction txn_seq={} {:?}",
            txn_meta.txn_seq, txn_meta.user.args
        );

        let tx = self.begin_transaction_replay(txn_meta).await?;
        let result = f(&tx, &tx).await;
        finish_scoped_write(tx, result).await
    }

    /// Get a reference to the control table for querying pond settings
    #[must_use]
    pub fn control_table(&self) -> &ControlTable {
        &self.control_table
    }

    /// Get a mutable reference to the control table for modifying pond settings
    pub fn control_table_mut(&mut self) -> &mut ControlTable {
        &mut self.control_table
    }

    /// On-disk pond directory (the parent of `data/` and `control/`).
    /// Used by sync-remote integration for the steward adapter's `path()`.
    #[must_use]
    pub fn pond_path(&self) -> &Path {
        &self.pond_path
    }

    /// Return the durable write freeze, if this pond is frozen.
    pub fn write_freeze(&self) -> Result<Option<crate::WriteFreeze>, StewardError> {
        crate::write_lock::read_write_freeze(&get_control_path(&self.pond_path))
    }

    /// Atomically freeze data writes after all earlier writers have completed.
    ///
    /// The same process-level lock used by every data-write path serializes
    /// marker creation. If a writer is active, this fails with
    /// [`StewardError::PondLocked`] and the operator must retry.
    pub async fn freeze_writes(
        &mut self,
        meta: &PondUserMetadata,
        reason: String,
    ) -> Result<(crate::WriteFreeze, bool), StewardError> {
        let reason = reason.trim();
        if reason.is_empty() {
            return Err(StewardError::Aborted(
                "write freeze requires a non-empty reason".to_string(),
            ));
        }

        let control_dir = get_control_path(&self.pond_path);
        let txn_meta = PondTxnMetadata::new(self.last_write_seq + 1, meta.clone());
        let _write_lock = WriteLockGuard::try_acquire(&control_dir, &txn_meta)?;
        if let Some(existing) = crate::write_lock::read_write_freeze(&control_dir)? {
            return Ok((existing, false));
        }

        // Reload after acquiring the lock so a writer that completed between
        // opening Ship and acquiring exclusion cannot leave stale state here.
        let fresh_control = ControlTable::open(&control_dir).await?;
        let pond_id = fresh_control.get_pond_metadata().pond_id.to_string();
        let data_path = get_data_path(&self.pond_path);
        let data_url = url::Url::from_directory_path(&data_path)
            .or_else(|_| url::Url::from_file_path(&data_path))
            .map_err(|_| {
                StewardError::Aborted(format!(
                    "cannot form a URL from pond data path {}",
                    data_path.display()
                ))
            })?;
        let fresh_data = deltalake::open_table(data_url)
            .await
            .map_err(|error| StewardError::DeltaLake(error.to_string()))?;
        let source_tip = crate::content_tree::log_tip_commit_hash(fresh_data, &data_path, &pond_id)
            .await?
            .map(|tip| tip.to_hex());
        let freeze = crate::WriteFreeze::new(pond_id, source_tip, reason.to_string());
        let created = crate::write_lock::create_write_freeze(&control_dir, &freeze)?;
        Ok((freeze, created))
    }

    /// Remove the durable write freeze while holding process-level exclusion.
    pub fn unfreeze_writes(
        &mut self,
        meta: &PondUserMetadata,
    ) -> Result<Option<crate::WriteFreeze>, StewardError> {
        let control_dir = get_control_path(&self.pond_path);
        let txn_meta = PondTxnMetadata::new(self.last_write_seq + 1, meta.clone());
        let _write_lock = WriteLockGuard::try_acquire(&control_dir, &txn_meta)?;
        crate::write_lock::remove_write_freeze(&control_dir)
    }

    /// Borrow the data persistence layer.  The sync-remote adapter uses
    /// this to read the underlying Delta table for `actions_at_version`
    /// and `read_data_file`.
    #[must_use]
    pub fn data_persistence(&self) -> &OpLogPersistence {
        &self.data_persistence
    }

    /// Mutable view of the data persistence layer.  The sync-remote
    /// adapter uses this to commit foreign Delta actions in
    /// `apply_pulled_bundle` and to drop pond rows.
    pub fn data_persistence_mut(&mut self) -> &mut OpLogPersistence {
        &mut self.data_persistence
    }

    /// Highest write txn_seq this Ship has allocated locally (0 if
    /// none).  The sync-remote `pond push` driver reads this to know
    /// the upper bound for its push loop.
    #[must_use]
    pub fn last_write_seq(&self) -> i64 {
        self.last_write_seq
    }

    /// Bump the in-memory `last_write_seq` allocator to at least `seq`.
    ///
    /// Used by `ShipRemoteSteward::apply_pulled_bundle` in MIRROR mode
    /// to keep Ship's allocator ahead of any sequence numbers that a
    /// pulled bundle injected into the data store.  Does nothing when
    /// `seq <= self.last_write_seq`.
    pub fn sync_last_write_seq(&mut self, seq: i64) {
        if seq > self.last_write_seq {
            debug!(
                "Advancing last_write_seq {} -> {} after pulled bundle apply",
                self.last_write_seq, seq
            );
            self.last_write_seq = seq;
        }
    }

    /// Read at the current sequence without taking the write lock or adding audit rows.
    pub async fn begin_read(
        &mut self,
        meta: &PondUserMetadata,
    ) -> Result<StewardTransactionGuard<'_>, StewardError> {
        let txn = PondTxnMetadata::new(self.last_write_seq, meta.clone());
        debug!("Beginning steward read transaction {txn:?}");
        let data_tx = self.data_persistence.begin_read(&txn).await?;
        Ok(StewardTransactionGuard::new(
            data_tx,
            &txn,
            TransactionType::Read,
            &mut self.control_table,
            &mut self.last_write_seq,
            &self.pond_path,
            None,
            Vec::new(),
        ))
    }

    pub async fn begin_write(
        &mut self,
        meta: &PondUserMetadata,
    ) -> Result<StewardTransactionGuard<'_>, StewardError> {
        let txn = PondTxnMetadata::new(self.last_write_seq + 1, meta.clone());
        self.start_write(&txn, WriteOrigin::Local).await
    }

    /// Opt this producer write into the named local `/system/precommit/` factories.
    /// Names are single directory entries. Configuration is captured before the
    /// caller can write; commit runs the hooks in lexical order, even on idle ticks.
    pub async fn begin_write_with_hooks(
        &mut self,
        meta: &PondUserMetadata,
        names: &[&str],
        evaluation_time: chrono::DateTime<chrono::Utc>,
    ) -> Result<StewardTransactionGuard<'_>, StewardError> {
        if names.is_empty() {
            return self.begin_write(meta).await;
        }
        if self.control_table.post_commit_dispatch_suppressed() {
            return Err(StewardError::PreCommit(
                "cannot enable hooks while pond dispatch is suppressed".into(),
            ));
        }
        let mut tx = self.begin_write(meta).await?;
        if let Err(error) = tx.prepare_hooks(names, evaluation_time).await {
            return Err(tx.abort_preserving(error).await);
        }
        Ok(tx)
    }

    /// Begin a write transaction whose commit will not trigger post-commit
    /// factory execution or remote auto-push (see
    /// [`StewardTransactionGuard::suppressing_post_commit`]).
    ///
    /// Restricted to the crate: used by staged capsule import and restore
    /// bootstrap, which recreate `/system/run/*` and `/sys/remotes/*`
    /// namespace content but must keep it inert until the target is ready.
    pub(crate) async fn begin_write_suppressed(
        &mut self,
        meta: &PondUserMetadata,
    ) -> Result<StewardTransactionGuard<'_>, StewardError> {
        Ok(self.begin_write(meta).await?.suppressing_post_commit())
    }

    /// Replay requires the next sequence exactly; reject an out-of-order bundle before writing an audit row.
    pub async fn begin_transaction_replay(
        &mut self,
        txn_meta: &PondTxnMetadata,
    ) -> Result<StewardTransactionGuard<'_>, StewardError> {
        let txn_seq = txn_meta.txn_seq;
        let expected_seq = self.last_write_seq + 1;
        if txn_meta.txn_seq != expected_seq {
            return Err(StewardError::ControlTable(format!(
                "Transaction replay sequence mismatch: bundle has txn_seq={} but replica expects {}. \
                Bundles must be applied in sequential order without gaps.",
                txn_seq, expected_seq
            )));
        }

        self.start_write(txn_meta, WriteOrigin::Replay).await
    }

    async fn start_write(
        &mut self,
        txn_meta: &PondTxnMetadata,
        origin: WriteOrigin,
    ) -> Result<StewardTransactionGuard<'_>, StewardError> {
        debug!("Beginning steward write transaction {txn_meta:?}");
        let write_lock = self.acquire_write_lock(txn_meta)?;
        self.control_table
            .record_begin(txn_meta, None, TransactionType::Write)
            .await
            .map_err(|e| {
                StewardError::ControlTable(format!("Failed to record transaction begin: {}", e))
            })?;

        let data_tx = match self.data_persistence.begin_write(txn_meta).await {
            Ok(data_tx) => data_tx,
            Err(error) => {
                if let Err(record_error) = self
                    .control_table
                    .record_failed(txn_meta, TransactionType::Write, error.to_string(), 0)
                    .await
                {
                    log::error!("Failed to record data transaction begin failure: {record_error}");
                }
                return Err(StewardError::DataInit(error));
            }
        };
        self.last_write_seq = txn_meta.txn_seq;
        // Replicas replay source data without adding the destination's queued usage.
        let pending_usage = match origin {
            WriteOrigin::Local => crate::limiter_usage::read_pending(&self.control_table).await,
            WriteOrigin::Replay => Vec::new(),
        };

        Ok(StewardTransactionGuard::new(
            data_tx,
            txn_meta,
            TransactionType::Write,
            &mut self.control_table,
            &mut self.last_write_seq,
            &self.pond_path,
            Some(write_lock),
            pending_usage,
        ))
    }

    /// Commit a steward transaction guard with proper sequencing
    ///
    /// Returns the data-FS Delta version of a successful write commit
    /// (`Ok(Some(v))`); returns `Ok(None)` for a read transaction or a
    /// write that produced no changes.
    pub async fn commit_transaction(
        &mut self,
        guard: StewardTransactionGuard<'_>,
    ) -> Result<Option<i64>, StewardError> {
        // Check if this is a write transaction before consuming the guard
        let is_write = guard.is_write_transaction();

        // Commit the guard (this releases the borrow on control_table)
        let commit_result = guard.commit().await?;

        // After a successful write, run automatic maintenance (checkpoint + vacuum)
        if is_write && commit_result.is_some() {
            match self.maintain(false, false).await {
                Ok(report) if report.data.is_some() || report.control.is_some() => {
                    debug!("Post-commit maintenance: {}", report);
                }
                Ok(_) => {}
                Err(error) => {
                    warn!("Post-commit maintenance skipped: {error}");
                }
            }
        }

        Ok(commit_result)
    }

    /// Query OpLog records for a specific transaction sequence
    ///
    /// This is a testing API that provides access to the underlying OpLog records
    /// for verification purposes. Returns tuples of (node_id_hex, part_id_hex, version).
    ///
    /// # Arguments
    /// * `txn_seq` - The transaction sequence number to query, or None for all records
    ///
    /// # Returns
    /// Vector of tuples containing (node_id, part_id, version) as hex strings and i64
    pub async fn query_oplog_records(
        &self,
        txn_seq: Option<i64>,
    ) -> Result<Vec<(String, String, i64)>, StewardError> {
        self.data_persistence
            .query_oplog_by_txn_seq(txn_seq)
            .await
            .map_err(StewardError::DataInit)
    }
}

async fn finish_scoped_write<R>(
    tx: StewardTransactionGuard<'_>,
    result: Result<R, StewardError>,
) -> Result<R, StewardError> {
    match result {
        Ok(value) => {
            _ = tx.commit().await?;
            Ok(value)
        }
        Err(error) => Err(tx.abort_preserving(error).await),
    }
}

impl std::fmt::Debug for Ship {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Ship")
            .field("pond_path", &self.pond_path)
            .field("has_data_persistence", &true)
            .finish()
    }
}
