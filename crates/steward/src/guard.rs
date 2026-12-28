// SPDX-FileCopyrightText: 2025 Caspar Water Company
//
// SPDX-License-Identifier: Apache-2.0

//! Steward Transaction Guard - Wraps tlogfs transaction with audit logging

mod post_commit;
mod pre_commit;
mod recording;
mod reserved_nodes;
mod series_identity;

use crate::{
    PondTxnMetadata, StewardError,
    control_table::{CommitSpine, ControlTable, TransactionType},
    write_lock::WriteLockGuard,
};
use log::{debug, info};
use std::ops::Deref;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use tinyfs::FS;
use tlogfs::transaction_guard::TransactionGuard;

struct ExpectedContentRoots {
    root_tree_hash: String,
    manifest_root: String,
}

struct PreparedCommit {
    spine: CommitSpine,
    content_roots: ExpectedContentRoots,
    index_bytes: Vec<u8>,
}

/// Steward transaction guard wraps TLogFS transaction with control table lifecycle tracking
pub struct StewardTransactionGuard<'a> {
    /// The underlying tlogfs transaction guard
    data_tx: Option<TransactionGuard<'a>>,
    trace: recording::Trace,
    txn_meta: PondTxnMetadata,
    /// Transaction type: read or write
    transaction_type: TransactionType,
    /// Reference to control table for transaction tracking
    control_table: &'a mut ControlTable,
    /// Ship's in-memory allocator, advanced at begin and restored when a write
    /// aborts before the underlying TLogFS transaction commits.
    last_write_seq: &'a mut i64,
    /// Start time for duration tracking
    start_time: std::time::Instant,
    /// Pond path for reloading OpLogPersistence during post-commit
    pond_path: PathBuf,
    /// Track if commit() was called to record failure on drop if not
    committed: bool,
    /// Process-level write lock held for the lifetime of this transaction
    /// when `transaction_type == Write`.  Releases automatically on Drop
    /// (the underlying FD closes, which unlocks at the kernel level).
    /// `None` for read transactions (no exclusion needed).
    #[allow(dead_code)]
    write_lock: Option<WriteLockGuard>,
    /// Limiter usage queued by earlier remote activity. It is emitted only
    /// after this transaction has another real data change, so telemetry can
    /// never turn a factory no-op into a commit.
    pending_usage: Vec<crate::limiter_usage::UsageSample>,
    /// Number of pending samples successfully added to this transaction.
    emitted_usage: usize,
    expected_content_roots: Option<ExpectedContentRoots>,
    parent_snapshot: Arc<series_identity::ParentSnapshot>,
    pre_commit_hooks: Vec<pre_commit::Hook>,
    /// When set, [`Self::commit`] skips factory execution and remote publication.
    ///
    /// A staged capsule import recreates namespace content that includes
    /// `/system/run/*` factory configs and `/sys/remotes/*` attachments
    /// verbatim (they are ordinary namespace entries the capsule preserves),
    /// but the design requires normal dispatch to stay inert until the
    /// operator explicitly unseals the target (`docs/planning/0098-recovery-capsules/recovery-capsule-design.md`,
    /// "Active remote safety"). Without this flag, committing a restored
    /// push-mode remote or run config mid-staging would push or execute
    /// against a not-yet-verified, not-yet-sealed pond.
    suppress_post_commit: bool,
}

impl<'a> StewardTransactionGuard<'a> {
    /// Create a new steward transaction guard
    pub(crate) fn new<P: AsRef<Path>>(
        data_tx: TransactionGuard<'a>,
        txn_meta: &PondTxnMetadata,
        transaction_type: TransactionType,
        control_table: &'a mut ControlTable,
        last_write_seq: &'a mut i64,
        path: P,
        write_lock: Option<WriteLockGuard>,
        pending_usage: Vec<crate::limiter_usage::UsageSample>,
    ) -> Self {
        Self {
            data_tx: Some(data_tx),
            trace: recording::Trace::begin(control_table, txn_meta, transaction_type, None),
            txn_meta: txn_meta.clone(),
            transaction_type,
            control_table,
            last_write_seq,
            start_time: std::time::Instant::now(),
            pond_path: path.as_ref().to_path_buf(),
            committed: false,
            write_lock,
            pending_usage,
            emitted_usage: 0,
            expected_content_roots: None,
            parent_snapshot: Arc::default(),
            pre_commit_hooks: Vec::new(),
            suppress_post_commit: false,
        }
    }

    /// Suppress post-commit factory execution and remote auto-push for this
    /// transaction only (see [`Self::suppress_post_commit`] field docs).
    ///
    /// Restricted to the crate: this is a narrow safety valve for staged
    /// capsule import and restore bootstrap, not a general-purpose knob for
    /// ordinary writes.
    #[must_use]
    pub(crate) fn suppressing_post_commit(mut self) -> Self {
        self.suppress_post_commit = true;
        self
    }

    /// Get the transaction ID
    #[must_use]
    pub fn txn_meta(&self) -> &PondTxnMetadata {
        &self.txn_meta
    }

    /// Get the transaction type
    #[must_use]
    pub fn transaction_type(&self) -> TransactionType {
        self.transaction_type
    }

    /// Check if this is a write transaction
    #[must_use]
    pub fn is_write_transaction(&self) -> bool {
        self.transaction_type == TransactionType::Write
    }

    /// Check if this is a read transaction
    #[must_use]
    pub fn is_read_transaction(&self) -> bool {
        self.transaction_type == TransactionType::Read
    }

    /// Get access to the control table for querying transaction metadata
    /// This allows accessing control table data without violating borrow rules
    #[must_use]
    pub fn control_table(&self) -> &ControlTable {
        self.control_table
    }

    /// Take the underlying transaction guard (for commit)
    pub(crate) fn take_transaction(&mut self) -> Option<TransactionGuard<'a>> {
        self.data_tx.take()
    }

    /// Get access to the underlying transaction state (for queries)
    ///
    /// Prefer `provider_context()` when all you need is a `ProviderContext`.
    /// Internal only -- external callers should use convenience methods
    /// (`provider_context()`, `get_factory_for_node()`, `query_records()`).
    pub(crate) fn state(&self) -> Result<tlogfs::persistence::State, tlogfs::TLogFSError> {
        self.data_tx
            .as_ref()
            .ok_or_else(|| {
                tlogfs::TLogFSError::TinyFS(tinyfs::Error::Other(
                    "Transaction guard has been consumed".to_string(),
                ))
            })?
            .state()
    }

    /// Get a `ProviderContext` for this transaction.
    ///
    /// This is the preferred way to get provider/factory context. It avoids
    /// exposing tlogfs internals (`State`) to callers that only need to
    /// create table providers or initialize factories.
    pub fn provider_context(&self) -> Result<tinyfs::ProviderContext, tlogfs::TLogFSError> {
        let state = self.state()?;
        Ok(state
            .as_provider_context()
            .with_table_series_identity(Arc::new(series_identity::Lookup {
                state,
                pond_id: self.control_table.pond_metadata().pond_id,
                pond_path: self.pond_path.clone(),
                parent: self.parent_snapshot.clone(),
            })))
    }

    /// Look up the factory name associated with a filesystem node.
    ///
    /// Returns `Ok(Some(name))` if the node was created by a factory,
    /// `Ok(None)` if it is a static (non-factory) node.
    pub async fn get_factory_for_node(
        &self,
        id: tinyfs::FileID,
    ) -> Result<Option<String>, tlogfs::TLogFSError> {
        self.state()?.get_factory_for_node(id).await
    }

    /// Get the factory name and config bytes for a dynamic node.
    ///
    /// Works for both file-based and directory-based dynamic nodes.
    /// Returns `Ok(Some((factory_name, config_bytes)))` if the node
    /// has factory config, `Ok(None)` otherwise.
    pub async fn get_dynamic_node_config(
        &self,
        id: tinyfs::FileID,
    ) -> Result<Option<(String, Vec<u8>)>, tlogfs::TLogFSError> {
        self.state()?.get_dynamic_node_config(id).await
    }

    /// Query oplog records for a filesystem node.
    ///
    /// Returns the version history entries for the given file.
    pub async fn query_records(
        &self,
        id: tinyfs::FileID,
    ) -> Result<Vec<tlogfs::OplogEntry>, tlogfs::TLogFSError> {
        self.state()?.query_records(id).await
    }

    /// Get the commit history from the underlying Delta table.
    ///
    /// Returns a list of `CommitInfo` entries (most recent first).
    /// Pass `limit` to restrict how many entries are returned.
    pub async fn get_commit_history(
        &self,
        limit: Option<usize>,
    ) -> Result<Vec<deltalake::kernel::CommitInfo>, tlogfs::TLogFSError> {
        self.data_persistence()
            .map_err(|e| tlogfs::TLogFSError::TinyFS(tinyfs::Error::Other(e.to_string())))?
            .get_commit_history(limit)
            .await
    }

    /// Get the on-disk store path for the data filesystem.
    pub fn store_path(&self) -> Result<PathBuf, tlogfs::TLogFSError> {
        Ok(self
            .data_persistence()
            .map_err(|e| tlogfs::TLogFSError::TinyFS(tinyfs::Error::Other(e.to_string())))?
            .store_path()
            .clone())
    }

    /// Initialize the root directory in the oplog.
    ///
    /// This is used during pond creation / restoration to set up the
    /// filesystem root. Most callers should use `Ship::create_pond("test-host")` instead.
    pub async fn initialize_root_directory(&self) -> Result<(), tlogfs::TLogFSError> {
        self.state()?.initialize_root_directory().await
    }

    /// Get access to the underlying data persistence layer for read operations
    /// This allows access to the DeltaTable and other query components.
    /// Internal only -- external callers should use convenience methods
    /// (`get_commit_history()`, `store_path()`) instead.
    pub(crate) fn data_persistence(
        &self,
    ) -> Result<&tlogfs::OpLogPersistence, tlogfs::TLogFSError> {
        Ok(self
            .data_tx
            .as_ref()
            .ok_or_else(|| {
                tlogfs::TLogFSError::TinyFS(tinyfs::Error::Other(
                    "Transaction guard has been consumed".to_string(),
                ))
            })?
            .persistence())
    }

    /// Get or create a DataFusion SessionContext with TinyFS ObjectStore registered
    ///
    /// This method ensures a single SessionContext per transaction, preventing
    /// ObjectStore registry conflicts when creating multiple table providers.
    /// Delegates to the underlying TLogFS transaction guard.
    pub async fn session_context(
        &mut self,
    ) -> Result<Arc<datafusion::execution::context::SessionContext>, tlogfs::TLogFSError> {
        self.data_tx
            .as_mut()
            .ok_or_else(|| {
                tlogfs::TLogFSError::TinyFS(tinyfs::Error::Other(
                    "Transaction guard has been consumed".to_string(),
                ))
            })?
            .session_context()
            .await
    }

    /// Abort the transaction and record it as failed
    /// Use this when an error occurs that should be recorded in the control table
    pub async fn abort(mut self, error: impl std::fmt::Display) -> StewardError {
        let error_msg = error.to_string();
        self.rollback(&error_msg, "caller").await;
        StewardError::Aborted(error_msg)
    }

    pub(crate) async fn abort_preserving(self, error: StewardError) -> StewardError {
        self.abort_at(error, "caller").await
    }

    async fn abort_at(mut self, error: StewardError, stage: &str) -> StewardError {
        self.rollback(&error.to_string(), stage).await;
        error
    }

    async fn rollback(&mut self, error_msg: &str, stage: &str) {
        let duration_ms = self.start_time.elapsed().as_millis() as i64;
        debug!(
            "Aborting steward transaction {} (seq={}): {}",
            self.txn_meta.user.txn_id, self.txn_meta.txn_seq, error_msg
        );

        // Record the failure in control table — writes only (reads no
        // longer have a matching Begin record).
        if self.transaction_type == TransactionType::Write
            && let Err(e) = self
                .control_table
                .record_failed(
                    &self.txn_meta,
                    self.transaction_type,
                    error_msg.to_string(),
                    duration_ms,
                )
                .await
        {
            self.trace.audit_failed("abort");
            log::error!("Failed to record transaction failure: {}", e);
        }

        // Drop the transaction guard without committing (will rollback)
        if self.transaction_type == TransactionType::Write {
            *self.last_write_seq = self.txn_meta.txn_seq - 1;
        }
        self.committed = true; // Mark as handled to avoid Drop warning
        drop(self.data_tx.take());
        self.trace.stopped("aborted", stage);
    }

    pub(crate) fn expect_content_roots(
        &mut self,
        root_tree_hash: sync_store::content::ObjectHash,
        manifest_root: sync_store::content::ObjectHash,
    ) {
        self.expected_content_roots = Some(ExpectedContentRoots {
            root_tree_hash: root_tree_hash.to_hex(),
            manifest_root: manifest_root.to_hex(),
        });
    }

    async fn prepare_commit(&self) -> Result<Option<PreparedCommit>, StewardError> {
        let mut prepared_commit = None;
        if self.transaction_type == TransactionType::Write {
            let data_tx = self.data_tx.as_ref().ok_or_else(|| {
                StewardError::DataInit(tlogfs::TLogFSError::TinyFS(tinyfs::Error::Other(
                    "Transaction already consumed".to_string(),
                )))
            })?;
            let (pending_records, modified_dirs) =
                data_tx.state()?.pending_operation_counts_exact().await;
            let reserve = pending_records > 0 || modified_dirs > 0;
            self.trace
                .pending(Some((pending_records, modified_dirs)), reserve);
            if reserve {
                prepared_commit = Some(
                    reserved_nodes::write_reserved_nodes(
                        data_tx,
                        &self.pond_path,
                        self.control_table.pond_id_uuid(),
                        &self.txn_meta,
                        &self.parent_snapshot,
                    )
                    .await?,
                );
            }
        }

        if let Some(expected) = &self.expected_content_roots {
            let actual = if let Some(prepared) = &prepared_commit {
                (
                    prepared.content_roots.root_tree_hash.clone(),
                    prepared.content_roots.manifest_root.clone(),
                )
            } else {
                let data_tx = self.data_tx.as_ref().ok_or_else(|| {
                    StewardError::DataInit(tlogfs::TLogFSError::TinyFS(tinyfs::Error::Other(
                        "Transaction already consumed".to_string(),
                    )))
                })?;
                let pond_id = self.control_table.pond_id_uuid().to_string();
                let current = crate::content_tree::in_txn_content_state(
                    data_tx.persistence().table().clone(),
                    Vec::new(),
                    &pond_id,
                )
                .await?;
                let (manifest_root, _) =
                    sync_store::content::build_manifest_map(&current.manifest_records)
                        .map_err(StewardError::Content)?;
                (current.root_tree_hash.to_hex(), manifest_root.to_hex())
            };
            let mismatch = if actual.0 != expected.root_tree_hash {
                Some(format!(
                    "precommit root tree is {} but expected {}",
                    actual.0, expected.root_tree_hash
                ))
            } else if actual.1 != expected.manifest_root {
                Some(format!(
                    "precommit manifest root is {} but expected {}",
                    actual.1, expected.manifest_root
                ))
            } else {
                None
            };
            if let Some(error) = mismatch {
                return Err(StewardError::Content(error));
            }
        }

        Ok(prepared_commit)
    }

    async fn emit_pending_usage_after_real_change(&mut self) -> Result<(), StewardError> {
        if self.transaction_type != TransactionType::Write
            || self.pending_usage.is_empty()
            || self.expected_content_roots.is_some()
        {
            return Ok(());
        }
        let data_tx = self.data_tx.as_ref().ok_or_else(|| {
            StewardError::DataInit(tlogfs::TLogFSError::TinyFS(tinyfs::Error::Other(
                "Transaction already consumed".to_string(),
            )))
        })?;
        let (pending_records, modified_dirs) =
            data_tx.state()?.pending_operation_counts_exact().await;
        if pending_records == 0 && modified_dirs == 0 {
            return Ok(());
        }

        match crate::limiter_usage::emit(data_tx, &self.pending_usage).await {
            Ok(()) => self.emitted_usage = self.pending_usage.len(),
            Err(error) => {
                log::error!(
                    "limiter usage: failed to emit queued samples; preserving them for retry: \
                     {error}"
                );
            }
        }
        Ok(())
    }

    /// Returns the committed Delta version for a changed write, or `None` for a read or no-op.
    /// A post-commit dispatch error is returned after the local write is durable.
    pub async fn commit(self) -> Result<Option<i64>, StewardError> {
        self.commit_reporting_local_completion(|| {}).await
    }

    pub(crate) async fn commit_reporting_local_completion(
        mut self,
        local_complete: impl FnOnce(),
    ) -> Result<Option<i64>, StewardError> {
        let args_fmt = format!("{:?}", self.txn_meta.user.args);
        debug!(
            "Committing steward transaction {} {}",
            self.txn_meta.user.txn_id, args_fmt
        );

        // Hooks can turn an idle tick into a real write. Finish them before
        // checking for pending changes or computing the authoritative roots.
        if let Err(error) = self.ensure_quiescent_and_run_hooks().await {
            let stage = match &error {
                StewardError::PreCommit(_) => "pre_commit",
                _ => "quiescence",
            };
            return Err(self.abort_at(error, stage).await);
        }
        let duration_ms = self.start_time.elapsed().as_millis() as i64;

        // Incremental content tree (Phase 2, Approach A): persist the pond's
        // node manifest into the reserved index node as part of this same
        // transaction, before it is finalized.  Only write transactions that
        // actually changed something get an index-node version; a read
        // transaction (or a no-op write) leaves it untouched.
        if let Err(error) = self.emit_pending_usage_after_real_change().await {
            return Err(self.abort_at(error, "limiter_usage").await);
        }
        let prepared_commit = match self.prepare_commit().await {
            Ok(prepared) => prepared,
            Err(error) => return Err(self.abort_at(error, "prepare").await),
        };

        // Step 2: Extract the underlying transaction guard and commit it.
        let data_tx = self.take_transaction().ok_or_else(|| {
            StewardError::DataInit(tlogfs::TLogFSError::TinyFS(tinyfs::Error::Other(
                "Transaction already consumed".to_string(),
            )))
        })?;
        let commit_result = data_tx.commit().await;

        // Step 3: Record transaction lifecycle in control table based on result
        match commit_result {
            Ok((Some(new_version), persistence)) => {
                self.trace.committed(new_version);
                // Write transaction committed successfully; the version is
                // the one the FinalizedCommit returned (D5.7a.2) rather
                // than pre_commit_version + 1 arithmetic.

                // VALIDATION: If this was marked as a read transaction but wrote data, fail.
                // Reads no longer leave a Begin record, so there's nothing to terminate in
                // the control table — the in-memory error is sufficient.
                if self.transaction_type == TransactionType::Read {
                    return Err(StewardError::ReadTransactionAttemptedWrite);
                }

                // The post-commit path records a `DataCommitted` control row.
                // Under Decision D9 the authoritative content roots are stamped
                // in-transaction into the commit-log node (by
                // `write_reserved_nodes`), so this path no longer folds the
                // content tree -- step 4b retired that second O(n) fold, leaving
                // the incremental in-transaction fold as the sole content-root
                // computation.  Step 5b then retired the per-partition
                // checksums entirely: the per-directory tree hashes in the
                // content tree subsume them.
                let pond_id = self.control_table.pond_id_uuid();

                // Content-graph spine (Decision D9): the authoritative spine was
                // already stamped into the pond-resident commit-log node, in the
                // same Delta transaction as the data, by `write_reserved_nodes`.
                // The control-table copy recorded below is a disposable,
                // rebuildable cache -- not the source of truth.
                let (commit_spine, index_bytes) = prepared_commit
                    .map_or((None, None), |prepared| {
                        (Some(prepared.spine), Some(prepared.index_bytes))
                    });

                // The leaf appended to the transparency log is the commit
                // object of this commit; a spine is present exactly when the
                // reserved commit-log node got a new leaf this transaction.
                let has_leaf = commit_spine.is_some();

                if let Some(index_bytes) = index_bytes
                    && let Err(error) =
                        crate::local_content::LocalContentStore::new(&self.pond_path)
                            .write_manifest_root_cursor(&pond_id.to_string(), &index_bytes)
                {
                    log::warn!(
                        "committed manifest-root cursor could not be refreshed; the next \
                         operation will recover it from the reserved index: {error}"
                    );
                }

                self.control_table
                    .record_data_committed(
                        &self.txn_meta,
                        self.transaction_type,
                        new_version,
                        duration_ms,
                        commit_spine,
                    )
                    .await
                    .map_err(|e| {
                        self.trace.audit_failed("commit");
                        StewardError::ControlTable(format!("Failed to record commit: {}", e))
                    })?;
                info!(
                    "Steward transaction {} committed (seq={}, version={})",
                    self.txn_meta.user.txn_id, self.txn_meta.txn_seq, new_version
                );
                local_complete();

                // Materialize/reconcile the transparency-log tiles for this
                // commit (Decision D5/D9).  This is a best-effort publishing
                // step after the authoritative Delta commit: a failure here is
                // logged but never unwinds the commit, matching the post-commit
                // factory/remote model below.  It reconciles the tile export
                // against the pond-resident commit-log node, so a previously
                // dropped append (crash, I/O error, unwritable `{POND}/tlog`)
                // self-heals on the next commit.
                if has_leaf {
                    crate::content_tree::materialize_tlog(
                        &self.pond_path,
                        persistence.table().clone(),
                        pond_id,
                    )
                    .await;
                }

                // Mark as committed
                self.committed = true;

                // The usage rows emitted at begin are now durable, so drop
                // them from the control queue.  This happens before the
                // post-commit push below, which will queue fresh samples of
                // its own -- and `drop_emitted` removes a prefix rather than
                // clearing, so those survive.
                let emitted = self.emitted_usage;
                if emitted > 0 {
                    crate::limiter_usage::drop_emitted(self.control_table, emitted).await;
                }

                self.dispatch_post_commit(Some(persistence)).await?;

                Ok(Some(new_version))
            }
            Ok((None, _persistence)) => {
                // Read-only transaction completed successfully (or write
                // that produced no changes).  Reads no longer leave audit
                // rows in the control table; only write-no-ops do.
                if self.transaction_type == TransactionType::Write {
                    self.trace.unchanged();
                    self.control_table
                        .record_completed(&self.txn_meta, self.transaction_type, duration_ms)
                        .await
                        .map_err(|e| {
                            self.trace.audit_failed("completion");
                            StewardError::ControlTable(format!(
                                "Failed to record completion: {}",
                                e
                            ))
                        })?;
                    debug!(
                        "Write-no-op steward transaction {} completed (seq={})",
                        self.txn_meta.user.txn_id, self.txn_meta.txn_seq
                    );
                    self.committed = true;
                    local_complete();
                    self.dispatch_post_commit(None).await?;
                } else {
                    self.trace.read();
                    debug!(
                        "Read-only steward transaction {} completed (seq={})",
                        self.txn_meta.user.txn_id, self.txn_meta.txn_seq
                    );
                    self.committed = true;
                }
                Ok(None)
            }
            Err(e) => {
                self.trace.stopped("failed", "commit");
                // Transaction failed - record error (writes only; reads
                // never recorded a Begin so there's nothing to terminate).
                let error_msg = format!("{}", e);
                if self.transaction_type == TransactionType::Write {
                    *self.last_write_seq = self.txn_meta.txn_seq - 1;
                    self.control_table
                        .record_failed(
                            &self.txn_meta,
                            self.transaction_type,
                            error_msg.clone(),
                            duration_ms,
                        )
                        .await
                        .map_err(|e| {
                            self.trace.audit_failed("failure");
                            StewardError::ControlTable(format!("Failed to record failure: {}", e))
                        })?;
                }
                self.committed = true;
                Err(StewardError::DataInit(tlogfs::TLogFSError::TinyFS(e)))
            }
        }
    }
}

impl<'a> Deref for StewardTransactionGuard<'a> {
    type Target = FS;

    fn deref(&self) -> &Self::Target {
        self.data_tx
            .as_ref()
            .expect("Transaction guard has been consumed")
    }
}

impl<'a> Drop for StewardTransactionGuard<'a> {
    fn drop(&mut self) {
        if self.data_tx.is_some() && !self.committed {
            self.trace.stopped("dropped", "guard");
            if self.transaction_type == TransactionType::Write {
                *self.last_write_seq = self.txn_meta.txn_seq - 1;
            }
            // Transaction was neither committed nor explicitly failed
            // This happens when an error occurs before commit() is called
            // The transaction will rollback but we can't record failure here (Drop isn't async)
            log::warn!(
                "Steward transaction guard dropped without commit - transaction will rollback (txn={}, seq={}). \
                 Note: This transaction will show as INCOMPLETE in control table.",
                self.txn_meta.user.txn_id,
                self.txn_meta.txn_seq,
            );
        }
    }
}
