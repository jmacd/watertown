// SPDX-FileCopyrightText: 2025 Caspar Water Company
//
// SPDX-License-Identifier: Apache-2.0

//! Factory execution and remote publication after a durable local write.

mod factories;
mod remotes;

use super::{StewardTransactionGuard, recording::Trace};
use crate::{PondTxnMetadata, StewardError, control_table::ControlTable};
use std::path::Path;

/// The primary write and each factory commit can independently cross a
/// checkpoint boundary. Publish while the writer still owns the snapshot.
pub(super) async fn publish_data_commit(
    pond_path: &Path,
    pond_id: uuid::Uuid,
    table: &deltalake::DeltaTable,
    log_update: Option<crate::content_tree::LogUpdate>,
) {
    if let Some(update) = log_update {
        crate::content_tree::materialize_tlog(pond_path, table.clone(), pond_id, update).await;
    }
    if let Err(error) = crate::maintenance::checkpoint_if_due(table, "data", false).await {
        log::error!("Pond {pond_id} committed; periodic checkpoint failed: {error}");
    }
}

pub(super) struct PostCommit<'a> {
    pond_path: &'a Path,
    txn_meta: &'a PondTxnMetadata,
    control_table: &'a mut ControlTable,
    trace: Trace,
}

impl StewardTransactionGuard<'_> {
    pub(super) async fn dispatch_post_commit(
        &mut self,
        changed: Option<&mut tlogfs::OpLogPersistence>,
    ) -> Result<(), StewardError> {
        let persistent = self.control_table.post_commit_dispatch_suppressed();
        if self.suppress_post_commit || persistent {
            log::debug!(
                "Steward transaction {} suppresses post-commit factories and remote push \
                 (transaction={}, persistent={})",
                self.txn_meta.user.txn_id,
                self.suppress_post_commit,
                persistent
            );
            let policy = if self.suppress_post_commit {
                "transaction_suppressed"
            } else {
                "pond_suppressed"
            };
            self.trace.dispatch(policy, "skipped", "skipped");
            return Ok(());
        }

        let mut post = PostCommit {
            pond_path: &self.pond_path,
            txn_meta: &self.txn_meta,
            control_table: self.control_table,
            trace: self.trace,
        };
        let Some(persistence) = changed else {
            // Even an idempotent retry must publish a previously unpushed commit.
            let remotes = post.push_remotes().await;
            self.trace.dispatch("retry", "skipped", status(&remotes));
            return remotes;
        };

        let factories = post.run_factories(persistence).await;
        // A failed factory must not keep an already-durable commit from reaching backup.
        let remotes = post.push_remotes().await;
        self.trace
            .dispatch("commit", status(&factories), status(&remotes));
        match (factories, remotes) {
            (Ok(()), Ok(())) => Ok(()),
            (Err(error), Ok(())) | (Ok(()), Err(error)) => Err(error),
            (Err(factory_error), Err(remote_error)) => Err(StewardError::Content(format!(
                "post-commit processing failed after local transaction committed: \
                 factories: {factory_error}; remotes: {remote_error}"
            ))),
        }
    }
}

fn status(result: &Result<(), StewardError>) -> &'static str {
    if result.is_ok() { "ok" } else { "failed" }
}
