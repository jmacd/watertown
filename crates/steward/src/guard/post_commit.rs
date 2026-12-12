// SPDX-FileCopyrightText: 2025 Caspar Water Company
//
// SPDX-License-Identifier: Apache-2.0

//! Factory execution and remote publication after a durable local write.

mod factories;
mod remotes;

use super::StewardTransactionGuard;
use crate::{PondTxnMetadata, StewardError, control_table::ControlTable};
use std::path::Path;

pub(super) struct PostCommit<'a> {
    pond_path: &'a Path,
    txn_meta: &'a PondTxnMetadata,
    control_table: &'a mut ControlTable,
}

impl StewardTransactionGuard<'_> {
    pub(super) fn post_commit(&mut self) -> PostCommit<'_> {
        PostCommit {
            pond_path: &self.pond_path,
            txn_meta: &self.txn_meta,
            control_table: self.control_table,
        }
    }
}

impl PostCommit<'_> {
    pub(super) async fn dispatch(
        &mut self,
        persistence: &mut tlogfs::OpLogPersistence,
    ) -> Result<(), StewardError> {
        let factories = self.run_factories(persistence).await;
        // A failed factory must not keep an already-durable commit from reaching backup.
        let remotes = self.push_remotes().await;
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
