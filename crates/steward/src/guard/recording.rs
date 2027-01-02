// SPDX-FileCopyrightText: 2026 Caspar Water Company
//
// SPDX-License-Identifier: Apache-2.0

//! Link decisions to the accepted begin record, not to a reusable write sequence.

use super::StewardTransactionGuard;
use crate::{ControlTable, PondTxnMetadata, TransactionType};
use utilities::{
    recording::{
        active, best_effort, execution_guid, file_path, operation, run_factory, trace_work,
        transaction,
    },
    sprintr::{self, GlobalRecordRef, context, info},
};

sprintr::attributes! {
    /// UUID of the pond on which the transaction started
    pond_id: str = "watertown.pond.id";
    /// UUID of this attempt, independent of the write sequence
    transaction_id: str = "watertown.transaction.id";
    /// Current snapshot for reads or proposed sequence for writes
    sequence: u64 = "watertown.transaction.sequence";
    /// Delta version returned by a changed write
    delta_version: u64 = "watertown.transaction.delta_version";
    /// Begin record of the write that dispatched this factory
    parent: entity(sprintr::schema::log_record) = "watertown.transaction.parent";
    /// Pending records before writing reserved nodes
    records: u64 = "watertown.transaction.pending_records";
    /// Modified directories before writing reserved nodes
    directories: u64 = "watertown.transaction.modified_directories";
    /// Whether the pending work calls for writing the reserved index and commit log
    reserved_nodes: str = "watertown.transaction.reserved_nodes";
    /// Local data result, independent of control bookkeeping and publication
    outcome: str = "watertown.transaction.outcome";
    /// Operation that failed or triggered rollback
    stage: str = "watertown.transaction.stage";
    /// Policy selected for post-commit work
    policy: str = "watertown.post_commit.policy";
    /// Result of factory discovery and dispatch, including control updates
    factories: str = "watertown.post_commit.factories";
    /// Result of remote discovery and publication, including acknowledgements
    remotes: str = "watertown.post_commit.remotes";
    /// One-based position in the parent's automatic execution queue
    ordinal: u64 = "watertown.post_commit.execution_sequence";
    /// Registered implementation of the automatic factory
    factory: str = "watertown.post_commit.factory";
    /// Access granted to an automatic factory
    access: str = "watertown.post_commit.access";
    /// Result of the automatic factory, including its bookkeeping
    factory_result: str = "watertown.post_commit.factory_outcome";
    /// Local attachment name, never the storage URL
    remote: str = "watertown.post_commit.remote";
    /// Decision or result for one remote
    publication: str = "watertown.post_commit.publication";
}

#[derive(Clone, Copy, Default)]
pub(super) struct Trace(Option<GlobalRecordRef>);

impl StewardTransactionGuard<'_> {
    /// The accepted begin record for this attempt, independent of sequence reuse.
    #[must_use]
    pub fn recorded_begin(&self) -> Option<GlobalRecordRef> {
        self.trace.0
    }
}

impl Trace {
    pub(super) fn begin(
        control: &ControlTable,
        meta: &PondTxnMetadata,
        kind: TransactionType,
        child_of: Option<(Self, i64)>,
    ) -> Self {
        if !active() {
            return Self::default();
        }
        let Some(seq) = best_effort(u64::try_from(meta.txn_seq)) else {
            return Self::default();
        };
        let pond = control.pond_id_uuid().to_string();
        let id = meta.user.txn_id.to_string();
        let start = if let Some((Self(Some(origin)), index)) = child_of {
            context!(
                "post-commit write {} on pond {} proposed sequence {}",
                transaction_id = id, pond_id = pond, sequence = seq;
                parent = origin, ordinal = index as u64
            )
        } else if kind == TransactionType::Read {
            context!(
                "read {} on pond {} at snapshot {}",
                transaction_id = id,
                pond_id = pond,
                sequence = seq
            )
        } else {
            context!(
                "write {} on pond {} proposed sequence {}",
                transaction_id = id,
                pond_id = pond,
                sequence = seq
            )
        };
        Self(
            best_effort(start.origin().ok_or("transaction begin was not accepted")).map(|record| {
                GlobalRecordRef {
                    guid: execution_guid(),
                    record,
                }
            }),
        )
    }

    fn record(self, emit: impl FnOnce(GlobalRecordRef)) {
        if let Some(start) = self.0
            && active()
        {
            emit(start);
        }
    }

    pub(super) fn pending(self, counts: Option<(usize, usize)>, reserve: bool) {
        self.record(|start| {
            let decision = if reserve { "write" } else { "skip" };
            let Some((pending, modified)) = counts else {
                info!("{} reserved nodes: pending counts unavailable", reserved_nodes = decision;
                    transaction = start);
                return;
            };
            info!(
                "{} reserved nodes: {} pending records and {} modified directories",
                reserved_nodes = decision,
                records = pending as u64,
                directories = modified as u64;
                transaction = start
            );
        });
    }

    pub(super) fn committed(self, version: i64) {
        self.record(|start| {
            if let Some(version) = best_effort(u64::try_from(version)) {
                info!("committed Delta version {}", delta_version = version;
                    transaction = start, outcome = "committed");
            }
        });
    }

    pub(super) fn unchanged(self) {
        self.record(|start| {
            info!("write completed without changes"; transaction = start, outcome = "unchanged");
        });
    }

    pub(super) fn read(self) {
        self.record(|start| {
            info!("finished read snapshot"; transaction = start, outcome = "read");
        });
    }

    pub(super) fn stopped(self, result: &str, at: &str) {
        self.record(|start| {
            info!("transaction {} during {}", outcome = result, stage = at; transaction = start);
        });
    }

    pub(super) fn audit_failed(self, at: &str) {
        self.record(|start| {
            info!("control bookkeeping failed during {}", stage = at; transaction = start);
        });
    }

    pub(super) fn dispatch(self, mode: &str, local: &str, push: &str) {
        self.record(|start| {
            info!("post-commit {}: factories {}, remotes {}",
                policy = mode, factories = local, remotes = push; transaction = start);
        });
    }

    pub(super) fn pre_commit_work<F: Future>(
        self,
        name: &str,
        hook: &str,
        work: F,
    ) -> impl Future<Output = F::Output> {
        trace_work(work, &operation, move || {
            let path = format!("/system/precommit/{hook}");
            match self.0 {
                Some(start) => sprintr::span!("pre-commit factory {}", run_factory = name;
                    transaction = start, file_path = path),
                None => {
                    sprintr::span!("pre-commit factory {}", run_factory = name; file_path = path)
                }
            }
        })
    }

    pub(super) fn post_commit_work<F: Future>(
        self,
        index: i64,
        name: &str,
        path: &str,
        mode: provider::PostCommitAccess,
        work: F,
    ) -> impl Future<Output = F::Output> {
        trace_work(work, &operation, move || {
            let mode = Self::access_name(mode);
            match self.0 {
                Some(start) => sprintr::span!("execute factory {}", run_factory = name;
                    transaction = start, ordinal = index as u64, file_path = path, access = mode),
                None => sprintr::span!("execute factory {}", run_factory = name;
                    ordinal = index as u64, file_path = path, access = mode),
            }
        })
    }

    pub(super) fn factory(
        self,
        index: i64,
        name: &str,
        path: &str,
        mode: provider::PostCommitAccess,
        result: &str,
    ) {
        self.record(|start| {
            info!("post-commit factory {} ({}) {}",
                factory = name,
                access = Self::access_name(mode),
                factory_result = result;
                transaction = start, ordinal = index as u64,
                file_path = path
            );
        });
    }

    fn access_name(mode: provider::PostCommitAccess) -> &'static str {
        match mode {
            provider::PostCommitAccess::ReadOnly => "read",
            provider::PostCommitAccess::ReadWrite => "write",
        }
    }

    pub(super) fn skipped_factory(self, path: &str, reason: &str) {
        self.record(|start| {
            info!("skipped post-commit factory {}: {}",
                file_path = path, factory_result = reason;
                transaction = start);
        });
    }

    pub(super) fn remote(self, name: &str, result: &str) {
        self.record(|start| {
            info!("post-commit remote {}: {}", remote = name, publication = result;
                transaction = start);
        });
    }
}

#[cfg(test)]
mod tests;
