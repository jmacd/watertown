// SPDX-FileCopyrightText: 2026 Caspar Water Company
//
// SPDX-License-Identifier: Apache-2.0

use super::{FileID, InnerState};
use utilities::recording::file;
use utilities::sprintr::{attributes, info, instruments};

attributes! {
    /// Transaction attempt that owns the Delta table snapshot
    pub(super) transaction: str = "watertown.oplog.transaction_id";
    /// Delta table version used by this transaction, or unversioned
    pub(super) snapshot: str = "watertown.oplog.snapshot";
    /// Raw Parquet content or explicit latest-version provider
    read_kind: str = "watertown.oplog.table_read";
    /// Search selected or pending record used by this read
    plan: str = "watertown.oplog.read_plan";
}

instruments! {
    /// Inclusive minimum version used by the revision or metadata search
    version_floor: gauge<i64> = "watertown.oplog.version_floor", unit = "{version}";
    /// Version of the closed pending record selected for the raw reader
    pending_version: gauge<i64> = "watertown.oplog.pending_version", unit = "{version}";
}

pub(super) enum TableReadPlan {
    LatestVersion(Option<i64>),
    Raw(Option<i64>),
    RetryFull(i64),
    Pending(i64),
    PendingAfterLookup(i64),
}

impl InnerState {
    pub(super) fn recorded_snapshot(&self) -> String {
        self.table
            .version()
            .map_or_else(|| "unversioned".into(), |v| v.to_string())
    }

    pub(super) fn record_table_read(&self, id: FileID, choice: TableReadPlan) {
        if !utilities::recording::active() {
            return;
        }
        let kind = match choice {
            TableReadPlan::LatestVersion(_) | TableReadPlan::RetryFull(_) => "latest_version",
            _ => "raw",
        };
        match choice {
            TableReadPlan::LatestVersion(Some(floor)) | TableReadPlan::Raw(Some(floor)) => info!(
                "{} read of {}: {} from version {}",
                read_kind = kind, file = id.to_string(), plan = "suffix", version_floor = floor;
                transaction = self.txn_id.to_string(), snapshot = self.recorded_snapshot()
            ),
            TableReadPlan::LatestVersion(None) | TableReadPlan::Raw(None) => info!(
                "{} read of {}: {} without a usable version floor",
                read_kind = kind, file = id.to_string(), plan = "unrestricted";
                transaction = self.txn_id.to_string(), snapshot = self.recorded_snapshot()
            ),
            TableReadPlan::RetryFull(floor) => info!(
                "{} read of {}: {} after no live payload from version {}",
                read_kind = kind, file = id.to_string(), plan = "retry_full", version_floor = floor;
                transaction = self.txn_id.to_string(), snapshot = self.recorded_snapshot()
            ),
            TableReadPlan::Pending(version) | TableReadPlan::PendingAfterLookup(version) => info!(
                "{} read of {}: {} version {}",
                read_kind = kind, file = id.to_string(),
                plan = if matches!(choice, TableReadPlan::Pending(_)) { "pending" } else { "pending_after_lookup" },
                pending_version = version;
                transaction = self.txn_id.to_string(), snapshot = self.recorded_snapshot()
            ),
        }
    }
}
