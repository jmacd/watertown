// SPDX-FileCopyrightText: 2026 Caspar Water Company
//
// SPDX-License-Identifier: Apache-2.0

//! Condition and evaluator health are independent, even on the same tick.

use super::{CheckState, CheckStatus, MonitorConfig, evaluate_check, format_timestamp, validate};
use chrono::{DateTime, Utc};
use datafusion::arrow::datatypes::{DataType, Field, FieldRef, TimeUnit};
use datafusion::prelude::DataFrame;
use provider::FactoryContext;
use provider::version_cache::{Fold, Recipe, SummaryWork, incremental_table_summary};
use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::{Duration, Instant};
use tinyfs::arrow::{ForArrow, ParquetExt};
use tinyfs::{EntryType, Error, FileID, Result, ResultExt, WD};

mod delivery;
pub use delivery::AlertEmail;

#[derive(Debug, Serialize)]
pub struct AlertEvaluation {
    pub failed_checks: Vec<String>,
    pub transitions: usize,
    pub latest_transition: Option<i64>,
    #[serde(skip)]
    pub ledger_rows: usize,
    #[serde(skip)]
    pub ledger_rows_read: usize,
    #[serde(skip)]
    pub ledger_work: SummaryWork,
    #[serde(skip)]
    pub ledger_elapsed: Duration,
    #[serde(skip)]
    pub checks_elapsed: Duration,
    #[serde(skip)]
    report_id: tinyfs::FileID,
    #[serde(skip)]
    snapshot: Snapshot,
    #[serde(skip)]
    ledger: String,
}

#[derive(Debug, Serialize)]
struct Snapshot {
    pond: String,
    generated_at: String,
    checks: Vec<AlertCheck>,
}

#[derive(Debug, Serialize)]
struct AlertCheck {
    id: String,
    condition_active: bool,
    monitor_failed: bool,
    reading: Option<CheckStatus>,
}

#[derive(Serialize, Deserialize)]
struct Transition {
    timestamp: i64,
    transaction_sequence: i64,
    pond: String,
    check_id: String,
    kind: String,
    active: bool,
    reason: String,
    observed_end: Option<String>,
}

impl ForArrow for Transition {
    fn for_arrow() -> Vec<FieldRef> {
        vec![
            Field::new(
                "timestamp",
                DataType::Timestamp(TimeUnit::Microsecond, Some("UTC".into())),
                false,
            )
            .into(),
            Field::new("transaction_sequence", DataType::Int64, false).into(),
            Field::new("pond", DataType::Utf8, false).into(),
            Field::new("check_id", DataType::Utf8, false).into(),
            Field::new("kind", DataType::Utf8, false).into(),
            Field::new("active", DataType::Boolean, false).into(),
            Field::new("reason", DataType::Utf8, false).into(),
            Field::new("observed_end", DataType::Utf8, true).into(),
        ]
    }
}

#[derive(Default, Serialize, Deserialize)]
struct Prior {
    condition: Signal,
    monitor: Signal,
}

#[derive(Default, Serialize, Deserialize)]
struct Signal {
    sequence: i64,
    active: bool,
}

#[derive(Deserialize)]
struct StateRow {
    transaction_sequence: i64,
    pond: String,
    check_id: String,
    kind: String,
    active: bool,
}

async fn ledger_id(root: &WD, name: &str) -> Result<Option<FileID>> {
    let Some(entry) = root.entry(name).await? else {
        return Ok(None);
    };
    let id = root.node_path().id().child_id(entry.child_node_id);
    if entry.pond_id.is_some()
        || entry.entry_type != EntryType::TablePhysicalSeries
        || id.entry_type() != entry.entry_type
    {
        return Err(Error::Other(format!(
            "expected a local alert series at /{name}"
        )));
    }
    Ok(Some(id))
}

async fn ledger_frame(id: FileID, context: &FactoryContext, name: &str) -> Result<DataFrame> {
    let table = provider::create_table_provider(id, &context.context, Default::default())
        .await
        .map_other_context(format!("open alert ledger /{name}"))?;
    context
        .context
        .datafusion_session
        .read_table(table)
        .map_other_context(format!("open alert ledger /{name}"))
}

type LedgerState = (HashMap<String, Prior>, usize);

async fn read_rows(frame: DataFrame, name: &str) -> Result<Vec<StateRow>> {
    let batches = frame
        .select_columns(&["transaction_sequence", "pond", "check_id", "kind", "active"])
        .map_other_context(format!("plan alert ledger /{name}"))?
        .collect()
        .await
        .map_other_context(format!("read alert ledger /{name}"))?;
    let mut rows = Vec::new();
    for batch in batches {
        let decoded: Vec<StateRow> = serde_arrow::from_record_batch(&batch)
            .map_other_context(format!("decode alert ledger /{name}"))?;
        rows.extend(decoded);
    }
    rows.sort_unstable_by_key(|row| row.transaction_sequence);
    Ok(rows)
}

fn fold_rows(
    prior: Option<LedgerState>,
    rows: Vec<StateRow>,
    name: &str,
    pond: &str,
    sequence: i64,
) -> Result<Fold<LedgerState>> {
    let (mut states, count) = prior.unwrap_or_default();
    // Append order is proven for the leaves, not for producer sequences.
    // An overlapping group needs the same global sort as a cold replay.
    if let Some(first) = rows.first()
        && states.values().any(|state| {
            state.condition.sequence.max(state.monitor.sequence) >= first.transaction_sequence
        })
    {
        return Ok(Fold::Replay);
    }
    let row_count = count
        .checked_add(rows.len())
        .ok_or_else(|| Error::Other(format!("row count overflow in alert ledger /{name}")))?;
    for row in rows {
        if row.pond != pond || !(1..sequence).contains(&row.transaction_sequence) {
            return Err(Error::Other(format!(
                "unexpected pond or sequence in alert ledger /{name}"
            )));
        }
        let state = states.entry(row.check_id.clone()).or_default();
        let previous = match row.kind.as_str() {
            "condition" => &mut state.condition,
            "monitor" => &mut state.monitor,
            other => {
                return Err(Error::Other(format!(
                    "unknown alert kind '{other}' in /{name}"
                )));
            }
        };
        if row.transaction_sequence == previous.sequence || row.active == previous.active {
            return Err(Error::Other(format!(
                "invalid {} transition for '{}' at sequence {} in alert ledger /{name}",
                row.kind, row.check_id, row.transaction_sequence
            )));
        }
        previous.sequence = row.transaction_sequence;
        previous.active = row.active;
    }
    if states.is_empty() {
        return Err(Error::Other(format!("empty existing alert ledger /{name}")));
    }
    Ok(Fold::Complete((states, row_count)))
}

impl MonitorConfig {
    /// Stage changes for one report in a local root-level series. A check
    /// error is a result; configuration, ledger and cleanup errors abort.
    pub async fn stage_alerts_at(
        &self,
        context: &FactoryContext,
        now: DateTime<Utc>,
        ledger: &str,
    ) -> Result<AlertEvaluation> {
        validate(self)?;
        if matches!(ledger, "" | "." | "..") || ledger.contains('/') || context.txn_seq <= 0 {
            return Err(Error::InvalidConfig(
                "expected a ledger name and write sequence".into(),
            ));
        }
        let root = context.root().await?;
        let started = Instant::now();
        let ledger_rows_read = AtomicUsize::new(0);
        let ((mut prior, ledger_rows), ledger_work) = match ledger_id(&root, ledger).await? {
            None => (LedgerState::default(), SummaryWork::default()),
            Some(id) => incremental_table_summary(
                &context.context,
                id,
                Recipe::AlertTransitions.name(),
                &(Recipe::AlertTransitions.identity(), self),
                |prior, frame| async {
                    let rows = read_rows(frame, ledger).await?;
                    _ = ledger_rows_read.fetch_add(rows.len(), Ordering::Relaxed);
                    fold_rows(prior, rows, ledger, &self.pond, context.txn_seq)
                },
            )
            .await
            .map_other_context(format!("recover alert ledger /{ledger}"))?,
        };
        let mut latest_transition = prior
            .values()
            .map(|state| state.condition.sequence.max(state.monitor.sequence))
            .max();
        if latest_transition.is_some_and(|sequence| sequence >= context.txn_seq) {
            return Err(Error::Other(format!(
                "unexpected sequence in alert ledger /{ledger}"
            )));
        }
        let ledger_elapsed = started.elapsed();
        let started = Instant::now();
        let mut failed_checks = Vec::new();
        let mut rows = Vec::new();
        let mut checks = Vec::with_capacity(self.checks.len());
        for check in &self.checks {
            let previous = prior.remove(check.id()).unwrap_or_default();
            let status = match evaluate_check(check, &root, &context.context, now).await {
                Ok(status) => Some(status),
                Err(error @ Error::Internal(_)) => return Err(error),
                Err(error) => {
                    log::error!(
                        "monitor '{}' check '{}' on {} failed: {error}",
                        self.pond,
                        check.id(),
                        check.sources()
                    );
                    failed_checks.push(check.id().to_owned());
                    None
                }
            };
            let mut record = |kind: &str, active: bool, reason: &str| {
                rows.push(Transition {
                    timestamp: now.timestamp_micros(),
                    transaction_sequence: context.txn_seq,
                    pond: self.pond.clone(),
                    check_id: check.id().to_owned(),
                    kind: kind.to_owned(),
                    active,
                    reason: reason.to_owned(),
                    observed_end: status.as_ref().and_then(|s| s.observed_end.clone()),
                });
            };
            let condition_active = match status.as_ref().map(|s| s.state) {
                Some(CheckState::Alarm) => true,
                Some(CheckState::Healthy) => false,
                Some(CheckState::Unknown) | None => previous.condition.active,
            };
            if let Some(status) = &status
                && condition_active != previous.condition.active
            {
                record("condition", condition_active, &status.reason);
            }
            if status.is_none() != previous.monitor.active {
                if status.is_none() {
                    record("monitor", true, "Monitor evaluation failed.");
                } else {
                    record("monitor", false, "Monitor evaluation succeeded.");
                }
            }
            checks.push(AlertCheck {
                id: check.id().to_owned(),
                condition_active,
                monitor_failed: status.is_none(),
                reading: status,
            });
        }
        let checks_elapsed = started.elapsed();
        if !rows.is_empty() {
            _ = root
                .write_series_from_items(ledger, &rows, Some("timestamp"))
                .await
                .map_other_context(format!("stage alert ledger /{ledger}"))?;
            latest_transition = Some(context.txn_seq);
        }
        Ok(AlertEvaluation {
            failed_checks,
            transitions: rows.len(),
            latest_transition,
            ledger_rows,
            ledger_rows_read: ledger_rows_read.into_inner(),
            ledger_work,
            ledger_elapsed,
            checks_elapsed,
            report_id: context.file_id,
            ledger: ledger.to_owned(),
            snapshot: Snapshot {
                pond: self.pond.clone(),
                generated_at: format_timestamp(now),
                checks,
            },
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn resumed_transition_checks_the_previous_signal_and_replays_overlap() -> Result<()> {
        let row = |sequence, active| StateRow {
            transaction_sequence: sequence,
            pond: "water".into(),
            check_id: "pressure".into(),
            kind: "condition".into(),
            active,
        };
        let apply = |seq, active| {
            let Fold::Complete(state) = fold_rows(None, vec![row(5, true)], "alerts", "water", 9)?
            else {
                panic!("full scan requested replay");
            };
            fold_rows(Some(state), vec![row(seq, active)], "alerts", "water", 9)
        };
        assert!(matches!(apply(4, false)?, Fold::Replay));
        assert!(matches!(apply(5, false)?, Fold::Replay));
        assert!(apply(6, true).is_err());
        let Fold::Complete((states, total)) = apply(6, false)? else {
            panic!("ordered transition required replay");
        };
        assert_eq!(total, 2);
        assert!(!states["pressure"].condition.active);
        assert_eq!(states["pressure"].condition.sequence, 6);
        let failure = StateRow {
            kind: "monitor".into(),
            ..row(7, true)
        };
        let Fold::Complete(state) =
            fold_rows(Some((states, total)), vec![failure], "alerts", "water", 9)?
        else {
            panic!("monitor transition required replay");
        };
        provider::testing::assert_golden(
            Recipe::AlertTransitions,
            &serde_json::to_string(&state).expect("serialize ledger summary"),
        );
        Ok(())
    }
}
