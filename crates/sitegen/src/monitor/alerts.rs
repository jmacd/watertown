// SPDX-FileCopyrightText: 2026 Caspar Water Company
//
// SPDX-License-Identifier: Apache-2.0

//! Condition and evaluator health are independent, even on the same tick.

use super::{CheckState, MonitorConfig, evaluate_check, validate};
use chrono::{DateTime, Utc};
use datafusion::arrow::datatypes::{DataType, Field, FieldRef, TimeUnit};
use provider::FactoryContext;
use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use tinyfs::arrow::{ForArrow, ParquetExt};
use tinyfs::{EntryType, Error, Result, ResultExt, WD};

#[derive(Debug, Serialize)]
pub struct AlertEvaluation {
    pub failed_checks: Vec<String>,
    pub transitions: usize,
}

#[derive(Serialize)]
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

#[derive(Default)]
struct Prior {
    condition: Signal,
    monitor: Signal,
}

#[derive(Default)]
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

// A series version holds only the checks that changed in that transaction.
// Fold the full series by commit sequence, independent of evaluation time.
async fn read_prior(
    root: &WD,
    context: &FactoryContext,
    name: &str,
    pond: &str,
) -> Result<HashMap<String, Prior>> {
    let mut states = HashMap::<String, Prior>::new();
    let Some(entry) = root.entry(name).await? else {
        return Ok(states);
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
    let table = provider::create_table_provider(id, &context.context, Default::default())
        .await
        .map_other_context(format!("open alert ledger /{name}"))?;
    let batches = context
        .context
        .datafusion_session
        .read_table(table)
        .and_then(|frame| {
            frame.select_columns(&["transaction_sequence", "pond", "check_id", "kind", "active"])
        })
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
    for row in rows {
        if row.pond != pond || !(1..context.txn_seq).contains(&row.transaction_sequence) {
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
    Ok(states)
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
        let mut prior = read_prior(&root, context, ledger, &self.pond).await?;
        let mut failed_checks = Vec::new();
        let mut rows = Vec::new();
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
            if let Some(status) = &status
                && status.state != CheckState::Unknown
                && (status.state == CheckState::Alarm) != previous.condition.active
            {
                record(
                    "condition",
                    status.state == CheckState::Alarm,
                    &status.reason,
                );
            }
            if status.is_none() != previous.monitor.active {
                if status.is_none() {
                    record("monitor", true, "Monitor evaluation failed.");
                } else {
                    record("monitor", false, "Monitor evaluation succeeded.");
                }
            }
        }
        if !rows.is_empty() {
            _ = root
                .write_series_from_items(ledger, &rows, Some("timestamp"))
                .await
                .map_other_context(format!("stage alert ledger /{ledger}"))?;
        }
        Ok(AlertEvaluation {
            failed_checks,
            transitions: rows.len(),
        })
    }
}
