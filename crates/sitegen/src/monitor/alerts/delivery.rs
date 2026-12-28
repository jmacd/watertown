// SPDX-FileCopyrightText: 2026 Caspar Water Company
//
// SPDX-License-Identifier: Apache-2.0

//! Render original transitions in commit order. The link always points at
//! the current snapshot, even when an older email is being retried.

use super::{AlertEvaluation, Transition, format_timestamp, ledger_frame};
use chrono::DateTime;
use datafusion::prelude::{col, lit};
use provider::FactoryContext;
use serde::Serialize;
use tinyfs::{Error, Result, ResultExt};
use url::Url;

#[derive(Debug, Serialize)]
pub struct AlertEmail {
    pub transaction_sequence: i64,
    pub subject: String,
    pub plain_text: String,
}

impl AlertEvaluation {
    #[must_use]
    pub fn report_id(&self) -> String {
        format!("{}:{}", self.report_id.pond_id(), self.report_id.node_id())
    }

    /// Use the durable sequence, not the candidate allocated for a no-op.
    pub fn snapshot(&self, transaction_sequence: i64) -> Result<serde_json::Value> {
        let mut value = serde_json::to_value(&self.snapshot).map_other_context("alert snapshot")?;
        value["transaction_sequence"] = transaction_sequence.into();
        Ok(value)
    }

    /// Read from a fresh committed snapshot, before contacting a sender.
    pub async fn pending_emails(
        &self,
        context: &FactoryContext,
        last_sent: i64,
        monitoring: &Url,
    ) -> Result<Vec<AlertEmail>> {
        if context.file_id != self.report_id {
            return Err(Error::Other(
                "alert snapshot belongs to a different report".into(),
            ));
        }
        let latest = self.latest_transition.unwrap_or(0);
        if !(0..=latest).contains(&last_sent) || latest > context.txn_seq {
            return Err(Error::Other(format!(
                "inconsistent alert history: sent {last_sent}, latest {latest}, snapshot {}",
                context.txn_seq
            )));
        }
        if last_sent == latest {
            return Ok(Vec::new());
        }
        let root = context.root().await?;
        let id = super::ledger_id(&root, &self.ledger)
            .await?
            .ok_or_else(|| {
                Error::Other(format!("missing committed alert ledger /{}", self.ledger))
            })?;
        let batches = ledger_frame(id, context, &self.ledger)
            .await?
            .filter(col("transaction_sequence").gt_eq(lit(last_sent)))
            .map_other_context("plan pending alert groups")?
            .collect()
            .await
            .map_other_context("read pending alert groups")?;
        let mut rows = Vec::new();
        for batch in batches {
            let decoded: Vec<Transition> = serde_arrow::from_record_batch(&batch)
                .map_other_context("decode pending alert groups")?;
            rows.extend(decoded);
        }
        rows.sort_unstable_by(|a, b| {
            (a.transaction_sequence, &a.check_id, &a.kind).cmp(&(
                b.transaction_sequence,
                &b.check_id,
                &b.kind,
            ))
        });
        if rows.last().map(|row| row.transaction_sequence) != Some(latest)
            || (last_sent != 0
                && rows.first().map(|row| row.transaction_sequence) != Some(last_sent))
            || rows.iter().any(|row| row.pond != self.snapshot.pond)
        {
            return Err(Error::Other(
                "alert delivery progress does not match the committed ledger".into(),
            ));
        }
        rows.chunk_by(|a, b| a.transaction_sequence == b.transaction_sequence)
            .filter(|group| group[0].transaction_sequence > last_sent)
            .map(|group| render(group, monitoring))
            .collect()
    }
}

fn render(group: &[Transition], monitoring: &Url) -> Result<AlertEmail> {
    let first = &group[0];
    let time = DateTime::from_timestamp_micros(first.timestamp)
        .ok_or_else(|| Error::Other("invalid alert evaluation time".into()))?;
    let evaluated = format_timestamp(time);
    let mut text = String::new();
    for row in group {
        if row.timestamp != first.timestamp {
            return Err(Error::Other(format!(
                "inconsistent evaluation times in alert group {}",
                first.transaction_sequence
            )));
        }
        let change = match (row.kind.as_str(), row.active) {
            ("condition", true) => "alarm opened",
            ("condition", false) => "recovered",
            ("monitor", true) => "monitor failed",
            ("monitor", false) => "monitor recovered",
            _ => return Err(Error::Other(format!("unknown alert kind '{}'", row.kind))),
        };
        text.push_str(&format!(
            "{} {change}: {}\nEvaluated: {evaluated}",
            row.check_id, row.reason
        ));
        if let Some(observed) = &row.observed_end {
            text.push_str(&format!("; last observation: {observed}"));
        }
        text.push_str("\n\n");
    }
    text.push_str(&format!("Monitoring: {monitoring}\n"));
    Ok(AlertEmail {
        transaction_sequence: first.transaction_sequence,
        subject: format!("{}: monitoring update at {evaluated}", first.pond),
        plain_text: text,
    })
}
