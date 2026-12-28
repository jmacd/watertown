// SPDX-FileCopyrightText: 2026 Caspar Water Company
//
// SPDX-License-Identifier: Apache-2.0

use anyhow::{Context, ensure};
use chrono::{DateTime, Utc};
use provider::{DynamicFactory, ExecutionContext, FactoryContext, FactoryRegistry};
use serde_json::Value;
use sitegen::monitor::{AlertEvaluation, MonitorConfig, MonitorStatus};
use std::sync::OnceLock;
use std::time::{Duration, Instant};
use steward::{PondUserMetadata, Ship, StewardTransactionGuard};
use tinyfs::{EntryType, ResultExt};

mod mailbox;
pub use mailbox::Mailbox;

const HOOK: &str = "/system/precommit/monitor";

// One tick per process. Only the owned report crosses commit, and a failed
// transaction never reaches the driver output.
enum Pending {
    Report(MonitorStatus, Duration),
    Alerts(AlertEvaluation, Duration),
}

static PENDING: OnceLock<Pending> = OnceLock::new();

#[allow(unsafe_code)]
#[linkme::distributed_slice(provider::DYNAMIC_FACTORIES)]
static MONITOR: DynamicFactory = DynamicFactory {
    name: "pre-commit-monitor-fixture",
    description: "Compare pending and committed monitor evidence",
    create_directory: None,
    create_file: None,
    validate_config: |raw| FactoryRegistry::validate_config("monitor-report", raw),
    validate_raw_config: None,
    try_as_queryable: None,
    initialize: None,
    execute: None,
    pre_commit: Some(|config, context, now| {
        Box::pin(async move {
            let (report, elapsed) = evaluate(config, &context, now).await?;
            PENDING
                .set(Pending::Report(report, elapsed))
                .map_err(|_| tinyfs::Error::Other("monitor ran twice in one tick".into()))
        })
    }),
    post_commit_access: None,
    apply_table_transform: None,
};

#[allow(unsafe_code)]
#[linkme::distributed_slice(provider::DYNAMIC_FACTORIES)]
static ALERTS: DynamicFactory = DynamicFactory {
    name: "pre-commit-alert-fixture",
    description: "Stage independent condition and monitor transitions",
    pre_commit: Some(|config, context, now| {
        Box::pin(async move {
            let started = Instant::now();
            let config: MonitorConfig =
                serde_json::from_value(config).map_other_context("alert config")?;
            let result = config
                .stage_alerts_at(&context, now, "alerts.series")
                .await?;
            PENDING
                .set(Pending::Alerts(result, started.elapsed()))
                .map_err(|_| tinyfs::Error::Other("monitor ran twice in one tick".into()))
        })
    }),
    ..MONITOR
};

async fn evaluate(
    config: Value,
    context: &FactoryContext,
    now: DateTime<Utc>,
) -> tinyfs::Result<(MonitorStatus, Duration)> {
    let started = Instant::now();
    let config: MonitorConfig =
        serde_json::from_value(config).map_other_context("monitor config")?;
    let report = config.evaluate_at(context, now).await?;
    Ok((report, started.elapsed()))
}

pub async fn configure(ship: &mut Ship, path: &str, alerts: bool) -> anyhow::Result<()> {
    let factory = if alerts { &ALERTS } else { &MONITOR };
    let raw = std::fs::read(path)?;
    _ = factory.resolve_config(&raw)?;
    let tx = ship
        .begin_write(&PondUserMetadata::new(std::env::args().collect()))
        .await?;
    let root = tx.root().await?;
    _ = root.create_dir_all("/system/precommit").await?;
    _ = root
        .create_dynamic_path(HOOK, EntryType::FileDynamic, factory.name, raw)
        .await?;
    _ = tx.commit().await?;
    Ok(())
}

async fn node(
    tx: &StewardTransactionGuard<'_>,
    path: &str,
    expected: &str,
) -> anyhow::Result<(FactoryContext, Vec<u8>)> {
    let id = tx.root().await?.get_node_path(path).await?.id();
    let (name, raw) = tx
        .get_dynamic_node_config(id)
        .await?
        .context("missing fixture config")?;
    ensure!(
        name == expected,
        "{path}: expected {expected}, found {name}"
    );
    let context = FactoryContext::with_metadata(
        tx.provider_context()?,
        id,
        tx.control_table().pond_metadata().clone(),
    )
    .with_txn_seq(tx.txn_meta().txn_seq);
    Ok((context, raw))
}

async fn ingest(tx: &StewardTransactionGuard<'_>) -> anyhow::Result<()> {
    let (context, config) = node(tx, "/collect", "logfile-ingest").await?;
    FactoryRegistry::execute::<tlogfs::TLogFSError>(
        "logfile-ingest",
        &config,
        context,
        ExecutionContext::pond_readwriter(vec!["push".into()]),
    )
    .await?;
    Ok(())
}

pub async fn run(
    ship: &mut Ship,
    op: &str,
    now: DateTime<Utc>,
    mailbox: Option<Mailbox<'_>>,
) -> anyhow::Result<()> {
    let meta = PondUserMetadata::new(std::env::args().collect());
    let (op, meter) = match op {
        "measure-reads" => (
            "measure",
            Some(super::ledger_reads::TickMeter::start(ship).await?),
        ),
        _ => (op, None),
    };
    let mut result = if op != "snapshot" {
        let before = ship.last_write_seq();
        let started = Instant::now();
        let tx = if op == "baseline" {
            ship.begin_write(&meta).await?
        } else {
            ship.begin_write_with_hooks(&meta, &["monitor"], now)
                .await?
        };
        if let Err(error) = ingest(&tx).await {
            return Err(tx.abort(error).await.into());
        }
        let sequence = tx.txn_meta().txn_seq;
        let committed = tx.commit().await?.is_some();
        let transaction_us = started.elapsed().as_micros();
        match PENDING.get() {
            None if op == "baseline" => serde_json::json!({
                "committed": committed, "transaction_us": transaction_us
            }),
            None => anyhow::bail!("monitor hook did not run"),
            Some(_) if op == "baseline" => anyhow::bail!("baseline unexpectedly ran a hook"),
            Some(Pending::Report(report, elapsed)) => {
                ensure!(mailbox.is_none(), "notify requires alert-config");
                ensure!(op != "measure", "measure requires alert-config");
                serde_json::json!({
                    "report": report, "evaluation_us": elapsed.as_micros(), "committed": committed
                })
            }
            Some(Pending::Alerts(alerts, elapsed)) if op == "measure" => {
                serde_json::json!({
                    "committed": committed,
                    "transaction_us": transaction_us,
                    "hook_us": elapsed.as_micros(),
                    "ledger_us": alerts.ledger_elapsed.as_micros(),
                    "checks_us": alerts.checks_elapsed.as_micros(),
                    "ledger_rows": alerts.ledger_rows,
                    "ledger_rows_read": alerts.ledger_rows_read,
                    "ledger_identity_us": alerts.ledger_work.identity_elapsed.as_micros(),
                    "ledger_versions": alerts.ledger_work.versions,
                    "ledger_resumed": alerts.ledger_work.resumed,
                    "snapshot": alerts.snapshot(if committed { sequence } else { before })?,
                })
            }
            Some(Pending::Alerts(alerts, _)) => {
                if let Some(mailbox) = mailbox {
                    let head = if committed { sequence } else { before };
                    mailbox.deliver(ship.pond_path(), head, alerts).await?;
                }
                serde_json::json!({
                    "alerts": alerts, "committed": committed, "transaction_sequence": committed.then_some(sequence)
                })
            }
        }
    } else {
        let tx = ship.begin_read(&meta).await?;
        let (context, raw) = node(&tx, HOOK, MONITOR.name).await?;
        let (report, elapsed) = evaluate(MONITOR.resolve_config(&raw)?, &context, now).await?;
        _ = tx.commit().await?;
        serde_json::json!({"report": report, "evaluation_us": elapsed.as_micros()})
    };
    if let Some(meter) = meter {
        result["reads"] = meter.finish()?;
    }
    serde_json::to_writer(std::io::stdout().lock(), &result)?;
    Ok(())
}
