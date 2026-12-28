// SPDX-FileCopyrightText: 2026 Caspar Water Company
//
// SPDX-License-Identifier: Apache-2.0

//! Case 065: separate Delta object reads from the number of rows returned.

use anyhow::{Context, ensure};
use deltalake::DeltaTableBuilder;
use query_foundation::metrics::{ObjectStoreMetrics, ObjectStoreMetricsSnapshot};
use query_foundation::testkit::InstrumentedObjectStore;
use std::io::Write;
use std::sync::Arc;
use steward::{PondUserMetadata, Ship};
use tinyfs::{FileID, LOG_NODE_UUID};
use url::Url;

const LEDGER: &str = "/alerts.series";

pub async fn identity(ship: &mut Ship) -> anyhow::Result<()> {
    let tx = ship
        .begin_read(&PondUserMetadata::new(vec!["ledger-id".into()]))
        .await?;
    let id = tx.root().await?.get_node_path(LEDGER).await?.id();
    let identity = tx
        .provider_context()?
        .table_series_identity(id)
        .await?
        .context("missing ledger identity")?;
    _ = tx.commit().await?;
    writeln!(std::io::stdout().lock(), "{identity}")?;
    Ok(())
}

// DataFusion pre-registers file:// in every new session. A fresh store URL
// lets both the tip query and the caller's session register the same meter.
// Its backing store is the real on-disk table, rooted at the data directory.
async fn reopen(ship: &mut Ship, metrics: Arc<ObjectStoreMetrics>) -> anyhow::Result<()> {
    let table = ship.data_persistence().table();
    // Delta sorts file:// listings itself but assumes memory:// is ordered.
    let store = Arc::new(
        InstrumentedObjectStore::new(table.object_store(), metrics).with_ordered_listing(),
    );
    let url = Url::parse("memory:///")?;
    let measured = DeltaTableBuilder::from_url(url.clone())?
        .with_storage_backend(store, url)
        .load()
        .await?;
    ensure!(
        measured.version() == table.version(),
        "data snapshot changed during measurement"
    );
    ship.data_persistence_mut().set_table(measured);
    Ok(())
}

#[derive(serde::Serialize)]
struct Reads {
    phase: &'static str,
    delta_log: usize,
    delta_json: usize,
    delta_checkpoints: usize,
    commit_log: usize,
    ledger: usize,
    other: usize,
    lists: u64,
    heads: u64,
    gets: u64,
    ranges: u64,
    bytes: u64,
}

fn classify(work: ObjectStoreMetricsSnapshot, phase: &'static str, id: FileID) -> Reads {
    let mut reads = Reads {
        phase,
        delta_log: 0,
        delta_json: 0,
        delta_checkpoints: 0,
        commit_log: 0,
        ledger: 0,
        other: 0,
        lists: work.list_calls,
        heads: work.metadata_calls,
        gets: work.object_gets,
        ranges: work.range_requests,
        bytes: work.bytes_returned,
    };
    let ledger = format!("node-{}-", id.node_id());
    let log = format!("node-{LOG_NODE_UUID}-");
    for path in &work.opened_objects {
        let file = path.rsplit('/').next().expect("one path component");
        if path.starts_with("_delta_log/") {
            reads.delta_log += 1;
            if file.ends_with(".checkpoint.parquet") {
                reads.delta_checkpoints += 1;
            } else if file.ends_with(".json") {
                reads.delta_json += 1;
            }
        } else if file.starts_with(&log) {
            reads.commit_log += 1;
        } else if file.starts_with(&ledger) {
            reads.ledger += 1;
        } else {
            reads.other += 1;
        }
    }
    reads
}

pub(super) struct TickMeter {
    metrics: Arc<ObjectStoreMetrics>,
    id: FileID,
}

impl TickMeter {
    pub(super) async fn start(ship: &mut Ship) -> anyhow::Result<Self> {
        // Identify the files before installing a fresh store for the whole tick.
        let tx = ship
            .begin_read(&PondUserMetadata::new(vec!["ledger-id".into()]))
            .await?;
        let id = tx.root().await?.get_node_path(LEDGER).await?.id();
        _ = tx.commit().await?;
        let metrics = Arc::new(ObjectStoreMetrics::default());
        reopen(ship, metrics.clone()).await?;
        metrics.reset();
        Ok(Self { metrics, id })
    }

    pub(super) fn finish(self) -> anyhow::Result<serde_json::Value> {
        let reads = classify(self.metrics.snapshot(), "quiet tick", self.id);
        ensure!(
            reads.commit_log > 0,
            "meter missed the ledger identity lookup"
        );
        Ok(serde_json::to_value(reads)?)
    }
}

pub async fn measure(ship: &mut Ship, count: u64, prior: &str) -> anyhow::Result<()> {
    ensure!(count >= 2, "expected a nonempty prefix");
    let metrics = Arc::new(ObjectStoreMetrics::default());
    reopen(ship, metrics.clone()).await?;
    let take = || {
        let work = metrics.snapshot();
        metrics.reset();
        work
    };
    let opened = take();
    let meta = PondUserMetadata::new(vec!["ledger-reads".into()]);
    let tx = ship.begin_read(&meta).await?;
    let id = tx.root().await?.get_node_path(LEDGER).await?.id();
    let context = tx.provider_context()?;
    let open = classify(opened, "open Delta", id);
    let resolve = classify(take(), "resolve path", id);
    let current = context
        .table_series_identity(id)
        .await?
        .context("missing current ledger")?;
    let tip = classify(take(), "series identity", id);
    let versions = context
        .verified_table_suffix(id, prior, count - 1, &current)
        .await?
        .context("unverified ledger append")?;
    let suffix = classify(take(), "suffix metadata", id);
    let [last] = versions.as_slice() else {
        anyhow::bail!("expected one new ledger version, got {}", versions.len());
    };
    ensure!(
        last.version == count,
        "unexpected last version {}",
        last.version
    );
    let bytes = context
        .persistence
        .read_file_version(id, last.record_name())
        .await?;
    let payload = classify(take(), "exact payload", id);
    ensure!(
        !bytes.is_empty()
            && bytes.len() as u64 == last.size
            && last.blake3.as_deref() == Some(blake3::hash(&bytes).to_hex().as_str()),
        "wrong ledger payload for {}",
        last.record_name()
    );
    _ = tx.commit().await?;

    // Use a fresh session so earlier footer reads cannot warm the control.
    let tx = ship.begin_read(&meta).await?;
    let context = tx.provider_context()?;
    metrics.reset();
    let history = context.persistence.list_file_versions(id).await?;
    let full = classify(take(), "full listing", id);
    _ = tx.commit().await?;
    ensure!(
        history.len() as u64 == count
            && history
                .last()
                .is_some_and(|v| v.record_name() == last.record_name() && v.blake3 == last.blake3),
        "suffix disagrees with full listing"
    );
    ensure!(
        open.delta_log > 0
            && full.ledger as u64 == count
            && tip.commit_log > 0
            && suffix.ledger > 0
            && payload.ledger > 0,
        "incomplete Delta instrumentation: {}",
        serde_json::to_string(&[&open, &resolve, &tip, &suffix, &payload, &full])?
    );
    let phases = [open, resolve, tip, suffix, payload, full];
    serde_json::to_writer(std::io::stdout().lock(), &phases)?;
    Ok(())
}
