// SPDX-FileCopyrightText: 2026 Caspar Water Company
//
// SPDX-License-Identifier: Apache-2.0

use super::{CUTOFF, Decision, Heads, Prefix, changes, one_row, seed_decisions};
use crate::{PondUserMetadata, Ship};
use arrow_array::record_batch;
use provider::{DynamicFactory, FactoryContext, version_cache::table_summary};
use serde::{Deserialize, Serialize};
use tinyfs::{EntryType, ResultExt, arrow::ParquetExt};

const INPUT: &str = "/pressure.series";
const OUTPUT: &str = "/alerts/pressure.series";
const RECIPE: &str = "last-pressure-append";

#[derive(Debug, Deserialize, PartialEq, Eq, Serialize)]
struct Sample {
    timestamp: i64,
    pressure: i64,
}

#[allow(unsafe_code)]
#[linkme::distributed_slice(provider::DYNAMIC_FACTORIES)]
static PRESSURE: DynamicFactory = DynamicFactory {
    name: "pre-commit-pressure-fixture",
    description: "Record pressure transitions in producer order",
    create_directory: None,
    create_file: None,
    validate_config: |raw| serde_json::from_slice(raw).map_other_context("pressure fixture"),
    validate_raw_config: None,
    try_as_queryable: None,
    initialize: None,
    execute: None,
    pre_commit: Some(|_, ctx, _| Box::pin(derive(ctx))),
    post_commit_access: None,
    apply_table_transform: None,
};

async fn derive(ctx: FactoryContext) -> tinyfs::Result<()> {
    let root = ctx.root().await?;
    let id = root.get_node_path(INPUT).await?.id();
    // One sample per append. The pending append must supersede the saved
    // answer even when its observation time precedes the committed sample.
    let sample: Sample = table_summary(&ctx.context, id, RECIPE, &1, async || {
        one_row(&root.read_table_as_batch(INPUT).await?)
    })
    .await?;
    let prior: Decision = one_row(&root.read_table_as_batch(OUTPUT).await?)?;
    let next = Decision {
        producer_seq: ctx.txn_seq,
        timestamp: sample.timestamp,
        active: sample.pressure < 20,
    };
    if next.active != prior.active {
        _ = root
            .write_series_from_batch(OUTPUT, &next.batch(), None)
            .await?;
    }
    Ok(())
}

async fn saved_sample(ctx: &tinyfs::ProviderContext, id: tinyfs::FileID) -> tinyfs::Result<Sample> {
    table_summary(ctx, id, RECIPE, &1, async || {
        panic!("the quiet hook did not save the committed reading")
    })
    .await
}

#[tokio::test]
async fn late_pending_pressure_changes_one_decision_in_the_same_commit() -> anyhow::Result<()> {
    let temp = tempfile::tempdir()?;
    let path = temp.path().join("pond");
    let mut ship = Ship::create_pond(&path, "pressure").await?;
    let meta = PondUserMetadata::new(vec!["pressure".into()]);
    let now = chrono::DateTime::from_timestamp_micros(3000).expect("evaluation time");
    let tx = ship.begin_write(&meta).await?;
    let files = seed_decisions(&tx, tx.txn_meta().txn_seq).await?;
    let root = tx.root().await?;
    let dir = root.create_dir_all("/system/precommit").await?;
    _ = dir
        .create_dynamic_path(
            "pressure",
            EntryType::FileDynamic,
            PRESSURE.name,
            b"{}".to_vec(),
        )
        .await?;
    let reading = |time: i64, value: i64| {
        record_batch!(("timestamp", Int64, [time]), ("pressure", Int64, [value]))
    };
    _ = root
        .write_series_from_batch(INPUT, &reading(1000, 40)?, None)
        .await?;
    let input = root.get_node_path(INPUT).await?.id();
    _ = tx.commit().await?;

    let tx = ship
        .begin_write_with_hooks(&meta, &["pressure"], now)
        .await?;
    assert_eq!(tx.commit().await?, None);
    let tx = ship
        .begin_write_with_hooks(&meta, &["pressure"], now)
        .await?;
    assert_eq!(
        saved_sample(&tx.provider_context()?, input).await?.pressure,
        40
    );
    let mut saved = Prefix::capture(&tx, &files).await?;
    let previous = saved[0].heads.observation;
    let sequence = tx.txn_meta().txn_seq;
    _ = tx
        .root()
        .await?
        .write_series_from_batch(INPUT, &reading(CUTOFF, 10)?, None)
        .await?;
    assert!(tx.commit().await?.is_some());
    drop(ship);

    let mut ship = Ship::open_pond(&path).await?;
    assert_eq!(ship.last_write_seq(), sequence);
    let tx = ship
        .begin_write_with_hooks(&meta, &["pressure"], now)
        .await?;
    assert_eq!(tx.commit().await?, None);

    let metrics = ship.meter_data_reads().await?;
    let tx = ship.begin_read(&meta).await?;
    let changed = changes(&tx, &saved, &metrics).await?;
    let [(0, current)] = changed.as_slice() else {
        anyhow::bail!("expected only pressure to change: {changed:?}");
    };
    saved[0].extend(&tx, current.clone(), &metrics).await?;
    assert_eq!(
        saved_sample(&tx.provider_context()?, input).await?,
        Sample {
            timestamp: CUTOFF,
            pressure: 10
        }
    );
    for id in [input, files[0]] {
        let history = tx.query_records(id).await?;
        assert_eq!(history.len(), 2);
        assert_eq!(history[0].txn_seq, sequence);
    }
    let late = Decision {
        producer_seq: sequence,
        timestamp: CUTOFF,
        active: true,
    };
    assert_eq!(saved[0].heads.decision, late);
    assert_eq!(saved[0].heads.observation, previous);
    assert_eq!(saved[0].heads.through_cutoff, Some(late));
    assert!(saved[1].heads.decision.active);
    for answer in saved {
        assert_eq!(
            Heads::replay(&tx, answer.id).await?,
            (answer.heads, answer.through)
        );
    }
    _ = tx.commit().await?;
    Ok(())
}
