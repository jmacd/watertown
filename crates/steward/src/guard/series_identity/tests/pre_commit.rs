// SPDX-FileCopyrightText: 2026 Caspar Water Company
//
// SPDX-License-Identifier: Apache-2.0

use super::{CUTOFF, Decision, Heads, Prefix, changes, files_read, one_row, seed_decisions};
use crate::{PondUserMetadata, Ship};
use arrow_array::{RecordBatch, record_batch};
use chrono::{DateTime, Utc};
use provider::version_cache::{Fold, SummaryWork, incremental_table_summary, table_summary};
use provider::{DynamicFactory, FactoryContext, ProviderContext};
use serde::{Deserialize, Serialize};
use tinyfs::{EntryType, FileID, ResultExt, WD, arrow::ParquetExt};

const SERIES: &str = "pressure.series";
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
    pre_commit: Some(|config, ctx, _| {
        Box::pin(async move {
            if config == "reject" {
                let alerts = ctx.root().await?.open_dir_path("/alerts").await?;
                let (pending, _) = summary(&ctx.context, pressure_id(&alerts).await?).await?;
                assert_eq!(pending.decision.producer_seq, ctx.txn_seq);
                assert!(pending.decision.active);
                assert_eq!(pending.through_cutoff, Some(pending.decision));
                return Err(tinyfs::Error::Other("rejected pending alarm".into()));
            }
            assert_eq!(config, "pressure");
            derive(ctx).await
        })
    }),
    post_commit_access: None,
    apply_table_transform: None,
};

// Resolve the file identity from the directory without opening the series
// before the provider has a chance to reuse its answer.
async fn pressure_id(dir: &WD) -> tinyfs::Result<FileID> {
    let entry = dir.entry(SERIES).await?.expect("pressure series");
    assert!(entry.pond_id.is_none());
    assert_eq!(entry.entry_type, EntryType::TablePhysicalSeries);
    Ok(dir.node_path().id().child_id(entry.child_node_id))
}

async fn summary(ctx: &ProviderContext, id: FileID) -> tinyfs::Result<(Heads, SummaryWork)> {
    incremental_table_summary(
        ctx,
        id,
        "decision-heads",
        &(1, CUTOFF),
        |prior, frame| async move {
            let mut rows = Vec::new();
            for batch in frame.collect().await.map_other_context("read decisions")? {
                let batch: Vec<Decision> =
                    serde_arrow::from_record_batch(&batch).map_other_context("decode decisions")?;
                rows.extend(batch);
            }
            rows.sort_unstable_by_key(|row| row.producer_seq);
            let mut rows = rows.into_iter();
            let mut heads = prior.unwrap_or_else(|| {
                let first = rows.next().expect("seed decision");
                Heads {
                    decision: first,
                    observation: first,
                    through_cutoff: (first.timestamp <= CUTOFF).then_some(first),
                }
            });
            for row in rows {
                heads.append(row);
            }
            Ok(Fold::Complete(heads))
        },
    )
    .await
}

async fn derive(ctx: FactoryContext) -> tinyfs::Result<()> {
    let root = ctx.root().await?;
    let id = pressure_id(&root).await?;
    // One sample per append. The pending append must supersede the saved
    // answer even when its observation time precedes the committed sample.
    let sample: Sample = table_summary(&ctx.context, id, RECIPE, &1, async || {
        one_row(&root.read_table_as_batch(SERIES).await?)
    })
    .await?;
    let alerts = root.open_dir_path("/alerts").await?;
    let (prior, _) = summary(&ctx.context, pressure_id(&alerts).await?).await?;
    let next = Decision {
        producer_seq: ctx.txn_seq,
        timestamp: sample.timestamp,
        active: sample.pressure < 20,
    };
    if next.active != prior.decision.active {
        _ = alerts
            .write_series_from_batch(SERIES, &next.batch(), None)
            .await?;
    }
    Ok(())
}

async fn saved_sample(ctx: &ProviderContext, id: FileID) -> tinyfs::Result<Sample> {
    table_summary(ctx, id, RECIPE, &1, async || {
        panic!("the quiet hook did not save the committed reading")
    })
    .await
}

async fn check_saved_decisions(ctx: &ProviderContext, saved: &[Prefix]) -> tinyfs::Result<()> {
    for answer in saved {
        let (heads, work) = summary(ctx, answer.id).await?;
        assert_eq!(
            work.versions, 0,
            "expected a saved decision for {}",
            answer.id
        );
        assert_eq!(heads, answer.heads);
    }
    Ok(())
}

fn reading(time: i64, value: i64) -> RecordBatch {
    record_batch!(("timestamp", Int64, [time]), ("pressure", Int64, [value]))
        .expect("pressure sample")
}

fn clock() -> DateTime<Utc> {
    DateTime::from_timestamp_micros(3000).expect("evaluation time")
}

async fn setup(
    path: &std::path::Path,
    meta: &PondUserMetadata,
) -> anyhow::Result<(Ship, FileID, Vec<Prefix>)> {
    let mut ship = Ship::create_pond(path, "pressure").await?;
    let tx = ship.begin_write(meta).await?;
    let files = seed_decisions(&tx, tx.txn_meta().txn_seq).await?;
    let root = tx.root().await?;
    let dir = root.create_dir_all("/system/precommit").await?;
    for name in ["pressure", "reject"] {
        _ = dir
            .create_dynamic_path(
                name,
                EntryType::FileDynamic,
                PRESSURE.name,
                serde_json::to_vec(name)?,
            )
            .await?;
    }
    _ = root
        .write_series_from_batch(SERIES, &reading(1000, 40), None)
        .await?;
    let input = pressure_id(&root).await?;
    _ = tx.commit().await?;

    let tx = ship
        .begin_write_with_hooks(meta, &["pressure"], clock())
        .await?;
    assert_eq!(tx.commit().await?, None);
    let tx = ship.begin_read(meta).await?;
    assert_eq!(
        saved_sample(&tx.provider_context()?, input).await?.pressure,
        40
    );
    let saved = Prefix::capture(&tx, &files).await?;
    for answer in &saved {
        let (heads, _) = summary(&tx.provider_context()?, answer.id).await?;
        assert_eq!(heads, answer.heads);
    }
    _ = tx.commit().await?;
    Ok((ship, input, saved))
}

#[tokio::test]
async fn rejected_pressure_decision_leaves_the_committed_summaries_usable() -> anyhow::Result<()> {
    let temp = tempfile::tempdir()?;
    let path = temp.path().join("pond");
    let meta = PondUserMetadata::new(vec!["reject".into()]);
    let (mut ship, input, saved) = setup(&path, &meta).await?;
    let tx = ship
        .begin_write_with_hooks(&meta, &["reject", "pressure"], clock())
        .await?;
    _ = tx
        .root()
        .await?
        .write_series_from_batch(SERIES, &reading(CUTOFF, 10), None)
        .await?;
    let error = tx
        .commit()
        .await
        .expect_err("second hook must abort")
        .to_string();
    assert!(
        error.contains("'reject'") && error.contains("rejected pending alarm"),
        "{error}"
    );
    drop(ship);

    let mut ship = Ship::open_pond(&path).await?;
    let metrics = ship.meter_data_reads().await?;
    let tx = ship.begin_read(&meta).await?;
    assert!(changes(&tx, &saved, &metrics).await?.is_empty());
    let context = tx.provider_context()?;
    metrics.reset();
    assert_eq!(
        saved_sample(&context, input).await?,
        Sample {
            timestamp: 1000,
            pressure: 40
        }
    );
    check_saved_decisions(&context, &saved).await?;
    assert_eq!(metrics.snapshot().object_gets, 0);
    assert_eq!(tx.query_records(input).await?.len(), 1);
    assert_eq!(tx.query_records(saved[0].id).await?.len(), 1);
    _ = tx.commit().await?;
    Ok(())
}

#[tokio::test]
async fn late_pending_pressure_changes_one_decision_in_the_same_commit() -> anyhow::Result<()> {
    let temp = tempfile::tempdir()?;
    let path = temp.path().join("pond");
    let meta = PondUserMetadata::new(vec!["pressure".into()]);
    let (mut ship, input, mut saved) = setup(&path, &meta).await?;
    let previous = saved[0].heads.observation;
    let tx = ship
        .begin_write_with_hooks(&meta, &["pressure"], clock())
        .await?;
    let sequence = tx.txn_meta().txn_seq;
    _ = tx
        .root()
        .await?
        .write_series_from_batch(SERIES, &reading(CUTOFF, 10), None)
        .await?;
    assert!(tx.commit().await?.is_some());
    drop(ship);

    let mut ship = Ship::open_pond(&path).await?;
    assert_eq!(ship.last_write_seq(), sequence);
    let metrics = ship.meter_data_reads().await?;
    let tx = ship
        .begin_write_with_hooks(&meta, &["pressure"], clock())
        .await?;
    metrics.reset();
    assert_eq!(tx.commit().await?, None);
    let resumed = metrics.snapshot();
    assert_eq!(files_read(&resumed, input.node_id()), 1, "{resumed:?}");
    assert_eq!(
        files_read(&resumed, saved[0].id.node_id()),
        1,
        "{resumed:?}"
    );
    for answer in &saved[1..] {
        assert_eq!(files_read(&resumed, answer.id.node_id()), 0, "{resumed:?}");
    }

    let tx = ship
        .begin_write_with_hooks(&meta, &["pressure"], clock())
        .await?;
    metrics.reset();
    assert_eq!(tx.commit().await?, None);
    let repeat = metrics.snapshot();
    assert_eq!(files_read(&repeat, tinyfs::LOG_NODE_UUID), 1, "{repeat:?}");
    assert_eq!(files_read(&repeat, input.node_id()), 0, "{repeat:?}");
    for answer in &saved {
        assert_eq!(files_read(&repeat, answer.id.node_id()), 0, "{repeat:?}");
    }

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
    for id in [input, saved[0].id] {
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
    check_saved_decisions(&tx.provider_context()?, &saved).await?;
    for answer in saved {
        assert_eq!(
            Heads::replay(&tx, answer.id).await?,
            (answer.heads, answer.through)
        );
    }
    _ = tx.commit().await?;
    Ok(())
}
