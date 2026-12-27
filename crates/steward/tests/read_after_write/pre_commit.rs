// SPDX-FileCopyrightText: 2026 Caspar Water Company
//
// SPDX-License-Identifier: Apache-2.0

use super::{meta, observations};
use arrow_array::cast::AsArray;
use arrow_array::types::{Float64Type, Int64Type};
use chrono::{DateTime, Utc};
use provider::{DynamicFactory, FactoryContext, TemporaryTable};
use steward::{PondTxnMetadata, Ship};
use tinyfs::{EntryType, ResultExt, arrow::ParquetExt};

const INPUT: &str = "water.series";
const STATE: &str = "state.series";

#[allow(unsafe_code)]
#[linkme::distributed_slice(provider::DYNAMIC_FACTORIES)]
static FIXTURE: DynamicFactory = DynamicFactory {
    name: "pre-commit-fixture",
    description: "Record changes in sample freshness",
    create_directory: None,
    create_file: None,
    validate_config: |raw| serde_json::from_slice(raw).map_other_context("fixture config"),
    validate_raw_config: None,
    try_as_queryable: None,
    initialize: None,
    execute: None,
    pre_commit: Some(|config, ctx, now| Box::pin(evaluate(config, ctx, now))),
    post_commit_access: None,
    apply_table_transform: None,
};

async fn evaluate(
    config: serde_json::Value,
    ctx: FactoryContext,
    now: DateTime<Utc>,
) -> tinyfs::Result<()> {
    let root = ctx.root().await?;
    let time = now.timestamp_micros();
    if config == "fail" {
        // This hook can only reach the injected error after the earlier hook ran.
        let pending = root.read_table_as_batch(STATE).await?;
        assert_eq!(pending.column(0).as_primitive::<Int64Type>().value(0), time);
        assert_eq!(
            pending.column(1).as_primitive::<Int64Type>().value(0),
            ctx.txn_seq
        );
        return Err(tinyfs::Error::Other("failure after staging".into()));
    }
    assert_eq!(config, "derive");
    let id = root.get_node_path(INPUT).await?.id();
    let input = provider::create_table_provider(id, &ctx.context, Default::default())
        .await
        .map_other_context("input provider")?;
    let session = &ctx.context.datafusion_session;
    let table = TemporaryTable::register(session, "hook_input", input)
        .map_other_context("register input")?;
    let sql = format!(
        r#"SELECT {time} AS "timestamp", {} AS source_seq, MAX(value) AS peak,
           MAX("timestamp") < {} AS overdue FROM hook_input"#,
        ctx.txn_seq,
        time - 5_000
    );
    let query = async { session.sql(&sql).await?.collect().await }.await;
    let batches = table
        .finish_with(query, datafusion::error::DataFusionError::Execution)
        .map_other_context("query input")?;
    let next = &batches[0];
    if root.entry(STATE).await?.is_some() {
        let previous = root.read_table_as_batch(STATE).await?;
        assert_ne!(
            previous.column(1).as_primitive::<Int64Type>().value(0),
            ctx.txn_seq,
            "hook ran twice in one transaction"
        );
        if previous.column(3).as_boolean().value(0) == next.column(3).as_boolean().value(0) {
            return Ok(());
        }
    }
    _ = root.write_series_from_batch(STATE, next, None).await?;
    Ok(())
}

fn clock(micros: i64) -> DateTime<Utc> {
    DateTime::from_timestamp_micros(micros).expect("fixture time")
}

async fn setup(path: &std::path::Path) -> anyhow::Result<Ship> {
    let mut ship = Ship::create_pond(path, "hook-fixture").await?;
    let tx = ship.begin_write(&meta("configure")).await?;
    let dir = tx.root().await?.create_dir_all("/system/precommit").await?;
    for name in ["derive", "fail"] {
        _ = dir
            .create_dynamic_path(
                name,
                EntryType::FileDynamic,
                FIXTURE.name,
                serde_json::to_vec(name)?,
            )
            .await?;
    }
    assert!(tx.commit().await?.is_some());
    Ok(ship)
}

#[tokio::test]
async fn producer_and_hook_commit_only_changed_streams() -> anyhow::Result<()> {
    let temp = tempfile::tempdir()?;
    let path = temp.path().join("pond");
    let mut ship = setup(&path).await?;
    let tx = ship
        .begin_write_with_hooks(&meta("first"), &["derive"], clock(4_000))
        .await?;
    let first = tx.txn_meta().txn_seq;
    _ = tx
        .root()
        .await?
        .write_series_from_batch(INPUT, &observations().slice(0, 2), None)
        .await?;
    assert!(tx.commit().await?.is_some());
    drop(ship);

    let mut ship = Ship::open_pond(&path).await?;
    assert_eq!(ship.last_write_seq(), first);
    let tx = ship.begin_read(&meta("reopen")).await?;
    let root = tx.root().await?;
    for path in [INPUT, STATE] {
        let records = tx
            .query_records(root.get_node_path(path).await?.id())
            .await?;
        assert_eq!(records.len(), 1);
        assert_eq!(records[0].txn_seq, first);
    }
    let state = root.read_table_as_batch(STATE).await?;
    assert_eq!(state.column(2).as_primitive::<Float64Type>().value(0), 12.5);
    assert!(!state.column(3).as_boolean().value(0));
    assert_eq!(tx.commit().await?, None);

    let tx = ship
        .begin_write_with_hooks(&meta("append"), &["derive"], clock(5_000))
        .await?;
    let second = tx.txn_meta().txn_seq;
    _ = tx
        .root()
        .await?
        .write_series_from_batch(INPUT, &observations().slice(2, 1), None)
        .await?;
    assert!(tx.commit().await?.is_some());

    let tx = ship
        .begin_write_with_hooks(&meta("quiet"), &["derive"], clock(7_500))
        .await?;
    assert_eq!(tx.commit().await?, None);
    let tx = ship
        .begin_write_with_hooks(&meta("overdue"), &["derive"], clock(9_000))
        .await?;
    let overdue = tx.txn_meta().txn_seq;
    assert!(tx.commit().await?.is_some());
    let tx = ship.begin_read(&meta("history")).await?;
    let root = tx.root().await?;
    for (path, expected) in [(INPUT, [second, first]), (STATE, [overdue, first])] {
        let records = tx
            .query_records(root.get_node_path(path).await?.id())
            .await?;
        assert_eq!(
            records.iter().map(|r| r.txn_seq).collect::<Vec<_>>(),
            expected
        );
    }
    assert_eq!(tx.commit().await?, None);
    Ok(())
}

#[tokio::test]
async fn later_hook_reads_pending_output_then_aborts_both_streams() -> anyhow::Result<()> {
    let temp = tempfile::tempdir()?;
    let path = temp.path().join("pond");
    let mut ship = setup(&path).await?;
    let before = ship.last_write_seq();
    let tx = ship
        .begin_write_with_hooks(&meta("rollback"), &["fail", "derive"], clock(4_000))
        .await?;
    _ = tx
        .root()
        .await?
        .write_series_from_batch(INPUT, &observations(), None)
        .await?;
    let error = tx.commit().await.expect_err("hook failure").to_string();
    assert!(
        error.contains("'fail'") && error.contains("failure after staging"),
        "{error}"
    );
    assert_eq!(ship.last_write_seq(), before);
    drop(ship);

    let mut ship = Ship::open_pond(&path).await?;
    let tx = ship.begin_read(&meta("verify-rollback")).await?;
    let root = tx.root().await?;
    assert!(root.entry(INPUT).await?.is_none());
    assert!(root.entry(STATE).await?.is_none());
    assert_eq!(tx.commit().await?, None);
    Ok(())
}

#[tokio::test]
async fn selection_captures_only_eligible_local_config_at_begin() -> anyhow::Result<()> {
    let temp = tempfile::tempdir()?;
    let mut ship = setup(&temp.path().join("pond")).await?;
    let tx = ship
        .begin_write_with_hooks(&meta("replace"), &["derive"], clock(4_000))
        .await?;
    let root = tx.root().await?;
    _ = root
        .create_dynamic_path_with_overwrite(
            "/system/precommit/derive",
            EntryType::FileDynamic,
            "test-executor",
            b"message: ordinary".to_vec(),
            true,
        )
        .await?;
    _ = root
        .create_symlink_path("/system/precommit/link", "/system/precommit/fail")
        .await?;
    _ = root
        .write_series_from_batch(INPUT, &observations(), None)
        .await?;
    assert!(tx.commit().await?.is_some());
    let before = ship.last_write_seq();
    for (names, reason) in [
        (&["derive"][..], "not eligible"),
        (&["link"], "must be a local"),
        (&["fail", "fail"], "duplicate"),
        (&["../fail"], "invalid hook name"),
        (&["missing"], "missing path"),
    ] {
        let Err(error) = ship
            .begin_write_with_hooks(&meta("reject"), names, clock(9_000))
            .await
        else {
            panic!("accepted {names:?}");
        };
        assert!(error.to_string().contains(reason), "{error}");
        assert_eq!(ship.last_write_seq(), before);
    }
    let tx = ship.begin_read(&meta("check-original")).await?;
    assert_eq!(
        tx.root()
            .await?
            .read_table_as_batch(STATE)
            .await?
            .num_rows(),
        1
    );
    assert_eq!(tx.commit().await?, None);
    Ok(())
}

#[tokio::test]
async fn ordinary_writes_and_replay_leave_recorded_state_alone() -> anyhow::Result<()> {
    let temp = tempfile::tempdir()?;
    let mut ship = setup(&temp.path().join("pond")).await?;
    let tx = ship.begin_write(&meta("ordinary")).await?;
    assert_eq!(tx.commit().await?, None);
    let source = PondTxnMetadata::new(ship.last_write_seq() + 1, meta("replica"));
    let tx = ship.begin_transaction_replay(&source).await?;
    let recorded = super::monitor_state(7.0);
    _ = tx
        .root()
        .await?
        .write_series_from_batch(STATE, &recorded, None)
        .await?;
    assert!(tx.commit().await?.is_some());
    let tx = ship.begin_read(&meta("verify-replay")).await?;
    assert_eq!(tx.root().await?.read_table_as_batch(STATE).await?, recorded);
    assert_eq!(tx.commit().await?, None);
    Ok(())
}
