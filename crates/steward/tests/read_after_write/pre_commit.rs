// SPDX-FileCopyrightText: 2026 Caspar Water Company
//
// SPDX-License-Identifier: Apache-2.0

#[path = "fixture.rs"]
mod fixture;

use super::{meta, observations};
use arrow_array::cast::AsArray;
use arrow_array::types::Float64Type;
use fixture::{INPUT, STATE, clock};
use steward::{PondTxnMetadata, Ship};
use tinyfs::{EntryType, arrow::ParquetExt};

async fn setup(path: &std::path::Path) -> anyhow::Result<Ship> {
    let mut ship = Ship::create_pond(path, "hook-fixture").await?;
    fixture::configure(&mut ship).await?;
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
