// SPDX-FileCopyrightText: 2025 Caspar Water Company
//
// SPDX-License-Identifier: Apache-2.0

use anyhow::Result;
use log::debug;
use steward::{PondUserMetadata, Ship};
use tempfile::tempdir;

#[tokio::test]
async fn failed_compaction_before_optimize_leaves_the_sequence_for_replay() -> Result<()> {
    let tmp = tempdir()?;
    let mut ship =
        Ship::create_pond_for_restoration(tmp.path().join("pond"), Default::default()).await?;
    let error = ship
        .compact()
        .await
        .expect_err("the empty scaffold has no content root");
    assert!(
        error.to_string().contains("no root directory row"),
        "{error}"
    );
    ship.check_recovery_needed().await?;
    assert_eq!(ship.last_write_seq(), 0);
    let meta = steward::PondTxnMetadata::new(1, PondUserMetadata::new(vec!["first-bundle".into()]));
    let tx = ship.begin_transaction_replay(&meta).await?;
    let _ = tx.abort("end fixture").await;
    Ok(())
}

#[tokio::test]
async fn initialized_layout_can_be_used_without_reopening() -> Result<()> {
    let tmp = tempdir()?;
    let path = tmp.path().join("pond");
    let meta = PondUserMetadata::new(vec!["init-layout".into()]);
    let mut ship = Ship::initialize_pond(&path, &meta).await?;
    let history =
        tlogfs::OpLogPersistence::reconstruct_txn_history(steward::get_data_path(&path)).await?;
    let [root, layout] = history.as_slice() else {
        panic!("expected root and layout commits")
    };
    assert_eq!(root.meta.user, meta);
    assert_ne!(root.meta.user.txn_id, layout.meta.user.txn_id);
    assert_eq!(
        ship.control_table()
            .inner()
            .data_delta_version_at(ship.control_table().pond_id_uuid(), root.meta.txn_seq)
            .await?,
        Some(root.delta_version)
    );
    assert_eq!(ship.last_write_seq(), layout.meta.txn_seq);
    ship.write_transaction(&PondUserMetadata::new(vec!["write".into()]), async |fs| {
        let _ = fs.root().await?.create_dir_path("/data/next").await?;
        Ok(())
    })
    .await?;
    assert_eq!(
        Ship::open_pond(&path).await?.last_write_seq(),
        layout.meta.txn_seq + 1
    );
    Ok(())
}

/// Test that a Ship can be properly dropped and a new Ship opened on the same pond
#[tokio::test]
async fn test_ship_drop_and_reopen() -> Result<()> {
    let temp_dir = tempdir()?;
    let pond_path = temp_dir.path().join("lifecycle_test_pond");

    // Initialize pond with first Ship instance
    {
        let _ship = Ship::create_pond(&pond_path, "test-host")
            .await
            .map_err(|e| anyhow::anyhow!("Failed to initialize pond: {}", e))?;

        // Ship goes out of scope and should be properly dropped here
    }

    // Now try to open the same pond with a new Ship instance
    let mut ship2 = Ship::open_pond(&pond_path)
        .await
        .map_err(|e| anyhow::anyhow!("Failed to reopen pond: {}", e))?;

    // Try to start a transaction on the reopened pond using scoped transactions
    let meta = PondUserMetadata::new(vec!["test".to_string(), "after-reopen".to_string()]);
    ship2
        .write_transaction(&meta, async |_fs| {
            // Transaction automatically commits on Ok
            Ok(())
        })
        .await
        .map_err(|e| anyhow::anyhow!("Failed to execute transaction after reopen: {}", e))?;

    debug!("[OK] Ship drop and reopen works correctly");
    Ok(())
}

/// Test that keeping the same Ship instance and doing multiple transactions works
#[tokio::test]
async fn test_ship_multiple_transactions_same_instance() -> Result<()> {
    let temp_dir = tempdir()?;
    let pond_path = temp_dir.path().join("same_instance_test_pond");

    // Initialize pond and keep the Ship instance
    let mut ship = Ship::create_pond(&pond_path, "test-host")
        .await
        .map_err(|e| anyhow::anyhow!("Failed to initialize pond: {}", e))?;

    // Do first transaction on same Ship instance using scoped transactions
    let meta = PondUserMetadata::new(vec!["test".to_string(), "first-transaction".to_string()]);
    ship.write_transaction(&meta, async |_fs| {
        // Transaction automatically commits on Ok
        Ok(())
    })
    .await
    .map_err(|e| anyhow::anyhow!("Failed to execute first transaction: {}", e))?;

    // Do second transaction on same Ship instance
    let meta = PondUserMetadata::new(vec!["test".to_string(), "second-transaction".to_string()]);
    ship.write_transaction(&meta, async |_fs| {
        // Transaction automatically commits on Ok
        Ok(())
    })
    .await
    .map_err(|e| anyhow::anyhow!("Failed to execute second transaction: {}", e))?;

    debug!("[OK] Multiple transactions on same Ship instance work correctly");
    Ok(())
}
