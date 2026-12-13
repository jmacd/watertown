// SPDX-FileCopyrightText: 2025 Caspar Water Company
//
// SPDX-License-Identifier: Apache-2.0

//! Detect and close incomplete local transaction audit records.

use super::Ship;
use crate::{RecoveryResult, StewardError, TransactionType};
use log::{debug, info};

impl Ship {
    /// Report the first unfinished transaction in the local control table.
    pub async fn check_recovery_needed(&mut self) -> Result<(), StewardError> {
        debug!("Checking if recovery is needed via control table");

        let incomplete = self.control_table.find_incomplete_transactions().await?;

        if let Some((txn_meta, data_fs_version)) = incomplete.first() {
            info!(
                "Recovery needed: incomplete transaction seq={}, id={}",
                txn_meta.txn_seq, txn_meta.user.txn_id
            );

            info!(
                "Transaction details: args={:?}, data_fs_version={}",
                txn_meta.user.args, data_fs_version
            );

            return Err(StewardError::RecoveryNeeded {
                txn_meta: txn_meta.clone(),
            });
        }

        debug!("No recovery needed");
        Ok(())
    }

    /// Close unfinished audit records without modifying the data table.
    pub async fn recover(&mut self) -> Result<RecoveryResult, StewardError> {
        info!("Starting crash recovery process via control table");

        let incomplete = self.control_table.find_incomplete_transactions().await?;

        if incomplete.is_empty() {
            info!("No incomplete transactions found");
            return Ok(RecoveryResult {
                recovered_count: 0,
                was_needed: false,
            });
        }

        info!("Found {} incomplete transaction(s):", incomplete.len());
        for (txn_meta, data_fs_version) in &incomplete {
            info!(
                "  - Transaction seq={}, id={}, data_fs_version={}",
                txn_meta.txn_seq, txn_meta.user.txn_id, data_fs_version
            );
        }

        for (txn_meta, _data_fs_version) in &incomplete {
            info!(
                "Marking transaction seq={}, id={} as recovered",
                txn_meta.txn_seq, txn_meta.user.txn_id
            );
            // Post-D5.7a.1: only write transactions leave Begin records,
            // so any incomplete transaction we recover here must be a
            // write that was interrupted (or a legacy Read-Begin from
            // an upgrade-in-place pond; `record_completed` is shape-
            // compatible with both).
            self.control_table
                .record_completed(txn_meta, TransactionType::Write, 0)
                .await?;
        }

        info!(
            "Recovery completed - marked {} transaction(s) as recovered",
            incomplete.len()
        );
        Ok(RecoveryResult {
            recovered_count: incomplete.len() as u64,
            was_needed: true,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tempfile::tempdir;
    use tlogfs::PondUserMetadata;

    #[tokio::test]
    async fn test_crash_recovery_scenario() {
        let temp_dir = tempdir().expect("Failed to create temp dir");
        let pond_path = temp_dir.path().join("test_pond");

        // FIRST: Create a properly initialized pond and simulate a crash scenario
        {
            let mut ship = Ship::create_pond(&pond_path, "test-host")
                .await
                .expect("Failed to create ship");

            // Use coordinated transaction to simulate crash between data commit and control commit
            let meta = PondUserMetadata::new(vec![
                "copy".to_string(),
                "file1.txt".to_string(),
                "file2.txt".to_string(),
            ]);

            // Step 1-3: Begin transaction, modify, commit data FS
            let mut tx = ship
                .begin_write(&meta)
                .await
                .expect("Failed to begin transaction");

            // Get data FS root from the transaction guard
            let data_root = tx.root().await.expect("Failed to get data root");

            // Modify data during the transaction
            _ = tinyfs::async_helpers::convenience::create_file_path(
                &data_root,
                "/file1.txt",
                b"content1",
            )
            .await
            .expect("Failed to create file");

            // For testing purposes, we need to manually commit without using the steward commit logic
            // This simulates a crash where the data transaction commits but control metadata is missing

            // Extract the raw transaction guard for direct commit (testing only)
            let raw_tx = tx
                .take_transaction()
                .expect("Transaction guard should be available");

            // Commit the transaction (metadata was already provided at begin)
            let _committed_version = raw_tx
                .commit()
                .await
                .expect("Failed to commit transaction")
                .0
                .expect("Transaction should have committed with operations");

            // SIMULATE CRASH HERE - don't call commit_control_metadata()
            // This leaves data committed but control metadata missing

            debug!("[OK] Simulated crash after data commit");
        } // Ship drops here, simulating crash

        // SECOND: Create a new ship (simulating restart) and test recovery
        {
            let mut ship = Ship::open_pond(&pond_path)
                .await
                .expect("Failed to open pond after crash");

            // Recovery should be needed because control metadata is missing
            let recovery_result = match ship.check_recovery_needed().await {
                Err(StewardError::RecoveryNeeded { txn_meta }) => {
                    debug!(
                        "[OK] Detected recovery needed for seq={}, txn_id: {}",
                        txn_meta.txn_seq, txn_meta.user.txn_id
                    );
                    debug!("[OK] Recovery metadata: {:?}", txn_meta);
                    // Perform actual recovery
                    ship.recover().await.expect("Recovery should succeed")
                }
                Ok(()) => panic!("Recovery should have been needed after crash"),
                Err(e) => panic!("Unexpected error during recovery check: {:?}", e),
            };

            assert!(
                recovery_result.was_needed,
                "Recovery should have been needed"
            );
            assert_eq!(
                recovery_result.recovered_count, 1,
                "Should have recovered one transaction"
            );

            // After recovery, no further recovery should be needed
            ship.check_recovery_needed()
                .await
                .expect("Recovery should not be needed after successful recovery");

            // Verify data survived the crash and recovery (use read transaction)
            let tx = ship
                .begin_read(&PondUserMetadata::new(vec!["verify".to_string()]))
                .await
                .expect("Failed to begin read transaction");
            let data_root = tx.root().await.expect("Failed to get data root");
            let file_content = data_root
                .read_file_path_to_vec("/file1.txt")
                .await
                .expect("File should exist after recovery");
            assert_eq!(file_content, b"content1");
            _ = tx
                .commit()
                .await
                .expect("Failed to commit read transaction");

            debug!("[OK] Recovery completed successfully");
        }
    }

    #[tokio::test]
    async fn test_multiple_transaction_recovery() {
        let temp_dir = tempdir().expect("Failed to create temp dir");
        let pond_path = temp_dir.path().join("test_pond");

        let mut ship = Ship::create_pond(&pond_path, "test-host")
            .await
            .expect("Failed to create ship");

        // Commit several transactions normally using scoped pattern
        for i in 1..=3 {
            let args = vec!["test".to_string(), format!("operation{}", i)];
            let meta = PondUserMetadata::new(args);
            ship.write_transaction(&meta, async |fs| {
                let data_root = fs.root().await?;
                _ = tinyfs::async_helpers::convenience::create_file_path(
                    &data_root,
                    &format!("/file{}.txt", i),
                    format!("content{}", i).as_bytes(),
                )
                .await?;
                Ok(())
            })
            .await
            .expect("Failed to execute scoped transaction");
        }

        // The key test is that recovery works with existing completed transactions
        let recovery_result = ship.recover().await.expect("Failed to recover");

        // Since all transactions were completed normally, no recovery should be needed
        assert_eq!(
            recovery_result.recovered_count, 0,
            "No recovery should be needed for completed transactions"
        );
        assert!(
            !recovery_result.was_needed,
            "Recovery should not have been needed"
        );

        ship.check_recovery_needed()
            .await
            .expect("Recovery should not be needed after recovery");
    }

    #[tokio::test]
    async fn test_recovery_command_interface() {
        let temp_dir = tempdir().expect("Failed to create temp dir");
        let pond_path = temp_dir.path().join("test_pond");

        let mut ship = Ship::create_pond(&pond_path, "test-host")
            .await
            .expect("Failed to create ship");

        // Test recover when no recovery is needed
        let recovery_result = ship.recover().await.expect("Failed to execute recovery");
        assert_eq!(recovery_result.recovered_count, 0);
        assert!(!recovery_result.was_needed);
    }

    #[tokio::test]
    async fn test_crash_recovery_with_metadata_extraction() {
        let temp_dir = tempdir().expect("Failed to create temp dir");
        let pond_path = temp_dir.path().join("test_pond");

        // Step 1: Initialize pond using production code (pond init)
        {
            let _ship = Ship::create_pond(&pond_path, "test-host")
                .await
                .expect("Failed to initialize pond");
        }

        // Step 2: Create a transaction with metadata that commits to data FS but crashes before control FS
        {
            // Use production code to open existing pond
            let mut ship = Ship::open_pond(&pond_path)
                .await
                .expect("Failed to open existing pond");

            // Simulate a crash scenario using coordinated transaction approach
            let copy_args = vec![
                "pond".to_string(),
                "copy".to_string(),
                "source.txt".to_string(),
                "dest.txt".to_string(),
            ];

            let mut tx = {
                // Pass copy_args to begin_transaction so they're recorded in control table
                let tx = ship
                    .begin_write(&PondUserMetadata::new(copy_args.clone()))
                    .await
                    .expect("Failed to begin transaction");

                // Get data FS root from the transaction guard
                let data_root = tx.root().await.expect("Failed to get data root");

                // Do actual file operation
                _ = tinyfs::async_helpers::convenience::create_file_path(
                    &data_root,
                    "/dest.txt",
                    b"copied content",
                )
                .await
                .expect("Failed to create dest file");

                tx
            };

            // For testing purposes, we need to manually commit without using the steward commit logic
            // This simulates a crash where the data transaction commits but control metadata is missing

            // Extract the raw transaction guard for direct commit (testing only)
            let raw_tx = tx
                .take_transaction()
                .expect("Transaction guard should be available");

            // Commit the transaction (metadata was already provided at begin)
            let _committed_version = raw_tx
                .commit()
                .await
                .expect("Failed to commit transaction")
                .0
                .expect("Transaction should have committed with operations");

            // SIMULATE CRASH: Don't record control metadata
            debug!("[OK] Simulated crash after data commit");
        }

        // Step 3: Recovery after crash using production code
        {
            // Use production code to open existing pond
            let mut ship = Ship::open_pond(&pond_path)
                .await
                .expect("Failed to open existing pond for recovery");

            // Check that recovery is needed
            let check_result = ship.check_recovery_needed().await;
            assert!(
                check_result.is_err(),
                "Should detect that recovery is needed"
            );

            let recovered_txn_meta =
                if let Err(StewardError::RecoveryNeeded { txn_meta }) = check_result {
                    debug!(
                        "Should need recovery for seq={}, txn_id: {}",
                        txn_meta.txn_seq, txn_meta.user.txn_id
                    );
                    debug!("Recovery metadata: {:?}", txn_meta);
                    txn_meta
                } else {
                    panic!("Expected RecoveryNeeded error, got: {:?}", check_result);
                };

            // Perform recovery
            let recovery_result = ship.recover().await.expect("Recovery should succeed");
            assert_eq!(
                recovery_result.recovered_count, 1,
                "Should recover exactly 1 transaction"
            );
            assert!(
                recovery_result.was_needed,
                "Recovery should have been needed"
            );

            // Verify recovery is no longer needed
            ship.check_recovery_needed()
                .await
                .expect("Recovery should not be needed after successful recovery");

            // Verify the recovered transaction descriptor.  In the
            // post-D2 lean schema the control table no longer persists
            // CLI args, so the recovered metadata carries the original
            // txn_seq and txn_id but an empty args vec.  Recovery
            // tooling that needs the original command must source it
            // from the data Delta commit metadata (`pond_txn`).
            assert!(
                recovered_txn_meta.user.args.is_empty(),
                "Post-D2 control table does not persist CLI args; \
                 recovered args must be empty, got {:?}",
                recovered_txn_meta.user.args
            );
            assert_eq!(
                recovered_txn_meta.txn_seq, 2,
                "Recovered txn_seq must match the incomplete write (root=1, this=2)"
            );

            // Verify the data file still exists (use read transaction)
            let tx = ship
                .begin_read(&PondUserMetadata::new(vec!["verify".to_string()]))
                .await
                .expect("Failed to begin read transaction");
            let data_root = tx.root().await.expect("Failed to get data root");
            let reader = data_root
                .async_reader_path("/dest.txt")
                .await
                .expect("File should exist after recovery");
            let file_content = tinyfs::buffer_helpers::read_all_to_vec(reader)
                .await
                .expect("Failed to read file content");
            assert_eq!(file_content, b"copied content");
            _ = tx
                .commit()
                .await
                .expect("Failed to commit read transaction");
        }
    }

    #[tokio::test]
    async fn test_no_recovery_needed_for_consistent_state() {
        let temp_dir = tempdir().expect("Failed to create temp dir");
        let pond_path = temp_dir.path().join("test_pond");

        let mut ship = Ship::create_pond(&pond_path, "test-host")
            .await
            .expect("Failed to create ship");

        // Do normal complete transactions using scoped pattern
        for i in 1..=3 {
            let args = vec![
                "pond".to_string(),
                "mkdir".to_string(),
                format!("/dir{}", i),
            ];
            let meta = PondUserMetadata::new(args);
            ship.write_transaction(&meta, async |fs| {
                let data_root = fs.root().await?;
                _ = data_root.create_dir_path(&format!("/dir{}", i)).await?;
                Ok(())
            })
            .await
            .expect("Failed to execute scoped transaction");
        }

        // Check that no recovery is needed
        ship.check_recovery_needed()
            .await
            .expect("No recovery should be needed for consistent state");

        // Run recovery anyway - should be no-op
        let recovery_result = ship
            .recover()
            .await
            .expect("Recovery should succeed even when not needed");
        assert_eq!(recovery_result.recovered_count, 0);
        assert!(!recovery_result.was_needed);

        // State should still be consistent
        ship.check_recovery_needed()
            .await
            .expect("State should remain consistent after no-op recovery");
    }
}
