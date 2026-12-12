// SPDX-FileCopyrightText: 2025 Caspar Water Company
//
// SPDX-License-Identifier: Apache-2.0

//! Create rooted ponds and empty restoration scaffolds, and resolve the identity of an existing pond.

use super::Ship;
use crate::{ControlTable, StewardError, TransactionType, get_control_path, get_data_path};
use log::info;
use std::path::Path;
use tlogfs::{OpLogPersistence, PondMetadata, PondTxnMetadata, PondUserMetadata};

impl Ship {
    /// Initialize a completely new pond with proper transaction #1.
    ///
    /// `birthplace` is a user-asserted, immutable label for where the pond
    /// was created (recorded in the pond's identity metadata).
    ///
    /// Use `open_pond()` to work with ponds that already exist.
    pub async fn create_pond<P: AsRef<Path>>(
        pond_path: P,
        birthplace: impl Into<String>,
    ) -> Result<Self, StewardError> {
        let metadata = PondMetadata {
            birthplace: birthplace.into(),
            ..PondMetadata::default()
        };
        Self::init_pond(pond_path.as_ref(), metadata).await
    }

    async fn init_pond(pond_path: &Path, metadata: PondMetadata) -> Result<Self, StewardError> {
        let meta = PondUserMetadata::new(vec!["pond".to_string(), "init".to_string()]);
        let mut ship = Self::create_stores(pond_path, &metadata, Some(meta)).await?;
        info!(
            "Pond created with ID: {} at {} by {} (birthplace: {})",
            metadata.pond_id,
            chrono::DateTime::from_timestamp_micros(metadata.birth_timestamp)
                .map(|dt| dt.format("%Y-%m-%d %H:%M:%S UTC").to_string())
                .unwrap_or_else(|| "unknown".to_string()),
            metadata.birth_username,
            metadata.birthplace
        );

        ship.control_table
            .set_factory_mode("remote", "push")
            .await?;
        Ok(ship)
    }

    /// TLogFS has already committed the root row. Its Delta version is distinct
    /// from the earlier CREATE TABLE version, and it has no content-log leaf.
    async fn record_root_initialization(
        &mut self,
        user: PondUserMetadata,
    ) -> Result<(), StewardError> {
        let txn = PondTxnMetadata::new(self.data_persistence.last_txn_seq(), user);
        let version = self.data_delta_version()?;
        self.control_table
            .record_begin(&txn, None, TransactionType::Write)
            .await?;
        self.control_table
            .record_data_committed(&txn, TransactionType::Write, version, 0, None)
            .await?;
        self.control_table
            .record_completed(&txn, TransactionType::Write, 0)
            .await
    }

    /// Create an empty restoration scaffold with the source identity.
    /// The first replayed bundle supplies the root transaction at sequence one.
    pub async fn create_pond_for_restoration<P: AsRef<Path>>(
        pond_path: P,
        preserve_metadata: PondMetadata,
    ) -> Result<Self, StewardError> {
        Self::create_stores(pond_path.as_ref(), &preserve_metadata, None).await
    }

    /// Create a fresh pond as a replica with the given `pond_id`.
    ///
    /// A mirror starts with a root under the source identity for [`crate::rebuild_pond`].
    /// Use [`Self::create_pond_for_restoration`] to replay source transactions from sequence one.
    pub async fn create_replica<P: AsRef<Path>>(
        pond_path: P,
        pond_id: uuid::Uuid,
    ) -> Result<Self, StewardError> {
        let metadata = PondMetadata {
            pond_id: uuid7::Uuid::from(*pond_id.as_bytes()),
            ..PondMetadata::default()
        };
        Self::init_pond(pond_path.as_ref(), metadata).await
    }

    async fn create_stores(
        pond_path: &Path,
        metadata: &PondMetadata,
        root: Option<PondUserMetadata>,
    ) -> Result<Self, StewardError> {
        let data_path = get_data_path(pond_path);
        std::fs::create_dir_all(&data_path)?;
        let control = ControlTable::create(get_control_path(pond_path), metadata).await?;
        let pond_id = metadata.pond_id.to_string();
        let data = match &root {
            Some(user) => OpLogPersistence::create(&data_path, pond_id, user.clone()).await?,
            None => OpLogPersistence::create_empty(&data_path, pond_id).await?,
        };
        let mut ship = Self::from_stores(pond_path, control, data);
        if let Some(user) = root {
            ship.record_root_initialization(user).await?;
        }
        Ok(ship)
    }

    /// Open an existing pond, reconciling its cached identity with the data table.
    pub async fn open_pond<P: AsRef<Path>>(pond_path: P) -> Result<Self, StewardError> {
        let pond_path = pond_path.as_ref();
        let data_path = get_data_path(pond_path);
        let control_path = get_control_path(pond_path);
        std::fs::create_dir_all(&data_path)?;
        std::fs::create_dir_all(&control_path)?;
        let data_id = OpLogPersistence::peek_pond_id(&data_path).await?;
        let mut control = ControlTable::open(&control_path).await?;
        let cached_id = control.pond_metadata().pond_id.to_string();
        // A restoration scaffold has a control identity before it has data rows.
        let pond_id = data_id.unwrap_or_else(|| cached_id.clone());
        if pond_id != cached_id {
            log::warn!(
                "Pond identity disagreement: using data pond_id={pond_id} to repair control pond_id={cached_id}"
            );
            let healed = PondMetadata {
                pond_id: pond_id.parse().map_err(|e| {
                    StewardError::ControlTable(format!(
                        "data table pond_id {pond_id} is not a valid UUID: {e}"
                    ))
                })?,
                ..control.pond_metadata().clone()
            };
            control.set_pond_metadata(&healed).await?;
        }
        let data = OpLogPersistence::open(&data_path, pond_id).await?;
        Ok(Self::from_stores(pond_path, control, data))
    }

    fn from_stores(
        pond_path: &Path,
        control_table: ControlTable,
        data_persistence: OpLogPersistence,
    ) -> Self {
        Self {
            last_write_seq: data_persistence.last_txn_seq(),
            data_persistence,
            control_table,
            pond_path: pond_path.to_path_buf(),
        }
    }

    /// Initialize the legacy layout: the root first, then `/data` in its own transaction.
    pub async fn initialize_pond<P: AsRef<Path>>(
        pond_path: P,
        txn_meta: &PondUserMetadata,
    ) -> Result<Self, StewardError> {
        let mut ship = Self::create_stores(
            pond_path.as_ref(),
            &PondMetadata::default(),
            Some(txn_meta.clone()),
        )
        .await?;

        // The layout is a second transaction with the same command arguments.
        ship.write_transaction(&PondUserMetadata::new(txn_meta.args.clone()), async |fs| {
            let data_root = fs.root().await?;
            _ = data_root.create_dir_path("/data").await?;
            Ok(())
        })
        .await?;
        Ok(ship)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use log::debug;
    use tempfile::tempdir;

    #[tokio::test]
    async fn test_ship_creation() {
        let temp_dir = tempdir().expect("Failed to create temp dir");
        let pond_path = temp_dir.path().join("test_pond");

        // Use production initialization code (same as pond init)
        let ship = Ship::create_pond(&pond_path, "test-host")
            .await
            .expect("Failed to initialize pond");

        // Verify directories were created
        let data_path = get_data_path(&pond_path);
        let control_path = get_control_path(&pond_path);

        assert!(data_path.exists(), "Data directory should exist");
        assert!(control_path.exists(), "Control directory should exist");

        // Test that pond path is stored correctly
        assert_eq!(ship.pond_path, pond_path);

        // Test that we can open the same pond (like production commands do)
        let _opened_ship = Ship::open_pond(&pond_path)
            .await
            .expect("Should be able to open existing pond");
    }

    /// D5.2: when the data table's bootstrap row holds pond_id A and the
    /// control-table cache holds a different pond_id B, opening the pond
    /// must use A (data is canonical) and auto-heal the cache to A.
    #[tokio::test]
    async fn ship_open_prefers_data_pond_id_over_control_cache() {
        let temp_dir = tempdir().expect("temp dir");
        let pond_path = temp_dir.path().join("pond");

        // Create a fresh pond; both tables will agree on the same pond_id.
        let ship = Ship::create_pond(&pond_path, "test-host")
            .await
            .expect("create_pond failed");
        let canonical_id = ship.control_table.pond_metadata().pond_id.to_string();
        drop(ship);

        // Verify the data table's bootstrap row matches.
        let data_path = get_data_path(&pond_path);
        let from_data = OpLogPersistence::peek_pond_id(&data_path)
            .await
            .expect("peek_pond_id failed")
            .expect("data table should hold the local pond_id");
        assert_eq!(from_data, canonical_id);

        // Tamper the control table: rewrite its cached pond_id to a
        // different value while leaving the data table untouched.
        let tampered_meta = PondMetadata::default();
        let tampered_id = tampered_meta.pond_id.to_string();
        assert_ne!(tampered_id, canonical_id);
        {
            let mut opened = Ship::open_pond(&pond_path).await.expect("open_pond failed");
            opened
                .control_table
                .set_pond_metadata(&tampered_meta)
                .await
                .expect("set_pond_metadata failed");
        }

        // Reopen.  The opened ship should prefer the data-table pond_id
        // and auto-heal the control cache back to it.
        let reopened = Ship::open_pond(&pond_path).await.expect("reopen failed");
        let after_id = reopened.control_table.pond_metadata().pond_id.to_string();
        assert_eq!(
            after_id, canonical_id,
            "data-table pond_id must win on disagreement (got {} after tampering with {})",
            after_id, tampered_id
        );

        // The healing is persisted: a third open should see the canonical
        // pond_id in the control cache without any warning.
        drop(reopened);
        let again = Ship::open_pond(&pond_path)
            .await
            .expect("third open failed");
        assert_eq!(
            again.control_table.pond_metadata().pond_id.to_string(),
            canonical_id
        );
    }

    #[tokio::test]
    async fn test_root_directory_version_and_control_table() {
        // Test that root initialization creates v1 and records it in control table
        let temp_dir = tempfile::TempDir::new().expect("Failed to create temp dir");
        let pond_path = temp_dir.path().join("test_root_version");

        // Initialize pond
        let ship = Ship::create_pond(&pond_path, "test-host")
            .await
            .expect("Failed to create pond");

        // Verify that last_write_seq is 1 after root initialization
        let last_seq = ship.last_write_seq;
        assert_eq!(last_seq, 1, "After root init, last_write_seq should be 1");

        // Verify control table has the root transaction recorded
        let control_last_seq = ship
            .control_table
            .get_last_write_sequence()
            .await
            .expect("Failed to query control table");
        assert_eq!(
            control_last_seq, 1,
            "Control table should show last write sequence as 1"
        );

        // Reopen the pond to verify persistence
        drop(ship);
        let ship2 = Ship::open_pond(&pond_path)
            .await
            .expect("Failed to reopen pond");

        let reopened_seq = ship2.last_write_seq;
        assert_eq!(
            reopened_seq, 1,
            "After reopening, last_write_seq should still be 1"
        );

        debug!("[OK] Root directory initialization is recorded in control table with txn_seq=1");
    }
}
