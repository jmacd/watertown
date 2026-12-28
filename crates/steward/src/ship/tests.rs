// SPDX-FileCopyrightText: 2025 Caspar Water Company
//
// SPDX-License-Identifier: Apache-2.0

use super::*;
use query_foundation::metrics::ObjectStoreMetrics;
use std::sync::Arc;
use tempfile::tempdir;

impl Ship {
    /// Start measuring data-store reads after a fresh load of the same snapshot.
    pub(crate) async fn meter_data_reads(&mut self) -> Result<Arc<ObjectStoreMetrics>> {
        use deltalake::DeltaTableBuilder;
        use query_foundation::testkit::InstrumentedObjectStore;

        let metrics = Arc::new(ObjectStoreMetrics::default());
        let table = self.data_persistence().table();
        let store = InstrumentedObjectStore::new(table.object_store(), metrics.clone())
            .with_ordered_listing();
        let url = url::Url::parse("memory:///")?;
        let measured = DeltaTableBuilder::from_url(url.clone())?
            .with_storage_backend(Arc::new(store), url)
            .load()
            .await?;
        assert_eq!(measured.version(), table.version());
        self.data_persistence_mut().set_table(measured);
        metrics.reset();
        Ok(metrics)
    }
}

#[tokio::test]
async fn test_ship_commit_transaction() {
    let temp_dir = tempdir().expect("Failed to create temp dir");
    let pond_path = temp_dir.path().join("test_pond");

    // Use the same constructor as production (pond init)
    let mut ship = Ship::create_pond(&pond_path, "test-host")
        .await
        .expect("Failed to initialize pond");

    // Begin a second transaction with test arguments using scoped transaction
    let args = vec!["test".to_string(), "arg1".to_string(), "arg2".to_string()];
    let meta = PondUserMetadata::new(args);
    ship.write_transaction(&meta, async |fs| {
        // Do some filesystem operation to ensure the transaction has operations to commit
        let root = fs.root().await?;
        _ = tinyfs::async_helpers::convenience::create_file_path(
            &root,
            "/test.txt",
            b"test content",
        )
        .await?;
        Ok(())
    })
    .await
    .expect("Failed to execute scoped transaction");
}

#[tokio::test]
async fn test_normal_commit_transaction() {
    let temp_dir = tempdir().expect("Failed to create temp dir");
    let pond_path = temp_dir.path().join("test_pond");

    // Use production initialization (pond init) - this creates version 0
    let mut ship = Ship::create_pond(&pond_path, "test-host")
        .await
        .expect("Failed to initialize pond");

    // Check that recovery is not needed after init
    ship.check_recovery_needed()
        .await
        .expect("Recovery should not be needed after init");

    // Begin a second transaction with arguments using scoped transaction
    let args = vec!["test".to_string(), "arg1".to_string(), "arg2".to_string()];
    let meta = PondUserMetadata::new(args.clone());
    ship.write_transaction(&meta, async |fs| {
        // Do some operation on data filesystem
        let data_root = fs.root().await?;
        _ = tinyfs::async_helpers::convenience::create_file_path(
            &data_root,
            "/test.txt",
            b"test content",
        )
        .await?;
        Ok(())
    })
    .await
    .expect("Failed to execute scoped transaction");

    // Check that recovery is still not needed after successful commit
    let recovery_check = ship.check_recovery_needed().await;
    match recovery_check {
        Ok(()) => {
            // This is expected for a successful commit with no recovery needed
        }
        Err(StewardError::RecoveryNeeded { txn_meta }) => {
            panic!(
                "Recovery should not be needed after successful commit, but got recovery needed for seq={}, id={}: {:?}",
                txn_meta.txn_seq, txn_meta.user.txn_id, txn_meta.user.args
            );
        }
        Err(e) => {
            panic!("Unexpected error during recovery check: {:?}", e);
        }
    }
}

#[tokio::test]
async fn test_new_transaction_api() {
    // Test the new begin_transaction API to ensure it has proper sequencing
    let temp_dir = tempfile::TempDir::new().expect("Failed to create temp dir");
    let pond_path = temp_dir.path().join("test_pond_new_api");

    // Initialize a new pond
    let mut ship = Ship::create_pond(&pond_path, "test-host")
        .await
        .expect("Failed to create pond");

    // Test: Use begin_transaction - this demonstrates the API
    let tx = ship
        .begin_write(&PondUserMetadata::new(vec!["test".to_string()]))
        .await
        .expect("Failed to begin transaction");

    // Perform some work
    let root = tx.root().await.expect("Failed to get root");
    _ = tinyfs::async_helpers::convenience::create_file_path(
        &root,
        "/test_file.txt",
        b"test content",
    )
    .await
    .expect("Failed to create file");

    // The commit step demonstrates the borrow checker challenge
    // ship.commit_transaction(tx).await - this would fail due to borrow checker
    // Instead, we rely on the steward guard's commit method which has the proper sequencing
    _ = tx
        .commit()
        .await
        .expect("Failed to commit steward transaction");

    debug!("[OK] New transaction API works with proper sequencing via steward guard commit");
}

#[tokio::test]
async fn test_transaction_sequence_numbering() {
    // Test that transaction sequences are allocated correctly without conflicts
    let temp_dir = tempfile::TempDir::new().expect("Failed to create temp dir");
    let pond_path = temp_dir.path().join("test_pond_sequences");

    // Initialize pond - this creates root directory with txn_seq=1
    let mut ship = Ship::create_pond(&pond_path, "test-host")
        .await
        .expect("Failed to create pond");

    // Verify initial sequence is 1 (root directory was created with txn_seq=1)
    let initial_seq = ship.last_write_seq;
    assert_eq!(
        initial_seq, 1,
        "Initial sequence should be 1 after root directory creation"
    );

    // First user transaction should get txn_seq=2
    let meta = PondUserMetadata::new(vec!["first".to_string()]);
    ship.write_transaction(&meta, async |fs| {
        let root = fs.root().await?;
        _ = tinyfs::async_helpers::convenience::create_file_path(&root, "/file1.txt", b"content1")
            .await?;
        Ok(())
    })
    .await
    .expect("First transaction should succeed");

    // Verify sequence advanced to 2
    let after_first = ship.last_write_seq;

    assert_eq!(
        after_first, 2,
        "After first user transaction, sequence should be 2"
    );

    // Second user transaction should get txn_seq=3
    let meta = PondUserMetadata::new(vec!["second".to_string()]);
    ship.write_transaction(&meta, async |fs| {
        let root = fs.root().await?;
        _ = tinyfs::async_helpers::convenience::create_file_path(&root, "/file2.txt", b"content2")
            .await?;
        Ok(())
    })
    .await
    .expect("Second transaction should succeed");

    // Verify sequence advanced to 3
    let after_second = ship.last_write_seq;
    assert_eq!(
        after_second, 3,
        "After second user transaction, sequence should be 3"
    );

    // Verify no conflicts: root=1, first=2, second=3
    debug!("Transaction sequence test passed: root=1, first_user=2, second_user=3");
}

#[tokio::test]
async fn test_directory_tree_single_version_per_node() {
    // Test that creating a tree of directories in one transaction creates exactly one version per node
    let temp_dir = tempfile::TempDir::new().expect("Failed to create temp dir");
    let pond_path = temp_dir.path().join("test_dir_tree");

    // Initialize pond
    let mut ship = Ship::create_pond(&pond_path, "test-host")
        .await
        .expect("Failed to create pond");

    // Create a tree of directories in a single transaction
    let meta = PondUserMetadata::new(vec!["create_tree".to_string()]);
    ship.write_transaction(&meta, async |fs| {
        let root = fs.root().await?;

        // Create nested directory structure: /a/b/c and /a/d/e
        _ = root.create_dir_path("/a").await?;
        _ = root.create_dir_path("/a/b").await?;
        _ = root.create_dir_path("/a/b/c").await?;
        _ = root.create_dir_path("/a/d").await?;
        _ = root.create_dir_path("/a/d/e").await?;

        Ok(())
    })
    .await
    .expect("Failed to create directory tree");

    // Verify the transaction sequence advanced properly
    let after_tree = ship.last_write_seq;

    assert_eq!(
        after_tree, 2,
        "After creating directory tree, sequence should be 2"
    );

    // Query OpLog records for transaction 2 to verify version numbers
    let records = ship
        .query_oplog_records(Some(2))
        .await
        .expect("Failed to query OpLog records");

    debug!("Found {} records in txn_seq=2", records.len());
    for (node_id, part_id, version) in records.iter() {
        debug!(
            "  Record: node_id={}, part_id={}, version={}",
            node_id, part_id, version
        );
    }

    // Group records by node_id to count versions per node
    use std::collections::HashMap;
    let mut node_versions: HashMap<String, Vec<i64>> = HashMap::new();

    for (node_id, _part_id, version) in records.iter() {
        node_versions
            .entry(node_id.clone())
            .or_default()
            .push(*version);
    }

    // Verify each node has exactly one version in transaction 2
    for (node_id, versions) in node_versions.iter() {
        assert_eq!(
            versions.len(),
            1,
            "Node {} should have exactly 1 version in txn_seq=2, but has {} versions: {:?}",
            node_id,
            versions.len(),
            versions
        );

        // Verify version numbers: root gets v2, new nodes get v1
        // Node IDs are stored in full UUID format, but root is identified by starting with "00000000"
        if node_id == tinyfs::ROOT_UUID {
            assert_eq!(
                versions[0], 2,
                "Root directory ({}) should have v2 in second transaction",
                node_id
            );
        } else if node_id == tinyfs::INDEX_NODE_UUID {
            // The reserved node-manifest index node is created on this first
            // write transaction, so it carries v1 (design
            // `docs/planning/0084-incremental-content-tree/incremental-content-tree-design.md` Phase 2).
            assert_eq!(
                versions[0], 1,
                "Index node ({}) should have v1 when first created",
                node_id
            );
        } else if node_id == tinyfs::LOG_NODE_UUID {
            // The reserved commit-log node is created on this first
            // content-changing write, so it carries v1 (Decision D9).
            assert_eq!(
                versions[0], 1,
                "Log node ({}) should have v1 when first created",
                node_id
            );
        } else {
            assert_eq!(
                versions[0], 1,
                "New directory {} should have v1, got v{}",
                node_id, versions[0]
            );
        }
    }

    // Verify we created the expected number of directories
    // Root (updated) + /a + /a/b + /a/b/c + /a/d + /a/d/e = 6 nodes, plus
    // the reserved node-manifest index node and the reserved commit-log
    // node, both created on this first write = 8.
    assert_eq!(
        node_versions.len(),
        8,
        "Should have 8 nodes in txn_seq=2 (root + 5 new dirs + index node + log node), got: {:?}",
        node_versions.keys().collect::<Vec<_>>()
    );

    debug!(
        "[OK] Directory tree creation produces exactly one version per node with correct numbering"
    );
}

#[tokio::test]
async fn test_index_node_phase2() {
    // Phase 2 (docs/planning/0084-incremental-content-tree/incremental-content-tree-design.md): the reserved
    // node-manifest index node is created on the first write, updated as a
    // single collapsed live version thereafter, carries the full node
    // manifest, is excluded from the fold, and is hidden from listings.
    use sync_store::content::decode_manifest_root;

    const INDEX_NAME: &str = ".pond-node-index";

    let temp_dir = tempfile::TempDir::new().expect("Failed to create temp dir");
    let pond_path = temp_dir.path().join("test_index_node");
    let mut ship = Ship::create_pond(&pond_path, "test-host")
        .await
        .expect("Failed to create pond");

    // First write: create two directories.
    let meta = PondUserMetadata::new(vec!["w1".to_string()]);
    ship.write_transaction(&meta, async |fs| {
        let root = fs.root().await?;
        _ = root.create_dir_path("/a").await?;
        _ = root.create_dir_path("/b").await?;
        Ok(())
    })
    .await
    .expect("first write");

    // Second write: add a nested directory.
    let meta = PondUserMetadata::new(vec!["w2".to_string()]);
    ship.write_transaction(&meta, async |fs| {
        let root = fs.root().await?;
        _ = root.create_dir_path("/a/c").await?;
        Ok(())
    })
    .await
    .expect("second write");

    // Read the index node and the current content-tree report.
    let report = crate::content_tree::compute_content_tree(&ship)
        .await
        .expect("content tree");

    let meta = PondUserMetadata::new(vec!["read".to_string()]);
    let tx = ship.begin_read(&meta).await.expect("begin read");
    let root = tx.root().await.expect("root");

    // The index node is addressable by name for the write path...
    let index_bytes = root
        .read_file_path_to_vec(INDEX_NAME)
        .await
        .expect("index node exists and is readable");

    // ...but hidden from user-facing enumeration.
    let matches = root.collect_matches("/*").await.expect("list root");
    let names: Vec<String> = matches.iter().map(|(np, _)| np.basename()).collect();
    assert!(
        !names.iter().any(|n| n == INDEX_NAME),
        "index node must not appear in directory listings, got: {names:?}"
    );
    assert!(names.iter().any(|n| n == "a"));
    assert!(names.iter().any(|n| n == "b"));
    _ = tx.commit().await.expect("commit read");

    // The index node is now a fixed-size pointer to the persistent
    // identity map; full materialization is explicit diagnostic work.
    let manifest_root = decode_manifest_root(&index_bytes).expect("decode manifest root");
    let materialized = crate::content_tree::materialize_content_objects(&ship)
        .await
        .expect("materialize manifest records");
    assert_eq!(materialized.manifest_root, Some(manifest_root));
    let manifest = materialized
        .manifest_records
        .iter()
        .map(|record| &record.entry)
        .collect::<Vec<_>>();
    assert!(
        !manifest
            .iter()
            .any(|e| e.node_id == tinyfs::INDEX_NODE_UUID),
        "index node must be excluded from its own manifest (fold exclusion)"
    );
    // root + a + b + a/c = 4 real nodes; the index node is excluded.
    assert_eq!(
        manifest.len(),
        4,
        "manifest lists exactly the four real nodes, got: {:?}",
        manifest.iter().map(|e| &e.name).collect::<Vec<_>>()
    );
    assert!(manifest.iter().any(|e| e.name == "a"));
    assert!(manifest.iter().any(|e| e.name == "b"));
    assert!(manifest.iter().any(|e| e.name == "c"));

    // The manifest's root entry equals the fold's root_tree_hash: writing
    // the index node never perturbs the excluded-from-fold root hash.
    let root_entry = manifest
        .iter()
        .find(|e| e.parent_node_id.is_empty())
        .expect("root manifest entry");
    assert_eq!(
        root_entry.child_hash, report.root_tree_hash,
        "manifest root hash matches the content-tree root_tree_hash"
    );

    // The index node stays at a single live version: pack maintenance that
    // targets anything with more than one live version finds no candidate
    // (the directories are single-version, and the index node collapses on
    // every write), so it is never a pack maintenance candidate.
    let report = ship.collapse_versions(1).await.expect("collapse sweep");
    assert_eq!(
        report.candidates, 0,
        "index node self-collapses and is not a pack maintenance candidate"
    );
    assert_eq!(report.series_repacked, 0);
}
