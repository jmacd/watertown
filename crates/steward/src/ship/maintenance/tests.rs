// SPDX-FileCopyrightText: 2025 Caspar Water Company
//
// SPDX-License-Identifier: Apache-2.0

use super::*;
use crate::get_control_path;
use std::path::Path;
use tempfile::tempdir;

#[tokio::test]
async fn checkpoint_failure_preserves_the_commit_and_idle_writes_skip_publication()
-> anyhow::Result<()> {
    let tmp = tempdir()?;
    let pond = tmp.path().join("pond");
    let mut ship = Ship::create_pond(&pond, "test-host").await?;
    let log = crate::get_data_path(&pond).join("_delta_log");
    let offline = tmp.path().join("offline");
    let meta = PondUserMetadata::new(vec!["checkpoint".into()]);
    for version in 2..10 {
        let tx = ship.begin_write_suppressed(&meta).await?;
        let _ = tx
            .root()
            .await?
            .create_dir_path(format!("/dir-{version}"))
            .await?;
        assert_eq!(tx.commit().await?, Some(version));
    }
    assert!(!log.join("_last_checkpoint").try_exists()?);

    // Interrupt only publication, after Delta and the control row are durable.
    let tx = ship.begin_write_suppressed(&meta).await?;
    let _ = tx.root().await?.create_dir_path("/committed").await?;
    let version = tx
        .commit_reporting_local_completion(|| {
            std::fs::rename(&log, &offline).expect("take Delta log offline");
        })
        .await?;
    assert_eq!(version, Some(10));
    let failed = maintenance::checkpoint_if_due(ship.data_persistence().table(), "data", true)
        .await
        .expect_err("explicit checkpoint must report the unavailable log");
    assert!(
        failed.to_string().contains("checkpoint data at version 10"),
        "{failed}"
    );
    std::fs::rename(offline, &log)?;
    drop(ship);

    let mut ship = Ship::open_pond(&pond).await?;
    let tx = ship.begin_read(&meta).await?;
    let _ = tx.root().await?.get_node_path("/committed").await?;
    assert_eq!(tx.commit().await?, None);
    assert_eq!(
        ship.begin_write_suppressed(&meta).await?.commit().await?,
        None
    );
    assert!(!log.join("_last_checkpoint").try_exists()?);
    assert!(maintenance::checkpoint_if_due(ship.data_persistence().table(), "data", true).await?);
    assert!(log.join("_last_checkpoint").try_exists()?);
    assert_eq!(ship.data_persistence().table().version(), Some(10));
    Ok(())
}

#[tokio::test]
async fn malformed_retention_stops_maintenance_before_compaction() {
    let dir = tempdir().unwrap();
    let mut ship = Ship::create_pond(dir.path().join("pond"), "test")
        .await
        .unwrap();
    for (key, bad) in [
        (maintenance::KEY_CONTROL_LOG_RETENTION_MINUTES, "unexpected"),
        (maintenance::KEY_DATA_LOG_RETENTION_MINUTES, "-1"),
    ] {
        ship.control_table_mut()
            .set_setting(key, bad)
            .await
            .unwrap();
        let seq = ship.last_write_seq();
        let err = ship.maintain(true, true).await.unwrap_err().to_string();
        assert!(err.contains(key) && err.contains(bad), "{err}");
        assert_eq!(ship.last_write_seq(), seq);
        ship.control_table_mut()
            .set_setting(key, "5")
            .await
            .unwrap();
    }
}

/// `Ship::collapse_versions` now performs real, pack-only physical
/// maintenance instead of gating (`docs/planning/0097-logical-series/logical-series-identity-design.md`):
/// once a series exceeds the requested threshold's physical object
/// count, it is repacked into a bounded physical pack published under
/// this pond's own `data/_packs`, while every Oplog row, the series'
/// `watertown.series.v3` manifest, and the Delta write sequence are left
/// completely untouched. A threshold nobody exceeds still no-ops
/// cleanly, and repeated maintenance settles (idempotent).
#[test]
fn test_collapse_versions_repacks_once_a_real_candidate_exists() {
    use utilities::sprintr::{Argument, Logger, Message, Renderer, span};
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    let mut logger = Logger::new(Vec::new());
    logger.start().unwrap();
    logger.with_default(|| {
        let _root = span!("maintain").enter();
        runtime.block_on(repack_and_repeat());
    });
    let mut reader = Renderer::default();
    let mut decisions = Vec::new();
    for event in serde_json::Deserializer::from_slice(&logger.into_inner()).into_iter::<Message>() {
        let event = event.unwrap();
        _ = reader.render(&event).unwrap();
        let statement = reader.statement(event.attrs["log.statement"]).unwrap();
        let field = |key: &str| {
            statement
                .refs
                .iter()
                .find_map(|refs| refs.get(key).map(|binding| &event.args[binding.argument]))
        };
        if field("watertown.pack.live_versions") == Some(&Argument::Unsigned(4)) {
            decisions.push(field("watertown.pack.decision").unwrap().clone());
        }
    }
    assert_eq!(
        decisions,
        ["skip", "select", "skip"].map(|s| Argument::String(s.into()))
    );
}

async fn repack_and_repeat() {
    use tinyfs::ResultExt;
    use tokio::io::AsyncWriteExt;

    let temp_dir = tempdir().expect("Failed to create temp dir");
    let pond_path = temp_dir.path().join("test_pond_collapse");
    let mut ship = Ship::create_pond(&pond_path, "test-host")
        .await
        .expect("Failed to create pond");

    let file_path = "/data/events.csv";
    let chunks: [&[u8]; 4] = [b"name,value\n", b"alice,1\n", b"bob,2\n", b"carol,3\n"];
    let mut cumulative: Vec<u8> = Vec::new();

    for (i, chunk) in chunks.iter().enumerate() {
        cumulative.extend_from_slice(chunk);
        let meta = PondUserMetadata::new(vec![format!("write{i}")]);
        let chunk = chunk.to_vec();
        let first = i == 0;
        ship.write_transaction(&meta, async move |fs| {
            let root = fs.root().await?;
            if first {
                _ = root.create_dir_path("data").await?;
            }
            let mut writer = root
                .async_writer_path_with_type(file_path, tinyfs::EntryType::FilePhysicalSeries)
                .await?;
            writer.write_all(&chunk).await.map_other()?;
            writer.shutdown().await.map_other()?;
            Ok(())
        })
        .await
        .expect("series write transaction");
    }

    // A sweep below the version count finds nothing and opens no write txn.
    let seq_before = ship.last_write_seq;
    let none = ship
        .collapse_versions(10)
        .await
        .expect("collapse with high threshold");
    assert_eq!(
        none.candidates, 0,
        "threshold above version count is a no-op"
    );
    assert_eq!(none.series_repacked, 0);
    assert_eq!(
        ship.last_write_seq, seq_before,
        "a no-op pack maintenance sweep must not consume a sequence number"
    );

    // Root/Delta state before repacking, so we can prove it is untouched.
    let root_before = crate::content_tree::compute_content_tree(&ship)
        .await
        .expect("content tree before repack")
        .root_tree_hash;
    let delta_version_before = ship.data_persistence().table().version();

    // Pack-only maintenance: the series has 4 live versions/physical
    // objects, exceeding threshold 1, and is repacked into one bounded
    // physical pack (the whole tiny payload fits under the file pack's
    // byte cap).
    let seq_before_repack = ship.last_write_seq;
    let report = ship
        .collapse_versions(1)
        .await
        .expect("pack maintenance must succeed (exit 0), never gate");
    assert_eq!(report.candidates, 1);
    assert_eq!(
        report.series_repacked, 1,
        "the one over-threshold series must be repacked"
    );
    assert_eq!(report.unsupported_legacy, 0);
    assert!(
        report.pack_objects_written > 0,
        "repacking must publish at least one new physical pack object"
    );
    assert_eq!(
        ship.last_write_seq, seq_before_repack,
        "pack maintenance touches only local `_packs/` disk state, never a Delta \
         transaction, so it must not consume a sequence number"
    );

    // Delta/root state is provably untouched: no logical row, manifest,
    // tree, or commit root changed.
    let root_after = crate::content_tree::compute_content_tree(&ship)
        .await
        .expect("content tree after repack")
        .root_tree_hash;
    assert_eq!(
        root_after, root_before,
        "pack-only maintenance must never change the root tree hash"
    );
    assert_eq!(
        ship.data_persistence().table().version(),
        delta_version_before,
        "pack-only maintenance must never advance the Delta version"
    );

    // Content is byte-identical: reads still come from the untouched
    // Oplog rows, not from any pack.
    let meta = PondUserMetadata::new(vec!["read".to_string()]);
    let tx = ship.begin_read(&meta).await.expect("begin read");
    let root = tx.root().await.expect("root");
    let content = root
        .read_file_path_to_vec(file_path)
        .await
        .expect("read content");
    assert_eq!(
        content, cumulative,
        "content is unchanged by pack-only maintenance"
    );
    _ = tx.commit().await.expect("commit read");

    // Idempotent: a second run at the same threshold settles -- the
    // series is now already at its achievable bounded floor and is not
    // repacked again, and no further physical objects are written.
    let again = ship
        .collapse_versions(1)
        .await
        .expect("repeat pack maintenance");
    assert_eq!(
        again.candidates, 1,
        "still a coarse candidate by version count"
    );
    assert_eq!(
        again.series_repacked, 0,
        "an already-bounded series must not be repacked again"
    );
    assert_eq!(
        again.already_bounded, 1,
        "the just-repacked series settles as already bounded"
    );
    assert_eq!(
        again.pack_objects_written, 0,
        "a settled repeat run writes no further physical objects"
    );
}

/// Both the low-level row merger and the public path writer reject user
/// logical-series collapse. Native-v2 series remain append-only and usable
/// after either rejected attempt.
#[tokio::test]
async fn test_user_series_collapse_surfaces_are_rejected() {
    use tinyfs::ResultExt;
    use tokio::io::AsyncWriteExt;

    let temp_dir = tempdir().expect("Failed to create temp dir");
    let pond_path = temp_dir.path().join("test_pond_collapse_low_level");
    let mut ship = Ship::create_pond(&pond_path, "test-host")
        .await
        .expect("Failed to create pond");

    let file_path = "/data/events.csv";
    let chunks: [&[u8]; 4] = [b"name,value\n", b"alice,1\n", b"bob,2\n", b"carol,3\n"];
    let mut cumulative: Vec<u8> = Vec::new();

    for (i, chunk) in chunks.iter().enumerate() {
        cumulative.extend_from_slice(chunk);
        let meta = PondUserMetadata::new(vec![format!("write{i}")]);
        let chunk = chunk.to_vec();
        let first = i == 0;
        ship.write_transaction(&meta, async move |fs| {
            let root = fs.root().await?;
            if first {
                _ = root.create_dir_path("data").await?;
            }
            let mut writer = root
                .async_writer_path_with_type(file_path, tinyfs::EntryType::FilePhysicalSeries)
                .await?;
            writer.write_all(&chunk).await.map_other()?;
            writer.shutdown().await.map_other()?;
            Ok(())
        })
        .await
        .expect("series write transaction");
    }

    let file_id = {
        let meta = PondUserMetadata::new(vec!["read-id".to_string()]);
        let tx = ship.begin_read(&meta).await.expect("begin read");
        let candidates = {
            let state = tx.state().expect("state");
            state
                .list_collapsible_series(1)
                .await
                .expect("list collapsible series")
        };
        _ = tx.commit().await.expect("commit read");
        assert_eq!(candidates.len(), 1, "exactly one series should qualify");
        candidates[0]
    };

    let meta = PondUserMetadata::new(vec!["low-level-collapse".to_string()]);
    let tx = ship.begin_write(&meta).await.expect("begin write");
    let err = {
        let state = tx.state().expect("state");
        state
            .collapse_file_series(file_id, 1)
            .await
            .expect_err("collapse_file_series must be unsupported for logical-series-v2")
    };
    assert!(
        matches!(err, tlogfs::TLogFSError::CollapseUnsupported { .. }),
        "expected CollapseUnsupported, got {err:?}"
    );
    // Abort: the rejected call must not have queued any row rewrite.
    drop(tx);

    // Content and version count are exactly as the four appends left them.
    let meta = PondUserMetadata::new(vec!["read".to_string()]);
    let tx = ship.begin_read(&meta).await.expect("begin read");
    let root = tx.root().await.expect("root");
    let content = root
        .read_file_path_to_vec(file_path)
        .await
        .expect("read content");
    assert_eq!(
        content, cumulative,
        "a rejected low-level collapse must not change content"
    );
    _ = tx.commit().await.expect("commit read");

    // The public path API is also retired for user series. It must fail
    // before opening a writer or queuing a row.
    let meta = PondUserMetadata::new(vec!["retired-public-collapse".to_string()]);
    let error = ship
        .write_transaction(&meta, async move |fs| {
            let root = fs.root().await?;
            let _ = root
                .async_writer_path_collapsing_with_type(
                    file_path,
                    tinyfs::EntryType::FilePhysicalSeries,
                )
                .await?;
            Ok(())
        })
        .await
        .expect_err("public user-series collapsing writer must reject");
    assert!(
        error.to_string().contains("append-only"),
        "rejection must explain the native-v2 invariant: {error}"
    );

    // Neither rejected path changed the four live appends.
    let meta = PondUserMetadata::new(vec!["read-after-rejections".to_string()]);
    let tx = ship.begin_read(&meta).await.expect("begin read");
    let root = tx.root().await.expect("root");
    assert_eq!(
        root.read_file_path_to_vec(file_path)
            .await
            .expect("read after rejections"),
        cumulative
    );
    _ = tx.commit().await.expect("commit read");

    // The series remains normally appendable after both rejections.
    let meta = PondUserMetadata::new(vec!["append-after-rejection".to_string()]);
    ship.write_transaction(&meta, async move |fs| {
        let root = fs.root().await?;
        let mut writer = root
            .async_writer_path_with_type(file_path, tinyfs::EntryType::FilePhysicalSeries)
            .await?;
        writer.write_all(b"dave,4\n").await.map_other()?;
        writer.shutdown().await.map_other()?;
        Ok(())
    })
    .await
    .expect("append after rejected collapse");

    let meta = PondUserMetadata::new(vec!["read-final".to_string()]);
    let tx = ship.begin_read(&meta).await.expect("begin read");
    let root = tx.root().await.expect("root");
    let content = root
        .read_file_path_to_vec(file_path)
        .await
        .expect("read final content");
    let mut expected = cumulative.clone();
    expected.extend_from_slice(b"dave,4\n");
    assert_eq!(
        content, expected,
        "an ordinary append after a rejected collapse is fully live"
    );
    _ = tx.commit().await.expect("commit read");
}

#[tokio::test]
async fn test_collapse_versions_multiple_files() {
    use tinyfs::ResultExt;
    use tokio::io::AsyncWriteExt;

    async fn write_version(
        ship: &mut Ship,
        path: &'static str,
        chunk: &'static [u8],
        make_dir: bool,
    ) {
        let meta = PondUserMetadata::new(vec!["write".to_string()]);
        ship.write_transaction(&meta, async move |fs| {
            let root = fs.root().await?;
            if make_dir {
                _ = root.create_dir_path("data").await?;
            }
            let mut writer = root
                .async_writer_path_with_type(path, tinyfs::EntryType::FilePhysicalSeries)
                .await?;
            writer.write_all(chunk).await.map_other()?;
            writer.shutdown().await.map_other()?;
            Ok(())
        })
        .await
        .expect("series write");
    }

    let temp_dir = tempdir().expect("Failed to create temp dir");
    let pond_path = temp_dir.path().join("test_pond_multi_collapse");
    let mut ship = Ship::create_pond(&pond_path, "test-host")
        .await
        .expect("Failed to create pond");

    let noisy = "/data/noisy.csv";
    let quiet = "/data/quiet.csv";

    // Two independent series each need repacking. Their inline payloads
    // must be fetched by one shared Delta execution, not one scan per
    // candidate.
    let noisy_chunks: [&[u8]; 3] = [b"n,1\n", b"n,2\n", b"n,3\n"];
    let mut noisy_full: Vec<u8> = Vec::new();
    for (i, chunk) in noisy_chunks.iter().enumerate() {
        noisy_full.extend_from_slice(chunk);
        write_version(&mut ship, noisy, chunk, i == 0).await;
    }
    let quiet_chunks: [&[u8]; 3] = [b"q,1\n", b"q,2\n", b"q,3\n"];
    let mut quiet_full: Vec<u8> = Vec::new();
    for chunk in quiet_chunks {
        quiet_full.extend_from_slice(chunk);
        write_version(&mut ship, quiet, chunk, false).await;
    }

    let report = ship
        .collapse_versions(1)
        .await
        .expect("pack maintenance must succeed");
    assert_eq!(report.candidates, 2);
    assert_eq!(report.series_repacked, 2);
    assert_eq!(
        report.content_delta_scans, 1,
        "all candidate payloads must share one Delta execution"
    );
    assert_eq!(report.pack_work.files.requested_versions, 6);
    assert_eq!(report.pack_work.files.spooled_bytes, 24);

    // Both files' content is untouched: pack maintenance never rewrites
    // Oplog rows.
    let meta = PondUserMetadata::new(vec!["read".to_string()]);
    let tx = ship.begin_read(&meta).await.expect("begin read");
    let root = tx.root().await.expect("root");
    let noisy_content = root.read_file_path_to_vec(noisy).await.expect("read noisy");
    assert_eq!(
        noisy_content, noisy_full,
        "noisy is unchanged by pack-only maintenance"
    );
    let quiet_content = root.read_file_path_to_vec(quiet).await.expect("read quiet");
    assert_eq!(quiet_content, quiet_full, "quiet file is unchanged");
    _ = tx.commit().await.expect("commit read");

    // A repeated run settles: both series are already bounded and need no
    // content scan.
    let again = ship
        .collapse_versions(1)
        .await
        .expect("repeated pack maintenance must settle");
    assert_eq!(again.candidates, 2);
    assert_eq!(
        again.series_repacked, 0,
        "a repeated run must not repack already-bounded series"
    );
    assert_eq!(again.already_bounded, 2);
    assert_eq!(again.content_delta_scans, 0);

    // Disjoint suffix requests produce four SQL rows but only two spool entries.
    let candidates = ship.survey_pack_maintenance(1).await.expect("survey");
    let requests = candidates
        .iter()
        .zip([2, 3])
        .map(|(series, version)| {
            (
                series.file_id.node_id().to_string(),
                (sync_store::content::PayloadKind::File, [version].into()),
            )
        })
        .collect();
    let mut work = crate::PackWork::default();
    let spool = crate::content_tree::spool_series_inline_content(
        ship.data_persistence().table().clone(),
        &pond_path,
        &ship.data_persistence().pond_id().to_string(),
        &requests,
        &Default::default(),
        &mut work,
    )
    .await
    .expect("fetch disjoint requests");
    assert_eq!(spool.delta_scans(), 1);
    assert_eq!(work.files.requested_versions, 2);
    assert_eq!(work.files.delta_rows, 4);
    assert_eq!(work.files.delta_bytes, 16);
    assert_eq!(work.files.spooled_bytes, 8);
}

fn count_log_files(log_dir: &Path, ext: &str) -> usize {
    std::fs::read_dir(log_dir)
        .map(|rd| {
            rd.filter_map(|e| e.ok())
                .filter(|e| e.path().extension().and_then(|s| s.to_str()) == Some(ext))
                .count()
        })
        .unwrap_or(0)
}

/// The control table is never replicated, so its `_delta_log` must be
/// cleaned aggressively rather than kept for the 30-day Delta default.
/// Many small write transactions accumulate commit JSONs; a forced maintain
/// with a short retention must collapse them to the latest checkpoint while
/// leaving the pond fully readable.
#[tokio::test]
async fn test_control_log_cleanup_bounds_delta_log() {
    let temp_dir = tempdir().expect("temp dir");
    let pond_path = temp_dir.path().join("test_pond");
    let mut ship = Ship::create_pond(&pond_path, "test-host")
        .await
        .expect("create pond");

    // Drive enough write transactions to accumulate control commit JSONs
    // well past a checkpoint boundary.
    for i in 0..16 {
        let meta = PondUserMetadata::new(vec![format!("commit-{i}")]);
        ship.write_transaction(&meta, async move |fs| {
            let root = fs.root().await?;
            _ = tinyfs::async_helpers::convenience::create_file_path(
                &root,
                &format!("/file-{i}.txt"),
                format!("content-{i}").as_bytes(),
            )
            .await?;
            Ok(())
        })
        .await
        .expect("write transaction");
    }

    let control_log_dir = get_control_path(&pond_path).join("_delta_log");
    let json_before = count_log_files(&control_log_dir, "json");
    assert!(
        json_before > 10,
        "expected many control commit JSONs, got {json_before}"
    );

    // Let existing log files age past the tiny retention used below so the
    // checkpoint-aligned cleanup considers them expired.
    tokio::time::sleep(std::time::Duration::from_millis(50)).await;

    let control_table = ship.control_table.table().clone();
    let pre_version = control_table.version();
    let (cleaned_table, result) = maintenance::maintain_table(
        control_table,
        "control",
        true,
        false,
        Some(chrono::Duration::milliseconds(10)),
    )
    .await
    .expect("test control maintenance");

    assert!(result.checkpoint_created, "forced maintain must checkpoint");
    assert!(
        result.logs_cleaned > 0,
        "expected expired control logs to be cleaned"
    );
    assert_eq!(
        cleaned_table.version(),
        pre_version,
        "cleanup must not change the table version"
    );

    let json_after = count_log_files(&control_log_dir, "json");
    assert!(
        json_after < json_before,
        "control commit JSONs should shrink: before={json_before} after={json_after}"
    );

    // The pond must still open and replay cleanly after log cleanup.
    drop(ship);
    let reopened = Ship::open_pond(&pond_path).await.expect("reopen pond");
    drop(reopened);
}
