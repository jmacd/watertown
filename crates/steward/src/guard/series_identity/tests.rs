// SPDX-FileCopyrightText: 2026 Caspar Water Company
//
// SPDX-License-Identifier: Apache-2.0

use crate::{PondUserMetadata, Ship};
use std::sync::atomic::Ordering;
use tinyfs::EntryType;
use tokio::io::AsyncWriteExt;
use utilities::test_helpers::generate_parquet_with_timestamps;

#[tokio::test]
async fn six_series_share_one_manifest_walk_as_one_history_grows() -> anyhow::Result<()> {
    let temp = tempfile::tempdir()?;
    let path = temp.path().join("pond");
    let mut ship = Ship::create_pond(&path, "series-cost").await?;
    let meta = PondUserMetadata::new(vec!["series-cost".into()]);
    let tx = ship.begin_write(&meta).await?;
    let root = tx.root().await?;
    _ = root.create_dir_path("/alerts").await?;
    let mut files = Vec::new();
    for index in 0..6 {
        let name = format!("/alerts/{index}.series");
        let mut writer = root
            .async_writer_path_with_type(&name, EntryType::TablePhysicalSeries)
            .await?;
        writer
            .write_all(&generate_parquet_with_timestamps(vec![(
                1000,
                index as f64,
            )])?)
            .await?;
        _ = writer.infer_temporal_bounds().await?;
        files.push(root.get_node_path(&name).await?.id());
    }
    _ = tx.commit().await?;

    let active = files[0];
    let seed = generate_parquet_with_timestamps(vec![(2000, 1.0)])?;
    let late = generate_parquet_with_timestamps(vec![(500, 2.0)])?;
    let mut retained = 1;
    let mut baseline = None;
    for count in [10_u64, 100, 1_000] {
        // Grow version count without a separate commit or a cold scan per leaf.
        let tx = ship.begin_write(&meta).await?;
        let state = tx.state()?;
        for _ in retained..count {
            _ = state
                .store_file_series_from_parquet(active, &seed, None)
                .await?;
        }
        _ = tx.commit().await?;
        let tx = ship.begin_write(&meta).await?;
        let mut before = Vec::new();
        for &id in &files {
            before.push(
                tx.provider_context()?
                    .table_series_identity(id)
                    .await?
                    .expect("series"),
            );
        }
        _ = tx
            .state()?
            .store_file_series_from_parquet(active, &late, None)
            .await?;
        _ = tx.commit().await?;
        retained = count + 1;
        drop(ship);

        ship = Ship::open_pond(&path).await?;
        let tx = ship.begin_read(&meta).await?;
        let context = tx.provider_context()?;
        let mut after = Vec::new();
        for &id in &files {
            after.push(context.table_series_identity(id).await?.expect("series"));
        }
        assert_eq!(before[1..], after[1..]);
        assert_ne!(before[0], after[0]);
        let reads = tx.parent_snapshot.map_reads.load(Ordering::Relaxed);
        assert!(reads > 0);
        assert_eq!(
            reads,
            *baseline.get_or_insert(reads),
            "after {count} versions"
        );

        let suffix = tx
            .provider_context()?
            .verified_table_suffix(active, &before[0], count, &after[0])
            .await?
            .expect("verified extension");
        assert_eq!(suffix.len(), 1);
        assert_eq!(suffix[0].version, retained);
        let payload = context
            .persistence
            .read_file_version(active, suffix[0].record_name())
            .await?;
        assert_eq!(payload, late);
        assert_eq!(
            reads,
            tx.parent_snapshot.map_reads.load(Ordering::Relaxed),
            "rechecking the series from another provider context reread a map path"
        );
        _ = tx.commit().await?;
    }
    Ok(())
}
