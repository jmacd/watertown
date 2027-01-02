// SPDX-FileCopyrightText: 2026 Caspar Water Company
//
// SPDX-License-Identifier: Apache-2.0

use crate::{PondUserMetadata, Ship, StewardTransactionGuard};
use arrow_array::{RecordBatch, record_batch};
use provider::query_foundation_adapter::{capture_tinyfs_snapshot, latest_tinyfs_by_event_time};
use query_foundation::metrics::{ObjectStoreMetrics, ObjectStoreMetricsSnapshot};
use query_foundation::overlap::OverlapPolicy;
use query_foundation::snapshot::EventTimeContract;
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, HashMap};
use std::sync::atomic::Ordering;
use tinyfs::{FileID, RecordName, ResultExt, arrow::ParquetExt};
use utilities::test_helpers::generate_parquet_from_batch;

mod pre_commit;

const CHECKS: [&str; 6] = ["pressure", "well", "tank", "chlorine", "leak", "ph"];
const CUTOFF: i64 = 500;

fn one_row<T: serde::de::DeserializeOwned>(batch: &RecordBatch) -> tinyfs::Result<T> {
    let mut rows: Vec<T> =
        serde_arrow::from_record_batch(batch).map_other_context("fixture row")?;
    assert_eq!(rows.len(), 1);
    Ok(rows.remove(0))
}

#[derive(Clone, Copy, Debug, Deserialize, Serialize, PartialEq, Eq)]
struct Decision {
    producer_seq: i64,
    timestamp: i64,
    active: bool,
}

impl Decision {
    fn batch(self) -> RecordBatch {
        record_batch!(
            ("producer_seq", Int64, [self.producer_seq]),
            ("timestamp", Int64, [self.timestamp]),
            ("active", Boolean, [self.active])
        )
        .expect("decision batch")
    }

    fn decode(bytes: &[u8]) -> anyhow::Result<Self> {
        let (_, batches) = tlogfs::series_identity::decode_table_series_leaf(bytes)?;
        assert_eq!(batches.len(), 1);
        Ok(one_row(&batches[0])?)
    }
}

#[derive(Clone, Copy, Debug, Deserialize, Serialize, PartialEq, Eq)]
struct Heads {
    decision: Decision,
    observation: Decision,
    through_cutoff: Option<Decision>,
}

struct Prefix {
    id: FileID,
    identity: String,
    through: u64,
    heads: Heads,
}

impl Prefix {
    async fn capture(
        tx: &StewardTransactionGuard<'_>,
        files: &[FileID],
    ) -> anyhow::Result<Vec<Self>> {
        let context = tx.provider_context()?;
        let mut saved = Vec::new();
        for &id in files {
            let identity = context
                .table_series_identity(id)
                .await?
                .expect("committed series");
            let (heads, through) = Heads::replay(tx, id).await?;
            saved.push(Self {
                id,
                identity,
                through,
                heads,
            });
        }
        Ok(saved)
    }

    async fn extend(
        &mut self,
        tx: &StewardTransactionGuard<'_>,
        current: String,
        metrics: &ObjectStoreMetrics,
    ) -> anyhow::Result<()> {
        let context = tx.provider_context()?;
        metrics.reset();
        let suffix = context
            .verified_table_suffix(self.id, &self.identity, self.through, &current)
            .await?
            .expect("verified extension");
        let [last] = suffix.as_slice() else {
            anyhow::bail!("expected one new version, got {}", suffix.len());
        };
        let metadata = metrics.snapshot();
        assert_eq!(files_read(&metadata, self.id.node_id()), 1, "{metadata:?}");
        assert_eq!(metadata.opened_objects.len(), 1, "{metadata:?}");

        metrics.reset();
        let payload = context
            .persistence
            .read_file_version(self.id, last.record_name())
            .await?;
        assert_eq!(metadata.opened_objects, metrics.snapshot().opened_objects);
        assert_eq!(
            last.blake3.as_deref(),
            Some(blake3::hash(&payload).to_hex().as_str())
        );
        self.heads.append(Decision::decode(&payload)?);
        self.through = last.version;
        self.identity = current;
        Ok(())
    }
}

impl Heads {
    // Independent reference: decode every inline version and sort by each key.
    async fn replay(tx: &StewardTransactionGuard<'_>, id: FileID) -> anyhow::Result<(Self, u64)> {
        let mut rows = Vec::new();
        let records = tx.query_records(id).await?;
        let through = records.len() as u64;
        for (index, record) in records.into_iter().rev().enumerate() {
            assert_eq!(record.version, index as i64 + 1, "one row per version");
            rows.push(Decision::decode(
                record.content.as_deref().expect("inline decision"),
            )?);
        }
        rows.sort_by_key(|row| row.producer_seq);
        let decision = *rows.last().expect("seed decision");
        rows.sort_by_key(|row| (row.timestamp, row.producer_seq));
        let observation = *rows.last().expect("seed observation");
        let through_cutoff = rows
            .iter()
            .rev()
            .find(|row| row.timestamp <= CUTOFF)
            .copied();
        Ok((
            Self {
                decision,
                observation,
                through_cutoff,
            },
            through,
        ))
    }

    fn append(&mut self, row: Decision) {
        assert!(row.producer_seq > self.decision.producer_seq);
        self.decision = row;
        // For equal event times the greater producer sequence wins.
        if row.timestamp >= self.observation.timestamp {
            self.observation = row;
        }
        if row.timestamp <= CUTOFF
            && self
                .through_cutoff
                .is_none_or(|old| row.timestamp >= old.timestamp)
        {
            self.through_cutoff = Some(row);
        }
    }
}

fn files_read(work: &ObjectStoreMetricsSnapshot, node: impl std::fmt::Display) -> usize {
    let prefix = format!("node-{node}-");
    work.opened_objects
        .iter()
        .filter(|path| {
            path.rsplit('/')
                .next()
                .is_some_and(|file| file.starts_with(&prefix))
        })
        .count()
}

async fn changes(
    tx: &StewardTransactionGuard<'_>,
    saved: &[Prefix],
    metrics: &ObjectStoreMetrics,
) -> anyhow::Result<Vec<(usize, String)>> {
    let context = tx.provider_context()?;
    metrics.reset();
    let mut changed = Vec::new();
    for (index, prefix) in saved.iter().enumerate() {
        let current = context
            .table_series_identity(prefix.id)
            .await?
            .expect("committed series");
        if current != prefix.identity {
            changed.push((index, current));
        }
    }
    let discovery = metrics.snapshot();
    assert_eq!(
        files_read(&discovery, tinyfs::LOG_NODE_UUID),
        1,
        "{discovery:?}"
    );
    assert_eq!(discovery.opened_objects.len(), 1, "{discovery:?}");
    Ok(changed)
}

async fn sample_floors(
    tx: &StewardTransactionGuard<'_>,
    first: FileID,
) -> anyhow::Result<HashMap<String, i64>> {
    Ok(tlogfs::persistence::latest_version_floors(
        &tx.state()?.table().await,
        &first.pond_id().to_string(),
        &first.part_id().to_string(),
    )?)
}

// The grouped control can use MAX(version) only because this producer writes
// one nonempty decision per unique version, in producer order.
async fn grouped_versions(
    tx: &StewardTransactionGuard<'_>,
    files: &[FileID],
    floors: &HashMap<String, i64>,
) -> anyhow::Result<BTreeMap<String, i64>> {
    #[derive(Deserialize)]
    struct Head {
        node_id: String,
        version: i64,
    }

    let first = files[0];
    let mut groups = BTreeMap::<Option<i64>, Vec<String>>::new();
    for id in files {
        assert_eq!(id.pond_id(), first.pond_id());
        assert_eq!(id.part_id(), first.part_id());
        let node = id.node_id().to_string();
        groups
            .entry(floors.get(&node).copied())
            .or_default()
            .push(format!("'{node}'"));
    }
    let predicate = groups
        .into_iter()
        .map(|(floor, nodes)| {
            let members = format!("node_id IN ({})", nodes.join(", "));
            match floor {
                Some(version) => format!("({members} AND version >= {version})"),
                None => members,
            }
        })
        .collect::<Vec<_>>()
        .join(" OR ");
    let sql = format!(
        "SELECT node_id, MAX(version) AS version FROM delta_table \
         WHERE pond_id = '{}' AND part_id = '{}' AND ({predicate}) GROUP BY node_id",
        first.pond_id(),
        first.part_id()
    );
    let batches = tx
        .provider_context()?
        .datafusion_session
        .sql(&sql)
        .await?
        .collect()
        .await?;
    let mut versions = BTreeMap::new();
    for batch in batches {
        for head in serde_arrow::from_record_batch::<Vec<Head>>(&batch)? {
            assert!(versions.insert(head.node_id, head.version).is_none());
        }
    }
    assert_eq!(versions.len(), files.len());
    Ok(versions)
}

// Start with IDs only. Keep the writer's answers and the saved prefixes out
// of both discovery and payload selection.
async fn cold_heads(
    tx: &StewardTransactionGuard<'_>,
    files: &[FileID],
    metrics: &ObjectStoreMetrics,
    discovery_files_per_node: usize,
) -> anyhow::Result<Vec<(u64, Decision)>> {
    metrics.reset();
    let floors = sample_floors(tx, files[0]).await?;
    assert_eq!(metrics.snapshot().object_gets, 0);
    let versions = grouped_versions(tx, files, &floors).await?;
    let discovery = metrics.snapshot();

    let context = tx.provider_context()?;
    metrics.reset();
    let mut answers = Vec::new();
    for &id in files {
        let version = u64::try_from(versions[&id.node_id().to_string()])?;
        let bytes = context
            .persistence
            .read_file_version(id, RecordName::first(version))
            .await?;
        answers.push((version, Decision::decode(&bytes)?));
    }
    let fetch = metrics.snapshot();
    assert_eq!(fetch.opened_objects.len(), files.len(), "{fetch:?}");
    for id in files {
        assert_eq!(files_read(&fetch, id.node_id()), 1, "{fetch:?}");
        assert_eq!(
            files_read(&discovery, id.node_id()),
            discovery_files_per_node,
            "{discovery:?}"
        );
    }
    assert_eq!(
        discovery.opened_objects.len(),
        files.len() * discovery_files_per_node,
        "discovery opened unrelated files: {discovery:?}"
    );
    assert!(fetch.opened_objects.is_subset(&discovery.opened_objects));
    Ok(answers)
}

async fn check_latest_provider(
    tx: &StewardTransactionGuard<'_>,
    id: FileID,
    expected: Decision,
    metrics: &ObjectStoreMetrics,
    expected_files: usize,
) -> anyhow::Result<()> {
    let context = tx.provider_context()?;
    metrics.reset();
    let table = provider::create_latest_table_provider(id, &context).await?;
    let schema = table.schema();
    let batches = context
        .datafusion_session
        .read_table(table)?
        .collect()
        .await?;
    let batch = arrow::compute::concat_batches(&schema, &batches)?;
    assert_eq!(one_row::<Decision>(&batch)?, expected);
    let work = metrics.snapshot();
    assert_eq!(files_read(&work, id.node_id()), expected_files, "{work:?}");
    assert_eq!(work.opened_objects.len(), expected_files, "{work:?}");
    Ok(())
}

async fn seed_decisions(
    tx: &StewardTransactionGuard<'_>,
    producer_seq: i64,
) -> anyhow::Result<Vec<FileID>> {
    let root = tx.root().await?;
    _ = root.create_dir_path("/alerts").await?;
    let mut files = Vec::new();
    for check in CHECKS {
        let name = format!("/alerts/{check}.series");
        let first = Decision {
            producer_seq,
            timestamp: 1000,
            active: check == "well",
        };
        _ = root
            .write_series_from_batch(&name, &first.batch(), None)
            .await?;
        files.push(root.get_node_path(&name).await?.id());
    }
    Ok(files)
}

#[tokio::test]
async fn six_series_share_one_manifest_walk_as_one_history_grows() -> anyhow::Result<()> {
    let temp = tempfile::tempdir()?;
    let path = temp.path().join("pond");
    let mut ship = Ship::create_pond(&path, "series-cost").await?;
    let meta = PondUserMetadata::new(vec!["series-cost".into()]);
    let tx = ship.begin_write(&meta).await?;
    let files = seed_decisions(&tx, 10).await?;
    _ = tx.commit().await?;

    drop(ship);
    let active = files[0];
    let mut retained = 1;
    let mut baseline = None;
    for (step, count) in [10_u64, 100, 1_000].into_iter().enumerate() {
        let mut ship = Ship::open_pond(&path).await?;
        // Grow version count without a separate commit or a cold scan per leaf.
        let tx = ship.begin_write(&meta).await?;
        let state = tx.state()?;
        for version in retained + 1..=count {
            let seed = Decision {
                producer_seq: version as i64 * 10,
                timestamp: 2000,
                active: false,
            };
            let bytes = generate_parquet_from_batch(seed.batch())?;
            _ = state
                .store_file_series_from_parquet(active, &bytes, None)
                .await?;
        }
        _ = tx.commit().await?;
        let tx = ship.begin_write(&meta).await?;
        // A multi-version file proves only its minimum. Withhold the well's
        // hint to model a quiet series outside the sample, regardless of file order.
        let mut partial = sample_floors(&tx, active).await?;
        assert_eq!(partial[&active.node_id().to_string()], retained as i64 + 1);
        _ = partial.remove(&files[1].node_id().to_string());
        let positions = grouped_versions(&tx, &files, &partial).await?;
        let mut saved = Prefix::capture(&tx, &files).await?;
        for answer in &saved {
            assert_eq!(
                positions[&answer.id.node_id().to_string()],
                answer.through as i64
            );
        }
        let late = Decision {
            producer_seq: count as i64 * 10 + 1,
            timestamp: CUTOFF,
            active: true,
        };
        _ = tx
            .state()?
            .store_file_series_from_parquet(
                active,
                &generate_parquet_from_batch(late.batch())?,
                None,
            )
            .await?;
        _ = tx.commit().await?;
        retained = count + 1;
        drop(ship);

        let mut ship = Ship::open_pond(&path).await?;
        let metrics = ship.meter_data_reads().await?;
        let tx = ship.begin_read(&meta).await?;
        let cold = cold_heads(&tx, &files, &metrics, 1).await?;
        assert_eq!(cold[0], (retained, late));
        let (well_version, well) = cold[1];
        assert_eq!(well_version, 1);
        assert!(well.active, "cold discovery lost the old well alarm");
        _ = tx.commit().await?;

        let tx = ship.begin_read(&meta).await?;
        check_latest_provider(&tx, active, late, &metrics, 1).await?;
        _ = tx.commit().await?;

        let tx = ship.begin_read(&meta).await?;
        metrics.reset();
        let batch = tx
            .root()
            .await?
            .read_table_as_batch("/alerts/pressure.series")
            .await?;
        assert_eq!(one_row::<Decision>(&batch)?, late);
        let raw = metrics.snapshot();
        assert_eq!(files_read(&raw, active.node_id()), 1, "{raw:?}");
        _ = tx.commit().await?;

        let tx = ship.begin_read(&meta).await?;
        let mut changed = changes(&tx, &saved, &metrics).await?;
        assert_eq!(changed.len(), 1);
        let (index, current) = changed.pop().expect("one change");
        let prefix = &mut saved[index];
        assert_eq!(prefix.id, active);
        let reads = tx.parent_snapshot.map_reads.load(Ordering::Relaxed);
        assert!(reads > 0);
        assert_eq!(
            reads,
            *baseline.get_or_insert(reads),
            "after {count} versions"
        );

        prefix.extend(&tx, current, &metrics).await?;
        assert_eq!(prefix.through, retained);
        assert_eq!(prefix.heads.decision, late);
        assert_eq!(prefix.heads.through_cutoff, Some(late));
        assert_eq!(prefix.heads.observation.producer_seq, count as i64 * 10);
        assert!(!prefix.heads.observation.active);
        assert!(
            saved[1].heads.decision.active,
            "the original well alarm remains open"
        );
        assert_eq!(
            reads,
            tx.parent_snapshot.map_reads.load(Ordering::Relaxed),
            "rechecking the series from another provider context reread a map path"
        );
        _ = tx.commit().await?;

        let tx = ship.begin_read(&meta).await?;
        assert!(changes(&tx, &saved, &metrics).await?.is_empty());
        _ = tx.commit().await?;

        let tx = ship.begin_read(&meta).await?;
        metrics.reset();
        let unpruned = grouped_versions(&tx, &files, &HashMap::new()).await?;
        let grouped = metrics.snapshot();
        _ = tx.commit().await?;

        let tx = ship.begin_read(&meta).await?;
        metrics.reset();
        let mut decoded = 0;
        for (answer, (version, decision)) in saved.iter().zip(cold) {
            let (reference, rows) = Heads::replay(&tx, answer.id).await?;
            assert_eq!(answer.through, rows);
            assert_eq!(unpruned[&answer.id.node_id().to_string()], rows as i64);
            assert_eq!((version, decision), (rows, reference.decision));
            assert_eq!(
                answer.heads, reference,
                "{} after {count} versions",
                answer.id
            );
            decoded += rows;
        }
        let full = metrics.snapshot();
        assert_eq!(decoded, retained + 5);
        assert_eq!(
            files_read(&full, active.node_id()),
            1 + 2 * (step + 1),
            "{full:?}"
        );
        assert!(
            files[1..]
                .iter()
                .all(|id| files_read(&full, id.node_id()) == 1)
        );
        assert_eq!(grouped.opened_objects, full.opened_objects);
        _ = tx.commit().await?;
    }
    Ok(())
}

#[tokio::test]
async fn identical_appends_contribute_twice_to_the_latest_observation() -> anyhow::Result<()> {
    let temp = tempfile::tempdir()?;
    let mut ship = Ship::create_pond(temp.path().join("pond"), "repeated").await?;
    let meta = PondUserMetadata::new(vec!["repeated".into()]);
    let name = "/pressure.series";
    let batch = Decision {
        producer_seq: 1,
        timestamp: 2000,
        active: true,
    }
    .batch();
    for _ in 0..2 {
        let tx = ship.begin_write(&meta).await?;
        _ = tx
            .root()
            .await?
            .write_series_from_batch(name, &batch, None)
            .await?;
        _ = tx.commit().await?;
    }
    let tx = ship.begin_read(&meta).await?;
    let context = tx.provider_context()?;
    let id = tx.root().await?.get_node_path(name).await?.id();
    let snapshot = capture_tinyfs_snapshot(
        &context,
        id,
        "repeated",
        batch.schema(),
        Some(EventTimeContract::new("timestamp")),
        OverlapPolicy::PreserveAll,
    )
    .await?;
    let [first, second] = snapshot.snapshot().chunks() else {
        anyhow::bail!("expected both appends");
    };
    assert_eq!(first.chunk_id(), second.chunk_id());
    assert!(first.sequence() < second.sequence());
    let expected = arrow::compute::concat_batches(&batch.schema(), [&batch, &batch])?;
    assert_eq!(snapshot.latest_by_event_time(None).await?, expected);
    let rows = context
        .datafusion_session
        .read_table(snapshot.table_provider()?)?
        .count()
        .await?;
    assert_eq!(rows, 2);
    _ = tx.commit().await?;
    Ok(())
}

#[tokio::test]
async fn latest_event_time_after_reopen_counts_capture_separately_from_queries()
-> anyhow::Result<()> {
    use datafusion::prelude::col;
    use query_foundation::statistics::TimeInterval;

    let temp = tempfile::tempdir()?;
    let path = temp.path().join("pond");
    let mut ship = Ship::create_pond(&path, "event-time").await?;
    let meta = PondUserMetadata::new(vec!["event-time".into()]);
    let name = "/pressure.series";
    let batch = |producer_seq: i64, timestamp: i64| {
        Decision {
            producer_seq,
            timestamp,
            active: producer_seq == 4,
        }
        .batch()
    };
    for (seq, time) in [(1, 100), (2, 2000), (3, 2000), (4, CUTOFF)] {
        let tx = ship.begin_write(&meta).await?;
        _ = tx
            .root()
            .await?
            .write_series_from_batch(name, &batch(seq, time), None)
            .await?;
        _ = tx.commit().await?;
    }
    drop(ship);

    let mut answers = Vec::new();
    for (label, capture_files) in [("cold", 4), ("reopened", 0)] {
        let mut ship = Ship::open_pond(&path).await?;
        let metrics = ship.meter_data_reads().await?;
        let tx = ship.begin_read(&meta).await?;
        let id = tx.root().await?.get_node_path(name).await?.id();
        let context = tx.provider_context()?;
        metrics.reset();
        let snapshot = capture_tinyfs_snapshot(
            &context,
            id,
            label,
            batch(1, 100).schema(),
            Some(EventTimeContract::new("timestamp")),
            OverlapPolicy::PreserveAll,
        )
        .await?;
        let work = metrics.snapshot();
        assert_eq!(
            files_read(&work, id.node_id()),
            capture_files,
            "{label}: {work:?}"
        );
        assert_eq!(
            files_read(&work, tinyfs::LOG_NODE_UUID),
            1,
            "{label}: {work:?}"
        );
        assert_eq!(snapshot.snapshot().snapshot_id(), label);
        for (through, expected_files) in [(2000, 2), (CUTOFF, 1), (99, 0)] {
            metrics.reset();
            let window = TimeInterval::try_new(0, through)?;
            let actual = snapshot.latest_by_event_time(Some(window)).await?;
            let work = metrics.snapshot();
            assert_eq!(
                files_read(&work, id.node_id()),
                expected_files,
                "{label}: {work:?}"
            );
            metrics.reset();
            let direct = latest_tinyfs_by_event_time(
                &context,
                id,
                batch(1, 100).schema(),
                EventTimeContract::new("timestamp"),
                Some(window),
            )
            .await?;
            assert_eq!(direct, actual);
            assert_eq!(
                files_read(&metrics.snapshot(), id.node_id()),
                expected_files
            );
            answers.push((label, through, actual));
        }
        _ = tx.commit().await?;
        let error = snapshot
            .latest_by_event_time(None)
            .await
            .expect_err("closed snapshot");
        assert!(error.to_string().contains("closed"), "{error}");
    }

    let mut ship = Ship::open_pond(&path).await?;
    let tx = ship.begin_read(&meta).await?;
    let id = tx.root().await?.get_node_path(name).await?.id();
    let context = tx.provider_context()?;
    let all = provider::create_listing_table_provider(id, &context).await?;
    let batches = context
        .datafusion_session
        .read_table(all)?
        .sort(vec![
            col("timestamp").sort(false, false),
            col("producer_seq").sort(true, false),
        ])?
        .collect()
        .await?;
    let full = arrow::compute::concat_batches(&batch(1, 100).schema(), &batches)?;
    let rows: Vec<Decision> = serde_arrow::from_record_batch(&full)?;
    assert_eq!(rows.len(), 4);
    for (label, through, actual) in answers {
        let start = rows.partition_point(|row| row.timestamp > through);
        let eligible = &rows[start..];
        let tied = eligible.first().map_or(0, |first| {
            eligible.partition_point(|row| row.timestamp == first.timestamp)
        });
        assert_eq!(actual, full.slice(start, tied), "{label} through {through}");
    }
    _ = tx.commit().await?;
    Ok(())
}

#[tokio::test]
async fn sql_time_windows_keep_ties_filters_and_projection() -> anyhow::Result<()> {
    let temp = tempfile::tempdir()?;
    let path = temp.path().join("pond");
    let mut ship = Ship::create_pond(&path, "sql-windows").await?;
    let meta = PondUserMetadata::new(vec!["sql-windows".into()]);
    let name = "/pressure.series";
    for (seq, timestamp) in [(1, 100), (2, 2000), (3, 2000), (4, 500)] {
        let tx = ship.begin_write(&meta).await?;
        let batch = Decision {
            producer_seq: seq,
            timestamp,
            active: seq == 3,
        }
        .batch();
        _ = tx
            .root()
            .await?
            .write_series_from_batch(name, &batch, None)
            .await?;
        _ = tx.commit().await?;
    }
    drop(ship);

    for cold in [true, false] {
        let mut ship = Ship::open_pond(&path).await?;
        let metrics = ship.meter_data_reads().await?;
        let tx = ship.begin_read(&meta).await?;
        let id = tx.root().await?.get_node_path(name).await?.id();
        let context = tx.provider_context()?;
        metrics.reset();
        let table = provider::create_listing_table_provider(id, &context).await?;
        let discovery = metrics.snapshot();
        assert_eq!(
            files_read(&discovery, id.node_id()),
            if cold { 4 } else { 0 },
            "provider discovery: {discovery:?}"
        );
        let session = &context.datafusion_session;
        let binding = provider::TemporaryTable::register(session, "pressure", table)?;
        let query = async {
            for (predicate, expected, files) in [
                ("timestamp = 2000", vec![2, 3], if cold {4} else {2}),
                ("timestamp >= 500 AND timestamp < 2000", vec![4], 1),
                ("timestamp BETWEEN 101 AND 499", vec![], 0),
                ("2000 <= timestamp AND active", vec![3], 2),
            ] {
                metrics.reset();
                let sql = format!("SELECT producer_seq FROM pressure WHERE {predicate} ORDER BY producer_seq");
                let batches = session.sql(&sql).await?.collect().await?;
                let actual = batches.iter().flat_map(|batch| {
                    batch.column(0).as_any().downcast_ref::<arrow_array::Int64Array>()
                        .expect("producer sequence").values().iter().copied()
                }).collect::<Vec<_>>();
                assert_eq!(actual, expected, "{predicate}");
                let work = metrics.snapshot();
                assert_eq!(files_read(&work, id.node_id()), files, "{predicate}: {work:?}");
            }
            let batches = session.sql(
                "SELECT producer_seq FROM pressure WHERE timestamp = 100 OR active ORDER BY producer_seq"
            ).await?.collect().await?;
            let batch = arrow::compute::concat_batches(&batches[0].schema(), &batches)?;
            assert_eq!(batch.column(0).as_ref(), &arrow_array::Int64Array::from(vec![1, 3]));
            Ok::<_, datafusion::error::DataFusionError>(())
        }.await;
        binding.finish_with(query, datafusion::error::DataFusionError::Execution)?;
        _ = tx.commit().await?;
        if cold {
            let tx = ship.begin_write(&meta).await?;
            tx.root()
                .await?
                .write_file_path_from_slice("/unrelated", b"change")
                .await?;
            _ = tx.commit().await?;
        }
    }

    let mut ship = Ship::open_pond(&path).await?;
    let tx = ship.begin_write(&meta).await?;
    let root = tx.root().await?;
    let id = root.get_node_path(name).await?.id();
    let context = tx.provider_context()?;
    let old = provider::create_listing_table_provider(id, &context).await?;
    let old = context.datafusion_session.read_table(old)?;
    let extra = record_batch!(
        ("producer_seq", Int64, [5]),
        ("timestamp", Int64, [3000]),
        ("active", Boolean, [false]),
        ("new_field", Int64, [42])
    )?;
    _ = root.write_series_from_batch(name, &extra, None).await?;

    assert!(
        old.collect().await.is_err(),
        "a reopened provider must go stale"
    );
    let pending = provider::create_listing_table_provider(id, &context).await?;
    assert!(pending.schema().field_with_name("new_field").is_ok());
    _ = tx.commit().await?;
    let tx = ship.begin_read(&meta).await?;
    let context = tx.provider_context()?;
    let grown = provider::create_listing_table_provider(id, &context).await?;
    assert!(grown.schema().field_with_name("new_field").is_ok());
    let rows = context
        .datafusion_session
        .read_table(grown)?
        .filter(datafusion::prelude::col("timestamp").gt(datafusion::prelude::lit(2000_i64)))?
        .collect()
        .await?;
    assert_eq!(
        arrow::compute::concat_batches(&extra.schema(), &rows)?,
        extra
    );
    _ = tx.commit().await?;
    Ok(())
}

#[tokio::test]
async fn latest_skips_a_damaged_old_page_until_the_window_needs_it() -> anyhow::Result<()> {
    use query_foundation::statistics::TimeInterval;

    let temp = tempfile::tempdir()?;
    let path = temp.path().join("pond");
    let cache = temp.path().join("cache");
    let mut ship = Ship::create_pond(&path, "range-pages").await?;
    let meta = PondUserMetadata::new(vec!["range-pages".into()]);
    let name = "/pressure.series";
    let batch = |seq| {
        Decision {
            producer_seq: seq,
            timestamp: match seq {
                65 => 64,
                129 => 128,
                _ => seq,
            },
            active: false,
        }
        .batch()
    };
    let tx = ship.begin_write(&meta).await?;
    let root = tx.root().await?;
    _ = root.write_series_from_batch(name, &batch(1), None).await?;
    let id = root.get_node_path(name).await?.id();
    for seq in 2..=64 {
        _ = tx
            .state()?
            .store_file_series_from_parquet(id, &generate_parquet_from_batch(batch(seq))?, None)
            .await?;
    }
    _ = tx.commit().await?;
    let latest = async |context: &tinyfs::ProviderContext, window| {
        latest_tinyfs_by_event_time(
            context,
            id,
            batch(1).schema(),
            EventTimeContract::new("timestamp"),
            window,
        )
        .await
    };
    let tx = ship.begin_read(&meta).await?;
    let context = tx.provider_context()?.with_cache_dir(cache.clone());
    assert_eq!(latest(&context, None).await?, batch(64));
    _ = tx.commit().await?;
    let mut pages = std::fs::read_dir(cache.join("event-time"))?;
    let old = pages.next().expect("completed page")?.path();
    assert!(pages.next().is_none());
    std::fs::write(&old, b"damaged")?;

    for group in [65..=128, 129..=129] {
        let tx = ship.begin_write(&meta).await?;
        let state = tx.state()?;
        for seq in group {
            _ = state
                .store_file_series_from_parquet(id, &generate_parquet_from_batch(batch(seq))?, None)
                .await?;
        }
        _ = tx.commit().await?;
    }
    drop(ship);

    let mut ship = Ship::open_pond(&path).await?;
    let metrics = ship.meter_data_reads().await?;
    let tx = ship.begin_read(&meta).await?;
    let context = tx.provider_context()?.with_cache_dir(cache);
    let tied = |a, b| arrow::compute::concat_batches(&batch(1).schema(), [&batch(a), &batch(b)]);
    for _ in 0..2 {
        metrics.reset();
        assert_eq!(latest(&context, None).await?, tied(128, 129)?);
        assert_eq!(files_read(&metrics.snapshot(), id.node_id()), 2);
    }
    let table = provider::create_listing_table_provider(id, &context).await?;
    let filtered = |time| -> datafusion::error::Result<_> {
        use datafusion::prelude::{col, lit};
        context
            .datafusion_session
            .read_table(table.clone())?
            .filter(col("timestamp").eq(lit(time)))
    };
    metrics.reset();
    assert_eq!(filtered(128_i64)?.count().await?, 2);
    assert_eq!(files_read(&metrics.snapshot(), id.node_id()), 2);
    let error = filtered(64_i64)?
        .collect()
        .await
        .expect_err("SQL needs the damaged page");
    assert!(error.to_string().contains("checksum mismatch"), "{error}");
    let window = Some(TimeInterval::try_new(64, 64)?);
    let error = latest(&context, window)
        .await
        .expect_err("corrupt selected page");
    assert!(error.to_string().contains("checksum mismatch"), "{error}");
    std::fs::remove_file(&old)?;
    assert_eq!(latest(&context, window).await?, tied(64, 65)?);
    assert!(old.is_file(), "missing page must be rebuilt");
    let full = capture_tinyfs_snapshot(
        &context,
        id,
        "recovered",
        batch(1).schema(),
        Some(EventTimeContract::new("timestamp")),
        OverlapPolicy::PreserveAll,
    )
    .await?;
    assert_eq!(full.snapshot().chunks().len(), 129);
    assert_eq!(full.latest_by_event_time(window).await?, tied(64, 65)?);
    _ = tx.commit().await?;
    Ok(())
}

#[tokio::test]
async fn saved_ranges_follow_logical_membership_and_time_column() -> anyhow::Result<()> {
    let temp = tempfile::tempdir()?;
    let path = temp.path().join("pond");
    let mut ship = Ship::create_pond(&path, "footer-reuse").await?;
    let meta = PondUserMetadata::new(vec!["footer-reuse".into()]);
    let name = "/pressure.series";
    let first = Decision {
        producer_seq: 1,
        timestamp: 2000,
        active: false,
    };
    let late = Decision {
        producer_seq: 2,
        timestamp: CUTOFF,
        active: true,
    };
    let tx = ship.begin_write(&meta).await?;
    let root = tx.root().await?;
    _ = root
        .write_series_from_batch(name, &first.batch(), None)
        .await?;
    let id = root.get_node_path(name).await?.id();
    _ = tx.commit().await?;
    let capture = async |context: &tinyfs::ProviderContext, column: &str| {
        capture_tinyfs_snapshot(
            context,
            id,
            "same-label",
            first.batch().schema(),
            Some(EventTimeContract::new(column)),
            OverlapPolicy::PreserveAll,
        )
        .await
    };

    let tx = ship.begin_write(&meta).await?;
    let context = tx.provider_context()?;
    let committed = capture(&context, "timestamp").await?;
    assert_eq!(committed.snapshot().chunks().len(), 1);
    _ = tx
        .root()
        .await?
        .write_series_from_batch(name, &late.batch(), None)
        .await?;
    let pending = capture(&context, "timestamp").await?;
    assert_eq!(pending.snapshot().chunks().len(), 2);
    assert!(committed.latest_by_event_time(None).await.is_err());
    _ = tx.abort("discard late sample").await;

    let metrics = ship.meter_data_reads().await?;
    let tx = ship.begin_read(&meta).await?;
    metrics.reset();
    let restored = capture(&tx.provider_context()?, "timestamp").await?;
    assert_eq!(files_read(&metrics.snapshot(), id.node_id()), 0);
    assert_eq!(restored.snapshot().chunks().len(), 1);
    _ = tx.commit().await?;
    drop(ship);

    let mut ship = Ship::open_pond(&path).await?;
    let tx = ship.begin_write(&meta).await?;
    tx.root()
        .await?
        .write_file_path_from_slice("/sibling", b"new")
        .await?;
    _ = tx.commit().await?;
    let metrics = ship.meter_data_reads().await?;
    let tx = ship.begin_read(&meta).await?;
    metrics.reset();
    let refreshed = capture(&tx.provider_context()?, "timestamp").await?;
    assert_eq!(files_read(&metrics.snapshot(), id.node_id()), 0);
    assert_eq!(refreshed.latest_by_event_time(None).await?, first.batch());
    _ = tx.commit().await?;
    let tx = ship.begin_write(&meta).await?;
    tx.root()
        .await?
        .write_file_path_from_slice("/before-late", b"new")
        .await?;
    _ = tx.commit().await?;
    drop(ship);

    let mut ship = Ship::open_pond(&path).await?;
    let tx = ship.begin_write(&meta).await?;
    _ = tx
        .root()
        .await?
        .write_series_from_batch(name, &late.batch(), None)
        .await?;
    _ = tx.commit().await?;
    drop(ship);
    let mut ship = Ship::open_pond(&path).await?;
    let metrics = ship.meter_data_reads().await?;
    let tx = ship.begin_read(&meta).await?;
    metrics.reset();
    let extended = capture(&tx.provider_context()?, "timestamp").await?;
    let work = metrics.snapshot();
    assert_eq!(files_read(&work, id.node_id()), 1, "{work:?}");
    assert_eq!(extended.snapshot().chunks().len(), 2);
    assert_eq!(extended.latest_by_event_time(None).await?, first.batch());
    let through_late = query_foundation::statistics::TimeInterval::try_new(0, CUTOFF)?;
    assert_eq!(
        extended.latest_by_event_time(Some(through_late)).await?,
        late.batch()
    );
    _ = tx.commit().await?;
    drop(ship);

    let mut ship = Ship::open_pond(&path).await?;
    for sibling in ["/other-a", "/other-b"] {
        let tx = ship.begin_write(&meta).await?;
        tx.root()
            .await?
            .write_file_path_from_slice(sibling, b"new")
            .await?;
        _ = tx.commit().await?;
    }
    let metrics = ship.meter_data_reads().await?;
    let tx = ship.begin_read(&meta).await?;
    metrics.reset();
    let reused = capture(&tx.provider_context()?, "timestamp").await?;
    assert_eq!(files_read(&metrics.snapshot(), id.node_id()), 0);
    assert_eq!(reused.latest_by_event_time(None).await?, first.batch());
    assert_eq!(files_read(&metrics.snapshot(), id.node_id()), 1);
    metrics.reset();
    assert_eq!(
        reused.latest_by_event_time(Some(through_late)).await?,
        late.batch()
    );
    assert_eq!(files_read(&metrics.snapshot(), id.node_id()), 1);

    let isolated = tempfile::tempdir()?;
    let context = tx
        .provider_context()?
        .with_cache_dir(isolated.path().to_owned());
    let by_time = capture(&context, "timestamp").await?;
    assert_eq!(by_time.snapshot().chunks().len(), 2);
    assert_eq!(by_time.latest_by_event_time(None).await?, first.batch());
    let by_sequence = capture(&context, "producer_seq").await?;
    assert_eq!(by_sequence.latest_by_event_time(None).await?, late.batch());
    let mut files = std::fs::read_dir(isolated.path())?;
    let summary = files.next().expect("saved footer summary")?.path();
    assert!(files.next().is_none());
    std::fs::write(&summary, b"damaged")?;
    let Err(error) = capture(&context, "producer_seq").await else {
        panic!("accepted a damaged footer summary");
    };
    assert!(
        error.to_string().contains("decode table summary"),
        "{error}"
    );
    std::fs::remove_file(summary)?;
    let rebuilt = capture(&context, "producer_seq").await?;
    assert_eq!(rebuilt.latest_by_event_time(None).await?, late.batch());
    _ = tx.commit().await?;
    Ok(())
}

#[tokio::test]
async fn cold_heads_outside_the_sample_read_only_the_requested_histories() -> anyhow::Result<()> {
    let temp = tempfile::tempdir()?;
    let path = temp.path().join("pond");
    let mut ship = Ship::create_pond(&path, "wide-alerts").await?;
    let meta = PondUserMetadata::new(vec!["wide-alerts".into()]);
    let tx = ship.begin_write(&meta).await?;
    let alerts = tx.root().await?.create_dir_path("/alerts").await?;
    let mut wells = Vec::new();
    let initial = Decision {
        producer_seq: 10,
        timestamp: 2000,
        active: false,
    }
    .batch();
    // At least six nodes must be absent from a 64-file sample, independent
    // of the order in which Delta presents the active files.
    for index in 0..70 {
        let name = format!("well-{index}.series");
        _ = alerts
            .write_series_from_batch(&name, &initial, None)
            .await?;
        wells.push(alerts.get_node_path(&name).await?.id());
    }
    _ = tx.commit().await?;
    let tx = ship.begin_write(&meta).await?;
    let state = tx.state()?;
    for (index, &id) in wells.iter().enumerate() {
        let alarm = Decision {
            producer_seq: 20,
            timestamp: CUTOFF - index as i64,
            active: true,
        };
        let bytes = generate_parquet_from_batch(alarm.batch())?;
        _ = state
            .store_file_series_from_parquet(id, &bytes, None)
            .await?;
    }
    _ = tx.commit().await?;
    let tx = ship.begin_write(&meta).await?;
    let root = tx.root().await?;
    root.write_file_path_from_slice("/alerts/unrelated", b"same partition")
        .await?;
    root.write_file_path_from_slice("/unrelated", b"other partition")
        .await?;
    _ = tx.commit().await?;
    drop(ship);

    let mut ship = Ship::open_pond(&path).await?;
    let metrics = ship.meter_data_reads().await?;
    let tx = ship.begin_read(&meta).await?;
    let floors = sample_floors(&tx, wells[0]).await?;
    let (indices, files): (Vec<_>, Vec<_>) = wells
        .into_iter()
        .enumerate()
        .filter(|(_, id)| !floors.contains_key(&id.node_id().to_string()))
        .take(CHECKS.len())
        .unzip();
    assert_eq!(files.len(), CHECKS.len());
    let cold = cold_heads(&tx, &files, &metrics, 2).await?;
    _ = tx.commit().await?;

    let tx = ship.begin_read(&meta).await?;
    check_latest_provider(&tx, files[0], cold[0].1, &metrics, 2).await?;
    _ = tx.commit().await?;

    let tx = ship.begin_read(&meta).await?;
    let root = tx.root().await?;
    let name = format!("/alerts/well-{}.series", indices[0]);
    // Resolve the directory entries before metering the series itself.
    assert_eq!(root.get_node_path(&name).await?.id(), files[0]);
    metrics.reset();
    let batch = root.read_table_as_batch(&name).await?;
    assert_eq!(one_row::<Decision>(&batch)?, cold[0].1);
    let raw = metrics.snapshot();
    assert_eq!(
        files_read(&raw, files[0].node_id()),
        raw.opened_objects.len(),
        "{raw:?}"
    );
    assert!((1..=2).contains(&raw.opened_objects.len()), "{raw:?}");
    _ = tx.commit().await?;

    let tx = ship.begin_read(&meta).await?;
    for (&id, (version, decision)) in files.iter().zip(cold) {
        let (reference, rows) = Heads::replay(&tx, id).await?;
        assert_eq!((version, decision), (rows, reference.decision));
        assert!(decision.active);
        assert!(!reference.observation.active);
    }
    _ = tx.commit().await?;
    Ok(())
}
