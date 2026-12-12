// SPDX-FileCopyrightText: 2025 Caspar Water Company
//
// SPDX-License-Identifier: Apache-2.0

use crate::persistence::OpLogPersistence;
use arrow_array::{ArrayRef, Float64Array, Int64Array, RecordBatch, TimestampMicrosecondArray};
use provider::factory::pump_state::PumpStateConfig;
use provider::factory::sql_derived::{SqlDerivedConfig, SqlDerivedLocality};
use provider::factory::temporal_reduce::{
    AggregationConfig, AggregationType, TemporalReduceConfig, TemporalReduceSeriesConfig,
};
use provider::factory::timeseries_join::{TimeseriesInput, TimeseriesJoinConfig};
use provider::factory::timeseries_pivot::TimeseriesPivotConfig;
use std::collections::{BTreeMap, HashMap};
use std::io::Cursor;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use tinyfs::arrow::ParquetExt;
use tokio::io::AsyncWriteExt;

use super::test_dir;

fn source_batch(timestamp: i64, value: f64) -> RecordBatch {
    RecordBatch::try_from_iter([
        (
            "timestamp",
            Arc::new(TimestampMicrosecondArray::from(vec![timestamp])) as ArrayRef,
        ),
        (
            "value",
            Arc::new(Float64Array::from(vec![value])) as ArrayRef,
        ),
    ])
    .unwrap()
}

fn source_history(values: &[f64]) -> RecordBatch {
    RecordBatch::try_from_iter([
        (
            "timestamp",
            Arc::new(TimestampMicrosecondArray::from(
                (1..=values.len() as i64)
                    .map(|hour| hour * 3_600_000_000)
                    .collect::<Vec<_>>(),
            )) as ArrayRef,
        ),
        (
            "value",
            Arc::new(Float64Array::from(values.to_vec())) as ArrayRef,
        ),
    ])
    .unwrap()
}

fn source_samples(samples: &[(i64, f64)]) -> RecordBatch {
    RecordBatch::try_from_iter([
        (
            "timestamp",
            Arc::new(TimestampMicrosecondArray::from(
                samples
                    .iter()
                    .map(|(timestamp, _)| *timestamp)
                    .collect::<Vec<_>>(),
            )) as ArrayRef,
        ),
        (
            "value",
            Arc::new(Float64Array::from(
                samples.iter().map(|(_, value)| *value).collect::<Vec<_>>(),
            )) as ArrayRef,
        ),
    ])
    .unwrap()
}

fn yaml<T: serde::Serialize>(config: &T) -> Vec<u8> {
    serde_yaml::to_string(config).unwrap().into_bytes()
}

fn join_config() -> TimeseriesJoinConfig {
    TimeseriesJoinConfig {
        time_column: "timestamp".to_owned(),
        inputs: vec![
            TimeseriesInput {
                pattern: provider::Url::parse("series:///sources/a.series").unwrap(),
                range: None,
                scope: Some("A".to_owned()),
                transforms: None,
            },
            TimeseriesInput {
                pattern: provider::Url::parse("series:///sources/b.series").unwrap(),
                range: None,
                scope: Some("B".to_owned()),
                transforms: None,
            },
        ],
    }
}

async fn append_source(root: &tinyfs::WD, path: &str, timestamp: i64, value: f64) {
    let batch = source_batch(timestamp, value);
    let mut bytes = Vec::new();
    {
        let mut writer =
            parquet::arrow::ArrowWriter::try_new(Cursor::new(&mut bytes), batch.schema(), None)
                .unwrap();
        writer.write(&batch).unwrap();
        _ = writer.close().unwrap();
    }
    let mut writer = root
        .async_writer_path_with_type(path, tinyfs::EntryType::TablePhysicalSeries)
        .await
        .unwrap();
    writer.write_all(&bytes).await.unwrap();
    writer.set_temporal_metadata(timestamp, timestamp, "timestamp".to_owned());
    writer.shutdown().await.unwrap();
}

fn cache_snapshot(root: &Path) -> BTreeMap<PathBuf, Vec<u8>> {
    fn visit(root: &Path, dir: &Path, files: &mut BTreeMap<PathBuf, Vec<u8>>) {
        if !dir.exists() {
            return;
        }
        let mut entries = std::fs::read_dir(dir)
            .unwrap()
            .map(|entry| entry.unwrap())
            .collect::<Vec<_>>();
        entries.sort_by_key(std::fs::DirEntry::path);
        for entry in entries {
            let path = entry.path();
            if path.is_dir() {
                visit(root, &path, files);
            } else {
                let relative = path.strip_prefix(root).unwrap().to_path_buf();
                _ = files.insert(relative, std::fs::read(path).unwrap());
            }
        }
    }

    let mut files = BTreeMap::new();
    visit(root, root, &mut files);
    files
}

fn segment_manifests(snapshot: &BTreeMap<PathBuf, Vec<u8>>) -> BTreeMap<PathBuf, Vec<u8>> {
    snapshot
        .iter()
        .filter(|(path, _)| path.ends_with("manifest.json"))
        .map(|(path, bytes)| (path.clone(), bytes.clone()))
        .collect()
}

async fn query_reduced(
    persistence: &mut OpLogPersistence,
) -> (usize, usize, tinyfs::PlanVisibilityMetricsSnapshot) {
    let tx = persistence.begin_test().await.unwrap();
    let root = tx.root().await.unwrap();
    let node = root
        .get_node_path(Path::new("/reduced/metric/res=1h.series"))
        .await
        .unwrap();
    let file = node.as_file().await.unwrap();
    let handle = file.handle.get_file().await;
    let guard = handle.lock().await;
    let context = tx.state().unwrap().as_provider_context();
    let table = guard
        .as_queryable()
        .expect("temporal-reduce output is queryable")
        .as_table_provider(node.id(), &context)
        .await
        .unwrap();
    drop(guard);
    let batches = context
        .datafusion_session
        .read_table(table)
        .unwrap()
        .collect()
        .await
        .unwrap();
    let rows = batches.iter().map(RecordBatch::num_rows).sum();
    let columns = batches.first().map_or(0, RecordBatch::num_columns);
    let metrics = context.plan_visibility_metrics();
    tx.commit_test().await.unwrap();
    (rows, columns, metrics)
}

async fn query_direct_reduced(
    persistence: &mut OpLogPersistence,
) -> (Vec<(f64, i64)>, tinyfs::PlanVisibilityMetricsSnapshot) {
    let tx = persistence.begin_test().await.unwrap();
    let root = tx.root().await.unwrap();
    let node = root.get_node_path(Path::new("/usage/daily")).await.unwrap();
    let file = node.as_file().await.unwrap();
    let handle = file.handle.get_file().await;
    let guard = handle.lock().await;
    let context = tx.state().unwrap().as_provider_context();
    let table = guard
        .as_queryable()
        .expect("direct temporal-reduce output is queryable")
        .as_table_provider(node.id(), &context)
        .await
        .unwrap();
    assert_eq!(
        table
            .schema()
            .fields()
            .iter()
            .map(|field| field.name().as_str())
            .collect::<Vec<_>>(),
        vec!["timestamp", "gallons", "pump_minutes"]
    );
    drop(guard);
    let ordered = context.datafusion_session.read_table(table).unwrap();
    let ordered = ordered
        .sort(vec![
            datafusion::prelude::col("timestamp").sort(true, false),
        ])
        .unwrap();
    let plan = ordered.clone().create_physical_plan().await.unwrap();
    let display = datafusion::physical_plan::displayable(plan.as_ref())
        .indent(true)
        .to_string();
    assert!(
        display.contains("SortPreservingMergeExec"),
        "ordered dynamic reduction must use a streaming merge:\n{display}"
    );
    assert!(
        !display.contains("SortExec"),
        "ordered dynamic reduction must not globally sort:\n{display}"
    );
    let batches = ordered.collect().await.unwrap();
    let mut rows = Vec::new();
    for batch in batches {
        let gallons = batch
            .column_by_name("gallons")
            .unwrap()
            .as_any()
            .downcast_ref::<Float64Array>()
            .unwrap();
        let pump_minutes = batch
            .column_by_name("pump_minutes")
            .unwrap()
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap();
        rows.extend((0..batch.num_rows()).map(|row| (gallons.value(row), pump_minutes.value(row))));
    }
    let metrics = context.plan_visibility_metrics();
    tx.commit_test().await.unwrap();
    (rows, metrics)
}

#[tokio::test]
async fn bounded_otel_reads_each_record_of_a_repeated_version() {
    let path = test_dir();
    let mut store = OpLogPersistence::create_test(&path).await.unwrap();
    let tx = store.begin_test().await.unwrap();
    let root = tx.root().await.unwrap();
    let point = |name, time: i64, value: f64| {
        format!(
            "{}\n",
            serde_json::json!({"resourceMetrics":[{"scopeMetrics":[{"metrics":[{
                "name":name, "gauge":{"dataPoints":[{"timeUnixNano":time.to_string(),"asDouble":value}]}
            }]}]}]})
        )
        .into_bytes()
    };
    for path in ["/sensor.log", "/other.log"] {
        let mut writer = root
            .async_writer_path_with_type(path, tinyfs::EntryType::FilePhysicalSeries)
            .await
            .unwrap();
        writer
            .write_all(&point("historical", 1000, 1.))
            .await
            .unwrap();
        writer.shutdown().await.unwrap();
    }

    let id = root.get_node_path("/sensor.log").await.unwrap().id();
    let state = tx.state().unwrap();
    let first = state.query_records(id).await.unwrap().remove(0);
    for (time, value) in [(2000, 2.), (3000, 3.)] {
        let row = crate::schema::OplogEntry::new_small_file(
            id,
            time,
            first.version + 1,
            point("flow", time, value),
            first.txn_seq,
        );
        state.add_oplog_entry(row).await.unwrap();
    }
    let input = provider::Url::parse("oteljson:///*.log").unwrap();
    let sql = SqlDerivedConfig::new(
        HashMap::from([("raw".into(), input)]),
        Some("SELECT COUNT(flow) AS \"flow.count\" FROM raw".into()),
    );
    _ = root
        .create_dynamic_path(
            "/sql-count",
            tinyfs::EntryType::TableDynamic,
            "sql-derived-series",
            yaml(&sql),
        )
        .await
        .unwrap();
    let reduction = b"in_pattern: oteljson:///*.log
out_pattern: all
time_column: timestamp
resolutions: [1h]
aggregations:
- type: count
  columns: [flow]";
    _ = root
        .create_dynamic_path(
            "/rollup",
            tinyfs::EntryType::DirectoryDynamic,
            "temporal-reduce",
            reduction.to_vec(),
        )
        .await
        .unwrap();
    tx.commit_test().await.unwrap();

    let tx = store.begin_test().await.unwrap();
    let ctx = tx.state().unwrap().as_provider_context();
    assert!(ctx.cache_dir().is_some());
    let original = [
        point("historical", 1000, 1.),
        point("flow", 2000, 2.),
        point("flow", 3000, 3.),
    ]
    .concat();
    assert_eq!(
        provider::testing::warm_series_rows(&ctx, "oteljson:///sensor.log").await,
        provider::testing::whole_otel_file(original).await,
    );
    let fs = Arc::new(ctx.filesystem());
    for reader in [
        provider::Provider::new(fs.clone()),
        provider::Provider::with_context(fs, Arc::new(ctx.clone())),
    ] {
        for url in ["oteljson:///sensor.log", "oteljson:///*.log"] {
            let table = reader
                .create_provider_for_url_bounded(
                    url,
                    &ctx.datafusion_session,
                    tinyfs::SeriesReadBounds::from_version_gt(first.version),
                )
                .await
                .unwrap();
            let df = ctx.datafusion_session.read_table(table).unwrap();
            let batches = df
                .select_columns(&["historical", "flow"])
                .unwrap()
                .collect()
                .await
                .unwrap();
            let mut values = Vec::new();
            for b in batches {
                assert_eq!(b.column(0).null_count(), b.num_rows());
                values.extend(
                    b.column(1)
                        .as_any()
                        .downcast_ref::<Float64Array>()
                        .unwrap()
                        .iter(),
                );
            }
            values.sort_by(|a, b| a.partial_cmp(b).unwrap());
            assert_eq!(values, [Some(2.), Some(3.)], "{url}");
        }
    }
    tx.commit_test().await.unwrap();
    for url in ["series:///sql-count", "series:///rollup/all/res=1h.series"] {
        assert_eq!(read_counts(&mut store, url, "flow.count").await, [Some(2)]);
    }
}

#[tokio::test]
async fn repeated_jsonlogs_chunks_update_a_warm_count() {
    let path = test_dir();
    let mut store = OpLogPersistence::create_test(&path).await.unwrap();
    let tx = store.begin_test().await.unwrap();
    let root = tx.root().await.unwrap();
    let projected = SqlDerivedConfig::new(
        HashMap::from([(
            "raw".into(),
            provider::Url::parse("jsonlogs:///active.log").unwrap(),
        )]),
        Some(
            "SELECT CAST(timestamp AS TIMESTAMP) AS timestamp, CAST(value AS DOUBLE) AS value \
              FROM raw WHERE timestamp IS NOT NULL"
                .into(),
        ),
    )
    .with_timestamp_local("timestamp");
    _ = root
        .create_dynamic_path(
            "/projected",
            tinyfs::EntryType::TableDynamic,
            "sql-derived-series",
            yaml(&projected),
        )
        .await
        .unwrap();
    let reduction = b"in_pattern: series:///projected
time_column: timestamp
resolution: 1h
aggregations:
- type: count
  columns: [value]";
    _ = root
        .create_dynamic_path(
            "/counts",
            tinyfs::EntryType::TableDynamic,
            "temporal-reduce-series",
            reduction.to_vec(),
        )
        .await
        .unwrap();
    tx.commit_test().await.unwrap();

    for expected in [1, 2] {
        let tx = store.begin_test().await.unwrap();
        let root = tx.root().await.unwrap();
        for timed in [true, false] {
            let mut writer = root
                .async_writer_path_with_type("/active.log", tinyfs::EntryType::FilePhysicalSeries)
                .await
                .unwrap();
            let line = if timed {
                writer.set_temporal_metadata(1_000_000, 1_000_000, "timestamp".into());
                writer
                    .set_logical_attributes(tinyfs::LogicalAttributes::for_timestamp(
                        "timestamp",
                        Some("rfc3339"),
                    ))
                    .unwrap();
                r#"{"timestamp":"1970-01-01T00:00:01Z","value":7}"#
            } else {
                r#"{"resourceMetrics":[]}"#
            };
            writer
                .write_all(format!("{line}\n").as_bytes())
                .await
                .unwrap();
            writer.shutdown().await.unwrap();
        }
        tx.commit_test().await.unwrap();

        assert_eq!(
            read_counts(&mut store, "series:///counts", "value.count").await,
            [Some(expected)]
        );
    }
}

#[tokio::test]
async fn identical_records_sharing_a_version_each_count() {
    let path = test_dir();
    let mut store = OpLogPersistence::create_test(&path).await.unwrap();
    let tx = store.begin_test().await.unwrap();
    let root = tx.root().await.unwrap();
    let line = br#"{"timestamp":"1970-01-01T00:00:01Z","value":7}
"#;
    let mut writer = root
        .async_writer_path_with_type("/active.log", tinyfs::EntryType::FilePhysicalSeries)
        .await
        .unwrap();
    writer.write_all(line).await.unwrap();
    writer.shutdown().await.unwrap();

    // An imported history can hold a second live record with the same
    // version number and bytes. The series reader returns both.
    let id = root.get_node_path("/active.log").await.unwrap().id();
    let state = tx.state().unwrap();
    let first = state.query_records(id).await.unwrap().remove(0);
    let repeat = crate::schema::OplogEntry::new_small_file(
        id,
        first.timestamp + 1,
        first.version,
        line.to_vec(),
        first.txn_seq,
    );
    state.add_oplog_entry(repeat).await.unwrap();
    let count = SqlDerivedConfig::new(
        HashMap::from([(
            "raw".into(),
            provider::Url::parse("jsonlogs:///active.log").unwrap(),
        )]),
        Some("SELECT COUNT(value) AS \"value.count\" FROM raw".into()),
    );
    _ = root
        .create_dynamic_path(
            "/count",
            tinyfs::EntryType::TableDynamic,
            "sql-derived-series",
            yaml(&count),
        )
        .await
        .unwrap();
    tx.commit_test().await.unwrap();

    for _ in 0..2 {
        // The second pass reads the sidecars written by the first.
        assert_eq!(
            read_counts(&mut store, "series:///count", "value.count").await,
            [Some(2)]
        );
    }
}

async fn read_counts(store: &mut OpLogPersistence, url: &str, column: &str) -> Vec<Option<i64>> {
    let tx = store.begin_test().await.unwrap();
    let ctx = tx.state().unwrap().as_provider_context();
    let reader =
        provider::Provider::with_context(Arc::new(ctx.filesystem()), Arc::new(ctx.clone()));
    let table = reader
        .create_table_provider(url, &ctx.datafusion_session)
        .await
        .unwrap();
    let batches = ctx
        .datafusion_session
        .read_table(table)
        .unwrap()
        .collect()
        .await
        .unwrap();
    let counts = batches
        .iter()
        .flat_map(|batch| {
            batch
                .column_by_name(column)
                .unwrap()
                .as_any()
                .downcast_ref::<Int64Array>()
                .unwrap()
                .iter()
        })
        .collect();
    tx.commit_test().await.unwrap();
    counts
}

#[tokio::test]
async fn warm_captured_count_includes_each_derived_file_with_shared_inputs() {
    let mut store = OpLogPersistence::create_test(&test_dir()).await.unwrap();
    let tx = store.begin_test().await.unwrap();
    let root = tx.root().await.unwrap();
    _ = root.create_dir_all("/views/weather").await.unwrap();
    _ = root
        .create_series_from_batch("/samples", &source_batch(1_000_000, 7.0), Some("timestamp"))
        .await
        .unwrap();
    let reduction = b"in_pattern: series:///views/*/*
out_pattern: '$0'
time_column: timestamp
resolutions: [1h]
aggregations:
- type: count
  columns: [value]";
    _ = root
        .create_dynamic_path(
            "/counts",
            tinyfs::EntryType::DirectoryDynamic,
            "temporal-reduce",
            reduction.to_vec(),
        )
        .await
        .unwrap();
    tx.commit_test().await.unwrap();
    let projected = SqlDerivedConfig::new(
        HashMap::from([(
            "raw".into(),
            provider::Url::parse("series:///samples").unwrap(),
        )]),
        Some("SELECT timestamp, value FROM raw".into()),
    )
    .with_timestamp_local("timestamp");
    for (name, copies) in [("first", 1), ("second", 2), ("alias", 2)] {
        let tx = store.begin_test().await.unwrap();
        let root = tx.root().await.unwrap();
        if name == "alias" {
            _ = root
                .create_symlink_path("/views/weather/alias", "/views/weather/first")
                .await
                .unwrap();
            _ = root.create_dir_all("/views/broken").await.unwrap();
            _ = root
                .create_symlink_path("/views/broken/missing", "/deleted")
                .await
                .unwrap();
        } else {
            _ = root
                .create_dynamic_path(
                    format!("/views/weather/{name}"),
                    tinyfs::EntryType::TableDynamic,
                    "sql-derived-series",
                    yaml(&projected),
                )
                .await
                .unwrap();
        }
        tx.commit_test().await.unwrap();
        let tx = store.begin_test().await.unwrap();
        let ctx = tx.state().unwrap().as_provider_context();
        if name == "alias" {
            let err = tx
                .root()
                .await
                .unwrap()
                .get_node_path("/counts/broken/res=1h.series")
                .await
                .err()
                .expect("dangling capture must fail");
            assert!(err.to_string().contains("/views/broken/missing"), "{err}");
        }
        // The reference membership is explicit: two distinct views, no rows
        // for the alias. It does not consult the warm source map or lineage.
        let originals = vec![source_batch(1_000_000, 7.0); copies];
        let original = arrow::compute::concat_batches(&originals[0].schema(), &originals).unwrap();
        let _ = ctx
            .datafusion_session
            .register_batch("original_views", original)
            .unwrap();
        let reference = ctx
            .datafusion_session
            .sql(
                r#"SELECT coalesce(arrow_cast(date_bin(INTERVAL '1 hour', timestamp, TIMESTAMP '1970-01-01'), 'Timestamp(Microsecond, None)'),
                               arrow_cast(0, 'Timestamp(Microsecond, None)')) AS timestamp,
                      count(value) AS "value.count" FROM original_views GROUP BY 1 ORDER BY 1"#,
            )
            .await
            .unwrap();
        assert_eq!(
            provider::testing::warm_series_rows(&ctx, "series:///counts/weather/res=1h.series")
                .await,
            provider::testing::query_batch(reference).await,
        );
        tx.commit_test().await.unwrap();
    }
}

#[tokio::test]
async fn sparse_dynamic_reduction_seals_by_active_span_and_bounds_the_next_append() {
    const DAY_US: i64 = 24 * 60 * 60 * 1_000_000;
    let store_path = test_dir();
    let mut persistence = OpLogPersistence::create_test(&store_path).await.unwrap();

    {
        let tx = persistence.begin_test().await.unwrap();
        let root = tx.root().await.unwrap();
        _ = root.create_dir_path("/sources").await.unwrap();
        _ = root.create_dir_path("/combined").await.unwrap();
        _ = root.create_dir_path("/singled").await.unwrap();
        let samples_a = source_samples(&[(DAY_US, 10.0), (2 * DAY_US, 11.0), (3 * DAY_US, 12.0)]);
        let samples_b = source_samples(&[(DAY_US, 20.0), (2 * DAY_US, 21.0), (3 * DAY_US, 22.0)]);
        _ = root
            .create_series_from_batch("/sources/a.series", &samples_a, Some("timestamp"))
            .await
            .unwrap();
        _ = root
            .create_series_from_batch("/sources/b.series", &samples_b, Some("timestamp"))
            .await
            .unwrap();
        _ = root
            .create_dynamic_path(
                "/combined/site",
                tinyfs::EntryType::TableDynamic,
                "timeseries-join",
                yaml(&join_config()),
            )
            .await
            .unwrap();
        let pivot = TimeseriesPivotConfig {
            pattern: provider::Url::parse("file+series:///combined/*").unwrap(),
            columns: vec!["A.value".to_owned(), "B.value".to_owned()],
            time_column: "timestamp".to_owned(),
            transforms: None,
        };
        _ = root
            .create_dynamic_path(
                "/singled/metric",
                tinyfs::EntryType::TableDynamic,
                "timeseries-pivot",
                yaml(&pivot),
            )
            .await
            .unwrap();
        let reduce = TemporalReduceConfig {
            in_pattern: provider::Url::parse("file+series:///singled/*").unwrap(),
            out_pattern: "$0".to_owned(),
            time_column: "timestamp".to_owned(),
            group_by: Vec::new(),
            resolutions: vec!["1h".to_owned()],
            aggregations: vec![AggregationConfig {
                agg_type: AggregationType::Avg,
                columns: None,
            }],
            output_aliases: None,
            transforms: None,
            allowed_lateness: Some("1d".to_owned()),
            seal_target_bytes: None,
            max_live_segments: None,
        };
        _ = root
            .create_dynamic_path(
                "/reduced",
                tinyfs::EntryType::DirectoryDynamic,
                "temporal-reduce",
                yaml(&reduce),
            )
            .await
            .unwrap();
        tx.commit_test().await.unwrap();
    }

    let (cold_rows, cold_columns, cold_metrics) = query_reduced(&mut persistence).await;
    assert_eq!(cold_rows, 3);
    assert_eq!(cold_columns, 3);
    assert_eq!(cold_metrics.dynamic_source_executions, 1);
    assert_eq!(cold_metrics.bounded_dynamic_source_executions, 0);

    let cache_dir = Path::new(&store_path).parent().unwrap().join("cache");
    let manifests = segment_manifests(&cache_snapshot(&cache_dir));
    assert_eq!(manifests.len(), 1);
    let manifest: provider::partial_aggregate_cache::SegmentManifest =
        serde_json::from_slice(manifests.values().next().unwrap()).unwrap();
    assert!(
        manifest.hot_bytes < provider::partial_aggregate_cache::SEAL_TARGET_BYTES,
        "test requires sparse output below the byte seal target, got {} bytes",
        manifest.hot_bytes
    );
    assert!(
        !manifest.segments.is_empty(),
        "a sparse graph spanning more than the active-span limit must seal history"
    );
    assert_eq!(manifest.sealed_hi_secs, Some(2 * DAY_US / 1_000_000));
    let sealed_files = |snapshot: BTreeMap<PathBuf, Vec<u8>>| {
        snapshot
            .into_iter()
            .filter(|(path, _)| {
                path.file_name()
                    .unwrap()
                    .to_string_lossy()
                    .starts_with("seg-")
            })
            .collect::<BTreeMap<_, _>>()
    };
    let sealed_before = sealed_files(cache_snapshot(&cache_dir));

    for hour in 1..=3 {
        let tx = persistence.begin_test().await.unwrap();
        let root = tx.root().await.unwrap();
        append_source(
            &root,
            "/sources/a.series",
            3 * DAY_US + hour * 3_600_000_000,
            30.0 + hour as f64,
        )
        .await;
        tx.commit_test().await.unwrap();
        let (rows, columns, metrics) = query_reduced(&mut persistence).await;
        assert_eq!(rows, 3 + hour as usize);
        assert_eq!(columns, cold_columns);
        assert_eq!(metrics.bounded_dynamic_source_executions, 1);
        assert_eq!(metrics.minimum_dynamic_event_time_lo, Some(2 * DAY_US));
        assert_eq!(
            sealed_files(cache_snapshot(&cache_dir)),
            sealed_before,
            "sub-day backlog must not create or rewrite sealed files"
        );
    }

    let tx = persistence.begin_test().await.unwrap();
    append_source(
        &tx.root().await.unwrap(),
        "/sources/a.series",
        4 * DAY_US,
        40.0,
    )
    .await;
    tx.commit_test().await.unwrap();
    let (append_rows, append_columns, append_metrics) = query_reduced(&mut persistence).await;
    assert_eq!(append_rows, 7);
    assert_eq!(append_columns, cold_columns);
    assert_eq!(append_metrics.dynamic_source_executions, 1);
    assert_eq!(append_metrics.bounded_dynamic_source_executions, 1);
    let read_lo = append_metrics
        .minimum_dynamic_event_time_lo
        .expect("sparse append must carry an event-time lower bound");
    assert!(
        read_lo == 2 * DAY_US,
        "bounded sparse append must exclude old history, got lower bound {read_lo}"
    );
    let next_manifests = segment_manifests(&cache_snapshot(&cache_dir));
    assert_eq!(
        next_manifests.keys().collect::<Vec<_>>(),
        manifests.keys().collect::<Vec<_>>(),
        "ordinary sealing must reuse the existing cache namespace"
    );
    let next: provider::partial_aggregate_cache::SegmentManifest =
        serde_json::from_slice(next_manifests.values().next().unwrap()).unwrap();
    assert_eq!(next.sealed_hi_secs, Some(3 * DAY_US / 1_000_000));
    let after = sealed_files(cache_snapshot(&cache_dir));
    for (path, bytes) in &sealed_before {
        assert_eq!(
            after.get(path),
            Some(bytes),
            "old sealed history was rewritten"
        );
    }
    let tx = persistence.begin_test().await.unwrap();
    append_source(
        &tx.root().await.unwrap(),
        "/sources/a.series",
        4 * DAY_US + 3_600_000_000,
        41.0,
    )
    .await;
    tx.commit_test().await.unwrap();
    let (rows, _, metrics) = query_reduced(&mut persistence).await;
    assert_eq!(rows, 8);
    assert_eq!(
        metrics.minimum_dynamic_event_time_lo,
        Some(3 * DAY_US),
        "the next append must use the advanced sealed frontier"
    );
}

#[tokio::test]
async fn pump_state_manifest_bounds_incremental_daily_usage() {
    let store_path = test_dir();
    let mut persistence = OpLogPersistence::create_test(&store_path).await.unwrap();

    {
        let tx = persistence.begin_test().await.unwrap();
        let root = tx.root().await.unwrap();
        _ = root.create_dir_path("/sources").await.unwrap();
        _ = root.create_dir_path("/pump").await.unwrap();
        _ = root.create_dir_path("/usage").await.unwrap();
        let mut samples = (0..=60)
            .map(|minute| (minute * 60_000_000, 45.0))
            .collect::<Vec<_>>();
        samples.extend([
            (61 * 60_000_000, 44.5),
            (62 * 60_000_000, 44.0),
            (63 * 60_000_000, 43.5),
            (64 * 60_000_000, 43.8),
            (65 * 60_000_000, 44.2),
            (66 * 60_000_000, 44.8),
            (1_440 * 60_000_000, 45.0),
            (2_880 * 60_000_000, 45.0),
        ]);
        _ = root
            .create_series_from_batch(
                "/sources/depth.series",
                &source_samples(&samples),
                Some("timestamp"),
            )
            .await
            .unwrap();

        let pump = PumpStateConfig {
            source: provider::Url::parse("series:///sources/depth.series").unwrap(),
            time_column: "timestamp".to_owned(),
            depth_column: "value".to_owned(),
            lookback: "60m".to_owned(),
            disturbance_drop: 0.3,
            valid_depth_min: 10.0,
            valid_depth_max: 60.0,
        };
        _ = root
            .create_dynamic_path(
                "/pump/state",
                tinyfs::EntryType::FileDynamic,
                "pump-state-series",
                yaml(&pump),
            )
            .await
            .unwrap();

        let rate = SqlDerivedConfig {
            patterns: HashMap::from([(
                "state".to_owned(),
                provider::Url::parse("series:///pump/state").unwrap(),
            )]),
            query: Some(
                "SELECT timestamp, \
                 CASE WHEN phase = 'pumping' THEN depth ELSE 0.0 END AS usage_gpm, \
                 CASE WHEN phase = 'pumping' THEN 1 ELSE 0 END AS pump_minutes \
                 FROM state"
                    .to_owned(),
            ),
            locality: SqlDerivedLocality::TimestampLocal {
                event_time: "timestamp".to_owned(),
                input_event_time: None,
            },
            transforms: None,
            pattern_transforms: None,
            scope_prefixes: None,
            provider_wrapper: None,
        };
        _ = root
            .create_dynamic_path(
                "/usage/rate",
                tinyfs::EntryType::FileDynamic,
                "sql-derived-series",
                yaml(&rate),
            )
            .await
            .unwrap();

        let daily = TemporalReduceSeriesConfig {
            in_pattern: provider::Url::parse("series:///usage/rate").unwrap(),
            time_column: "timestamp".to_owned(),
            group_by: Vec::new(),
            resolution: "1d".to_owned(),
            aggregations: vec![AggregationConfig {
                agg_type: AggregationType::Sum,
                columns: Some(vec!["usage_gpm".to_owned(), "pump_minutes".to_owned()]),
            }],
            output_aliases: Some(HashMap::from([
                ("usage_gpm.sum".to_owned(), "gallons".to_owned()),
                ("pump_minutes.sum".to_owned(), "pump_minutes".to_owned()),
            ])),
            transforms: None,
            allowed_lateness: Some("1h".to_owned()),
            seal_target_bytes: Some(0),
            max_live_segments: None,
        };
        _ = root
            .create_dynamic_path(
                "/usage/daily",
                tinyfs::EntryType::FileDynamic,
                "temporal-reduce-series",
                yaml(&daily),
            )
            .await
            .unwrap();
        tx.commit_test().await.unwrap();
    }

    let (cold_rows, cold_metrics) = query_direct_reduced(&mut persistence).await;
    assert_eq!(cold_rows, vec![(132.0, 3), (0.0, 0), (0.0, 0)]);
    assert_eq!(cold_metrics.global_plans, 1);
    assert_eq!(cold_metrics.non_incremental_plans, 1);
    assert_eq!(cold_metrics.dynamic_source_executions, 1);

    let cache_dir = Path::new(&store_path).parent().unwrap().join("cache");
    let cold_cache = cache_snapshot(&cache_dir);
    assert!(
        cold_cache
            .keys()
            .any(|path| path.to_string_lossy().contains("pump_state_")),
        "cold traversal must persist pump-state boundary state"
    );

    let (warm_rows, warm_metrics) = query_direct_reduced(&mut persistence).await;
    assert_eq!(warm_rows, cold_rows);
    assert_eq!(warm_metrics.non_incremental_plans, 0);
    assert_eq!(warm_metrics.dynamic_source_executions, 0);
    assert_eq!(cache_snapshot(&cache_dir), cold_cache);

    {
        let tx = persistence.begin_test().await.unwrap();
        let root = tx.root().await.unwrap();
        append_source(&root, "/sources/depth.series", 5_760 * 60_000_000, 44.0).await;
        tx.commit_test().await.unwrap();
    }

    let (append_rows, append_metrics) = query_direct_reduced(&mut persistence).await;
    assert_eq!(append_rows, vec![(132.0, 3), (0.0, 0), (0.0, 0), (0.0, 0)]);
    assert_eq!(append_metrics.global_plans, 0);
    assert_eq!(append_metrics.non_incremental_plans, 0);
    assert!(append_metrics.bounded_dynamic_source_executions >= 1);
    assert!(
        append_metrics
            .minimum_dynamic_event_time_lo
            .is_some_and(|read_lo| read_lo > 0),
        "append must exclude the oldest retained depth history"
    );
}

async fn create_projected_daily_rollup(persistence: &mut OpLogPersistence) -> tinyfs::NodeID {
    let tx = persistence.begin_test().await.unwrap();
    let root = tx.root().await.unwrap();
    _ = root.create_dir_path("/sources").await.unwrap();
    _ = root.create_dir_path("/usage").await.unwrap();
    _ = root
        .create_series_from_batch(
            "/sources/a.series",
            &source_samples(&[
                (3_600_000_000, 10.0),
                (25 * 3_600_000_000, 11.0),
                (49 * 3_600_000_000, 12.0),
            ]),
            Some("timestamp"),
        )
        .await
        .unwrap();

    let rate = SqlDerivedConfig {
        patterns: HashMap::from([(
            "state".to_owned(),
            provider::Url::parse("series:///sources/a.series").unwrap(),
        )]),
        query: Some(
            "SELECT timestamp, value AS usage_gpm, \
                 CAST(1 AS BIGINT) AS pump_minutes FROM state"
                .to_owned(),
        ),
        locality: SqlDerivedLocality::TimestampLocal {
            event_time: "timestamp".to_owned(),
            input_event_time: None,
        },
        transforms: None,
        pattern_transforms: None,
        scope_prefixes: None,
        provider_wrapper: None,
    };
    _ = root
        .create_dynamic_path(
            "/usage/rate",
            tinyfs::EntryType::FileDynamic,
            "sql-derived-series",
            yaml(&rate),
        )
        .await
        .unwrap();

    let daily = TemporalReduceSeriesConfig {
        in_pattern: provider::Url::parse("series:///usage/rate").unwrap(),
        time_column: "timestamp".to_owned(),
        group_by: Vec::new(),
        resolution: "1d".to_owned(),
        aggregations: vec![AggregationConfig {
            agg_type: AggregationType::Sum,
            columns: Some(vec!["usage_gpm".to_owned(), "pump_minutes".to_owned()]),
        }],
        output_aliases: Some(HashMap::from([
            ("usage_gpm.sum".to_owned(), "gallons".to_owned()),
            ("pump_minutes.sum".to_owned(), "pump_minutes".to_owned()),
        ])),
        transforms: None,
        allowed_lateness: Some("1h".to_owned()),
        seal_target_bytes: Some(0),
        max_live_segments: None,
    };
    let node = root
        .create_dynamic_path(
            "/usage/daily",
            tinyfs::EntryType::FileDynamic,
            "temporal-reduce-series",
            yaml(&daily),
        )
        .await
        .unwrap();
    tx.commit_test().await.unwrap();
    node.id().part_id().to_node_id()
}

#[tokio::test]
async fn direct_reduction_reuses_and_repairs_timestamp_local_dynamic_source() {
    let store_path = test_dir();
    let mut persistence = OpLogPersistence::create_test(&store_path).await.unwrap();
    let _ = create_projected_daily_rollup(&mut persistence).await;

    let (cold_rows, cold_metrics) = query_direct_reduced(&mut persistence).await;
    assert_eq!(cold_rows, vec![(10.0, 1), (11.0, 1), (12.0, 1)]);
    assert_eq!(cold_metrics.global_plans, 0);
    assert_eq!(cold_metrics.non_incremental_plans, 0);
    assert_eq!(cold_metrics.dynamic_source_executions, 1);
    assert_eq!(cold_metrics.bounded_dynamic_source_executions, 0);

    let cache_dir = Path::new(&store_path).parent().unwrap().join("cache");
    let cold_cache = cache_snapshot(&cache_dir);
    assert!(!segment_manifests(&cold_cache).is_empty());

    let (warm_rows, warm_metrics) = query_direct_reduced(&mut persistence).await;
    assert_eq!(warm_rows, cold_rows);
    assert_eq!(warm_metrics.global_plans, 0);
    assert_eq!(warm_metrics.non_incremental_plans, 0);
    assert_eq!(warm_metrics.dynamic_source_executions, 0);
    assert_eq!(warm_metrics.bounded_dynamic_source_executions, 0);
    assert_eq!(
        cache_snapshot(&cache_dir),
        cold_cache,
        "fresh-context no-change read must reuse every cached byte"
    );

    {
        let tx = persistence.begin_test().await.unwrap();
        let root = tx.root().await.unwrap();
        append_source(&root, "/sources/a.series", 97 * 3_600_000_000, 30.0).await;
        tx.commit_test().await.unwrap();
    }

    let (append_rows, append_metrics) = query_direct_reduced(&mut persistence).await;
    assert_eq!(
        append_rows,
        vec![(10.0, 1), (11.0, 1), (12.0, 1), (30.0, 1)]
    );
    assert_eq!(append_metrics.global_plans, 0);
    assert_eq!(append_metrics.non_incremental_plans, 0);
    assert_eq!(append_metrics.dynamic_source_executions, 1);
    assert_eq!(append_metrics.bounded_dynamic_source_executions, 1);
    let read_lo = append_metrics
        .minimum_dynamic_event_time_lo
        .expect("append repair must carry an event-time lower bound");
    assert!(
        read_lo > 3_600_000_000 && read_lo <= 97 * 3_600_000_000,
        "append repair bound {read_lo} must exclude old history and include the append"
    );
    assert_ne!(
        segment_manifests(&cache_snapshot(&cache_dir)),
        segment_manifests(&cold_cache),
        "bounded append repair must advance the direct reducer manifest"
    );

    let tx = persistence.begin_test().await.unwrap();
    let root = tx.root().await.unwrap();
    let node = root.get_node_path(Path::new("/usage/daily")).await.unwrap();
    let file = node.as_file().await.unwrap();
    let handle = file.handle.get_file().await;
    let guard = handle.lock().await;
    let queryable = guard.as_queryable().unwrap();
    let context = tx.state().unwrap().as_provider_context();
    let lineage = queryable
        .query_lineage(node.id(), &context)
        .await
        .unwrap()
        .expect("direct reduction must expose recursive bounded lineage");
    assert!(
        lineage
            .leaves
            .iter()
            .any(|leaf| leaf.max_event_time == Some(97 * 3_600_000_000))
    );
    let bounded = queryable
        .as_table_provider_bounded(
            node.id(),
            &context,
            tinyfs::SeriesReadBounds::from_event_time_lo(90 * 3_600_000_000),
        )
        .await
        .unwrap();
    drop(guard);
    let bounded_batches = context
        .datafusion_session
        .read_table(bounded)
        .unwrap()
        .collect()
        .await
        .unwrap();
    assert_eq!(
        bounded_batches
            .iter()
            .map(RecordBatch::num_rows)
            .sum::<usize>(),
        1,
        "bounded direct-reduction output must exclude retained daily history"
    );
    tx.commit_test().await.unwrap();
}

// Reuse the cold read's real Parquet payloads and pond-specific source identities.
// The keys and markers below are from 5b187cb0 for create_projected_daily_rollup.
fn seed_released_daily_cache(cache: &Path, site: &tinyfs::NodeID) -> PathBuf {
    use provider::partial_aggregate_cache::{SEALED_FORMAT, cfg_hash, merged_dir};
    const CANONICAL: &str = "src=file+series:///usage/rate;finest=86400s;ts=timestamp;\
        agg=SUM:usage_gpm,pump_minutes,;alias=pump_minutes.sum:pump_minutes;alias=usage_gpm.sum:gallons;";
    const RELEASED_RECIPE: &str =
        "temporal-reduce@23e191b9d37c19d823ac083171b5c880dc6f95aced1fe7ee014d1d7ab71db6d1";
    let current = merged_dir(cache, &cfg_hash(CANONICAL), site);
    let legacy = cache.join(format!("merged_ef316b262eda746e_{site}"));
    let cold_cache = cache.with_file_name("cold-cache");
    std::fs::rename(cache, &cold_cache).unwrap();
    std::fs::create_dir(cache).unwrap();
    std::fs::rename(cold_cache.join(current.file_name().unwrap()), &legacy).unwrap();
    let manifest = legacy.join("res86400/manifest.json");
    let as_released = |path: &Path| {
        let json = std::fs::read_to_string(path).unwrap();
        assert!(
            json.contains(SEALED_FORMAT),
            "expected a recipe marker in {path:?}"
        );
        json.replace(SEALED_FORMAT, RELEASED_RECIPE)
    };
    std::fs::write(&manifest, as_released(&manifest)).unwrap();
    for (dir, old_key) in [
        (
            "temporal-reduce-lineage-schema",
            "63610ce34094ab8a92f5a8b8f7d440b6e9d4850ea3e3c24e621d9b90a94f232f",
        ),
        (
            "temporal-reduce-source-schema",
            "7b2c005b60b7b2ed63c6d66a6b6914534fbfd38944b2f4bdcf89e1abb7b8b41e",
        ),
    ] {
        let mut records = std::fs::read_dir(cold_cache.join(dir)).unwrap();
        let source = records
            .next()
            .expect("one schema record for the projected source")
            .unwrap()
            .path();
        assert!(records.next().is_none());
        std::fs::create_dir(cache.join(dir)).unwrap();
        std::fs::write(
            cache.join(dir).join(format!("{old_key}.json")),
            as_released(&source),
        )
        .unwrap();
    }
    assert!(!current.exists());
    current
}

#[tokio::test]
async fn sql_rollup_rebuilds_released_cache_once_across_reopens() {
    async fn read_daily(path: &Path, pond_id: &str) -> (RecordBatch, u64) {
        let mut store = OpLogPersistence::open(path, pond_id.to_owned())
            .await
            .unwrap();
        let meta = crate::PondTxnMetadata::new(
            store.last_txn_seq(),
            crate::PondUserMetadata::new(vec!["read-rollup".into()]),
        );
        let tx = store.begin_read(&meta).await.unwrap();
        let ctx = tx.state().unwrap().as_provider_context();
        let batch = provider::testing::warm_series_rows(&ctx, "series:///usage/daily").await;
        let executions = ctx.plan_visibility_metrics().dynamic_source_executions;
        let _ = tx.commit().await.unwrap();
        (batch, executions)
    }

    let tmp = tempfile::tempdir().unwrap();
    let data = tmp.path().join("data");
    let cache = tmp.path().join("cache");
    let mut store = OpLogPersistence::create_test(data.to_str().unwrap())
        .await
        .unwrap();
    let pond_id = store.pond_id().to_owned();
    let site = create_projected_daily_rollup(&mut store).await;
    drop(store);

    let (reference, cold_executions) = read_daily(&data, &pond_id).await;
    assert_eq!(
        cold_executions, 1,
        "cold reference must aggregate the SQL source"
    );
    assert_eq!(reference.num_rows(), 3);

    let current = seed_released_daily_cache(&cache, &site);
    let before_upgrade = cache_snapshot(&cache);
    let (upgraded, executions) = read_daily(&data, &pond_id).await;
    assert_eq!(
        executions, 1,
        "first read after upgrade must rebuild from source"
    );
    assert_eq!(
        upgraded, reference,
        "upgraded schema, timestamps, and values"
    );
    let rebuilt = cache_snapshot(&cache);
    for (path, bytes) in &before_upgrade {
        assert_eq!(
            rebuilt.get(path),
            Some(bytes),
            "released artifact {path:?} changed"
        );
    }
    let res_dir = current.join("res86400");
    let manifest = provider::partial_aggregate_cache::read_segment_manifest(&res_dir)
        .unwrap()
        .expect("rebuilt manifest under the new key");
    assert_eq!(
        manifest.format,
        provider::partial_aggregate_cache::SEALED_FORMAT
    );
    assert!(
        !manifest.segments.is_empty(),
        "fixture must produce sealed segments"
    );

    let segment_mtimes = || {
        manifest
            .segments
            .iter()
            .map(|s| {
                std::fs::metadata(res_dir.join(&s.name))
                    .unwrap()
                    .modified()
                    .unwrap()
            })
            .collect::<Vec<_>>()
    };
    let before_reopen = segment_mtimes();
    let (warm, executions) = read_daily(&data, &pond_id).await;
    assert_eq!(warm, reference);
    assert_eq!(
        executions, 0,
        "a reopened pond must reuse the rebuilt segments"
    );
    assert_eq!(cache_snapshot(&cache), rebuilt);
    assert_eq!(
        segment_mtimes(),
        before_reopen,
        "sealed files must not be rewritten"
    );
}

#[tokio::test]
async fn dynamic_join_pivot_reuses_persistent_reduction_lineage() {
    let store_path = test_dir();
    let mut persistence = OpLogPersistence::create_test(&store_path).await.unwrap();

    {
        let tx = persistence.begin_test().await.unwrap();
        let root = tx.root().await.unwrap();
        _ = root.create_dir_path("/sources").await.unwrap();
        _ = root.create_dir_path("/combined").await.unwrap();
        _ = root.create_dir_path("/singled").await.unwrap();
        _ = root
            .create_series_from_batch(
                "/sources/a.series",
                &source_history(&[10.0, 11.0, 12.0]),
                Some("timestamp"),
            )
            .await
            .unwrap();
        _ = root
            .create_series_from_batch(
                "/sources/b.series",
                &source_history(&[20.0, 21.0, 22.0]),
                Some("timestamp"),
            )
            .await
            .unwrap();

        _ = root
            .create_dynamic_path(
                "/combined/site",
                tinyfs::EntryType::TableDynamic,
                "timeseries-join",
                yaml(&join_config()),
            )
            .await
            .unwrap();

        let pivot = TimeseriesPivotConfig {
            pattern: provider::Url::parse("file+series:///combined/*").unwrap(),
            columns: vec!["A.value".to_owned(), "B.value".to_owned()],
            time_column: "timestamp".to_owned(),
            transforms: None,
        };
        _ = root
            .create_dynamic_path(
                "/singled/metric",
                tinyfs::EntryType::TableDynamic,
                "timeseries-pivot",
                yaml(&pivot),
            )
            .await
            .unwrap();

        let reduce = TemporalReduceConfig {
            in_pattern: provider::Url::parse("file+series:///singled/*").unwrap(),
            out_pattern: "$0".to_owned(),
            time_column: "timestamp".to_owned(),
            group_by: Vec::new(),
            resolutions: vec!["1h".to_owned()],
            aggregations: vec![AggregationConfig {
                agg_type: AggregationType::Avg,
                columns: None,
            }],
            output_aliases: None,
            transforms: None,
            allowed_lateness: Some("1h".to_owned()),
            seal_target_bytes: Some(0),
            max_live_segments: None,
        };
        _ = root
            .create_dynamic_path(
                "/reduced",
                tinyfs::EntryType::DirectoryDynamic,
                "temporal-reduce",
                yaml(&reduce),
            )
            .await
            .unwrap();
        tx.commit_test().await.unwrap();
    }

    let (cold_rows, cold_columns, cold_metrics) = query_reduced(&mut persistence).await;
    assert_eq!(cold_rows, 3);
    assert_eq!(cold_columns, 3);
    assert_eq!(cold_metrics.global_plans, 0);
    assert_eq!(cold_metrics.non_incremental_plans, 0);
    assert_eq!(cold_metrics.dynamic_source_executions, 1);
    assert_eq!(cold_metrics.bounded_dynamic_source_executions, 0);

    let cache_dir = Path::new(&store_path).parent().unwrap().join("cache");
    let cold_cache = cache_snapshot(&cache_dir);
    let cold_manifests = segment_manifests(&cold_cache);
    assert!(
        !cold_manifests.is_empty(),
        "cold query must create persistent segment state"
    );

    let (warm_rows, warm_columns, warm_metrics) = query_reduced(&mut persistence).await;
    assert_eq!(warm_rows, cold_rows);
    assert_eq!(warm_columns, cold_columns);
    assert_eq!(warm_metrics.global_plans, 0);
    assert_eq!(warm_metrics.non_incremental_plans, 0);
    assert_eq!(warm_metrics.dynamic_source_executions, 0);
    assert_eq!(warm_metrics.bounded_dynamic_source_executions, 0);
    assert_eq!(
        cache_snapshot(&cache_dir),
        cold_cache,
        "no-change query must not rewrite persistent cache files"
    );

    {
        let tx = persistence.begin_test().await.unwrap();
        let root = tx.root().await.unwrap();
        append_source(&root, "/sources/a.series", 14_400_000_000, 30.0).await;
        tx.commit_test().await.unwrap();
    }

    let (append_rows, append_columns, append_metrics) = query_reduced(&mut persistence).await;
    assert_eq!(append_rows, 4);
    assert_eq!(append_columns, cold_columns);
    assert_eq!(append_metrics.global_plans, 0);
    assert_eq!(append_metrics.non_incremental_plans, 0);
    assert_eq!(append_metrics.dynamic_source_executions, 1);
    assert_eq!(append_metrics.bounded_dynamic_source_executions, 1);
    let read_lo = append_metrics
        .minimum_dynamic_event_time_lo
        .expect("append source execution must carry an event-time lower bound");
    assert!(
        read_lo > 3_600_000_000 && read_lo <= 14_400_000_000,
        "append read bound {read_lo} must exclude oldest history and include the append"
    );
    let append_cache = cache_snapshot(&cache_dir);
    assert_ne!(
        segment_manifests(&append_cache),
        cold_manifests,
        "append must advance a segment manifest"
    );
    assert_ne!(
        append_cache, cold_cache,
        "append must advance persistent segment state"
    );

    {
        let tx = persistence.begin_test().await.unwrap();
        let root = tx.root().await.unwrap();
        append_source(&root, "/sources/a.series", 13_500_000_000, 40.0).await;
        tx.commit_test().await.unwrap();
    }

    let (disorder_rows, disorder_columns, disorder_metrics) = query_reduced(&mut persistence).await;
    assert_eq!(disorder_rows, 4);
    assert_eq!(disorder_columns, cold_columns);
    assert_eq!(disorder_metrics.global_plans, 0);
    assert_eq!(disorder_metrics.non_incremental_plans, 0);
    assert_eq!(disorder_metrics.dynamic_source_executions, 1);
    assert_eq!(disorder_metrics.bounded_dynamic_source_executions, 1);
    let disorder_lo = disorder_metrics
        .minimum_dynamic_event_time_lo
        .expect("ordinary disorder must carry an event-time lower bound");
    assert!(
        disorder_lo > 3_600_000_000 && disorder_lo <= 13_500_000_000,
        "ordinary-disorder bound {disorder_lo} must exclude sealed history and include the sample"
    );
    let disorder_cache = cache_snapshot(&cache_dir);
    assert_ne!(
        segment_manifests(&disorder_cache),
        segment_manifests(&append_cache),
        "ordinary disorder must advance the affected manifest"
    );

    {
        let tx = persistence.begin_test().await.unwrap();
        let root = tx.root().await.unwrap();
        append_source(&root, "/sources/a.series", 18_000_000_000, 50.0).await;
        tx.commit_test().await.unwrap();
    }

    let (advance_rows, advance_columns, advance_metrics) = query_reduced(&mut persistence).await;
    assert_eq!(advance_rows, 5);
    assert_eq!(advance_columns, cold_columns);
    assert_eq!(advance_metrics.global_plans, 0);
    assert_eq!(advance_metrics.non_incremental_plans, 0);
    assert_eq!(advance_metrics.dynamic_source_executions, 1);
    assert_eq!(advance_metrics.bounded_dynamic_source_executions, 1);
    let advanced_cache = cache_snapshot(&cache_dir);

    {
        let tx = persistence.begin_test().await.unwrap();
        let root = tx.root().await.unwrap();
        append_source(&root, "/sources/a.series", 12_600_000_000, 60.0).await;
        tx.commit_test().await.unwrap();
    }

    let (retro_rows, retro_columns, retro_metrics) = query_reduced(&mut persistence).await;
    assert_eq!(retro_rows, 5);
    assert_eq!(retro_columns, cold_columns);
    assert_eq!(retro_metrics.global_plans, 0);
    assert_eq!(retro_metrics.non_incremental_plans, 0);
    assert_eq!(retro_metrics.dynamic_source_executions, 1);
    assert_eq!(retro_metrics.bounded_dynamic_source_executions, 1);
    let retro_lo = retro_metrics
        .minimum_dynamic_event_time_lo
        .expect("retroactive repair must carry an event-time lower bound");
    assert!(
        retro_lo > 3_600_000_000 && retro_lo <= 12_600_000_000,
        "retroactive bound {retro_lo} must include the late sample"
    );
    assert_ne!(
        segment_manifests(&cache_snapshot(&cache_dir)),
        segment_manifests(&advanced_cache),
        "retroactive repair must advance the affected manifest"
    );

    let pre_membership_cache = cache_snapshot(&cache_dir);
    {
        let tx = persistence.begin_test().await.unwrap();
        let root = tx.root().await.unwrap();
        _ = root
            .create_dynamic_path(
                "/combined/site2",
                tinyfs::EntryType::TableDynamic,
                "timeseries-join",
                yaml(&join_config()),
            )
            .await
            .unwrap();
        tx.commit_test().await.unwrap();
    }

    let (membership_rows, membership_columns, membership_metrics) =
        query_reduced(&mut persistence).await;
    assert_eq!(membership_rows, retro_rows);
    assert!(
        membership_columns > retro_columns,
        "new wildcard member must expand the pivoted output schema"
    );
    assert_eq!(membership_metrics.global_plans, 0);
    assert_eq!(membership_metrics.non_incremental_plans, 0);
    assert_eq!(membership_metrics.dynamic_source_executions, 1);
    assert_eq!(membership_metrics.bounded_dynamic_source_executions, 0);
    assert_eq!(membership_metrics.minimum_dynamic_event_time_lo, None);
    assert!(
        segment_manifests(&cache_snapshot(&cache_dir)).len()
            > segment_manifests(&pre_membership_cache).len(),
        "wildcard membership change must build a distinct aggregate namespace"
    );
}
