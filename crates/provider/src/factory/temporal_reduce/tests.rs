use super::config::{parse_nesting_resolutions, partial_aggregate_cfg_canonical};
use super::membership::{
    bounded_source_set, builtin_source_provider, check_source_schema_types,
    require_complete_coverage,
};
use super::rollup::{dirty_lo_us, floor_secs_to_bucket, unseal_from};
use super::sql::{AggSqlPieces, Reconstruction, generate_temporal_sql};
use super::{
    AggregationConfig, AggregationType, TemporalReduceConfig, TemporalReduceDirectory,
    TemporalReduceSqlFile,
};
use crate::FactoryRegistry;
use arrow::array::{Float64Array, TimestampMillisecondArray};
use arrow::datatypes::{DataType, Field, Schema, TimeUnit};
use arrow::record_batch::RecordBatch;
use datafusion::logical_expr::col;
use futures::StreamExt;
use serde_json::Value;
use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;
use tinyfs::{Directory, EntryType, FileID, NodeType};

use crate::factory::test_support::{create_parquet_file, create_test_environment, test_context};

/// Consumers such as pump-state take bounded incremental reads only from
/// sources that declare their event-time axis, and the bound must apply to
/// exactly that output column.
#[tokio::test]
async fn reduced_output_declares_the_axis_its_bounded_reads_honor() {
    use tokio::io::AsyncWriteExt;
    let (fs, context) = create_test_environment().await;
    let root = fs.root().await.unwrap();
    _ = root.create_dir_path("/ingest").await.unwrap();
    let mut writer = root
        .async_writer_path_with_type("/ingest/weather-1.csv", EntryType::FilePhysicalVersion)
        .await
        .unwrap();
    writer
        .write_all(b"timestamp,temperature\n1970-01-01T00:00:00,1.0\n1970-01-01T02:00:00,3.0\n")
        .await
        .unwrap();
    writer.shutdown().await.unwrap();
    let config = TemporalReduceConfig {
        in_pattern: crate::Url::parse("csv:///ingest/weather-*.csv").unwrap(),
        out_pattern: "weather".to_string(),
        time_column: "timestamp".to_string(),
        group_by: Vec::new(),
        resolutions: vec!["1h".to_string()],
        aggregations: vec![agg(AggregationType::Avg, &["temperature"])],
        output_aliases: None,
        transforms: None,
        allowed_lateness: None,
        seal_target_bytes: None,
        max_live_segments: None,
    };
    let directory =
        TemporalReduceDirectory::new(config, test_context(&context, FileID::root())).unwrap();
    let NodeType::Directory(site) = directory
        .create_handle()
        .get("weather")
        .await
        .unwrap()
        .unwrap()
        .node_type
    else {
        panic!("expected directory");
    };
    let node = site.get("res=1h.series").await.unwrap().unwrap();
    let NodeType::File(handle) = &node.node_type else {
        panic!("expected file");
    };
    let file = handle.get_file().await;
    let guard = file.lock().await;
    let queryable = guard.as_queryable().unwrap();
    assert_eq!(queryable.event_time_column(), Some("timestamp"));

    let bounded = queryable
        .as_table_provider_bounded(
            node.id,
            &context,
            tinyfs::SeriesReadBounds::from_event_time_lo(3_600_000_000),
        )
        .await
        .unwrap();
    let batches = context
        .datafusion_session
        .read_table(bounded)
        .unwrap()
        .collect()
        .await
        .unwrap();
    let times: Vec<i64> = batches
        .iter()
        .flat_map(|batch| {
            arrow::compute::cast(batch.column_by_name("timestamp").unwrap(), &DataType::Int64)
                .unwrap()
                .as_any()
                .downcast_ref::<arrow::array::Int64Array>()
                .unwrap()
                .values()
                .to_vec()
        })
        .collect();
    assert_eq!(times, vec![7_200_000_000]);
}

#[test]
fn source_schema_check_ignores_metadata_but_rejects_type_conflicts() {
    let tagged = |value: &str| {
        let meta = HashMap::from([("unit".to_string(), value.to_string())]);
        let inner = Field::new("v", DataType::Float64, true).with_metadata(meta.clone());
        Schema::new(vec![
            Field::new("value", DataType::Float64, true).with_metadata(meta.clone()),
            Field::new("nested", DataType::Struct(vec![inner].into()), true),
        ])
        .with_metadata(meta)
    };
    check_source_schema_types(vec![tagged("C"), tagged("F")])
        .expect("differing metadata must not block a multi-source reduction");
    let conflicting = Schema::new(vec![Field::new("value", DataType::Utf8, true)]);
    assert!(check_source_schema_types(vec![tagged("C"), conflicting]).is_err());
}

fn cfg_with_aggs(aggregations: Vec<AggregationConfig>) -> TemporalReduceConfig {
    TemporalReduceConfig {
        in_pattern: crate::Url::parse("series:///sources/*").unwrap(),
        out_pattern: "$0".to_string(),
        time_column: "timestamp".to_string(),
        group_by: Vec::new(),
        resolutions: vec!["1d".to_string()],
        aggregations,
        output_aliases: None,
        transforms: None,
        allowed_lateness: None,
        // Seal on every advance, as before the size gate existed: these
        // tests assert seal MECHANICS on datasets far under any real target.
        seal_target_bytes: Some(0),
        max_live_segments: None,
    }
}

fn agg(t: AggregationType, cols: &[&str]) -> AggregationConfig {
    AggregationConfig {
        agg_type: t,
        columns: Some(cols.iter().map(|c| c.to_string()).collect()),
    }
}

/// The canonical config string is the INPUT to `cfg_hash`, and the hash
/// names the on-disk `merged_{cfg_hash}_{node}` directory that every
/// deployed pond already has. Renaming this function from
/// `rollup_cfg_canonical` must not change a byte it emits.
///
/// The failure mode is silent: a perturbed string yields a fresh namespace,
/// the old directories are simply never looked at again, and the only
/// symptom is that every pond recomputes its whole history once and the
/// stale directories leak.
#[test]
fn cfg_canonical_string_is_pinned() {
    let cfg = cfg_with_aggs(vec![
        agg(AggregationType::Sum, &["depth", "temp"]),
        agg(AggregationType::Count, &["depth"]),
    ]);
    assert_eq!(
        partial_aggregate_cfg_canonical(&cfg, Duration::from_secs(3600), "series:///sources/*"),
        "src=series:///sources/*;finest=3600s;ts=timestamp;\
         agg=SUM:depth,temp,;agg=COUNT:depth,;"
    );
}

#[test]
fn grouping_columns_are_validated_and_separate_cache_identity() {
    let mut config = cfg_with_aggs(vec![agg(AggregationType::Count, &["*"])]);
    let canonical = |config: &TemporalReduceConfig| {
        partial_aggregate_cfg_canonical(config, Duration::from_secs(86400), "series:///source")
    };
    let ungrouped = canonical(&config);
    config.group_by = vec!["site".into(), "page.uri".into()];
    assert_ne!(canonical(&config), ungrouped);
    let grouped = canonical(&config);
    config.group_by = vec!["site, page.uri".into()];
    assert_ne!(canonical(&config), grouped);
    for groups in [
        vec![""],
        vec!["site", "site"],
        vec!["timestamp"],
        vec!["time_bucket"],
        vec!["__p_count_0"],
        vec!["timestamp.count"],
    ] {
        config.group_by = groups.into_iter().map(str::to_owned).collect();
        assert!(AggSqlPieces::build(&config).is_err());
    }
    config.group_by = vec!["site".into()];
    config.output_aliases = Some(HashMap::from([("timestamp.count".into(), "site".into())]));
    assert!(AggSqlPieces::build(&config).is_err());
}

#[test]
fn output_aliases_are_validated_and_participate_in_cache_identity() {
    let mut cfg = cfg_with_aggs(vec![
        agg(AggregationType::Sum, &["usage_gpm"]),
        agg(AggregationType::Sum, &["pump_minutes"]),
    ]);
    cfg.output_aliases = Some(HashMap::from([
        ("pump_minutes.sum".to_owned(), "pump_minutes".to_owned()),
        ("usage_gpm.sum".to_owned(), "gallons".to_owned()),
    ]));

    let pieces = AggSqlPieces::build(&cfg).unwrap();
    assert_eq!(
        pieces
            .reconstructions
            .iter()
            .map(Reconstruction::sql_expr)
            .collect::<Vec<_>>(),
        vec![
            "\"__p_sum_0\" AS \"gallons\"",
            "\"__p_sum_1\" AS \"pump_minutes\"",
        ]
    );
    assert!(
        partial_aggregate_cfg_canonical(&cfg, Duration::from_secs(86400), "series:///usage/rate")
            .ends_with("alias=pump_minutes.sum:pump_minutes;alias=usage_gpm.sum:gallons;")
    );

    cfg.output_aliases = Some(HashMap::from([(
        "missing.sum".to_owned(),
        "gallons".to_owned(),
    )]));
    assert!(
        AggSqlPieces::build(&cfg)
            .err()
            .unwrap()
            .to_string()
            .contains("unknown aggregate 'missing.sum'")
    );

    cfg.output_aliases = Some(HashMap::from([
        ("pump_minutes.sum".to_owned(), "value".to_owned()),
        ("usage_gpm.sum".to_owned(), "value".to_owned()),
    ]));
    assert!(
        AggSqlPieces::build(&cfg)
            .err()
            .unwrap()
            .to_string()
            .contains("duplicate temporal-reduce output column 'value'")
    );
}

fn lowering_context() -> crate::FactoryContext {
    // generate_temporal_sql does not read the context; any valid one works.
    let provider_context = crate::factory::test_support::create_provider_context();
    test_context(&provider_context, FileID::root())
}

#[tokio::test]
async fn lineage_schema_cache_requires_exact_physical_lineage() {
    let (fs, provider_context) = create_test_environment().await;
    let root_node = fs.root().await.unwrap().node_path().node;
    let context = test_context(&provider_context, FileID::root());
    let config = cfg_with_aggs(vec![AggregationConfig {
        agg_type: AggregationType::Avg,
        columns: None,
    }]);
    let file = TemporalReduceSqlFile::new(
        config.clone(),
        Duration::from_secs(3600),
        root_node.clone(),
        "/sources/site.series".to_owned(),
        "series:///sources/site.series".to_owned(),
        context.clone(),
    );
    *file.discovered_columns.lock().await =
        Some(vec!["temperature".to_owned(), "salinity".to_owned()]);

    let cache_dir = tempfile::tempdir().unwrap();
    let lineage = tinyfs::QueryLineage {
        recipe_identity: "pivot-recipe".to_owned(),
        timestamp_local: false,
        leaves: vec![tinyfs::QuerySourceLeaf {
            identity: "source:content-a".to_owned(),
            min_event_time: Some(10),
            max_event_time: Some(20),
        }],
    };
    let path = file.lineage_schema_cache_path(cache_dir.path(), &lineage);
    file.write_lineage_schema_cache(&path, &lineage)
        .await
        .unwrap();

    let restored = TemporalReduceSqlFile::new(
        config.clone(),
        Duration::from_secs(3600),
        root_node.clone(),
        "/sources/site.series".to_owned(),
        "series:///sources/site.series".to_owned(),
        context.clone(),
    );
    assert!(
        restored
            .load_lineage_schema_cache(&path, &lineage)
            .await
            .unwrap()
    );
    assert_eq!(
        *restored.discovered_columns.lock().await,
        Some(vec!["temperature".to_owned(), "salinity".to_owned()])
    );

    let changed = tinyfs::QueryLineage {
        recipe_identity: lineage.recipe_identity.clone(),
        timestamp_local: false,
        leaves: vec![tinyfs::QuerySourceLeaf {
            identity: "source:content-b".to_owned(),
            min_event_time: Some(21),
            max_event_time: Some(30),
        }],
    };
    let stale = TemporalReduceSqlFile::new(
        config,
        Duration::from_secs(3600),
        root_node,
        "/sources/site.series".to_owned(),
        "series:///sources/site.series".to_owned(),
        context,
    );
    assert!(
        !stale
            .load_lineage_schema_cache(&path, &changed)
            .await
            .unwrap()
    );
    assert!(stale.discovered_columns.lock().await.is_none());
}

#[tokio::test]
async fn captured_reductions_apply_the_same_parquet_cast_as_sql_patterns() {
    use crate::factory::test_support::create_parquet_from_batch;
    let (fs, ctx) = create_test_environment().await;
    let root = fs.root().await.unwrap();
    _ = root.create_dir_all("/logs/weather").await.unwrap();
    for (name, kind, value) in [
        ("a.raw", EntryType::FilePhysicalVersion, 7.0),
        ("z.series", EntryType::TablePhysicalSeries, 2.0),
        ("snapshot.parquet", EntryType::TablePhysicalVersion, 11.0),
    ] {
        let batch = RecordBatch::try_from_iter([
            (
                "timestamp",
                Arc::new(TimestampMillisecondArray::from(vec![1000])) as arrow::array::ArrayRef,
            ),
            ("flow", Arc::new(Float64Array::from(vec![value]))),
        ])
        .unwrap();
        _ = create_parquet_from_batch(&fs, &format!("/logs/weather/{name}"), &batch, kind)
            .await
            .unwrap();
    }
    let mut config = cfg_with_aggs(vec![agg(AggregationType::Sum, &["flow"])]);
    _ = root.create_dir_all("/logs/notes").await.unwrap();
    _ = crate::factory::test_support::create_file_with_type(
        &fs,
        "/logs/notes/readme.txt",
        b"raw text".to_vec(),
        EntryType::FilePhysicalVersion,
    )
    .await
    .unwrap();
    // The scheme's cast decides which entry types a captured site reads, and
    // a site fails on any match it cannot read instead of skipping it.
    async fn site_error(directory: &TemporalReduceDirectory, site: &str) -> String {
        directory
            .get(site)
            .await
            .err()
            .map(|error| error.to_string())
            .unwrap_or_default()
    }
    for scheme in ["file", "series"] {
        config.in_pattern = crate::Url::parse(&format!("{scheme}:///logs/*/*")).unwrap();
        let directory =
            TemporalReduceDirectory::new(config.clone(), test_context(&ctx, FileID::root()))
                .unwrap();
        let (unreadable, notes_readable) = match scheme {
            "file" => ("'/logs/weather/a.raw' is a FilePhysicalVersion", false),
            _ => (
                "'/logs/weather/snapshot.parquet' is a TablePhysicalVersion",
                true,
            ),
        };
        let weather = site_error(&directory, "weather").await;
        assert!(weather.contains(unreadable), "{scheme}: {weather}");
        let notes = site_error(&directory, "notes").await;
        assert_eq!(notes.is_empty(), notes_readable, "{scheme}: {notes}");
    }
    for (pattern, sum) in [
        ("series:///logs/*/*.raw", Some(7.0)),
        ("file:///logs/*/*.raw", None),
        ("series:///logs/*/*.series", Some(2.0)),
        ("file:///logs/*/*.series", Some(2.0)),
    ] {
        config.in_pattern = crate::Url::parse(pattern).unwrap();
        match sum {
            Some(sum) => assert_eq!(
                daily_max_col(&ctx, config.clone(), "flow.sum")
                    .await
                    .unwrap(),
                [sum],
                "{pattern}"
            ),
            None => {
                let directory = TemporalReduceDirectory::new(
                    config.clone(),
                    test_context(&ctx, FileID::root()),
                )
                .unwrap();
                let weather = site_error(&directory, "weather").await;
                assert!(
                    weather.contains("'/logs/weather/a.raw' is a FilePhysicalVersion"),
                    "{pattern}: {weather}"
                );
            }
        }
    }
    let cache = tempfile::tempdir().unwrap();
    for scheme in ["file", "table"] {
        config.in_pattern = crate::Url::parse(&format!("{scheme}:///logs/*/*.parquet")).unwrap();
        for context in [&ctx, &ctx.clone().with_cache_dir(cache.path().into())] {
            assert_eq!(
                daily_max_col(context, config.clone(), "flow.sum")
                    .await
                    .unwrap(),
                [11.0]
            );
        }
    }
}

#[tokio::test]
async fn terminal_file_links_preserve_captures_and_reduce_the_target_once() {
    let (fs, ctx) = create_test_environment().await;
    let root = fs.root().await.unwrap();
    append_day_series(&fs, "/station.data", 1).await;
    for (dir, target) in [("a", "/station.data"), ("b", "../../station.data")] {
        _ = root.create_dir_all(format!("/logs/{dir}")).await.unwrap();
        _ = root
            .create_symlink_path(format!("/logs/{dir}/weather.csv"), target)
            .await
            .unwrap();
    }
    _ = root
        .create_symlink_path("/logs/b/broken.csv", "/missing.data")
        .await
        .unwrap();
    let mut config = cfg_with_aggs(vec![agg(AggregationType::Sum, &["temperature"])]);
    config.in_pattern = crate::Url::parse("csv:///logs/*/*.csv").unwrap();
    config.out_pattern = "$1".into();
    let directory =
        TemporalReduceDirectory::new(config.clone(), test_context(&ctx, FileID::root())).unwrap();
    let entries = directory.entries().await.unwrap().collect::<Vec<_>>().await;
    assert_eq!(
        entries
            .iter()
            .map(|e| e.as_ref().unwrap().name.as_str())
            .collect::<Vec<_>>(),
        ["broken", "weather"]
    );
    assert!(
        matches!(directory.get("broken").await, Err(error) if error.to_string().contains("/logs/b/broken.csv"))
    );
    assert_eq!(
        daily_max_col(&ctx, config, "temperature.sum")
            .await
            .unwrap(),
        [expected_day_sum(1)]
    );
}

#[tokio::test]
async fn empty_otel_rotation_preserves_partition_rows_schema_and_cache() {
    use tokio::io::AsyncWriteExt;
    let persistence = tinyfs::MemoryPersistence::default();
    let fs = tinyfs::FS::new(persistence.clone()).await.unwrap();
    let root = fs.root().await.unwrap();
    for dir in ["/logs", "/logs/a", "/logs/b"] {
        _ = root.create_dir_path(dir).await.unwrap();
    }
    let cache = tempfile::tempdir().unwrap();
    let context = |cached| {
        let session = Arc::new(datafusion::prelude::SessionContext::new());
        _ = crate::register_tinyfs_object_store(&session, persistence.clone()).unwrap();
        let ctx = crate::ProviderContext::new(session, Arc::new(persistence.clone()));
        if cached {
            ctx.with_cache_dir(cache.path().to_owned())
        } else {
            ctx
        }
    };
    async fn append(root: &tinyfs::WD, path: &str, value: Option<f64>) {
        let mut writer = root
            .async_writer_path_with_type(path, EntryType::FilePhysicalSeries)
            .await
            .unwrap();
        let line = if let Some(value) = value {
            serde_json::json!({"resourceMetrics":[{"scopeMetrics":[{"metrics":[{"name":"flow","gauge":{
                "dataPoints":[{"timeUnixNano":"1000000000","asDouble":value}]
            }}]}]}]})
        } else {
            writer
                .set_logical_attributes(tinyfs::LogicalAttributes::otlp_empty())
                .unwrap();
            serde_json::json!({"resourceMetrics":[]})
        };
        writer
            .write_all(format!("{line}\n").as_bytes())
            .await
            .unwrap();
        writer.shutdown().await.unwrap();
    }
    async fn read(
        ctx: &crate::ProviderContext,
        config: &TemporalReduceConfig,
        name: &str,
    ) -> (FileID, Vec<f64>, Option<tinyfs::QueryLineage>) {
        let dir = TemporalReduceDirectory::new(config.clone(), test_context(ctx, FileID::root()))
            .unwrap();
        let site = dir.get(name).await.unwrap().unwrap();
        let NodeType::Directory(site) = site.node_type else {
            panic!("expected site")
        };
        let output = site.get("res=1d.series").await.unwrap().unwrap();
        let NodeType::File(file) = output.node_type else {
            panic!("expected resolution")
        };
        let file = file.get_file().await;
        let guard = file.lock().await;
        let query = guard.as_queryable().unwrap();
        let table = query.as_table_provider(output.id, ctx).await.unwrap();
        assert!(table.schema().field_with_name("flow.sum").is_ok());
        let batches = ctx
            .datafusion_session
            .read_table(table)
            .unwrap()
            .collect()
            .await
            .unwrap();
        let rows = batches
            .iter()
            .flat_map(|batch| {
                batch
                    .column_by_name("flow.sum")
                    .unwrap()
                    .as_any()
                    .downcast_ref::<Float64Array>()
                    .unwrap()
                    .values()
                    .iter()
                    .copied()
            })
            .collect();
        (
            output.id,
            rows,
            query.query_lineage(output.id, ctx).await.unwrap(),
        )
    }

    let mut captured = cfg_with_aggs(vec![agg(AggregationType::Sum, &["flow"])]);
    captured.in_pattern = crate::Url::parse("oteljson:///logs/*/*.json").unwrap();
    let mut literal = captured.clone();
    literal.in_pattern = crate::Url::parse("oteljson:///logs/a/*.json").unwrap();
    literal.out_pattern = "data".to_owned();

    append(&root, "/logs/a/one.json", None).await;
    append(&root, "/logs/b/one.json", Some(37.0)).await;
    for cached in [false, true] {
        assert!(read(&context(cached), &literal, "data").await.1.is_empty());
    }
    append(&root, "/logs/a/one.json", Some(2.0)).await;
    let (id, before, lineage) = read(&context(true), &captured, "a").await;
    assert_eq!(before, [2.0]);
    let lineage = lineage.expect("cached OTLP lineage");
    assert_eq!(
        lineage
            .leaves
            .iter()
            .filter(|leaf| !leaf.identity.starts_with("recipe:"))
            .count(),
        1
    );

    append(&root, "/logs/a/two.json", None).await;
    for cached in [false, true] {
        let ctx = context(cached);
        let (after_id, rows, after_lineage) = read(&ctx, &captured, "a").await;
        assert_eq!(after_id, id);
        assert_eq!(rows, [2.0]);
        assert_eq!(read(&ctx, &captured, "b").await.1, [37.0]);
        if cached {
            assert_eq!(after_lineage.as_ref(), Some(&lineage));
            assert_eq!(
                ctx.get_export_hint(&id).unwrap().change,
                tinyfs::ExportChange::Unchanged
            );
        }
    }
}

#[tokio::test]
async fn empty_source_with_explicit_columns_preserves_output_schema() {
    let (fs, provider_context) = create_test_environment().await;
    let root_node = fs.root().await.unwrap().node_path().node;
    let config = TemporalReduceConfig {
        in_pattern: crate::Url::parse("series:///missing/*.series").unwrap(),
        out_pattern: "data".to_owned(),
        time_column: "timestamp".to_owned(),
        group_by: Vec::new(),
        resolutions: vec!["1h".to_owned()],
        aggregations: vec![
            agg(AggregationType::Avg, &["temperature"]),
            agg(AggregationType::Min, &["temperature"]),
            agg(AggregationType::Max, &["temperature"]),
        ],
        output_aliases: None,
        transforms: None,
        allowed_lateness: None,
        seal_target_bytes: None,
        max_live_segments: None,
    };
    let file = TemporalReduceSqlFile::new(
        config,
        Duration::from_secs(3600),
        root_node,
        "/missing/source.series".to_owned(),
        "series:///missing/*.series".to_owned(),
        test_context(&provider_context, FileID::root()),
    );
    let provider =
        tinyfs::QueryableFile::as_table_provider(&file, FileID::root(), &provider_context)
            .await
            .unwrap();
    assert_eq!(
        provider
            .schema()
            .fields()
            .iter()
            .map(|field| field.name().as_str())
            .collect::<Vec<_>>(),
        vec![
            "timestamp",
            "temperature.avg",
            "temperature.min",
            "temperature.max"
        ]
    );
    let batches = provider_context
        .datafusion_session
        .read_table(provider)
        .unwrap()
        .collect()
        .await
        .unwrap();
    assert_eq!(batches.iter().map(RecordBatch::num_rows).sum::<usize>(), 0);
}

/// Phase 1: Avg must be lowered to decomposable Sum/Count partials and
/// reconstructed as Sum/Count in the final SELECT. No bare AVG(...) is
/// emitted, and the output column alias is preserved.
#[tokio::test]
async fn test_avg_lowered_to_sum_over_count() {
    let config = cfg_with_aggs(vec![agg(AggregationType::Avg, &["temperature"])]);
    let ctx = lowering_context();
    let sql = generate_temporal_sql(&config, Duration::from_secs(86400), "x", &ctx, "source_t")
        .await
        .unwrap();

    assert!(
        !sql.contains("AVG("),
        "Avg must not be emitted directly: {sql}"
    );
    assert!(
        sql.contains("SUM(\"temperature\")"),
        "expected Sum partial: {sql}"
    );
    assert!(
        sql.contains("COUNT(\"temperature\")"),
        "expected Count partial: {sql}"
    );
    assert!(
        sql.contains("AS \"temperature.avg\""),
        "expected reconstructed avg alias: {sql}"
    );
    assert!(
        sql.contains("NULLIF("),
        "Avg reconstruction must guard empty buckets: {sql}"
    );
}

/// Avg and Sum on the same column share a single SUM partial (dedup).
#[tokio::test]
async fn test_partials_deduplicated_across_aggregations() {
    let config = cfg_with_aggs(vec![
        agg(AggregationType::Avg, &["temperature"]),
        agg(AggregationType::Sum, &["temperature"]),
    ]);
    let ctx = lowering_context();
    let sql = generate_temporal_sql(&config, Duration::from_secs(86400), "x", &ctx, "source_t")
        .await
        .unwrap();

    assert_eq!(
        sql.matches("SUM(\"temperature\")").count(),
        1,
        "Sum partial must be computed once and reused: {sql}"
    );
    assert!(sql.contains("AS \"temperature.avg\""), "{sql}");
    assert!(sql.contains("AS \"temperature.sum\""), "{sql}");
}

/// Min/Max/Count(*) map to their decomposable partials with preserved aliases.
#[tokio::test]
async fn test_min_max_count_partials() {
    let config = cfg_with_aggs(vec![
        agg(AggregationType::Min, &["temperature"]),
        agg(AggregationType::Max, &["temperature"]),
        agg(AggregationType::Count, &["*"]),
    ]);
    let ctx = lowering_context();
    let sql = generate_temporal_sql(&config, Duration::from_secs(86400), "x", &ctx, "source_t")
        .await
        .unwrap();

    assert!(sql.contains("MIN(\"temperature\")"), "{sql}");
    assert!(sql.contains("MAX(\"temperature\")"), "{sql}");
    assert!(sql.contains("COUNT(*)"), "{sql}");
    assert!(sql.contains("AS \"temperature.min\""), "{sql}");
    assert!(sql.contains("AS \"temperature.max\""), "{sql}");
    assert!(sql.contains("AS \"timestamp.count\""), "{sql}");
}

/// SQL-split correctness: running the per-version partial query and then the
/// cross-version merge query over a SINGLE input version must reproduce the
/// single-pass query's output exactly (byte-for-byte per column). With one
/// version each bucket has exactly one partial row, so the merge is an
/// identity over the partials and no float reassociation occurs.
#[tokio::test]
async fn test_partial_then_merge_equals_full_single_pass() {
    use arrow::array::{Float64Array, TimestampMillisecondArray};
    use datafusion::datasource::MemTable;
    use datafusion::prelude::SessionContext;

    // Two daily buckets of sub-daily samples with distinct values so avg,
    // min, max, sum, and count all exercise non-trivial reconstruction.
    let schema = Arc::new(Schema::new(vec![
        Field::new(
            "timestamp",
            DataType::Timestamp(TimeUnit::Millisecond, None),
            false,
        ),
        Field::new("temperature", DataType::Float64, true),
        Field::new("salinity", DataType::Float64, true),
    ]));
    let day = 86_400_000i64;
    let ts = vec![0, day / 4, day / 2, day, day + day / 4, day + day / 2];
    let temp = vec![20.0, 21.5, 19.0, 25.0, 24.0, 26.5];
    let sal = vec![30.0, 31.0, 32.0, 33.0, 34.0, 35.0];
    let batch = RecordBatch::try_new(
        schema.clone(),
        vec![
            Arc::new(TimestampMillisecondArray::from(ts)),
            Arc::new(Float64Array::from(temp)),
            Arc::new(Float64Array::from(sal)),
        ],
    )
    .unwrap();

    let config = cfg_with_aggs(vec![
        agg(AggregationType::Avg, &["temperature"]),
        agg(AggregationType::Min, &["temperature"]),
        agg(AggregationType::Max, &["temperature"]),
        agg(AggregationType::Sum, &["salinity"]),
        agg(AggregationType::Count, &["*"]),
    ]);
    let pieces = AggSqlPieces::build(&config).unwrap();
    let interval = Duration::from_secs(86_400);

    let ctx = SessionContext::new();
    let src = MemTable::try_new(schema.clone(), vec![vec![batch]]).unwrap();
    _ = ctx.register_table("src", Arc::new(src)).unwrap();

    // Single-pass output.
    let full_sql = pieces.full_sql(interval, "timestamp", "src");
    let full = ctx.sql(&full_sql).await.unwrap().collect().await.unwrap();

    // Per-version partials -> register -> merge.
    let available: std::collections::HashSet<String> =
        ["temperature".to_string(), "salinity".to_string()]
            .into_iter()
            .collect();
    let partial_sql = pieces.partial_sql(interval, "timestamp", "src", &available);
    let partials = ctx
        .sql(&partial_sql)
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();
    let partials_schema = partials[0].schema();
    let partials_table = MemTable::try_new(partials_schema, vec![partials]).unwrap();
    _ = ctx
        .register_table("partials", Arc::new(partials_table))
        .unwrap();
    let merge_sql = pieces.merge_sql(interval, "timestamp", "partials", None, None);
    let merged = ctx.sql(&merge_sql).await.unwrap().collect().await.unwrap();

    let full = arrow::compute::concat_batches(&full[0].schema(), &full).unwrap();
    let merged = arrow::compute::concat_batches(&merged[0].schema(), &merged).unwrap();

    assert_eq!(
        full.schema().fields(),
        merged.schema().fields(),
        "merge output schema must match single-pass"
    );
    assert_eq!(full.num_rows(), merged.num_rows());
    for col in 0..full.num_columns() {
        assert_eq!(
            full.column(col).to_data(),
            merged.column(col).to_data(),
            "column {} ({}) differs between single-pass and partial+merge",
            col,
            full.schema().field(col).name()
        );
    }
}

/// A source column that is absent from an older input version must not break
/// the per-version partial query: an oteljson source builds a per-file wide
/// schema from the metric names present in that file, so a metric that is
/// added or renamed over history is missing from earlier versions. The
/// partial query for such a version emits typed placeholders for the absent
/// column, keeping the partial schema identical across versions so the merge
/// can union them, and the merged output matches a single-pass query over
/// the union of both versions.
#[tokio::test]
async fn test_partial_tolerates_column_absent_in_older_version() {
    use arrow::array::{Float64Array, TimestampMillisecondArray};
    use datafusion::datasource::MemTable;
    use datafusion::prelude::SessionContext;

    let day = 86_400_000i64;

    // Older version: only "temperature" exists; "salinity" had not yet
    // appeared in the source.
    let v0_schema = Arc::new(Schema::new(vec![
        Field::new(
            "timestamp",
            DataType::Timestamp(TimeUnit::Millisecond, None),
            false,
        ),
        Field::new("temperature", DataType::Float64, true),
    ]));
    let v0 = RecordBatch::try_new(
        v0_schema.clone(),
        vec![
            Arc::new(TimestampMillisecondArray::from(vec![0, day / 4])),
            Arc::new(Float64Array::from(vec![20.0, 22.0])),
        ],
    )
    .unwrap();

    // Newer version: both columns present.
    let v1_schema = Arc::new(Schema::new(vec![
        Field::new(
            "timestamp",
            DataType::Timestamp(TimeUnit::Millisecond, None),
            false,
        ),
        Field::new("temperature", DataType::Float64, true),
        Field::new("salinity", DataType::Float64, true),
    ]));
    let v1 = RecordBatch::try_new(
        v1_schema.clone(),
        vec![
            Arc::new(TimestampMillisecondArray::from(vec![day, day + day / 4])),
            Arc::new(Float64Array::from(vec![25.0, 24.0])),
            Arc::new(Float64Array::from(vec![33.0, 34.0])),
        ],
    )
    .unwrap();

    let config = cfg_with_aggs(vec![
        agg(AggregationType::Avg, &["temperature"]),
        agg(AggregationType::Sum, &["salinity"]),
        agg(AggregationType::Min, &["salinity"]),
        agg(AggregationType::Max, &["salinity"]),
        agg(AggregationType::Count, &["*"]),
    ]);
    let pieces = AggSqlPieces::build(&config).unwrap();
    let interval = Duration::from_secs(86_400);
    let ctx = SessionContext::new();

    // Per-version partials, each planned against that version's own schema.
    let mut all_partials = Vec::new();
    for (i, (batch, schema)) in [(v0, v0_schema), (v1, v1_schema)].into_iter().enumerate() {
        let table = format!("v{i}");
        let available: std::collections::HashSet<String> =
            schema.fields().iter().map(|f| f.name().clone()).collect();
        let mem = MemTable::try_new(schema, vec![vec![batch]]).unwrap();
        _ = ctx.register_table(table.as_str(), Arc::new(mem)).unwrap();
        let partial_sql = pieces.partial_sql(interval, "timestamp", &table, &available);
        let mut part = ctx
            .sql(&partial_sql)
            .await
            .unwrap()
            .collect()
            .await
            .unwrap();
        all_partials.append(&mut part);
    }

    // All partial batches must share one schema so the merge can union them.
    let partials_schema = all_partials[0].schema();
    for p in &all_partials {
        assert_eq!(
            p.schema(),
            partials_schema,
            "per-version partial schemas must be identical across versions"
        );
    }
    let partials_table = MemTable::try_new(partials_schema, vec![all_partials]).unwrap();
    _ = ctx
        .register_table("partials", Arc::new(partials_table))
        .unwrap();
    let merge_sql = pieces.merge_sql(interval, "timestamp", "partials", None, None);
    let merged = ctx.sql(&merge_sql).await.unwrap().collect().await.unwrap();
    let merged = arrow::compute::concat_batches(&merged[0].schema(), &merged).unwrap();

    // Two daily buckets: day 0 (temperature only) and day 1 (both columns).
    assert_eq!(merged.num_rows(), 2);

    let merged_schema = merged.schema();
    let names: Vec<&str> = merged_schema
        .fields()
        .iter()
        .map(|f| f.name().as_str())
        .collect();
    let sal_sum_idx = names.iter().position(|n| *n == "salinity.sum").unwrap();
    let sal_sum = merged
        .column(sal_sum_idx)
        .as_any()
        .downcast_ref::<Float64Array>()
        .unwrap();
    use arrow::array::Array;
    // Day 0 had no salinity column at all -> NULL; day 1 -> 33 + 34 = 67.
    assert!(sal_sum.is_null(0), "day-0 salinity sum must be NULL");
    assert_eq!(sal_sum.value(1), 67.0);
}

/// each with 3 days of hourly data, then validates that temporal-reduce correctly:
/// - Discovers all source files matching the pattern
/// - Creates site subdirectories for each matched file
/// - Generates daily aggregated files with correct avg/min/max values
/// - Produces exactly 3 rows (one per day) for each site
#[tokio::test]
async fn test_temporal_reduce_multi_site_daily_aggregation() {
    let _ = env_logger::try_init();

    let (fs, provider_context) = create_test_environment().await;

    // Create source series files with 3 days of hourly data
    {
        let root = fs.root().await.unwrap();
        _ = root.create_dir_path("/sources").await.unwrap();

        // Schema: timestamp + temperature + salinity
        let schema = Arc::new(Schema::new(vec![
            Field::new(
                "timestamp",
                DataType::Timestamp(TimeUnit::Millisecond, None),
                false,
            ),
            Field::new("temperature", DataType::Float64, false),
            Field::new("salinity", DataType::Float64, false),
        ]));

        // Create 3 series files, each with 3 days of hourly data
        // Day boundaries: Day 0 = 0-86399999ms, Day 1 = 86400000-172799999ms, Day 2 = 172800000-259199999ms
        for site_num in 1..=3 {
            let filename = format!("/sources/site{}.series", site_num);
            let base_temp = 15.0 + (site_num as f64) * 5.0; // site1=20, site2=25, site3=30
            let base_salinity = 30.0 + (site_num as f64) * 2.0; // site1=32, site2=34, site3=36

            let mut all_timestamps = Vec::new();
            let mut all_temps = Vec::new();
            let mut all_salinities = Vec::new();

            // 3 days x 24 hours = 72 data points per site
            for day in 0..3 {
                for hour in 0..24 {
                    let timestamp_ms = (day * 86400 + hour * 3600) * 1000; // milliseconds
                    all_timestamps.push(timestamp_ms);
                    all_temps.push(base_temp + hour as f64); // temperature increases by hour
                    all_salinities.push(base_salinity + hour as f64 * 0.1);
                }
            }

            let batch = RecordBatch::try_new(
                schema.clone(),
                vec![
                    Arc::new(TimestampMillisecondArray::from(all_timestamps)),
                    Arc::new(Float64Array::from(all_temps)),
                    Arc::new(Float64Array::from(all_salinities)),
                ],
            )
            .unwrap();

            // Write the series file using create_parquet_file helper
            let mut buf = Vec::new();
            {
                let mut writer = parquet::arrow::arrow_writer::ArrowWriter::try_new(
                    &mut buf,
                    schema.clone(),
                    None,
                )
                .unwrap();
                writer.write(&batch).unwrap();
                let _ = writer.close().unwrap();
            }

            let _ = create_parquet_file(&fs, &filename, buf, EntryType::TablePhysicalSeries)
                .await
                .unwrap();
        }
    }

    // Create temporal-reduce directory and verify aggregations
    {
        // Create temporal-reduce configuration
        let config = TemporalReduceConfig {
            in_pattern: crate::Url::parse("series:///sources/*.series").unwrap(),
            out_pattern: "$0".to_string(), // Preserve filename as site directory name
            time_column: "timestamp".to_string(),
            group_by: Vec::new(),
            resolutions: vec!["1d".to_string()], // Daily aggregation
            aggregations: vec![
                AggregationConfig {
                    agg_type: AggregationType::Avg,
                    columns: Some(vec!["temperature".to_string(), "salinity".to_string()]),
                },
                AggregationConfig {
                    agg_type: AggregationType::Min,
                    columns: Some(vec!["temperature".to_string()]),
                },
                AggregationConfig {
                    agg_type: AggregationType::Max,
                    columns: Some(vec!["temperature".to_string()]),
                },
            ],
            output_aliases: None,
            transforms: None,
            allowed_lateness: None,
            // Seal on every advance, as before the size gate existed: these
            // tests assert seal MECHANICS on datasets far under any real target.
            seal_target_bytes: Some(0),
            max_live_segments: None,
        };

        let context = test_context(&provider_context, FileID::root());
        let temporal_dir = TemporalReduceDirectory::new(config, context).unwrap();
        let temporal_handle = temporal_dir.create_handle();

        // Verify we have 3 site directories
        // Note: The pattern "*.series" wildcard captures only the part matching "*" (e.g., "site1")
        // The out_pattern "$0" uses the first capture group, so directory names are just "site1", "site2", "site3"
        use futures::StreamExt;
        let mut entries_stream = temporal_handle.entries().await.unwrap();
        let mut site_names = Vec::new();
        while let Some(entry_result) = entries_stream.next().await {
            let entry = entry_result.unwrap();
            site_names.push(entry.name.clone());
        }
        site_names.sort();

        // The glob pattern "/sources/*.series" captures just the part matching * (without .series)
        // so we expect "site1", "site2", "site3" as directory names
        assert_eq!(
            site_names,
            vec!["site1", "site2", "site3"],
            "Should find all 3 site directories (without .series extension)"
        );

        // Verify each site has correct daily aggregations
        for site_num in 1..=3 {
            let site_name = format!("site{}", site_num);
            let base_temp = 15.0 + (site_num as f64) * 5.0;

            // Get the site directory
            let site_node = temporal_handle.get(&site_name).await.unwrap().unwrap();
            let site_dir = match &site_node.node_type {
                NodeType::Directory(dir) => dir,
                _ => panic!("Expected directory for {}", site_name),
            };

            // Get the daily aggregation file
            let daily_file_node = site_dir.get("res=1d.series").await.unwrap().unwrap();
            let file_id = daily_file_node.id;

            // Read and verify the aggregated data using QueryableFile interface
            if let NodeType::File(file_handle) = &daily_file_node.node_type {
                let file_arc = file_handle.get_file().await;
                let file_guard = file_arc.lock().await;

                // Get table provider to query the data
                let queryable_file = file_guard
                    .as_queryable()
                    .expect("Temporal-reduce should create QueryableFile");

                let table_provider = queryable_file
                    .as_table_provider(file_id, &provider_context)
                    .await
                    .unwrap();

                // Execute query to get results
                let ctx = &provider_context.datafusion_session;
                let table_name = format!("temporal_{}", site_num);
                _ = ctx.register_table(&table_name, table_provider).unwrap();

                let query = format!("SELECT * FROM {} ORDER BY timestamp", table_name);
                let dataframe = ctx.sql(&query).await.unwrap();
                let batches = dataframe.collect().await.unwrap();

                // Should have exactly 3 rows (one per day)
                let total_rows: usize = batches.iter().map(|b| b.num_rows()).sum();
                assert_eq!(
                    total_rows, 3,
                    "Site {} should have exactly 3 daily aggregated rows",
                    site_num
                );

                // Verify schema has expected columns
                assert!(!batches.is_empty(), "Should have at least one batch");
                let result_schema = &batches[0].schema();
                assert!(
                    result_schema.column_with_name("timestamp").is_some(),
                    "Should have timestamp column"
                );
                assert!(
                    result_schema.column_with_name("temperature.avg").is_some(),
                    "Should have temperature.avg column"
                );
                assert!(
                    result_schema.column_with_name("salinity.avg").is_some(),
                    "Should have salinity.avg column"
                );
                assert!(
                    result_schema.column_with_name("temperature.min").is_some(),
                    "Should have temperature.min column"
                );
                assert!(
                    result_schema.column_with_name("temperature.max").is_some(),
                    "Should have temperature.max column"
                );

                // Verify values for first day (day 0)
                // Each day has 24 hours: hour 0-23
                // Expected avg temperature: base_temp + (0+1+2+...+23)/24 = base_temp + 11.5
                // Expected min temperature: base_temp + 0 = base_temp
                // Expected max temperature: base_temp + 23 = base_temp + 23
                let first_batch = &batches[0];
                let temp_avg_col = first_batch
                    .column_by_name("temperature.avg")
                    .unwrap()
                    .as_any()
                    .downcast_ref::<Float64Array>()
                    .unwrap();

                let temp_min_col = first_batch
                    .column_by_name("temperature.min")
                    .unwrap()
                    .as_any()
                    .downcast_ref::<Float64Array>()
                    .unwrap();

                let temp_max_col = first_batch
                    .column_by_name("temperature.max")
                    .unwrap()
                    .as_any()
                    .downcast_ref::<Float64Array>()
                    .unwrap();

                let expected_avg = base_temp + 11.5; // Average of 0..23
                let expected_min = base_temp;
                let expected_max = base_temp + 23.0;

                assert!(
                    (temp_avg_col.value(0) - expected_avg).abs() < 0.01,
                    "Site {} day 0: expected avg={}, got={}",
                    site_num,
                    expected_avg,
                    temp_avg_col.value(0)
                );
                assert_eq!(
                    temp_min_col.value(0),
                    expected_min,
                    "Site {} day 0: min temperature mismatch",
                    site_num
                );
                assert_eq!(
                    temp_max_col.value(0),
                    expected_max,
                    "Site {} day 0: max temperature mismatch",
                    site_num
                );

                log::info!(
                    "[OK] Site {} verified: {} rows, avg={:.2}, min={:.2}, max={:.2}",
                    site_num,
                    total_rows,
                    temp_avg_col.value(0),
                    temp_min_col.value(0),
                    temp_max_col.value(0)
                );
            } else {
                panic!("Expected file node for {}/res=1d.series", site_name);
            }
        }
    }

    log::info!("[OK] Temporal-reduce integration test completed successfully");
    log::info!("   - Created 3 series files with 72 hourly records each (3 days)");
    log::info!("   - Verified temporal-reduce discovered all 3 sites");
    log::info!("   - Validated daily aggregations: 3 rows per site");
    log::info!("   - Confirmed avg/min/max calculations are correct");
}

#[test]
fn test_factory_registration() {
    let factory = FactoryRegistry::get_factory("temporal-reduce");
    assert!(factory.is_some());
    let factory = factory.unwrap();
    assert_eq!(factory.name, "temporal-reduce");
    assert!(factory.description.contains("temporal downsampling"));

    let direct = FactoryRegistry::get_factory("temporal-reduce-series").unwrap();
    assert!(direct.create_file.is_some());
    assert!(direct.create_directory.is_none());
}

#[test]
fn direct_series_config_rejects_ambiguous_sources_and_aliases() {
    let valid = br#"
in_pattern: series:///usage/rate
time_column: timestamp
resolution: 1d
aggregations:
  - type: sum
    columns: [usage_gpm, pump_minutes]
output_aliases:
  usage_gpm.sum: gallons
  pump_minutes.sum: pump_minutes
"#;
    _ = FactoryRegistry::validate_config("temporal-reduce-series", valid).unwrap();

    let wildcard = std::str::from_utf8(valid)
        .unwrap()
        .replace("series:///usage/rate", "series:///usage/*");
    let error = FactoryRegistry::validate_config("temporal-reduce-series", wildcard.as_bytes())
        .unwrap_err()
        .to_string();
    assert!(error.contains("one exact logical source URL"), "{error}");
    assert!(error.contains("use temporal-reduce for glob"), "{error}");

    let duplicate = std::str::from_utf8(valid).unwrap().replace(
        "pump_minutes.sum: pump_minutes",
        "pump_minutes.sum: gallons",
    );
    assert!(
        FactoryRegistry::validate_config("temporal-reduce-series", duplicate.as_bytes())
            .unwrap_err()
            .to_string()
            .contains("duplicate temporal-reduce-series output alias 'gallons'")
    );

    let time_collision = std::str::from_utf8(valid)
        .unwrap()
        .replace("usage_gpm.sum: gallons", "usage_gpm.sum: timestamp");
    assert!(
        FactoryRegistry::validate_config("temporal-reduce-series", time_collision.as_bytes())
            .unwrap_err()
            .to_string()
            .contains("conflicts with the time column")
    );
}

#[tokio::test]
async fn direct_series_factory_preserves_public_output_schema() {
    let (fs, provider_context) = create_test_environment().await;
    let root = fs.root().await.unwrap();
    _ = root.create_dir_path("/ingest").await.unwrap();
    use tokio::io::AsyncWriteExt;
    let mut writer = root
        .async_writer_path_with_type("/ingest/usage.csv", EntryType::FilePhysicalVersion)
        .await
        .unwrap();
    writer
        .write_all(
            b"timestamp,usage_gpm,pump_minutes\n\
              1970-01-01T00:00:00,2.0,1\n\
              1970-01-01T00:01:00,3.0,1\n",
        )
        .await
        .unwrap();
    writer.shutdown().await.unwrap();

    let config = br#"
in_pattern: csv:///ingest/usage.csv
time_column: timestamp
resolution: 1d
aggregations:
  - type: sum
    columns: [usage_gpm, pump_minutes]
output_aliases:
  usage_gpm.sum: gallons
  pump_minutes.sum: pump_minutes
"#;
    let handle = FactoryRegistry::create_file(
        "temporal-reduce-series",
        config,
        test_context(&provider_context, FileID::root()),
    )
    .await
    .unwrap();
    let file = handle.get_file().await;
    let guard = file.lock().await;
    let provider = guard
        .as_queryable()
        .unwrap()
        .as_table_provider(FileID::root(), &provider_context)
        .await
        .unwrap();
    assert_eq!(
        provider
            .schema()
            .fields()
            .iter()
            .map(|field| field.name().as_str())
            .collect::<Vec<_>>(),
        vec!["timestamp", "gallons", "pump_minutes"]
    );
    let batches = provider_context
        .datafusion_session
        .read_table(provider)
        .unwrap()
        .collect()
        .await
        .unwrap();
    assert_eq!(batches.iter().map(RecordBatch::num_rows).sum::<usize>(), 1);
    let gallons = batches[0]
        .column_by_name("gallons")
        .unwrap()
        .as_any()
        .downcast_ref::<Float64Array>()
        .unwrap();
    assert_eq!(gallons.value(0), 5.0);
}

/// Test that source_url() preserves the URL scheme from in_pattern.
/// This is critical: format providers (oteljson://, csv://) must not be
/// silently rewritten to series:// or file://.
#[tokio::test]
async fn test_source_url_preserves_scheme() {
    let (fs, provider_context) = create_test_environment().await;

    // Create a dummy source node (we only need it for TemporalReduceSqlFile construction)
    let root = fs.root().await.unwrap();
    _ = root.create_dir_path("/ingest").await.unwrap();
    use tokio::io::AsyncWriteExt;
    let mut w = root
        .async_writer_path_with_type("/ingest/test.json", EntryType::FilePhysicalVersion)
        .await
        .unwrap();
    w.write_all(b"test").await.unwrap();
    w.flush().await.unwrap();
    w.shutdown().await.unwrap();
    let node_path = root.get_node_path("/ingest/test.json").await.unwrap();

    let make_file = |scheme: &str, path: &str| {
        let in_pattern = crate::Url::parse(&format!("{}://{}", scheme, path)).unwrap();
        let pattern_url = in_pattern.to_string();
        let config = TemporalReduceConfig {
            in_pattern,
            out_pattern: "out".to_string(),
            time_column: "timestamp".to_string(),
            group_by: Vec::new(),
            resolutions: vec!["1h".to_string()],
            aggregations: vec![],
            output_aliases: None,
            transforms: None,
            allowed_lateness: None,
            // Seal on every advance, as before the size gate existed: these
            // tests assert seal MECHANICS on datasets far under any real target.
            seal_target_bytes: Some(0),
            max_live_segments: None,
        };
        TemporalReduceSqlFile::new(
            config,
            Duration::from_secs(3600),
            node_path.node.clone(),
            path.to_string(),
            pattern_url,
            test_context(&provider_context, FileID::root()),
        )
    };

    // Format providers must preserve their scheme
    let oteljson_file = make_file("oteljson", "/ingest/test.json");
    assert_eq!(
        oteljson_file.source_url(),
        "oteljson:///ingest/test.json",
        "oteljson:// scheme must be preserved"
    );

    let csv_file = make_file("csv", "/data/metrics.csv");
    assert_eq!(
        csv_file.source_url(),
        "csv:///data/metrics.csv",
        "csv:// scheme must be preserved"
    );

    let excelhtml_file = make_file("excelhtml", "/data/report.html");
    assert_eq!(
        excelhtml_file.source_url(),
        "excelhtml:///data/report.html",
        "excelhtml:// scheme must be preserved"
    );

    // Builtin schemes: series and table are now entry type suffixes.
    // series:///path parses to format=file + entry_type=series,
    // so full_scheme() returns "file+series" (the canonical form).
    let series_file = make_file("series", "/combined/site1.series");
    assert_eq!(
        series_file.source_url(),
        "file+series:///combined/site1.series",
        "series entry type must be preserved via full_scheme()"
    );

    let table_file = make_file("table", "/tables/lookup");
    assert_eq!(
        table_file.source_url(),
        "file+table:///tables/lookup",
        "table entry type must be preserved via full_scheme()"
    );

    let file_file = make_file("file", "/raw/data.parquet");
    assert_eq!(
        file_file.source_url(),
        "file:///raw/data.parquet",
        "file:// scheme must be preserved"
    );
}

/// Integration test: temporal-reduce with CSV format provider (non-Parquet source).
///
/// This validates the fix for the bug where temporal-reduce hardcoded series://
/// in ensure_inner() and used direct as_queryable() in discover_source_columns(),
/// causing "Corrupt footer" errors when the source was a non-Parquet format like
/// CSV, OTelJSON, or ExcelHTML.
#[tokio::test]
async fn test_temporal_reduce_with_csv_format_provider() {
    let _ = env_logger::try_init();

    let (fs, provider_context) = create_test_environment().await;

    // Create a raw CSV file (entry type = data, NOT table:series)
    // This is exactly the scenario that broke: raw data files with a format provider URL
    {
        let root = fs.root().await.unwrap();
        _ = root.create_dir_path("/ingest").await.unwrap();

        // Generate CSV data: timestamp, temperature, humidity
        // 48 rows: 2 days of hourly readings
        // Use RFC3339 timestamps so CSV parser infers Timestamp type (not Int64)
        // Use fractional values so CSV parser infers Float64 (not Int64)
        let mut csv_data = String::from("timestamp,temperature,humidity\n");
        for day in 0..2 {
            for hour in 0..24 {
                let total_secs = day * 86400 + hour * 3600;
                let h = total_secs / 3600;
                let m = (total_secs % 3600) / 60;
                let s = total_secs % 60;
                // Format as ISO 8601: 1970-01-01T00:00:00 + offset
                let d = day + 1; // 1-indexed day
                let ts = format!("1970-01-{:02}T{:02}:{:02}:{:02}", d, h % 24, m, s);
                let temp = 20.5 + hour as f64;
                let humidity = 50.5 + hour as f64 * 0.5;
                csv_data.push_str(&format!("{},{},{}\n", ts, temp, humidity));
            }
        }

        // Write as raw data file (FilePhysicalVersion, NOT TablePhysicalSeries)
        use tokio::io::AsyncWriteExt;
        let mut w = root
            .async_writer_path_with_type("/ingest/weather.csv", EntryType::FilePhysicalVersion)
            .await
            .unwrap();
        w.write_all(csv_data.as_bytes()).await.unwrap();
        w.flush().await.unwrap();
        w.shutdown().await.unwrap();
    }

    // Create temporal-reduce with csv:// in_pattern
    {
        let config = TemporalReduceConfig {
            in_pattern: crate::Url::parse("csv:///ingest/weather.csv").unwrap(),
            out_pattern: "weather".to_string(),
            time_column: "timestamp".to_string(),
            group_by: Vec::new(),
            resolutions: vec!["1d".to_string()],
            aggregations: vec![
                AggregationConfig {
                    agg_type: AggregationType::Avg,
                    columns: Some(vec!["temperature".to_string(), "humidity".to_string()]),
                },
                AggregationConfig {
                    agg_type: AggregationType::Min,
                    columns: Some(vec!["temperature".to_string()]),
                },
                AggregationConfig {
                    agg_type: AggregationType::Max,
                    columns: Some(vec!["temperature".to_string()]),
                },
            ],
            output_aliases: None,
            transforms: None,
            allowed_lateness: None,
            // Seal on every advance, as before the size gate existed: these
            // tests assert seal MECHANICS on datasets far under any real target.
            seal_target_bytes: Some(0),
            max_live_segments: None,
        };

        let context = test_context(&provider_context, FileID::root());
        let temporal_dir = TemporalReduceDirectory::new(config, context).unwrap();
        let temporal_handle = temporal_dir.create_handle();

        // Verify directory structure: should have "weather" subdirectory
        use futures::StreamExt;
        let mut entries_stream = temporal_handle.entries().await.unwrap();
        let mut site_names = Vec::new();
        while let Some(entry_result) = entries_stream.next().await {
            let entry = entry_result.unwrap();
            site_names.push(entry.name.clone());
        }
        assert_eq!(
            site_names,
            vec!["weather"],
            "Should create 'weather' site directory from out_pattern"
        );

        // Navigate to the site directory
        let weather_node = temporal_handle.get("weather").await.unwrap().unwrap();
        let weather_dir = match &weather_node.node_type {
            NodeType::Directory(dir) => dir,
            _ => panic!("Expected directory for 'weather'"),
        };

        // Get the daily aggregation file
        let daily_node = weather_dir.get("res=1d.series").await.unwrap().unwrap();
        let file_id = daily_node.id;

        // Query the aggregated data -- this is where the bug manifested as "Corrupt footer"
        if let NodeType::File(file_handle) = &daily_node.node_type {
            let file_arc = file_handle.get_file().await;
            let file_guard = file_arc.lock().await;

            let queryable = file_guard.as_queryable().expect("Should be queryable");

            let table_provider = queryable
                .as_table_provider(file_id, &provider_context)
                .await
                .expect("Table provider creation should succeed with csv:// source");

            // Query: verify results
            let ctx = &provider_context.datafusion_session;
            _ = ctx.register_table("csv_reduced", table_provider).unwrap();
            let df = ctx
                .sql("SELECT * FROM csv_reduced ORDER BY timestamp")
                .await
                .unwrap();
            let batches = df.collect().await.unwrap();

            let total_rows: usize = batches.iter().map(|b| b.num_rows()).sum();
            assert_eq!(total_rows, 2, "Should have 2 aggregated rows (2 days)");

            // Debug: print schema and row count
            log::info!(
                "CSV reduced: {} rows, schema: {:?}",
                total_rows,
                batches[0].schema()
            );

            // Verify schema
            let schema = &batches[0].schema();
            assert!(schema.column_with_name("timestamp").is_some());
            assert!(schema.column_with_name("temperature.avg").is_some());
            assert!(schema.column_with_name("humidity.avg").is_some());
            assert!(schema.column_with_name("temperature.min").is_some());
            assert!(schema.column_with_name("temperature.max").is_some());

            // Verify day 0 values: avg temp = 20.5 + avg(0..23) = 20.5 + 11.5 = 32.0
            let temp_avg = batches[0]
                .column_by_name("temperature.avg")
                .unwrap()
                .as_any()
                .downcast_ref::<Float64Array>()
                .unwrap();
            assert!(
                (temp_avg.value(0) - 32.0).abs() < 0.01,
                "Day 0 avg temperature: expected 32.0, got {}",
                temp_avg.value(0)
            );

            let temp_min = batches[0]
                .column_by_name("temperature.min")
                .unwrap()
                .as_any()
                .downcast_ref::<Float64Array>()
                .unwrap();
            assert_eq!(temp_min.value(0), 20.5, "Day 0 min temperature");

            let temp_max = batches[0]
                .column_by_name("temperature.max")
                .unwrap()
                .as_any()
                .downcast_ref::<Float64Array>()
                .unwrap();
            assert_eq!(temp_max.value(0), 43.5, "Day 0 max temperature");

            log::info!("[OK] CSV format provider temporal-reduce test passed");
            log::info!("   - Raw CSV data read via csv:// scheme (not Parquet)");
            log::info!("   - 48 hourly rows aggregated to 2 daily rows");
            log::info!("   - avg/min/max values verified correct");
        } else {
            panic!("Expected file node for weather/res=1d.series");
        }
    }
}

#[tokio::test]
async fn literal_output_directory_avoids_source_membership_scans() {
    let (_fs, provider_context) = create_test_environment().await;
    let config = TemporalReduceConfig {
        in_pattern: crate::Url::parse("csv:///ingest/weather-*.csv").unwrap(),
        out_pattern: "weather".to_owned(),
        time_column: "timestamp".to_owned(),
        group_by: Vec::new(),
        resolutions: vec!["1d".to_owned()],
        aggregations: vec![agg(AggregationType::Max, &["temperature"])],
        output_aliases: None,
        transforms: None,
        allowed_lateness: None,
        seal_target_bytes: Some(0),
        max_live_segments: None,
    };
    let directory =
        TemporalReduceDirectory::new(config, test_context(&provider_context, FileID::root()))
            .unwrap();

    assert!(directory.get("weather").await.unwrap().is_some());
    assert!(directory.get("other").await.unwrap().is_none());
    let entries = directory.entries().await.unwrap().collect::<Vec<_>>().await;
    assert_eq!(entries.len(), 1);
    assert_eq!(entries[0].as_ref().unwrap().name, "weather");
    assert_eq!(
        directory
            .source_membership_scans
            .load(std::sync::atomic::Ordering::Relaxed),
        0,
        "literal output lookup and enumeration must not traverse source membership"
    );
}

#[tokio::test]
async fn warm_source_snapshot_avoids_retained_history_queries() {
    let persistence = tinyfs::MemoryPersistence::default();
    let fs = tinyfs::FS::new(persistence.clone()).await.unwrap();
    let root = fs.root().await.unwrap();
    _ = root.create_dir_path("/ingest").await.unwrap();

    use tokio::io::AsyncWriteExt;
    for day in 1..=28 {
        let csv = format!(
            "timestamp,temperature\n1970-02-{day:02}T00:00:00,{}.5\n",
            day + 20
        );
        let mut writer = root
            .async_writer_path_with_type("/ingest/weather.csv", EntryType::FilePhysicalSeries)
            .await
            .unwrap();
        writer.write_all(csv.as_bytes()).await.unwrap();
        writer.shutdown().await.unwrap();
    }

    let config = TemporalReduceConfig {
        in_pattern: crate::Url::parse("csv:///ingest/weather.csv").unwrap(),
        out_pattern: "weather".to_owned(),
        time_column: "timestamp".to_owned(),
        group_by: Vec::new(),
        resolutions: vec!["1d".to_owned()],
        aggregations: vec![agg(AggregationType::Max, &["temperature"])],
        output_aliases: None,
        transforms: None,
        allowed_lateness: None,
        seal_target_bytes: Some(0),
        max_live_segments: None,
    };
    let cache = tempfile::tempdir().unwrap();

    let make_context = || {
        let session = Arc::new(datafusion::prelude::SessionContext::new());
        _ = crate::register_tinyfs_object_store(&session, persistence.clone()).unwrap();
        crate::ProviderContext::new(session, Arc::new(persistence.clone()))
            .with_cache_dir(cache.path().to_path_buf())
    };
    async fn build(
        config: TemporalReduceConfig,
        context: &crate::ProviderContext,
    ) -> tinyfs::ExportHint {
        let factory_context = test_context(context, FileID::root());
        let directory = TemporalReduceDirectory::new(config, factory_context).unwrap();
        let handle = directory.create_handle();
        let site = handle.get("weather").await.unwrap().unwrap();
        let NodeType::Directory(site) = site.node_type else {
            panic!("weather must be a directory");
        };
        let output = site.get("res=1d.series").await.unwrap().unwrap();
        let NodeType::File(file) = output.node_type else {
            panic!("daily output must be a file");
        };
        let file = file.get_file().await;
        let guard = file.lock().await;
        let queryable = guard.as_queryable().unwrap();
        _ = queryable
            .as_table_provider(output.id, context)
            .await
            .unwrap();
        context
            .get_export_hint(&output.id)
            .expect("rollup must publish an export hint")
    }

    _ = build(config.clone(), &make_context()).await;
    persistence.reset_metrics();

    let hint = build(config.clone(), &make_context()).await;
    let metrics = persistence.metrics();
    assert_eq!(hint.change, tinyfs::ExportChange::Unchanged);
    assert_eq!(
        metrics.version_lists, 0,
        "warm planning must not enumerate retained source history"
    );
    assert_eq!(
        metrics.version_info_reads, 0,
        "one snapshot proof replaces per-version point reads"
    );

    let mut writer = root
        .async_writer_path_with_type("/ingest/weather.csv", EntryType::FilePhysicalSeries)
        .await
        .unwrap();
    writer
        .write_all(b"timestamp,temperature\n1970-03-05T00:00:00,99.5\n")
        .await
        .unwrap();
    writer.shutdown().await.unwrap();
    persistence.reset_metrics();

    let changed = build(config, &make_context()).await;
    assert_ne!(changed.change, tinyfs::ExportChange::Unchanged);
    assert!(
        persistence.metrics().version_lists > 0,
        "a changed snapshot must fall back to exact source discovery"
    );
}

#[tokio::test]
async fn reduces_sharing_a_source_pattern_discover_it_once_per_generation() {
    use tokio::io::AsyncWriteExt;
    let persistence = tinyfs::MemoryPersistence::default();
    let fs = tinyfs::FS::new(persistence.clone()).await.unwrap();
    let root = fs.root().await.unwrap();
    _ = root.create_dir_path("/ingest").await.unwrap();
    async fn append(root: &tinyfs::WD, path: &str, csv: String) {
        let mut writer = root
            .async_writer_path_with_type(path, EntryType::FilePhysicalSeries)
            .await
            .unwrap();
        writer.write_all(csv.as_bytes()).await.unwrap();
        writer.shutdown().await.unwrap();
    }
    for (station, day) in [("a", 1), ("a", 2), ("b", 1)] {
        append(
            &root,
            &format!("/ingest/{station}.csv"),
            format!("timestamp,temperature\n1970-02-{day:02}T00:00:00,{day}.5\n"),
        )
        .await;
    }

    let session = Arc::new(datafusion::prelude::SessionContext::new());
    _ = crate::register_tinyfs_object_store(&session, persistence.clone()).unwrap();
    let cache = tempfile::tempdir().unwrap();
    let context = crate::ProviderContext::new(session, Arc::new(persistence.clone()))
        .with_cache_dir(cache.path().to_path_buf());
    let reduce = |site: &str, aggregation| TemporalReduceConfig {
        in_pattern: crate::Url::parse("csv:///ingest/*.csv").unwrap(),
        out_pattern: site.to_owned(),
        time_column: "timestamp".to_owned(),
        group_by: Vec::new(),
        resolutions: vec!["1d".to_owned()],
        aggregations: vec![agg(aggregation, &["temperature"])],
        output_aliases: None,
        transforms: None,
        allowed_lateness: None,
        seal_target_bytes: Some(0),
        max_live_segments: None,
    };
    async fn rows(site: &str, config: TemporalReduceConfig, context: &crate::ProviderContext) {
        let directory =
            TemporalReduceDirectory::new(config, test_context(context, FileID::root())).unwrap();
        let site_node = directory.create_handle().get(site).await.unwrap().unwrap();
        let NodeType::Directory(site_dir) = site_node.node_type else {
            panic!("{site} must be a directory");
        };
        let output = site_dir.get("res=1d.series").await.unwrap().unwrap();
        let NodeType::File(file) = output.node_type else {
            panic!("daily output must be a file");
        };
        let file = file.get_file().await;
        let guard = file.lock().await;
        let provider = guard
            .as_queryable()
            .unwrap()
            .as_table_provider(output.id, context)
            .await
            .unwrap();
        assert!(
            context.get_export_hint(&output.id).is_some(),
            "{site} must take the incremental rollup path"
        );
        let table = format!("rollup_{}", site.replace('-', "_"));
        _ = context
            .datafusion_session
            .register_table(&table, provider)
            .unwrap();
        let count = context
            .datafusion_session
            .sql(&format!("SELECT COUNT(*) FROM {table}"))
            .await
            .unwrap()
            .collect()
            .await
            .unwrap();
        assert!(count[0].num_rows() == 1);
    }

    rows("max", reduce("max", AggregationType::Max), &context).await;
    let first = persistence.metrics().version_lists;
    assert!(first > 0, "the first reduce discovers its sources");

    persistence.reset_metrics();
    rows("min", reduce("min", AggregationType::Min), &context).await;
    assert_eq!(
        persistence.metrics().version_lists,
        0,
        "a second reduce of the same pattern reuses the transaction's discovery"
    );

    append(
        &root,
        "/ingest/b.csv",
        "timestamp,temperature\n1970-02-03T00:00:00,9.5\n".to_owned(),
    )
    .await;
    persistence.reset_metrics();
    rows("avg", reduce("avg", AggregationType::Avg), &context).await;
    assert!(
        persistence.metrics().version_lists > 0,
        "a mutation invalidates the memoized discovery"
    );
}

/// Phase 2: the incremental partial-aggregate cache must produce the same aggregated
/// values as the single-pass delegate, and a second read over an unchanged
/// source must reuse the cached partials without recomputing any.
#[tokio::test]
async fn grouped_rollup_preserves_dimensions_through_cascade_reuse_and_backfill() {
    use arrow::array::{Array, Int64Array, StringArray, TimestampMicrosecondArray};
    use tinyfs::arrow::ParquetExt;

    type Row = (i64, Option<String>, String, i64, f64);
    const DAY: i64 = 86_400_000_000;
    let persistence = tinyfs::MemoryPersistence::default();
    let fs = tinyfs::FS::new(persistence.clone()).await.unwrap();
    let root = fs.root().await.unwrap();
    let tmp = tempfile::tempdir().unwrap();

    async fn append(root: &tinyfs::WD, rows: &[(i64, Option<&str>, &str, f64)]) {
        let batch = RecordBatch::try_from_iter(vec![
            (
                "timestamp",
                Arc::new(TimestampMicrosecondArray::from(
                    rows.iter().map(|r| r.0).collect::<Vec<_>>(),
                )) as arrow::array::ArrayRef,
            ),
            (
                "site",
                Arc::new(StringArray::from(
                    rows.iter().map(|r| r.1).collect::<Vec<_>>(),
                )),
            ),
            (
                "page.uri",
                Arc::new(StringArray::from(
                    rows.iter().map(|r| r.2).collect::<Vec<_>>(),
                )),
            ),
            (
                "value",
                Arc::new(Float64Array::from(
                    rows.iter().map(|r| r.3).collect::<Vec<_>>(),
                )),
            ),
        ])
        .unwrap();
        _ = root
            .write_series_from_batch("/events", &batch, Some("timestamp"))
            .await
            .unwrap();
    }

    let make_context = |cached: bool| {
        let session = Arc::new(datafusion::prelude::SessionContext::new());
        _ = crate::register_tinyfs_object_store(&session, persistence.clone()).unwrap();
        let context = crate::ProviderContext::new(session, Arc::new(persistence.clone()));
        if cached {
            context.with_cache_dir(tmp.path().to_path_buf())
        } else {
            context
        }
    };
    let mut config = cfg_with_aggs(vec![
        agg(AggregationType::Count, &["*"]),
        AggregationConfig {
            agg_type: AggregationType::Avg,
            columns: None,
        },
    ]);
    config.in_pattern = crate::Url::parse("series:///events").unwrap();
    config.out_pattern = "events".into();
    config.group_by = vec!["site".into(), "page.uri".into()];
    config.resolutions = vec!["1h".into(), "1d".into()];
    config.output_aliases = Some(HashMap::from([("timestamp.count".into(), "views".into())]));
    config.allowed_lateness = Some("0s".into());
    config.max_live_segments = Some(1);

    async fn collect(
        context: &crate::ProviderContext,
        config: TemporalReduceConfig,
        resolution: &str,
    ) -> Vec<Row> {
        let dir = TemporalReduceDirectory::new(config, test_context(context, FileID::root()))
            .unwrap()
            .create_handle();
        let node = dir.get("events").await.unwrap().unwrap();
        let NodeType::Directory(dir) = node.node_type else {
            panic!("directory");
        };
        let node = dir
            .get(&format!("res={resolution}.series"))
            .await
            .unwrap()
            .unwrap();
        let NodeType::File(file) = node.node_type else {
            panic!("file");
        };
        let file = file.get_file().await;
        let file = file.lock().await;
        let provider = file
            .as_queryable()
            .unwrap()
            .as_table_provider(node.id, context)
            .await
            .unwrap();
        _ = context
            .datafusion_session
            .register_table("reduced", provider)
            .unwrap();
        let batches = context
            .datafusion_session
            .sql(
                r#"SELECT CAST(timestamp AS BIGINT) AS t, arrow_cast(site, 'Utf8') AS site_key,
                          arrow_cast("page.uri", 'Utf8') AS page_key, views, "value.avg"
                   FROM reduced ORDER BY t, site_key NULLS FIRST, page_key"#,
            )
            .await
            .unwrap()
            .collect()
            .await
            .unwrap();
        let mut rows = Vec::new();
        for batch in batches {
            let timestamps = batch
                .column(0)
                .as_any()
                .downcast_ref::<Int64Array>()
                .unwrap();
            let sites = batch
                .column(1)
                .as_any()
                .downcast_ref::<StringArray>()
                .unwrap();
            let pages = batch
                .column(2)
                .as_any()
                .downcast_ref::<StringArray>()
                .unwrap();
            let counts = batch
                .column(3)
                .as_any()
                .downcast_ref::<Int64Array>()
                .unwrap();
            let averages = batch
                .column(4)
                .as_any()
                .downcast_ref::<Float64Array>()
                .unwrap();
            for i in 0..batch.num_rows() {
                rows.push((
                    timestamps.value(i),
                    (!sites.is_null(i)).then(|| sites.value(i).to_owned()),
                    pages.value(i).to_owned(),
                    counts.value(i),
                    averages.value(i),
                ));
            }
        }
        rows
    }

    append(
        &root,
        &[
            (0, Some("a"), "x", 2.0),
            (1, Some("a"), "x", 4.0),
            (3_600_000_000, Some("a"), "x", 6.0),
            (0, Some("a"), "y", 8.0),
            (0, Some("b"), "x", 10.0),
            (0, None, "x", 12.0),
            (3 * DAY, Some("a"), "x", 20.0),
        ],
    )
    .await;
    let cached = make_context(true);
    let initial = collect(&cached, config.clone(), "1d").await;
    assert_eq!(cached.plan_visibility_metrics().non_incremental_plans, 0);
    assert_eq!(
        initial,
        vec![
            (0, None, "x".into(), 1, 12.0),
            (0, Some("a".into()), "x".into(), 3, 4.0),
            (0, Some("a".into()), "y".into(), 1, 8.0),
            (0, Some("b".into()), "x".into(), 1, 10.0),
            (3 * DAY, Some("a".into()), "x".into(), 1, 20.0),
        ]
    );
    for resolution in ["1h", "1d"] {
        assert_eq!(
            collect(&make_context(true), config.clone(), resolution).await,
            collect(&make_context(false), config.clone(), resolution).await,
        );
    }
    let manifests = walk_find(tmp.path(), &|name| name == "manifest.json");
    assert_eq!(manifests.len(), 2);
    for path in &manifests {
        let manifest =
            crate::partial_aggregate_cache::read_segment_manifest(path.parent().unwrap())
                .unwrap()
                .unwrap();
        assert!(!manifest.segments.is_empty(), "old buckets must be sealed");
    }
    let fingerprint = || {
        let mut paths = walk_find(tmp.path(), &|name| {
            name.ends_with(".parquet") || name == "manifest.json"
        });
        paths.sort();
        paths
            .into_iter()
            .map(|path| {
                let modified = std::fs::metadata(&path).unwrap().modified().unwrap();
                let bytes = std::fs::read(&path).unwrap();
                (path, modified, bytes)
            })
            .collect::<Vec<_>>()
    };
    let before = fingerprint();
    assert_eq!(
        collect(&make_context(true), config.clone(), "1d").await,
        initial
    );
    assert_eq!(fingerprint(), before, "warm read must reuse cache files");

    append(&root, &[(6 * DAY, Some("a"), "x", 40.0)]).await;
    _ = collect(&make_context(true), config.clone(), "1d").await;
    append(
        &root,
        &[(0, Some("a"), "x", 14.0), (0, Some("b"), "y", 30.0)],
    )
    .await;
    let backfilled = collect(&make_context(true), config.clone(), "1d").await;
    assert_eq!(
        backfilled,
        vec![
            (0, None, "x".into(), 1, 12.0),
            (0, Some("a".into()), "x".into(), 4, 6.5),
            (0, Some("a".into()), "y".into(), 1, 8.0),
            (0, Some("b".into()), "x".into(), 1, 10.0),
            (0, Some("b".into()), "y".into(), 1, 30.0),
            (3 * DAY, Some("a".into()), "x".into(), 1, 20.0),
            (6 * DAY, Some("a".into()), "x".into(), 1, 40.0),
        ]
    );
    for resolution in ["1h", "1d"] {
        assert_eq!(
            collect(&make_context(true), config.clone(), resolution).await,
            collect(&make_context(false), config.clone(), resolution).await,
        );
    }
}

#[tokio::test]
async fn test_rollup_cache_matches_single_pass_and_is_incremental() {
    let _ = env_logger::try_init();

    let persistence = tinyfs::MemoryPersistence::default();
    let fs = tinyfs::FS::new(persistence.clone())
        .await
        .expect("create FS");

    // Two CSV source files matched by a glob, one day of hourly data each.
    {
        let root = fs.root().await.unwrap();
        _ = root.create_dir_path("/ingest").await.unwrap();

        for day in 0..2u32 {
            let mut csv_data = String::from("timestamp,temperature,humidity\n");
            for hour in 0..24u32 {
                let d = day + 1;
                let ts = format!("1970-01-{:02}T{:02}:00:00", d, hour);
                let temp = 20.5 + hour as f64;
                let humidity = 50.5 + hour as f64 * 0.5;
                csv_data.push_str(&format!("{},{},{}\n", ts, temp, humidity));
            }

            use tokio::io::AsyncWriteExt;
            let path = format!("/ingest/weather-{}.csv", day + 1);
            let mut w = root
                .async_writer_path_with_type(&path, EntryType::FilePhysicalVersion)
                .await
                .unwrap();
            w.write_all(csv_data.as_bytes()).await.unwrap();
            w.flush().await.unwrap();
            w.shutdown().await.unwrap();
        }
    }

    let config = || TemporalReduceConfig {
        in_pattern: crate::Url::parse("csv:///ingest/weather-*.csv").unwrap(),
        out_pattern: "weather".to_string(),
        time_column: "timestamp".to_string(),
        group_by: Vec::new(),
        resolutions: vec!["1d".to_string()],
        aggregations: vec![
            agg(AggregationType::Avg, &["temperature", "humidity"]),
            agg(AggregationType::Min, &["temperature"]),
            agg(AggregationType::Max, &["temperature"]),
        ],
        output_aliases: None,
        transforms: None,
        allowed_lateness: None,
        // Seal on every advance, as before the size gate existed: these
        // tests assert seal MECHANICS on datasets far under any real target.
        seal_target_bytes: Some(0),
        max_live_segments: None,
    };

    let make_ctx = |cache: Option<std::path::PathBuf>| {
        let session = Arc::new(datafusion::prelude::SessionContext::new());
        let _ = crate::register_tinyfs_object_store(&session, persistence.clone())
            .expect("register object store");
        let ctx = crate::ProviderContext::new(session, Arc::new(persistence.clone()));
        match cache {
            Some(dir) => ctx.with_cache_dir(dir),
            None => ctx,
        }
    };

    // Collect the daily aggregation under a given provider context. Returns
    // the (avg_temp, avg_humidity, min_temp, max_temp) tuples per day.
    async fn collect_daily(
        fs: &tinyfs::FS,
        provider_context: &crate::ProviderContext,
        config: TemporalReduceConfig,
    ) -> Vec<(f64, f64, f64, f64)> {
        let _ = fs;
        let context = test_context(provider_context, FileID::root());
        let temporal_dir = TemporalReduceDirectory::new(config, context).unwrap();
        let temporal_handle = temporal_dir.create_handle();

        let weather_node = temporal_handle.get("weather").await.unwrap().unwrap();
        let weather_dir = match &weather_node.node_type {
            NodeType::Directory(dir) => dir,
            _ => panic!("expected directory"),
        };
        let daily_node = weather_dir.get("res=1d.series").await.unwrap().unwrap();
        let file_id = daily_node.id;

        let NodeType::File(file_handle) = &daily_node.node_type else {
            panic!("expected file node");
        };
        let file_arc = file_handle.get_file().await;
        let file_guard = file_arc.lock().await;
        let queryable = file_guard.as_queryable().expect("queryable");
        let table_provider = queryable
            .as_table_provider(file_id, provider_context)
            .await
            .expect("table provider");

        let ctx = &provider_context.datafusion_session;
        _ = ctx.register_table("reduced", table_provider).unwrap();
        let plan = ctx
            .table("reduced")
            .await
            .unwrap()
            .create_physical_plan()
            .await
            .unwrap();
        let plan = datafusion::physical_plan::displayable(plan.as_ref())
            .indent(true)
            .to_string();
        assert!(
            !plan.contains("MemoryExec"),
            "temporal-reduce must preserve its source scan without materialization:\n{plan}"
        );
        let batches = ctx
            .sql("SELECT \"temperature.avg\", \"humidity.avg\", \"temperature.min\", \"temperature.max\" FROM reduced ORDER BY timestamp")
            .await
            .unwrap()
            .collect()
            .await
            .unwrap();

        let mut rows = Vec::new();
        for b in &batches {
            let col = |name: &str| {
                b.column_by_name(name)
                    .unwrap()
                    .as_any()
                    .downcast_ref::<Float64Array>()
                    .unwrap()
                    .clone()
            };
            let ta = col("temperature.avg");
            let ha = col("humidity.avg");
            let tmin = col("temperature.min");
            let tmax = col("temperature.max");
            for i in 0..b.num_rows() {
                rows.push((ta.value(i), ha.value(i), tmin.value(i), tmax.value(i)));
            }
        }
        rows
    }

    /// Every cache file with its content digest, under `filter`ed dirs.
    ///
    /// Incrementality is asserted on this rather than on a file COUNT: a
    /// count cannot tell reuse apart from recompute-and-overwrite, which is
    /// exactly the failure worth catching now that the cache is a fixed
    /// handful of files instead of one per source version.
    fn cache_fingerprint(
        cache_dir: &std::path::Path,
        keep: &dyn Fn(&std::path::Path) -> bool,
    ) -> Vec<(String, String)> {
        let mut out = Vec::new();
        let mut stack = vec![cache_dir.to_path_buf()];
        while let Some(dir) = stack.pop() {
            let Ok(entries) = std::fs::read_dir(&dir) else {
                continue;
            };
            for entry in entries.flatten() {
                let path = entry.path();
                if path.is_dir() {
                    stack.push(path);
                } else if keep(&path) {
                    let bytes = std::fs::read(&path).unwrap();
                    out.push((
                        path.strip_prefix(cache_dir).unwrap().display().to_string(),
                        blake3::hash(&bytes).to_hex().to_string(),
                    ));
                }
            }
        }
        out.sort();
        out
    }

    let tmp = tempfile::tempdir().unwrap();
    let cache_dir = tmp.path().to_path_buf();

    // Rollup path (cache enabled).
    let cache_ctx = make_ctx(Some(cache_dir.clone()));
    let rollup_rows = collect_daily(&fs, &cache_ctx, config()).await;

    // Single-pass path (no cache) for the same config.
    let nocache_ctx = make_ctx(None);
    let single_rows = collect_daily(&fs, &nocache_ctx, config()).await;
    assert_eq!(
        cache_ctx.plan_visibility_metrics().non_incremental_plans,
        0,
        "incremental rollup must not be classified as a fallback"
    );
    assert_eq!(
        nocache_ctx.plan_visibility_metrics().non_incremental_plans,
        1,
        "cacheless temporal reduction must be visible in metrics"
    );

    assert_eq!(rollup_rows.len(), 2, "two daily rows");
    assert_eq!(
        rollup_rows, single_rows,
        "rollup output must equal single-pass output"
    );

    // Known expected values for day 0 (hours 0..23).
    let (ta0, _ha0, tmin0, tmax0) = rollup_rows[0];
    assert!((ta0 - 32.0).abs() < 1e-9, "day0 avg temp");
    assert_eq!(tmin0, 20.5, "day0 min temp");
    assert_eq!(tmax0, 43.5, "day0 max temp");

    // The cache names the content of both source files, and holds only the
    // merged levels -- no per-source-version file population.
    let all = |_: &std::path::Path| true;
    let after_first = cache_fingerprint(&cache_dir, &all);
    let manifests = walk_find(&cache_dir, &|n| n == "manifest.json");
    assert_eq!(
        manifests.len(),
        1,
        "one manifest, for the single resolution"
    );
    let m = crate::partial_aggregate_cache::read_segment_manifest(manifests[0].parent().unwrap())
        .unwrap()
        .unwrap();
    assert_eq!(m.sources.len(), 2, "one source entry per source file");

    // A second read over an unchanged source, with a fresh session but the
    // same cache directory, must REUSE: identical output, and not one cache
    // byte rewritten.
    let cache_ctx2 = make_ctx(Some(cache_dir.clone()));
    let rollup_rows2 = collect_daily(&fs, &cache_ctx2, config()).await;
    assert_eq!(rollup_rows2, rollup_rows, "incremental read matches");
    assert_eq!(
        cache_fingerprint(&cache_dir, &all),
        after_first,
        "second read over unchanged sources must not rewrite the cache"
    );
}

/// Phase 3: cascading rollups. Multiple nesting resolutions of one site
/// share a single set of finest-resolution partials; each resolution
/// re-bins those partials and matches its single-pass output, and raw is
/// scanned only once regardless of how many resolutions are read.
#[tokio::test]
async fn test_rollup_cascading_resolutions_share_finest_partials() {
    let _ = env_logger::try_init();

    let persistence = tinyfs::MemoryPersistence::default();
    let fs = tinyfs::FS::new(persistence.clone())
        .await
        .expect("create FS");

    {
        let root = fs.root().await.unwrap();
        _ = root.create_dir_path("/ingest").await.unwrap();
        for day in 0..2u32 {
            let mut csv_data = String::from("timestamp,temperature\n");
            for hour in 0..24u32 {
                let d = day + 1;
                let ts = format!("1970-01-{:02}T{:02}:00:00", d, hour);
                let temp = 20.5 + hour as f64 + day as f64 * 100.0;
                csv_data.push_str(&format!("{},{}\n", ts, temp));
            }
            use tokio::io::AsyncWriteExt;
            let path = format!("/ingest/weather-{}.csv", day + 1);
            let mut w = root
                .async_writer_path_with_type(&path, EntryType::FilePhysicalVersion)
                .await
                .unwrap();
            w.write_all(csv_data.as_bytes()).await.unwrap();
            w.flush().await.unwrap();
            w.shutdown().await.unwrap();
        }
    }

    let config = || TemporalReduceConfig {
        in_pattern: crate::Url::parse("csv:///ingest/weather-*.csv").unwrap(),
        out_pattern: "weather".to_string(),
        time_column: "timestamp".to_string(),
        group_by: Vec::new(),
        resolutions: vec!["1h".to_string(), "6h".to_string(), "1d".to_string()],
        aggregations: vec![
            agg(AggregationType::Avg, &["temperature"]),
            agg(AggregationType::Min, &["temperature"]),
            agg(AggregationType::Max, &["temperature"]),
        ],
        output_aliases: None,
        transforms: None,
        allowed_lateness: None,
        // Seal on every advance, as before the size gate existed: these
        // tests assert seal MECHANICS on datasets far under any real target.
        seal_target_bytes: Some(0),
        max_live_segments: None,
    };

    let make_ctx = |cache: Option<std::path::PathBuf>| {
        let session = Arc::new(datafusion::prelude::SessionContext::new());
        let _ = crate::register_tinyfs_object_store(&session, persistence.clone())
            .expect("register object store");
        let ctx = crate::ProviderContext::new(session, Arc::new(persistence.clone()));
        match cache {
            Some(dir) => ctx.with_cache_dir(dir),
            None => ctx,
        }
    };

    async fn collect_resolution(
        provider_context: &crate::ProviderContext,
        config: TemporalReduceConfig,
        res_file: &str,
        table: &str,
    ) -> Vec<(f64, f64, f64)> {
        let context = test_context(provider_context, FileID::root());
        let temporal_dir = TemporalReduceDirectory::new(config, context).unwrap();
        let temporal_handle = temporal_dir.create_handle();

        let weather_node = temporal_handle.get("weather").await.unwrap().unwrap();
        let weather_dir = match &weather_node.node_type {
            NodeType::Directory(dir) => dir,
            _ => panic!("expected directory"),
        };
        let node = weather_dir.get(res_file).await.unwrap().unwrap();
        let file_id = node.id;
        let NodeType::File(file_handle) = &node.node_type else {
            panic!("expected file node");
        };
        let file_arc = file_handle.get_file().await;
        let file_guard = file_arc.lock().await;
        let queryable = file_guard.as_queryable().expect("queryable");
        let table_provider = queryable
            .as_table_provider(file_id, provider_context)
            .await
            .expect("table provider");

        let ctx = &provider_context.datafusion_session;
        _ = ctx.register_table(table, table_provider).unwrap();
        let batches = ctx
            .sql(&format!(
                "SELECT \"temperature.avg\", \"temperature.min\", \"temperature.max\" FROM {} ORDER BY timestamp",
                table
            ))
            .await
            .unwrap()
            .collect()
            .await
            .unwrap();

        let mut rows = Vec::new();
        for b in &batches {
            let col = |name: &str| {
                b.column_by_name(name)
                    .unwrap()
                    .as_any()
                    .downcast_ref::<Float64Array>()
                    .unwrap()
                    .clone()
            };
            let avg = col("temperature.avg");
            let min = col("temperature.min");
            let max = col("temperature.max");
            for i in 0..b.num_rows() {
                rows.push((avg.value(i), min.value(i), max.value(i)));
            }
        }
        rows
    }

    /// Every cache file with its content digest, under `filter`ed dirs.
    ///
    /// Incrementality is asserted on this rather than on a file COUNT: a
    /// count cannot tell reuse apart from recompute-and-overwrite, which is
    /// exactly the failure worth catching now that the cache is a fixed
    /// handful of files instead of one per source version.
    fn cache_fingerprint(
        cache_dir: &std::path::Path,
        keep: &dyn Fn(&std::path::Path) -> bool,
    ) -> Vec<(String, String)> {
        let mut out = Vec::new();
        let mut stack = vec![cache_dir.to_path_buf()];
        while let Some(dir) = stack.pop() {
            let Ok(entries) = std::fs::read_dir(&dir) else {
                continue;
            };
            for entry in entries.flatten() {
                let path = entry.path();
                if path.is_dir() {
                    stack.push(path);
                } else if keep(&path) {
                    let bytes = std::fs::read(&path).unwrap();
                    out.push((
                        path.strip_prefix(cache_dir).unwrap().display().to_string(),
                        blake3::hash(&bytes).to_hex().to_string(),
                    ));
                }
            }
        }
        out.sort();
        out
    }

    let tmp = tempfile::tempdir().unwrap();
    let cache_dir = tmp.path().to_path_buf();
    let cache_ctx = make_ctx(Some(cache_dir.clone()));

    // Read all three resolutions from the cascading rollup path.
    let hourly = collect_resolution(&cache_ctx, config(), "res=1h.series", "r_1h").await;
    // The finest level (res3600) is the only one that touches raw source.
    let finest = |p: &std::path::Path| p.to_string_lossy().contains("res3600");
    let finest_after_1h = cache_fingerprint(&cache_dir, &finest);
    assert!(
        !finest_after_1h.is_empty(),
        "the finest resolution must be materialized"
    );
    let six_hourly = collect_resolution(&cache_ctx, config(), "res=6h.series", "r_6h").await;
    let daily = collect_resolution(&cache_ctx, config(), "res=1d.series", "r_1d").await;

    // Raw is scanned once. The coarser resolutions fold the finest level's
    // output, so they must leave it byte-identical -- if a coarser read
    // rewrote it, the cascade would be rescanning source per resolution.
    assert_eq!(
        cache_fingerprint(&cache_dir, &finest),
        finest_after_1h,
        "coarser resolutions must reuse the finest level untouched"
    );

    // Each cascaded resolution matches its single-pass output.
    let single_1h = collect_resolution(&make_ctx(None), config(), "res=1h.series", "s_1h").await;
    let single_6h = collect_resolution(&make_ctx(None), config(), "res=6h.series", "s_6h").await;
    let single_1d = collect_resolution(&make_ctx(None), config(), "res=1d.series", "s_1d").await;

    assert_eq!(hourly.len(), 48, "48 hourly buckets");
    assert_eq!(six_hourly.len(), 8, "8 six-hourly buckets");
    assert_eq!(daily.len(), 2, "2 daily buckets");
    assert_eq!(hourly, single_1h, "1h cascade == single-pass");
    assert_eq!(six_hourly, single_6h, "6h cascade == single-pass");
    assert_eq!(daily, single_1d, "1d cascade == single-pass");
}

/// Phase 3 step 2: requesting only the coarsest resolution transparently
/// materializes the finer levels it folds from. The finest level folds the
/// shared partials; each coarser level folds the next-finer level's sealed
/// segments + hot (not the raw partials), so every intermediate `res{secs}` dir
/// must exist on disk with its own manifest + hot file, and the coarse
/// manifest must record the finer digest it folded (`source_digest`).
#[tokio::test]
async fn test_rollup_cascade_materializes_finer_levels_on_disk() {
    let _ = env_logger::try_init();

    let persistence = tinyfs::MemoryPersistence::default();
    let fs = tinyfs::FS::new(persistence.clone())
        .await
        .expect("create FS");
    {
        let root = fs.root().await.unwrap();
        _ = root.create_dir_path("/ingest").await.unwrap();
    }
    // Three days of hourly data so the coarse watermark advances and seals.
    for day in 1..=3u32 {
        append_day_series(&fs, "/ingest/weather.csv", day).await;
    }

    let config = TemporalReduceConfig {
        in_pattern: crate::Url::parse("csv:///ingest/weather.csv").unwrap(),
        out_pattern: "weather".to_string(),
        time_column: "timestamp".to_string(),
        group_by: Vec::new(),
        resolutions: vec!["1h".to_string(), "6h".to_string(), "1d".to_string()],
        aggregations: vec![agg(AggregationType::Max, &["temperature"])],
        output_aliases: None,
        transforms: None,
        allowed_lateness: Some("1d".to_string()),
        // Seal on every advance, as before the size gate existed: these
        // tests assert seal MECHANICS on datasets far under any real target.
        seal_target_bytes: Some(0),
        max_live_segments: None,
    };

    let tmp = tempfile::tempdir().unwrap();
    let cache_dir = tmp.path().to_path_buf();
    let ctx = reduce_ctx(&persistence, &cache_dir);

    // Read ONLY the coarsest resolution. This must build 1h -> 6h -> 1d.
    let daily = daily_max(&ctx, config).await.unwrap();
    assert_eq!(daily.len(), 3, "3 daily buckets");

    // Every level's res dir must exist with a manifest + hot file.
    let manifests = walk_find(&cache_dir, &|n| n == "manifest.json");
    let mut res_secs: Vec<u64> = manifests
        .iter()
        .filter_map(|p| {
            p.parent()
                .and_then(|d| d.file_name())
                .and_then(|n| n.to_str())
                .and_then(|n| n.strip_prefix("res"))
                .and_then(|s| s.parse::<u64>().ok())
        })
        .collect();
    res_secs.sort_unstable();
    assert_eq!(
        res_secs,
        vec![3600, 21600, 86400],
        "cascade must materialize the 1h, 6h and 1d levels on disk"
    );
    let hots = walk_find(&cache_dir, &|n| n == "hot.parquet");
    assert_eq!(hots.len(), 3, "each level recomputes its own hot window");

    // The finest level aggregates the sources (source_digest == None, and
    // `sources` names their content); each coarser level records the finer
    // manifest digest it folded instead.
    for m_path in &manifests {
        let res_dir = m_path.parent().unwrap();
        let secs: u64 = res_dir
            .file_name()
            .and_then(|n| n.to_str())
            .and_then(|n| n.strip_prefix("res"))
            .and_then(|s| s.parse().ok())
            .unwrap();
        let m = crate::partial_aggregate_cache::read_segment_manifest(res_dir)
            .unwrap()
            .unwrap();
        if secs == 3600 {
            assert!(
                m.source_digest.is_none(),
                "finest level aggregates sources, not a finer level"
            );
            assert!(
                !m.sources.is_empty(),
                "finest level tracks the content of its live source versions"
            );
        } else {
            assert!(
                m.source_digest.is_some(),
                "coarse level {secs}s must record the finer digest it folded"
            );
        }
    }
}

#[test]
fn recording_distinguishes_each_fold_on_cold_warm_and_appended_reads() {
    use utilities::sprintr::{Argument, Logger, Message, Renderer, span};

    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    let persistence = tinyfs::MemoryPersistence::default();
    let fs = rt.block_on(tinyfs::FS::new(persistence.clone())).unwrap();
    rt.block_on(async {
        _ = fs
            .root()
            .await
            .unwrap()
            .create_dir_path("/ingest")
            .await
            .unwrap();
        append_day_series(&fs, "/ingest/weather.csv", 1).await;
    });
    let cache = tempfile::tempdir().unwrap();
    let mut config = lateness_config(Some("1d"));
    config.resolutions = vec!["1h".into(), "6h".into(), "1d".into()];
    let mut logger = Logger::new(Vec::new());
    logger.start().unwrap();
    logger.with_default(|| {
        let read = || {
            span!("read daily").in_scope(|| {
                rt.block_on(async {
                    daily_max(&reduce_ctx(&persistence, cache.path()), config.clone())
                        .await
                        .unwrap()
                })
            })
        };
        let cold = read();
        assert_eq!(read(), cold);
        rt.block_on(append_day_series(&fs, "/ingest/weather.csv", 2));
        assert_eq!(read().len(), 2);
    });

    let mut reader = Renderer::default();
    let mut decisions = Vec::new();
    let mut operations = std::collections::HashSet::new();
    for event in serde_json::Deserializer::from_slice(&logger.into_inner()).into_iter::<Message>() {
        let event = event.unwrap();
        _ = reader.render(&event).unwrap();
        let statement = reader.statement(event.attrs["log.statement"]).unwrap();
        let field = |key: &str| {
            statement.refs.iter().find_map(|refs| {
                refs.get(key)
                    .map(|binding| event.args[binding.argument].clone())
            })
        };
        if let Some(Argument::String(decision)) = field("watertown.rollup.decision") {
            assert!(operations.insert(event.context["watertown.operation"].entity.clone()));
            decisions.push((
                field("watertown.rollup.resolution_seconds"),
                field("watertown.rollup.finer_resolution_seconds"),
                decision,
            ));
        }
    }
    let level = |secs| Some(Argument::Unsigned(secs));
    let mut expected = Vec::new();
    for (source, fold) in [
        ("rebuild", "rebuild"),
        ("reuse", "reuse"),
        ("incremental", "advance"),
    ] {
        expected.extend([
            (level(3600), None, source.to_owned()),
            (level(21600), level(3600), fold.to_owned()),
            (level(86400), level(21600), fold.to_owned()),
        ]);
    }
    assert_eq!(decisions, expected);
}

fn range(min_us: i64, max_us: i64) -> crate::partial_aggregate_cache::SourceRange {
    crate::partial_aggregate_cache::SourceRange { min_us, max_us }
}

fn source_map(
    entries: &[(&str, crate::partial_aggregate_cache::SourceRange)],
) -> std::collections::BTreeMap<String, crate::partial_aggregate_cache::SourceRange> {
    entries
        .iter()
        .map(|(k, r)| ((*k).to_string(), *r))
        .collect()
}

/// The dirty point is driven by the SYMMETRIC difference of the source sets.
/// A version that DISAPPEARED -- collapsed away or deleted -- invalidates the
/// buckets it fed just as surely as a new one does, so keying only on
/// additions would serve output still containing its rows.
#[test]
fn test_dirty_lo_us_covers_both_directions() {
    let a = range(1_000, 2_000);
    let b = range(5_000, 6_000);
    let c = range(9_000, 9_500);

    let before = source_map(&[("a", a), ("b", b)]);

    assert_eq!(
        dirty_lo_us(&before, &before),
        None,
        "unchanged: no dirty range"
    );

    // Pure append: only the new version's span is dirty.
    let appended = source_map(&[("a", a), ("b", b), ("c", c)]);
    assert_eq!(dirty_lo_us(&before, &appended), Some(9_000));

    // Removal: the vanished version's span is dirty even though nothing
    // was added.
    let removed = source_map(&[("a", a)]);
    assert_eq!(dirty_lo_us(&before, &removed), Some(5_000));

    // A collapse -- several versions replaced by one merged version with the
    // same content -- is dirty over the whole span it replaces, and no
    // further back.
    let collapsed = source_map(&[("merged", range(1_000, 6_000))]);
    assert_eq!(dirty_lo_us(&before, &collapsed), Some(1_000));

    // A version with no recorded range makes the dirty range unbounded, so
    // the build reads everything rather than pruning something it cannot
    // prove is unaffected.
    let unknown = source_map(&[
        ("a", a),
        ("b", b),
        ("c", crate::partial_aggregate_cache::SourceRange::UNKNOWN),
    ]);
    assert_eq!(dirty_lo_us(&before, &unknown), None);
}

/// Late data unseals: segments covering the dirty point are dropped and the
/// watermark falls back to the bottom of the oldest one dropped, so the
/// ordinary seal path recomputes those buckets from source.
#[test]
fn test_unseal_from_drops_segments_covering_the_dirty_point() {
    let seg = |name: &str, lo: Option<i64>, hi: i64| crate::partial_aggregate_cache::Segment {
        name: name.to_string(),
        lo_secs: lo,
        hi_secs: hi,
        digest: "d".to_string(),
        bytes: 100,
    };
    let base = crate::partial_aggregate_cache::SegmentManifest {
        format: crate::partial_aggregate_cache::SEALED_FORMAT.to_string(),
        sealed_hi_secs: Some(300),
        segments: vec![
            seg("seg-0", None, 100),
            seg("seg-1", Some(100), 200),
            seg("seg-2", Some(200), 300),
        ],
        hot_bytes: 7,
        ..Default::default()
    };
    let dir = std::path::Path::new("/tmp/unused");

    // Dirty above the watermark: nothing sealed is affected.
    let mut m = base.clone();
    assert!(unseal_from(&mut m, Some(400), dir).unwrap().is_empty());
    assert_eq!(m.segments.len(), 3);
    assert_eq!(m.sealed_hi_secs, Some(300));

    // Dirty inside the middle segment: it and everything after it are
    // dropped, and the watermark falls to that segment's bottom -- not to
    // the dirty point, because a segment is dropped whole.
    let mut m = base.clone();
    let dropped = unseal_from(&mut m, Some(150), dir).unwrap();
    assert_eq!(dropped.len(), 2, "seg-1 and seg-2");
    assert_eq!(m.segments.len(), 1);
    assert_eq!(m.sealed_hi_secs, Some(100));
    assert_eq!(m.hot_bytes, 207, "unsealed bytes are hot again");

    // An unbounded dirty range unseals everything.
    let mut m = base.clone();
    let dropped = unseal_from(&mut m, None, dir).unwrap();
    assert_eq!(dropped.len(), 3);
    assert!(m.segments.is_empty());
    assert_eq!(m.sealed_hi_secs, None);

    // A watermark advanced over an empty span records no segment file. The
    // watermark must still fall back to the dirty point, or the buckets
    // between them would be neither sealed nor recomputed -- silently lost.
    let mut m = crate::partial_aggregate_cache::SegmentManifest {
        sealed_hi_secs: Some(500),
        segments: vec![seg("seg-0", None, 100)],
        ..Default::default()
    };
    let dropped = unseal_from(&mut m, Some(300), dir).unwrap();
    assert!(dropped.is_empty(), "no segment covers [300, 500)");
    assert_eq!(m.sealed_hi_secs, Some(300));

    // The watermark this produces is exactly the dirty point, so the dirty
    // point MUST already be bucket-aligned -- see `floor_secs_to_bucket` and
    // the caller. An unaligned one would leave the bucket containing it in
    // neither a segment (they stop at the aligned edge below) nor the hot
    // window (it starts strictly at or above the watermark, because the read
    // filters on a bucket START), dropping that bucket and the very rows
    // that made it dirty.
    let interval = Duration::from_secs(100);
    let mut m = crate::partial_aggregate_cache::SegmentManifest {
        sealed_hi_secs: Some(500),
        segments: vec![seg("seg-0", None, 100)],
        ..Default::default()
    };
    let unaligned = 350;
    let _ = unseal_from(&mut m, Some(floor_secs_to_bucket(unaligned, interval)), dir).unwrap();
    assert_eq!(
        m.sealed_hi_secs,
        Some(300),
        "the watermark must fall to the START of the bucket holding the \
         dirty point, not to the dirty point itself"
    );
}

/// Watermarks are bucket boundaries; flooring must round toward -inf so it
/// holds for pre-epoch times too.
#[test]
fn test_floor_secs_to_bucket_rounds_down() {
    let hour = Duration::from_secs(3600);
    assert_eq!(floor_secs_to_bucket(3600, hour), 3600, "already aligned");
    assert_eq!(floor_secs_to_bucket(3601, hour), 3600);
    assert_eq!(floor_secs_to_bucket(7199, hour), 3600);
    // Pre-epoch: -1s is in the bucket starting at -3600, not at 0.
    assert_eq!(floor_secs_to_bucket(-1, hour), -3600);
    assert_eq!(floor_secs_to_bucket(-3600, hour), -3600);
    // A zero interval cannot divide; pass the value through rather than panic.
    assert_eq!(floor_secs_to_bucket(42, Duration::from_secs(0)), 42);
}

/// Phase 3: non-nesting resolution sets are rejected so cascaded rollups can
/// never silently miscompute a straddling bucket.
#[test]
fn test_non_nesting_resolutions_rejected() {
    // 90m is not an integer multiple of 60m, and 60m does not divide 90m.
    let err = parse_nesting_resolutions(&["1h".to_string(), "90m".to_string()]);
    assert!(err.is_err(), "non-nesting resolutions must be rejected");

    // Nesting sets are accepted and returned finest-first.
    let ok =
        parse_nesting_resolutions(&["1d".to_string(), "1h".to_string(), "6h".to_string()]).unwrap();
    assert_eq!(ok.first().copied(), Some(Duration::from_secs(3600)));
}

#[tokio::test]
async fn test_rollup_replacement_invalidates_cached_aggregates() {
    use crate::factory::test_support::create_file_with_type;
    use arrow::array::Int64Array;
    use tinyfs::QueryableFile;

    let persistence = tinyfs::MemoryPersistence::default();
    let fs = tinyfs::FS::new(persistence.clone()).await.unwrap();
    let cache = tempfile::tempdir().unwrap();
    let mut config = cfg_with_aggs(vec![
        agg(AggregationType::Count, &["*"]),
        agg(AggregationType::Sum, &["temperature"]),
    ]);
    config.in_pattern = crate::Url::parse("csv:///readings.csv").unwrap();
    config.allowed_lateness = Some("0s".into());
    config.output_aliases = Some(HashMap::from([
        ("timestamp.count".into(), "views".into()),
        ("temperature.sum".into(), "total".into()),
    ]));

    async fn reduce(
        persistence: tinyfs::MemoryPersistence,
        config: &TemporalReduceConfig,
        cache_dir: Option<&std::path::Path>,
    ) -> Vec<(i64, i64, f64)> {
        let session = Arc::new(datafusion::prelude::SessionContext::new());
        _ = crate::register_tinyfs_object_store(&session, persistence.clone()).unwrap();
        let mut context = crate::ProviderContext::new(session.clone(), Arc::new(persistence));
        if let Some(cache_dir) = cache_dir {
            context = context.with_cache_dir(cache_dir.to_path_buf());
        }
        let file = TemporalReduceSqlFile::new_direct(
            config.clone(),
            Duration::from_secs(86400),
            config.in_pattern.path().to_owned(),
            config.in_pattern.to_string(),
            test_context(&context, FileID::root()),
        );
        let table = file
            .as_table_provider(FileID::root(), &context)
            .await
            .unwrap();
        _ = session.register_table("reduced", table).unwrap();
        let batches = session
            .sql(
                "SELECT CAST(date_part('epoch', timestamp) AS BIGINT) AS t, views, total \
                 FROM reduced ORDER BY t",
            )
            .await
            .unwrap()
            .collect()
            .await
            .unwrap();
        let mut rows = Vec::new();
        for batch in batches {
            let timestamps = batch
                .column(0)
                .as_any()
                .downcast_ref::<Int64Array>()
                .unwrap();
            let counts = batch
                .column(1)
                .as_any()
                .downcast_ref::<Int64Array>()
                .unwrap();
            let sums = batch
                .column(2)
                .as_any()
                .downcast_ref::<Float64Array>()
                .unwrap();
            for row in 0..batch.num_rows() {
                rows.push((timestamps.value(row), counts.value(row), sums.value(row)));
            }
        }
        rows
    }

    for (contents, expected) in [
        (
            "1970-01-02T00:00:00,10.0\n1970-01-02T01:00:00,20.0\n1970-01-05T00:00:00,50.0\n",
            vec![(86400, 2, 30.0), (345600, 1, 50.0)],
        ),
        (
            "1970-01-01T00:00:00,7.0\n1970-01-02T00:00:00,11.0\n1970-01-07T00:00:00,70.0\n",
            vec![(0, 1, 7.0), (86400, 1, 11.0), (518400, 1, 70.0)],
        ),
        ("1970-01-02T00:00:00,3.0\n", vec![(86400, 1, 3.0)]),
    ] {
        _ = create_file_with_type(
            &fs,
            "/readings.csv",
            format!("timestamp,temperature\n{contents}").into_bytes(),
            EntryType::FilePhysicalVersion,
        )
        .await
        .unwrap();
        assert_eq!(
            reduce(persistence.clone(), &config, Some(cache.path())).await,
            expected,
            "replacement must invalidate corrected, removed, and backfilled buckets"
        );
        assert_eq!(
            reduce(persistence.clone(), &config, None).await,
            expected,
            "cache availability must not change query membership"
        );
    }
}

/// A FilePhysicalSeries source appends disjoint deltas, so a later version
/// carrying EARLIER timestamps (late / out-of-order data, e.g. a collector
/// flushing a buffered sample after a newer one) must merge correctly rather
/// than being refused. The overlap guard applies only to non-series sources;
/// series versions are disjoint deltas and the GROUP BY time_bucket merge is
/// order-independent.
#[tokio::test]
async fn test_rollup_series_tolerates_late_data() {
    let _ = env_logger::try_init();

    let persistence = tinyfs::MemoryPersistence::default();
    let fs = tinyfs::FS::new(persistence.clone())
        .await
        .expect("create FS");

    // Each appended version is a self-contained CSV (header + that day's
    // hourly rows); the format cache parses every series version
    // independently, so the deltas stay disjoint by timestamp.
    async fn append_day(root: &tinyfs::WD, path: &str, day: u32) {
        use tokio::io::AsyncWriteExt;
        let mut csv_data = String::from("timestamp,temperature\n");
        for hour in 0..24u32 {
            let ts = format!("1970-01-{:02}T{:02}:00:00", day, hour);
            // Encode the day into the value so per-day aggregates differ.
            let temp = 20.5 + hour as f64 + day as f64 * 100.0;
            csv_data.push_str(&format!("{},{}\n", ts, temp));
        }
        let mut w = root
            .async_writer_path_with_type(path, EntryType::FilePhysicalSeries)
            .await
            .unwrap();
        w.write_all(csv_data.as_bytes()).await.unwrap();
        w.flush().await.unwrap();
        w.shutdown().await.unwrap();
    }

    {
        let root = fs.root().await.unwrap();
        _ = root.create_dir_path("/ingest").await.unwrap();
        // Version 1: day 2. Version 2: day 1 -- earlier timestamps arriving
        // after a newer bucket was already sealed in version 1.
        append_day(&root, "/ingest/weather.csv", 2).await;
        append_day(&root, "/ingest/weather.csv", 1).await;
    }

    let config = TemporalReduceConfig {
        in_pattern: crate::Url::parse("csv:///ingest/weather.csv").unwrap(),
        out_pattern: "weather".to_string(),
        time_column: "timestamp".to_string(),
        group_by: Vec::new(),
        resolutions: vec!["1d".to_string()],
        aggregations: vec![
            agg(AggregationType::Avg, &["temperature"]),
            agg(AggregationType::Min, &["temperature"]),
            agg(AggregationType::Max, &["temperature"]),
        ],
        output_aliases: None,
        transforms: None,
        allowed_lateness: None,
        // Seal on every advance, as before the size gate existed: these
        // tests assert seal MECHANICS on datasets far under any real target.
        seal_target_bytes: Some(0),
        max_live_segments: None,
    };

    let tmp = tempfile::tempdir().unwrap();
    let cache_dir = tmp.path().to_path_buf();

    let session = Arc::new(datafusion::prelude::SessionContext::new());
    let _ = crate::register_tinyfs_object_store(&session, persistence.clone())
        .expect("register object store");
    let provider_context = crate::ProviderContext::new(session, Arc::new(persistence.clone()))
        .with_cache_dir(cache_dir.clone());

    let context = test_context(&provider_context, FileID::root());
    let temporal_dir = TemporalReduceDirectory::new(config, context).unwrap();
    let temporal_handle = temporal_dir.create_handle();

    let weather_node = temporal_handle.get("weather").await.unwrap().unwrap();
    let NodeType::Directory(weather_dir) = &weather_node.node_type else {
        panic!("expected directory");
    };
    let daily_node = weather_dir.get("res=1d.series").await.unwrap().unwrap();
    let file_id = daily_node.id;
    let NodeType::File(file_handle) = &daily_node.node_type else {
        panic!("expected file node");
    };
    let file_arc = file_handle.get_file().await;
    let file_guard = file_arc.lock().await;
    let queryable = file_guard.as_queryable().expect("queryable");
    let table_provider = queryable
        .as_table_provider(file_id, &provider_context)
        .await
        .expect("late series data must merge, not error");
    drop(file_guard);

    let ctx = &provider_context.datafusion_session;
    _ = ctx.register_table("reduced", table_provider).unwrap();
    let batches = ctx
        .sql(
            "SELECT \"temperature.avg\", \"temperature.min\", \"temperature.max\" \
             FROM reduced ORDER BY timestamp",
        )
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();

    let mut rows = Vec::new();
    for b in &batches {
        let col = |name: &str| {
            b.column_by_name(name)
                .unwrap()
                .as_any()
                .downcast_ref::<Float64Array>()
                .unwrap()
                .clone()
        };
        let avg = col("temperature.avg");
        let min = col("temperature.min");
        let max = col("temperature.max");
        for i in 0..b.num_rows() {
            rows.push((avg.value(i), min.value(i), max.value(i)));
        }
    }

    // hours 0..23 -> mean hour 11.5, so avg = 120.5 + day*100 here is
    // 20.5 + 11.5 + day*100. Day 1 sorts first despite arriving last.
    assert_eq!(rows.len(), 2, "expected two daily buckets, got {:?}", rows);
    let approx = |a: f64, b: f64| (a - b).abs() < 1e-9;
    assert!(
        approx(rows[0].0, 132.0) && approx(rows[0].1, 120.5) && approx(rows[0].2, 143.5),
        "day 1 (late-arriving) aggregates wrong: {:?}",
        rows[0]
    );
    assert!(
        approx(rows[1].0, 232.0) && approx(rows[1].1, 220.5) && approx(rows[1].2, 243.5),
        "day 2 aggregates wrong: {:?}",
        rows[1]
    );
}

/// Merged-output cache across the three shapes of a rebuild: seed, APPEND a
/// newer version, and BACKFILL one older than everything already built.
///
/// The backfill is the point. It was a hard error suggesting `--rebuild`
/// until segments were keyed by the bucket range they cover; now the
/// segments holding the backfilled buckets are unsealed and recomputed, and
/// the output is simply correct.
#[tokio::test]
async fn test_merged_cache_incremental_splice_append_and_backfill() {
    let _ = env_logger::try_init();

    let persistence = tinyfs::MemoryPersistence::default();
    let fs = tinyfs::FS::new(persistence.clone())
        .await
        .expect("create FS");

    async fn append_day(root: &tinyfs::WD, path: &str, day: u32) {
        use tokio::io::AsyncWriteExt;
        let mut csv = String::from("timestamp,temperature\n");
        for hour in 0..24u32 {
            let ts = format!("1970-01-{:02}T{:02}:00:00", day, hour);
            let temp = 20.5 + hour as f64 + day as f64 * 100.0;
            csv.push_str(&format!("{},{}\n", ts, temp));
        }
        let mut w = root
            .async_writer_path_with_type(path, EntryType::FilePhysicalSeries)
            .await
            .unwrap();
        w.write_all(csv.as_bytes()).await.unwrap();
        w.flush().await.unwrap();
        w.shutdown().await.unwrap();
    }

    {
        let root = fs.root().await.unwrap();
        _ = root.create_dir_path("/ingest").await.unwrap();
        // Version 1: day 2.
        append_day(&root, "/ingest/weather.csv", 2).await;
    }

    let config = || TemporalReduceConfig {
        in_pattern: crate::Url::parse("csv:///ingest/weather.csv").unwrap(),
        out_pattern: "weather".to_string(),
        time_column: "timestamp".to_string(),
        group_by: Vec::new(),
        resolutions: vec!["1d".to_string()],
        aggregations: vec![
            agg(AggregationType::Avg, &["temperature"]),
            agg(AggregationType::Min, &["temperature"]),
            agg(AggregationType::Max, &["temperature"]),
        ],
        output_aliases: None,
        transforms: None,
        allowed_lateness: None,
        // Seal on every advance, as before the size gate existed: these
        // tests assert seal MECHANICS on datasets far under any real target.
        seal_target_bytes: Some(0),
        max_live_segments: None,
    };

    let make_ctx = |cache: Option<std::path::PathBuf>| {
        let session = Arc::new(datafusion::prelude::SessionContext::new());
        let _ = crate::register_tinyfs_object_store(&session, persistence.clone())
            .expect("register object store");
        let ctx = crate::ProviderContext::new(session, Arc::new(persistence.clone()));
        match cache {
            Some(dir) => ctx.with_cache_dir(dir),
            None => ctx,
        }
    };

    async fn collect_daily(
        provider_context: &crate::ProviderContext,
        config: TemporalReduceConfig,
    ) -> (Vec<(f64, f64, f64)>, Option<tinyfs::ExportHint>) {
        let context = test_context(provider_context, FileID::root());
        let temporal_dir = TemporalReduceDirectory::new(config, context).unwrap();
        let temporal_handle = temporal_dir.create_handle();
        let weather_node = temporal_handle.get("weather").await.unwrap().unwrap();
        let NodeType::Directory(weather_dir) = &weather_node.node_type else {
            panic!("expected directory");
        };
        let daily_node = weather_dir.get("res=1d.series").await.unwrap().unwrap();
        let file_id = daily_node.id;
        let NodeType::File(file_handle) = &daily_node.node_type else {
            panic!("expected file node");
        };
        let file_arc = file_handle.get_file().await;
        let file_guard = file_arc.lock().await;
        let queryable = file_guard.as_queryable().expect("queryable");
        let table_provider = queryable
            .as_table_provider(file_id, provider_context)
            .await
            .expect("table provider");
        drop(file_guard);
        let hint = provider_context.get_export_hint(&file_id);
        let ctx = &provider_context.datafusion_session;
        _ = ctx.register_table("reduced", table_provider).unwrap();
        let batches = ctx
            .sql(
                "SELECT \"temperature.avg\", \"temperature.min\", \"temperature.max\" \
                 FROM reduced ORDER BY timestamp",
            )
            .await
            .unwrap()
            .collect()
            .await
            .unwrap();
        let mut rows = Vec::new();
        for b in &batches {
            let col = |name: &str| {
                b.column_by_name(name)
                    .unwrap()
                    .as_any()
                    .downcast_ref::<Float64Array>()
                    .unwrap()
                    .clone()
            };
            let avg = col("temperature.avg");
            let min = col("temperature.min");
            let max = col("temperature.max");
            for i in 0..b.num_rows() {
                rows.push((avg.value(i), min.value(i), max.value(i)));
            }
        }
        (rows, hint)
    }

    let tmp = tempfile::tempdir().unwrap();
    let cache_dir = tmp.path().to_path_buf();
    let approx = |a: f64, b: f64| (a - b).abs() < 1e-9;

    // Build 1: only day 2 -> seeds the merged cache.
    let (rows1, hint1) = collect_daily(&make_ctx(Some(cache_dir.clone())), config()).await;
    assert_eq!(rows1.len(), 1, "one daily bucket after build 1");
    assert!(approx(rows1[0].0, 232.0), "day2 avg wrong: {:?}", rows1);
    // First build is a cache miss, so the export does a full deterministic write.
    let hint1 = hint1.expect("build 1 publishes an export hint");
    assert_eq!(
        hint1.change,
        tinyfs::ExportChange::Everything,
        "build 1 is a full rebuild"
    );

    // Build 2 (APPEND): add day 3 -> splice cached day2 prefix + fresh day3.
    {
        let root = fs.root().await.unwrap();
        append_day(&root, "/ingest/weather.csv", 3).await;
    }
    let (rows2, hint2) = collect_daily(&make_ctx(Some(cache_dir.clone())), config()).await;
    assert_eq!(
        rows2.len(),
        2,
        "append splice: two buckets, got {:?}",
        rows2
    );
    assert!(
        approx(rows2[0].0, 232.0) && approx(rows2[1].0, 332.0),
        "append splice values wrong: {:?}",
        rows2
    );
    // Append splice changes buckets from day 3 onward and publishes a new digest.
    let hint2 = hint2.expect("build 2 publishes an export hint");
    assert_ne!(
        hint1.digest, hint2.digest,
        "append changes the merged digest"
    );
    // The bounded change is derived from the event-time range tlogfs records on
    // each source version. MemoryPersistence records none, so every version
    // reports an unknown range and the dirty range is the whole axis -- the
    // export rewrites everything. Correct, merely unoptimized; `dirty_lo_us`
    // is unit-tested directly on known ranges. What matters here is that the
    // unknown case degrades to MORE work, never to stale output.
    assert!(
        hint2.change == tinyfs::ExportChange::Everything,
        "sources with no recorded event range must widen the dirty range, \
         not narrow it: {:?}",
        hint2.change
    );

    // Build 3 (BACKFILL): add day 1, older than everything already built and
    // potentially below the sealed watermark. This used to be a hard error
    // demanding --rebuild, because segments were keyed by the source versions
    // that produced them and there was no way to find which held day 1.
    // Segments are keyed by bucket range now, so the affected ones are simply
    // unsealed and recomputed.
    {
        let root = fs.root().await.unwrap();
        append_day(&root, "/ingest/weather.csv", 1).await;
    }
    let (rows3, hint3) = collect_daily(&make_ctx(Some(cache_dir.clone())), config()).await;
    assert_eq!(rows3.len(), 3, "backfill adds a bucket, got {:?}", rows3);
    assert!(
        approx(rows3[0].0, 132.0) && approx(rows3[1].0, 232.0) && approx(rows3[2].0, 332.0),
        "backfill values wrong (a double-count would inflate these): {:?}",
        rows3
    );
    let hint3 = hint3.expect("build 3 publishes an export hint");
    assert_ne!(hint2.digest, hint3.digest, "backfill changes the digest");
}

/// Regression: partials are shared by every resolution, so when a later
/// build appends a source version the FIRST resolution read writes the new
/// shared partial. A coarser resolution read afterward must still reflect
/// the appended data. Before the coverage-based freshness check, the coarser
/// resolution saw no partial written by its own invocation and served a
/// stale merged cache, freezing coarse charts while the finest stayed fresh.
#[tokio::test]
async fn test_merged_cache_coarse_resolution_reflects_sibling_append() {
    let _ = env_logger::try_init();

    let persistence = tinyfs::MemoryPersistence::default();
    let fs = tinyfs::FS::new(persistence.clone())
        .await
        .expect("create FS");

    async fn append_day(root: &tinyfs::WD, path: &str, day: u32) {
        use tokio::io::AsyncWriteExt;
        let mut csv = String::from("timestamp,temperature\n");
        for hour in 0..24u32 {
            let ts = format!("1970-01-{:02}T{:02}:00:00", day, hour);
            let temp = 20.5 + hour as f64 + day as f64 * 100.0;
            csv.push_str(&format!("{},{}\n", ts, temp));
        }
        let mut w = root
            .async_writer_path_with_type(path, EntryType::FilePhysicalSeries)
            .await
            .unwrap();
        w.write_all(csv.as_bytes()).await.unwrap();
        w.flush().await.unwrap();
        w.shutdown().await.unwrap();
    }

    {
        let root = fs.root().await.unwrap();
        _ = root.create_dir_path("/ingest").await.unwrap();
        append_day(&root, "/ingest/weather.csv", 1).await;
    }

    let config = || TemporalReduceConfig {
        in_pattern: crate::Url::parse("csv:///ingest/weather.csv").unwrap(),
        out_pattern: "weather".to_string(),
        time_column: "timestamp".to_string(),
        group_by: Vec::new(),
        resolutions: vec!["1h".to_string(), "1d".to_string()],
        aggregations: vec![agg(AggregationType::Max, &["temperature"])],
        output_aliases: None,
        transforms: None,
        allowed_lateness: None,
        // Seal on every advance, as before the size gate existed: these
        // tests assert seal MECHANICS on datasets far under any real target.
        seal_target_bytes: Some(0),
        max_live_segments: None,
    };

    let make_ctx = |cache: std::path::PathBuf| {
        let session = Arc::new(datafusion::prelude::SessionContext::new());
        let _ = crate::register_tinyfs_object_store(&session, persistence.clone())
            .expect("register object store");
        crate::ProviderContext::new(session, Arc::new(persistence.clone())).with_cache_dir(cache)
    };

    async fn collect_res(
        provider_context: &crate::ProviderContext,
        config: TemporalReduceConfig,
        res_file: &str,
    ) -> Vec<f64> {
        let context = test_context(provider_context, FileID::root());
        let temporal_dir = TemporalReduceDirectory::new(config, context).unwrap();
        let temporal_handle = temporal_dir.create_handle();
        let weather_node = temporal_handle.get("weather").await.unwrap().unwrap();
        let NodeType::Directory(weather_dir) = &weather_node.node_type else {
            panic!("expected directory");
        };
        let node = weather_dir.get(res_file).await.unwrap().unwrap();
        let file_id = node.id;
        let NodeType::File(file_handle) = &node.node_type else {
            panic!("expected file node");
        };
        let file_arc = file_handle.get_file().await;
        let file_guard = file_arc.lock().await;
        let queryable = file_guard.as_queryable().expect("queryable");
        let table_provider = queryable
            .as_table_provider(file_id, provider_context)
            .await
            .expect("table provider");
        drop(file_guard);
        let ctx = &provider_context.datafusion_session;
        let table = format!("t_{}", res_file.replace(['=', '.'], "_"));
        _ = ctx.register_table(&table, table_provider).unwrap();
        let batches = ctx
            .sql(&format!(
                "SELECT \"temperature.max\" FROM {} ORDER BY timestamp",
                table
            ))
            .await
            .unwrap()
            .collect()
            .await
            .unwrap();
        let mut rows = Vec::new();
        for b in &batches {
            let col = b
                .column_by_name("temperature.max")
                .unwrap()
                .as_any()
                .downcast_ref::<Float64Array>()
                .unwrap()
                .clone();
            for i in 0..b.num_rows() {
                rows.push(col.value(i));
            }
        }
        rows
    }

    let tmp = tempfile::tempdir().unwrap();
    let cache_dir = tmp.path().to_path_buf();

    // Build 1: seed BOTH resolutions' merged caches with day 1 only.
    let daily1 = collect_res(&make_ctx(cache_dir.clone()), config(), "res=1d.series").await;
    let hourly1 = collect_res(&make_ctx(cache_dir.clone()), config(), "res=1h.series").await;
    assert_eq!(daily1.len(), 1, "one daily bucket after build 1");
    assert_eq!(hourly1.len(), 24, "24 hourly buckets after build 1");

    // Append day 2 as a new source version.
    {
        let root = fs.root().await.unwrap();
        append_day(&root, "/ingest/weather.csv", 2).await;
    }

    // Build 2: read the FINEST resolution first. This writes the new shared
    // finest partial and refreshes only the 1h merged cache.
    let ctx2 = make_ctx(cache_dir.clone());
    let hourly2 = collect_res(&ctx2, config(), "res=1h.series").await;
    assert_eq!(hourly2.len(), 48, "48 hourly buckets after append");

    // The COARSE resolution is read next. Its own invocation writes no
    // partial, yet it must reflect the appended day 2.
    let daily2 = collect_res(&ctx2, config(), "res=1d.series").await;
    assert_eq!(
        daily2.len(),
        2,
        "coarse resolution must reflect the sibling-written append, got {:?}",
        daily2
    );
    let approx = |a: f64, b: f64| (a - b).abs() < 1e-9;
    assert!(
        approx(daily2[0], 143.5) && approx(daily2[1], 243.5),
        "coarse daily max wrong after append: {:?}",
        daily2
    );
}

// ---- Phase 2 segment / allowed_lateness tests ---------------------

async fn append_day_series(fs: &tinyfs::FS, path: &str, day: u32) {
    write_day_series(fs, path, day, false).await;
}

async fn write_day_series(fs: &tinyfs::FS, path: &str, day: u32, indexed: bool) {
    use tokio::io::AsyncWriteExt;
    let root = fs.root().await.unwrap();
    let mut csv = String::from("timestamp,temperature\n");
    for hour in 0..24u32 {
        let ts = format!("1970-01-{:02}T{:02}:00:00", day, hour);
        let temp = 20.5 + hour as f64 + day as f64 * 100.0;
        csv.push_str(&format!("{},{}\n", ts, temp));
    }
    let mut w = root
        .async_writer_path_with_type(path, EntryType::FilePhysicalSeries)
        .await
        .unwrap();
    w.write_all(csv.as_bytes()).await.unwrap();
    w.flush().await.unwrap();
    if indexed {
        let start = i64::from(day - 1) * 86_400;
        w.set_temporal_metadata(
            start * 1_000_000,
            (start + 23 * 3600) * 1_000_000,
            "timestamp".into(),
        );
    }
    w.shutdown().await.unwrap();
}

fn lateness_config(lateness: Option<&str>) -> TemporalReduceConfig {
    TemporalReduceConfig {
        in_pattern: crate::Url::parse("csv:///ingest/weather.csv").unwrap(),
        out_pattern: "weather".to_string(),
        time_column: "timestamp".to_string(),
        group_by: Vec::new(),
        resolutions: vec!["1d".to_string()],
        // Max ALONE is invariant under both double-counting and dropping a
        // duplicate: max(x, x) == x. It cannot distinguish "every row was
        // read once" from "the sealed window was summed twice", which is
        // exactly how the original double-count survived review (see
        // testsuite 733, where the blind statistic was avg). Sum is carried
        // alongside it so these tests can assert a total.
        aggregations: vec![
            agg(AggregationType::Max, &["temperature"]),
            agg(AggregationType::Sum, &["temperature"]),
        ],
        output_aliases: None,
        transforms: None,
        allowed_lateness: lateness.map(str::to_string),
        // Seal on every advance, as before the size gate existed: these
        // tests assert seal MECHANICS on datasets far under any real target.
        seal_target_bytes: Some(0),
        max_live_segments: None,
    }
}

fn reduce_ctx(
    persistence: &tinyfs::MemoryPersistence,
    cache_dir: &std::path::Path,
) -> crate::ProviderContext {
    let session = Arc::new(datafusion::prelude::SessionContext::new());
    let _ = crate::register_tinyfs_object_store(&session, persistence.clone())
        .expect("register object store");
    crate::ProviderContext::new(session, Arc::new(persistence.clone()))
        .with_cache_dir(cache_dir.to_path_buf())
}

async fn daily_max(
    provider_context: &crate::ProviderContext,
    config: TemporalReduceConfig,
) -> Result<Vec<f64>, String> {
    let context = test_context(provider_context, FileID::root());
    let temporal_dir = TemporalReduceDirectory::new(config, context).unwrap();
    let temporal_handle = temporal_dir.create_handle();
    let weather_node = temporal_handle.get("weather").await.unwrap().unwrap();
    let NodeType::Directory(weather_dir) = &weather_node.node_type else {
        panic!("expected directory");
    };
    let daily_node = weather_dir.get("res=1d.series").await.unwrap().unwrap();
    let file_id = daily_node.id;
    let NodeType::File(file_handle) = &daily_node.node_type else {
        panic!("expected file node");
    };
    let file_arc = file_handle.get_file().await;
    let file_guard = file_arc.lock().await;
    let queryable = file_guard.as_queryable().expect("queryable");
    let table_provider = match queryable.as_table_provider(file_id, provider_context).await {
        Ok(p) => p,
        Err(e) => return Err(e.to_string()),
    };
    drop(file_guard);
    let ctx = &provider_context.datafusion_session;
    _ = ctx.register_table("reduced", table_provider).unwrap();
    let batches = ctx
        .sql("SELECT \"temperature.max\" FROM reduced ORDER BY timestamp")
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();
    let mut rows = Vec::new();
    for b in &batches {
        let col = b
            .column_by_name("temperature.max")
            .unwrap()
            .as_any()
            .downcast_ref::<Float64Array>()
            .unwrap()
            .clone();
        for i in 0..b.num_rows() {
            rows.push(col.value(i));
        }
    }
    _ = ctx.deregister_table("reduced").unwrap();
    Ok(rows)
}

/// Each day appended by [`append_day_series`] holds 24 hourly rows of
/// `20.5 + hour + day * 100`, so its total is `768 + 2400 * day`. A rollup
/// that counted the day twice would report double this; one that dropped a
/// segment would report less. Unlike the daily max, this moves.
fn expected_day_sum(day: u32) -> f64 {
    768.0 + 2400.0 * f64::from(day)
}

/// Like [`daily_max`] but reads an arbitrary output column, for aggregations
/// other than Max (e.g. verifying `temperature.avg` reconstructs at read).
async fn daily_max_col(
    provider_context: &crate::ProviderContext,
    config: TemporalReduceConfig,
    column: &str,
) -> Result<Vec<f64>, String> {
    let context = test_context(provider_context, FileID::root());
    let temporal_dir = TemporalReduceDirectory::new(config, context).unwrap();
    let temporal_handle = temporal_dir.create_handle();
    let weather_node = temporal_handle.get("weather").await.unwrap().unwrap();
    let NodeType::Directory(weather_dir) = &weather_node.node_type else {
        panic!("expected directory");
    };
    let daily_node = weather_dir.get("res=1d.series").await.unwrap().unwrap();
    let file_id = daily_node.id;
    let NodeType::File(file_handle) = &daily_node.node_type else {
        panic!("expected file node");
    };
    let file_arc = file_handle.get_file().await;
    let file_guard = file_arc.lock().await;
    let queryable = file_guard.as_queryable().expect("queryable");
    let table_provider = match queryable.as_table_provider(file_id, provider_context).await {
        Ok(p) => p,
        Err(e) => return Err(e.to_string()),
    };
    drop(file_guard);
    let ctx = &provider_context.datafusion_session;
    _ = ctx.register_table("reduced", table_provider).unwrap();
    let batches = ctx
        .sql(&format!(
            "SELECT \"{column}\" FROM reduced ORDER BY timestamp"
        ))
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();
    let mut rows = Vec::new();
    for b in &batches {
        let col = b
            .column_by_name(column)
            .unwrap()
            .as_any()
            .downcast_ref::<Float64Array>()
            .unwrap()
            .clone();
        for i in 0..b.num_rows() {
            rows.push(col.value(i));
        }
    }
    _ = ctx.deregister_table("reduced").unwrap();
    Ok(rows)
}

#[tokio::test]
async fn otel_backfill_pivots_within_each_file_before_reducing() {
    use tokio::io::AsyncWriteExt;

    async fn append(
        root: &tinyfs::WD,
        path: &str,
        day: i64,
        received_day: Option<i64>,
        observations: &[(&str, f64)],
    ) {
        let mut writer = root
            .async_writer_path_with_type(path, EntryType::FilePhysicalSeries)
            .await
            .unwrap();
        let line = if observations.is_empty() {
            writer
                .set_logical_attributes(tinyfs::LogicalAttributes::otlp_empty())
                .unwrap();
            serde_json::json!({"resourceMetrics":[]})
        } else {
            let us = day * 86_400_000_000;
            let (field, unit, indexed_us) = match received_day {
                Some(d) => ("received_at", "microseconds", d * 86_400_000_000),
                None => ("timeUnixNano", "nanoseconds", us),
            };
            writer.set_temporal_metadata(indexed_us, indexed_us, field.to_owned());
            writer
                .set_logical_attributes(if received_day.is_none() {
                    tinyfs::LogicalAttributes::otlp_points(None)
                } else {
                    tinyfs::LogicalAttributes::for_timestamp(field, Some(unit))
                })
                .unwrap();
            let metrics: Vec<_> = observations
                .iter()
                .map(|(name, value)| {
                    serde_json::json!({"name":name, "gauge":{"dataPoints":[
                        {"timeUnixNano":(us * 1000).to_string(), "asDouble":value}
                    ]}})
                })
                .collect();
            serde_json::json!({"resourceMetrics":[{"scopeMetrics":[{"metrics":metrics}]}]})
        };
        writer
            .write_all(format!("{line}\n").as_bytes())
            .await
            .unwrap();
        writer.shutdown().await.unwrap();
    }

    let persistence = tinyfs::MemoryPersistence::default();
    let fs = Arc::new(tinyfs::FS::new(persistence.clone()).await.unwrap());
    let root = fs.root().await.unwrap();
    _ = root.create_dir_path("/ingest").await.unwrap();
    let a = "/ingest/a.json";
    let b = "/ingest/b.json";
    // a's first chunk has recorded bounds on a different axis. Pruning it
    // by received_at would silently discard its sparse metric on backfill.
    append(
        &root,
        a,
        2,
        Some(0),
        &[("temperature", 5.), ("scope.keep", 4.)],
    )
    .await;
    for (day, value) in [(1, 1.), (2, 100.), (3, 7.)] {
        append(
            &root,
            b,
            day,
            None,
            &[("temperature", value), ("scope.keep", 1.)],
        )
        .await;
    }
    let cache = tempfile::tempdir().unwrap();
    let ctx = || reduce_ctx(&persistence, cache.path());
    let mut config = lateness_config(Some("0s"));
    config.in_pattern = crate::Url::parse("oteljson:///ingest/*.json").unwrap();
    config.aggregations = vec![agg(AggregationType::Sum, &["temperature", "scope.keep"])];
    assert_eq!(
        daily_max_col(&ctx(), config.clone(), "temperature.sum")
            .await
            .unwrap(),
        [1., 105., 7.]
    );

    // A sparse correction to the already-sealed middle day. It overwrites
    // only a's temperature; both the other metric and file b must survive.
    append(&root, a, 2, None, &[]).await;
    append(
        &root,
        a,
        2,
        None,
        &[("temperature", 2.), ("__wt_order", 9.)],
    )
    .await;
    assert_eq!(
        daily_max_col(&ctx(), config.clone(), "temperature.sum")
            .await
            .unwrap(),
        [1., 102., 7.]
    );
    assert_eq!(
        daily_max_col(&ctx(), config, "scope.keep.sum")
            .await
            .unwrap(),
        [1., 5., 1.]
    );

    let session = datafusion::prelude::SessionContext::new();
    let mut reads = Vec::new();
    for provider in [
        crate::Provider::new(fs.clone()),
        crate::Provider::with_context(fs, Arc::new(ctx())),
    ] {
        let table = provider
            .create_provider_for_url("oteljson:///ingest/a.json", &session)
            .await
            .unwrap();
        let schema = table.schema();
        let batches = session.read_table(table).unwrap().collect().await.unwrap();
        reads.push(arrow::compute::concat_batches(&schema, &batches).unwrap());
    }
    assert_eq!(reads[0].num_rows(), 1);
    assert_eq!(
        reads[0], reads[1],
        "the cache must match the byte-stream pivot, including sparse metrics"
    );
}

#[tokio::test]
async fn bounded_builtin_glob_preserves_columns_from_pruned_versions() {
    use arrow::array::{ArrayRef, Int64Array};
    use arrow::datatypes::{DataType, Field, Schema};
    use tinyfs::arrow::ParquetExt;

    let (fs, context) = create_test_environment().await;
    let root = fs.root().await.unwrap();
    let old = RecordBatch::try_new(
        Arc::new(Schema::new(vec![
            Field::new("timestamp", DataType::Int64, false),
            Field::new("retired", DataType::Int64, true),
        ])),
        vec![
            Arc::new(Int64Array::from(vec![1])),
            Arc::new(Int64Array::from(vec![42])),
        ],
    )
    .unwrap();
    _ = root
        .write_series_from_batch("/a.series", &old, Some("timestamp"))
        .await
        .unwrap();
    for (path, timestamp) in [("/a.series", 2), ("/b.series", 3)] {
        let batch = RecordBatch::try_from_iter([(
            "timestamp",
            Arc::new(Int64Array::from(vec![timestamp])) as ArrayRef,
        )])
        .unwrap();
        _ = root
            .write_series_from_batch(path, &batch, Some("timestamp"))
            .await
            .unwrap();
    }
    let ids = [
        root.get_node_path("/a.series").await.unwrap().id(),
        root.get_node_path("/b.series").await.unwrap().id(),
    ];
    let provider = builtin_source_provider(&context, &ids, Some(2))
        .await
        .unwrap();
    let batches = context
        .datafusion_session
        .read_table(provider)
        .unwrap()
        .select_columns(&["timestamp", "retired"])
        .unwrap()
        .sort(vec![col("timestamp").sort(true, true)])
        .unwrap()
        .collect()
        .await
        .unwrap();
    let batch = arrow::compute::concat_batches(&batches[0].schema(), &batches).unwrap();
    assert_eq!(batch.num_rows(), 2);
    assert_eq!(
        batch
            .column(0)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap()
            .values()
            .as_ref(),
        &[2, 3]
    );
    assert_eq!(batch.column(1).null_count(), 2);
}

/// Two live appends must contribute twice, regardless of whether the
/// backend reports a per-chunk or cumulative hash.
#[tokio::test]
async fn test_identical_content_appended_twice_is_not_mistaken_for_no_change() {
    let _ = env_logger::try_init();
    let persistence = tinyfs::MemoryPersistence::default();
    let fs = tinyfs::FS::new(persistence.clone()).await.unwrap();
    {
        let root = fs.root().await.unwrap();
        _ = root.create_dir_path("/ingest").await.unwrap();
    }
    let tmp = tempfile::tempdir().unwrap();
    let cache_dir = tmp.path().to_path_buf();

    // Build 1: one copy of day 5.
    append_day_series(&fs, "/ingest/weather.csv", 5).await;
    let first = daily_max_col(
        &reduce_ctx(&persistence, &cache_dir),
        lateness_config(Some("0s")),
        "temperature.sum",
    )
    .await
    .unwrap();
    assert_eq!(first.len(), 1, "one daily bucket, got {:?}", first);
    let approx = |a: f64, b: f64| (a - b).abs() < 1e-6;
    assert!(
        approx(first[0], expected_day_sum(5)),
        "seed sum wrong: {:?}",
        first
    );

    // Append the SAME bytes again: a second live version, identical content,
    // identical blake3, identical recorded event range.
    append_day_series(&fs, "/ingest/weather.csv", 5).await;

    // Build 2 must see a change. Max would hide this entirely
    // (max(x, x) == x); only an additive statistic can tell.
    let second = daily_max_col(
        &reduce_ctx(&persistence, &cache_dir),
        lateness_config(Some("0s")),
        "temperature.sum",
    )
    .await
    .unwrap();
    assert_eq!(second.len(), 1, "still one daily bucket, got {:?}", second);
    assert!(
        approx(second[0], 2.0 * expected_day_sum(5)),
        "a second live version with identical content is a real append and \
         must be counted: got {:?}, want {}",
        second,
        2.0 * expected_day_sum(5)
    );
}

/// The rollup aborts rather than aggregate a source set that is missing a
/// live version's sidecar.
///
/// The condition is a lost race with cache reconciliation, so a single build
/// cannot produce it: `cache_url_contents` writes a sidecar for every selected
/// version before the read. That unreachability is why this is tested at the
/// check rather than through a build -- the alternative is no coverage at
/// all for a guard whose whole value is preventing a permanent undercount.
///
/// Built through `glob_cached_set_bounded`, the same constructor the build
/// uses, so the sidecar naming and the retention filter are exercised too:
/// a hand-built `CachedSet` would prove only that the `if` works.
#[test]
fn a_source_set_missing_a_live_sidecar_aborts_the_build() {
    let tmp = tempfile::tempdir().unwrap();
    let cache_dir = tmp.path().to_path_buf();
    let node_id = tinyfs::NodeID::new("00000000-0000-7000-8000-00000000002a".to_string());

    let mk = |v: u64, hash: &str| tinyfs::FileVersionInfo {
        version: v,
        timestamp: 1_700_000_000_000_000,
        size: 128,
        blake3: Some(hash.to_string()),
        entry_type: EntryType::FilePhysicalSeries,
        extended_metadata: None,
        occurrence: 0,
    };
    let versions = vec![mk(1, "aaa"), mk(2, "bbb")];
    let nodes = vec![(node_id, versions.clone())];

    // Both live versions cached: the ordinary state, and the build proceeds.
    for v in &versions {
        let p = crate::format_cache::cache_version_path(&cache_dir, "csv", &node_id, v);
        std::fs::create_dir_all(p.parent().unwrap()).unwrap();
        std::fs::write(&p, b"parquet").unwrap();
    }
    let set = bounded_source_set(&cache_dir, "csv", &nodes, None);
    assert_eq!(set.files().len(), 2, "both sidecars are present");
    assert!(
        require_complete_coverage(&set).is_ok(),
        "a fully cached source set must not abort"
    );

    // A concurrent reconciler deletes one, mid-read.
    let gone = crate::format_cache::cache_version_path(&cache_dir, "csv", &node_id, &versions[1]);
    std::fs::remove_file(&gone).unwrap();

    let set = bounded_source_set(&cache_dir, "csv", &nodes, None);
    assert_eq!(
        set.files().len(),
        1,
        "the surviving sidecar would still aggregate -- silently, and short \
         by one version"
    );
    let err = require_complete_coverage(&set)
        .expect_err("a live version with no sidecar must abort, not undercount");
    let msg = err.to_string();
    assert!(
        msg.contains("no cached"),
        "message must say what is wrong: {msg}"
    );
    assert!(
        msg.contains(&gone.display().to_string()),
        "message must name the missing sidecar: {msg}"
    );
    assert!(
        msg.contains("re-run"),
        "the operator must be told this is retryable, not a data error: {msg}"
    );
}

fn walk_find(dir: &std::path::Path, pred: &dyn Fn(&str) -> bool) -> Vec<std::path::PathBuf> {
    let mut out = Vec::new();
    let Ok(entries) = std::fs::read_dir(dir) else {
        return out;
    };
    for entry in entries.flatten() {
        let path = entry.path();
        if path.is_dir() {
            out.extend(walk_find(&path, pred));
        } else if let Some(name) = path.file_name().and_then(|n| n.to_str())
            && pred(name)
        {
            out.push(path);
        }
    }
    out
}

/// Phase 3 step 1 invariant: segment + hot files store the *mergeable
/// partials* (`__p_*`: sum/count/min/max), not the reconstructed output
/// columns. This is what makes a segment associatively foldable (so a coarser
/// resolution can later be built from a finer one without corrupting `Avg`),
/// while consumers still read reconstructed output via the read-time view.
#[tokio::test]
async fn test_sealed_runs_store_partials_not_output() {
    let _ = env_logger::try_init();
    let persistence = tinyfs::MemoryPersistence::default();
    let fs = tinyfs::FS::new(persistence.clone()).await.unwrap();
    {
        let root = fs.root().await.unwrap();
        _ = root.create_dir_path("/ingest").await.unwrap();
    }
    let tmp = tempfile::tempdir().unwrap();
    let cache_dir = tmp.path().to_path_buf();

    // An Avg aggregation is the discriminating case: reconstructed `avg` is
    // not foldable, but the stored sum+count partials are.
    let config = || TemporalReduceConfig {
        in_pattern: crate::Url::parse("csv:///ingest/weather.csv").unwrap(),
        out_pattern: "weather".to_string(),
        time_column: "timestamp".to_string(),
        group_by: Vec::new(),
        resolutions: vec!["1d".to_string()],
        aggregations: vec![agg(AggregationType::Avg, &["temperature"])],
        output_aliases: None,
        transforms: None,
        allowed_lateness: Some("1d".to_string()),
        // Seal on every advance, as before the size gate existed: these
        // tests assert seal MECHANICS on datasets far under any real target.
        seal_target_bytes: Some(0),
        max_live_segments: None,
    };

    // Grow history so the watermark advances and buckets seal into segments.
    for day in 1..=4u32 {
        append_day_series(&fs, "/ingest/weather.csv", day).await;
        let context = test_context(&reduce_ctx(&persistence, &cache_dir), FileID::root());
        let temporal_dir = TemporalReduceDirectory::new(config(), context).unwrap();
        let temporal_handle = temporal_dir.create_handle();
        let weather_node = temporal_handle.get("weather").await.unwrap().unwrap();
        let NodeType::Directory(weather_dir) = &weather_node.node_type else {
            panic!("expected directory");
        };
        let daily_node = weather_dir.get("res=1d.series").await.unwrap().unwrap();
        let file_id = daily_node.id;
        let NodeType::File(file_handle) = &daily_node.node_type else {
            panic!("expected file node");
        };
        let file_arc = file_handle.get_file().await;
        let file_guard = file_arc.lock().await;
        let queryable = file_guard.as_queryable().expect("queryable");
        let pctx = reduce_ctx(&persistence, &cache_dir);
        // Rebuild against a fresh cache_dir-backed context each iteration.
        let _ = queryable.as_table_provider(file_id, &pctx).await;
    }

    let segs = walk_find(&cache_dir, &|n| {
        n.starts_with("seg-") && n.ends_with(".parquet")
    });
    assert!(!segs.is_empty(), "expected at least one segment file");

    // Inspect the on-disk schema of a segment file.
    let inspect = datafusion::prelude::SessionContext::new();
    inspect
        .register_parquet(
            "seg",
            segs[0].to_string_lossy().as_ref(),
            datafusion::prelude::ParquetReadOptions::default(),
        )
        .await
        .unwrap();
    let schema = inspect.table("seg").await.unwrap().schema().clone();
    let cols: Vec<String> = schema.fields().iter().map(|f| f.name().clone()).collect();

    assert!(
        cols.iter().any(|c| c == "timestamp"),
        "segment must carry the timestamp column, got {cols:?}"
    );
    assert!(
        cols.iter().any(|c| c.starts_with("__p_sum_")),
        "segment must store the sum partial, got {cols:?}"
    );
    assert!(
        cols.iter().any(|c| c.starts_with("__p_count_")),
        "segment must store the count partial, got {cols:?}"
    );
    assert!(
        !cols.iter().any(|c| c == "temperature.avg"),
        "segment must NOT store the reconstructed output column, got {cols:?}"
    );

    // And the read-time view still reconstructs the output column correctly.
    let rows = daily_max_col(
        &reduce_ctx(&persistence, &cache_dir),
        config(),
        "temperature.avg",
    )
    .await
    .unwrap();
    let approx = |a: f64, b: f64| (a - b).abs() < 1e-9;
    assert_eq!(rows.len(), 4);
    for (i, day) in (1..=4u32).enumerate() {
        // Daily mean of temps 20.5+hour+day*100 over hours 0..24.
        let expected = 20.5 + 11.5 + day as f64 * 100.0;
        assert!(approx(rows[i], expected), "day {day} avg wrong: {rows:?}");
    }
}

/// As history grows by append-only versions, the watermark advances and
/// output buckets that fall out of the allowed_lateness window are frozen
/// into immutable `seg-*.parquet` files; the query output still spans all
/// days. This is the mechanism that bounds per-build memory to the hot
/// window instead of all history.
#[tokio::test]
async fn test_sealed_runs_advance_as_history_grows() {
    let _ = env_logger::try_init();
    let persistence = tinyfs::MemoryPersistence::default();
    let fs = tinyfs::FS::new(persistence.clone()).await.unwrap();
    {
        let root = fs.root().await.unwrap();
        _ = root.create_dir_path("/ingest").await.unwrap();
    }
    let tmp = tempfile::tempdir().unwrap();
    let cache_dir = tmp.path().to_path_buf();

    // Append days 1..=4 as successive newer versions, rebuilding each time.
    for day in 1..=4u32 {
        append_day_series(&fs, "/ingest/weather.csv", day).await;
        let rows = daily_max(
            &reduce_ctx(&persistence, &cache_dir),
            lateness_config(Some("1d")),
        )
        .await
        .expect("append within lateness window must succeed");
        assert_eq!(rows.len(), day as usize, "day {day}: one bucket per day");
    }

    // The watermark (data_hi - 1d) has advanced past the earliest days, so
    // at least one segment file must exist on disk.
    let segs = walk_find(&cache_dir, &|n| {
        n.starts_with("seg-") && n.ends_with(".parquet")
    });
    assert!(
        !segs.is_empty(),
        "expected segment files after history advanced, found none under {}",
        cache_dir.display()
    );
    // A hot file and a manifest must also be present.
    let hots = walk_find(&cache_dir, &|n| n == "hot.parquet");
    assert!(!hots.is_empty(), "expected a hot.parquet");
    let manifests = walk_find(&cache_dir, &|n| n == "manifest.json");
    assert_eq!(manifests.len(), 1, "one manifest for the single resolution");

    // Final output still spans all four days with correct maxima.
    let rows = daily_max(
        &reduce_ctx(&persistence, &cache_dir),
        lateness_config(Some("1d")),
    )
    .await
    .unwrap();
    let approx = |a: f64, b: f64| (a - b).abs() < 1e-9;
    assert_eq!(rows.len(), 4);
    for (i, day) in (1..=4u32).enumerate() {
        assert!(
            approx(rows[i], 43.5 + day as f64 * 100.0),
            "day {day} max wrong: {:?}",
            rows
        );
    }
}

/// A seal whose frozen span turns out to hold no buckets must advance the
/// watermark without leaving anything behind.
///
/// The span `[sealed_hi, wm)` is chosen from the watermark alone, before
/// anything knows whether it contains data, so the seal writes a candidate
/// Parquet and only then learns it produced zero rows. This is routine, not
/// exotic: on a first build `sealed_hi` is `None` and `wm` is the newest
/// bucket, so a source whose data all sits in that newest bucket freezes an
/// empty span every time.
///
/// Three things have to happen together, and each fails differently:
///  - the candidate file is deleted, or it is an orphan -- unnamed by any
///    manifest, so no later build will ever clean it up;
///  - `next_seq` does not advance, so sequence numbers track real segments;
///  - `sealed_hi` DOES advance to `wm`, or the same empty span is re-frozen
///    and re-discarded on every subsequent build.
#[tokio::test]
async fn a_seal_that_freezes_no_rows_records_no_segment_and_leaves_no_file() {
    let _ = env_logger::try_init();
    let persistence = tinyfs::MemoryPersistence::default();
    let fs = tinyfs::FS::new(persistence.clone()).await.unwrap();
    {
        let root = fs.root().await.unwrap();
        _ = root.create_dir_path("/ingest").await.unwrap();
    }
    let tmp = tempfile::tempdir().unwrap();
    let cache_dir = tmp.path().to_path_buf();

    // A single day, so the newest bucket IS the only bucket. With zero
    // lateness the watermark lands on it, and the frozen span below it --
    // everything before day 1 -- is empty.
    append_day_series(&fs, "/ingest/weather.csv", 1).await;
    let rows = daily_max(
        &reduce_ctx(&persistence, &cache_dir),
        lateness_config(Some("0s")),
    )
    .await
    .unwrap();
    assert_eq!(
        rows.len(),
        1,
        "the one day still reads back, got {:?}",
        rows
    );

    let manifests = walk_find(&cache_dir, &|n| n == "manifest.json");
    assert_eq!(manifests.len(), 1, "one manifest for the single resolution");
    let m: crate::partial_aggregate_cache::SegmentManifest =
        serde_json::from_slice(&std::fs::read(&manifests[0]).unwrap()).unwrap();

    assert!(
        m.sealed_hi_secs.is_some(),
        "the watermark must advance past the empty span, or every later \
         build re-freezes and re-discards it"
    );
    assert!(
        m.segments.is_empty(),
        "an empty span must not be recorded as a segment: {:?}",
        m.segments
    );
    assert_eq!(
        m.next_seq, 0,
        "a discarded candidate must not consume a sequence number"
    );
    let segs = walk_find(&cache_dir, &|n| {
        n.starts_with("seg-") && n.ends_with(".parquet")
    });
    assert!(
        segs.is_empty(),
        "the zero-row candidate was left on disk as an orphan; no manifest \
         names it, so nothing will ever delete it: {segs:?}"
    );

    // The layout stays usable: a later append seals normally on top of the
    // watermark the empty seal advanced.
    append_day_series(&fs, "/ingest/weather.csv", 2).await;
    let rows = daily_max(
        &reduce_ctx(&persistence, &cache_dir),
        lateness_config(Some("0s")),
    )
    .await
    .unwrap();
    let approx = |a: f64, b: f64| (a - b).abs() < 1e-9;
    assert_eq!(rows.len(), 2, "both days, got {:?}", rows);
    assert!(
        approx(rows[0], 143.5) && approx(rows[1], 243.5),
        "values wrong after sealing on top of an empty span: {:?}",
        rows
    );
}

/// Compaction bounds the number of live segment files, and the merged segments
/// answer exactly what the originals did.
///
/// Seals on every advance and sets a tiny backstop so that many small segments
/// accumulate and the ragged-input path fires -- the situation a real pond
/// reaches over months, reproduced in a few dozen buckets. Without
/// compaction the segment count grows forever and every query opens all of them.
///
/// The load-bearing assertion is not the file count but the VALUES: merging
/// partials is associative, so folding a window of segments into one must give
/// bit-for-bit the same answer as leaving them apart. If it did not, the
/// symptom would be a silently wrong aggregate, which is why the check is on
/// every day's maximum rather than on the shape of the cache.
///
/// Each append is given real event-time bounds ([`set_day_bounds`]). Without
/// them the dirty range is unbounded, every append unseals the whole
/// history, and the cache never holds two segments at once -- so nothing
/// reaches compaction and this test asserts nothing about it.
#[tokio::test]
async fn compaction_bounds_segment_count_without_changing_answers() {
    let _ = env_logger::try_init();
    let persistence = tinyfs::MemoryPersistence::default();
    let fs = tinyfs::FS::new(persistence.clone()).await.unwrap();
    {
        let root = fs.root().await.unwrap();
        _ = root.create_dir_path("/ingest").await.unwrap();
    }
    let tmp = tempfile::tempdir().unwrap();
    let cache_dir = tmp.path().to_path_buf();

    const DAYS: u32 = 16;
    let compacting = || {
        let mut c = lateness_config(Some("1d"));
        c.seal_target_bytes = Some(0); // seal on every advance
        c.max_live_segments = Some(2); // force the backstop constantly
        c
    };

    for day in 1..=DAYS {
        write_day_series(&fs, "/ingest/weather.csv", day, true).await;
        let rows = daily_max(&reduce_ctx(&persistence, &cache_dir), compacting())
            .await
            .expect("append within lateness window must succeed");
        assert_eq!(rows.len(), day as usize, "day {day}: one bucket per day");
    }

    // Every day is still answered correctly after repeated merges.
    let rows = daily_max(&reduce_ctx(&persistence, &cache_dir), compacting())
        .await
        .unwrap();
    let approx = |a: f64, b: f64| (a - b).abs() < 1e-9;
    assert_eq!(rows.len(), DAYS as usize, "all days survive compaction");
    for (i, day) in (1..=DAYS).enumerate() {
        assert!(
            approx(rows[i], 43.5 + f64::from(day) * 100.0),
            "day {day} max wrong after compaction: {rows:?}"
        );
    }

    // The load-bearing assertion: a merge that duplicated or dropped rows
    // leaves the daily max untouched but moves the daily sum.
    let sums = daily_max_col(
        &reduce_ctx(&persistence, &cache_dir),
        compacting(),
        "temperature.sum",
    )
    .await
    .unwrap();
    assert_eq!(
        sums.len(),
        DAYS as usize,
        "one sum per day after compaction"
    );
    for (i, day) in (1..=DAYS).enumerate() {
        assert!(
            approx(sums[i], expected_day_sum(day)),
            "day {day} sum wrong after compaction (double-counted or dropped): \
             got {}, want {}",
            sums[i],
            expected_day_sum(day)
        );
    }

    // The segment count is bounded well below one-per-sealed-advance.
    let manifests = walk_find(&cache_dir, &|n| n == "manifest.json");
    assert_eq!(manifests.len(), 1, "one manifest for the single resolution");
    let m: Value = serde_json::from_slice(&std::fs::read(&manifests[0]).unwrap()).unwrap();
    let live = m["segments"].as_array().expect("segments array").len();
    // Tight on purpose: the backstop merges until the count is back within
    // max_live_segments, so anything above it means compaction did not run to
    // completion. A loose bound like `live < DAYS` would pass even with
    // compaction disabled entirely, since sealing alone yields one run per
    // day -- which is exactly the growth this phase exists to stop.
    //
    // Equality, not `<=`, and for a second reason. This test used to be
    // vacuous: without per-version event-time bounds every append unsealed
    // the whole history, so the cache never held two segments at once,
    // choose_merge_window always returned None, and the count was 1 for a
    // reason that had nothing to do with compaction -- a `panic!` at the top
    // of the merge did not fire anywhere in the provider suite. Landing
    // exactly ON the limit is the fingerprint of accumulate-then-merge;
    // landing below it means the segments never accumulated at all.
    assert_eq!(
        live, 2,
        "compaction left {live} runs; max_live_segments was 2 (after {DAYS} days). \
         Fewer than 2 means segments never accumulated and the merge never ran."
    );

    // Superseded inputs were actually deleted, not merely unlinked from the
    // manifest -- otherwise compaction would trade read cost for unbounded
    // disk. Every segment file on disk must be one the manifest names.
    let named: std::collections::BTreeSet<String> = m["segments"]
        .as_array()
        .unwrap()
        .iter()
        .map(|r| r["name"].as_str().unwrap().to_string())
        .collect();
    let on_disk = walk_find(&cache_dir, &|n| {
        n.starts_with("seg-") && n.ends_with(".parquet")
    });
    for f in &on_disk {
        let n = f.file_name().unwrap().to_str().unwrap();
        assert!(named.contains(n), "orphaned run left on disk: {n}");
    }
    assert_eq!(on_disk.len(), live, "disk and manifest must agree");
}

/// Sparse output must seal after one day of eligible backlog, without
/// changing results or making older buckets immune to late correction.
#[tokio::test]
async fn sparse_data_seals_daily_and_preserves_late_correction() {
    let _ = env_logger::try_init();
    let persistence = tinyfs::MemoryPersistence::default();
    let fs = tinyfs::FS::new(persistence.clone()).await.unwrap();
    {
        let root = fs.root().await.unwrap();
        _ = root.create_dir_path("/ingest").await.unwrap();
    }
    let tmp = tempfile::tempdir().unwrap();
    let cache_dir = tmp.path().to_path_buf();

    // Same shape as the mechanics test, but leaving seal_target_bytes unset
    // so the real default (SEAL_TARGET_BYTES) applies.
    let default_target = || {
        let mut c = lateness_config(Some("1d"));
        c.seal_target_bytes = None;
        c
    };

    for day in 1..=4u32 {
        write_day_series(&fs, "/ingest/weather.csv", day, true).await;
        let rows = daily_max(&reduce_ctx(&persistence, &cache_dir), default_target())
            .await
            .expect("append within lateness window must succeed");
        assert_eq!(rows.len(), day as usize, "day {day}: one bucket per day");
        let manifests = walk_find(&cache_dir, &|n| n == "manifest.json");
        assert_eq!(manifests.len(), 1);
        let manifest: crate::partial_aggregate_cache::SegmentManifest =
            serde_json::from_slice(&std::fs::read(&manifests[0]).unwrap()).unwrap();
        if day < 3 {
            assert!(
                manifest.segments.is_empty(),
                "no day of sealable backlog yet"
            );
        } else {
            assert_eq!(
                manifest.sealed_hi_secs,
                Some(i64::from(day - 2) * 86_400),
                "sparse history must not wait weeks to seal"
            );
        }
    }

    let segs = walk_find(&cache_dir, &|n| {
        n.starts_with("seg-") && n.ends_with(".parquet")
    });
    assert!(
        !segs.is_empty(),
        "the age trigger must seal below the byte target"
    );

    let rows = daily_max(&reduce_ctx(&persistence, &cache_dir), default_target())
        .await
        .unwrap();
    let approx = |a: f64, b: f64| (a - b).abs() < 1e-9;
    assert_eq!(
        rows.len(),
        4,
        "sealed and hot results must retain all four days"
    );
    for (i, day) in (1..=4u32).enumerate() {
        assert!(
            approx(rows[i], 43.5 + day as f64 * 100.0),
            "day {day} max wrong: {rows:?}"
        );
    }

    let sums = daily_max_col(
        &reduce_ctx(&persistence, &cache_dir),
        default_target(),
        "temperature.sum",
    )
    .await
    .unwrap();
    for (i, day) in (1..=4u32).enumerate() {
        assert!(
            approx(sums[i], 768.0 + day as f64 * 2400.0),
            "day {day} was lost or counted twice: {sums:?}"
        );
    }

    let manifests = walk_find(&cache_dir, &|n| n == "manifest.json");
    assert_eq!(manifests.len(), 1, "one manifest for the single resolution");
    let m: Value = serde_json::from_slice(&std::fs::read(&manifests[0]).unwrap()).unwrap();
    assert!(!m["segments"].as_array().unwrap().is_empty());

    // The gate's INPUT must be the real size of hot, not a placeholder.
    // Everything above here is equally satisfied by hot_bytes == 0, which is
    // what a swallowed stat error used to record: the gate would then block
    // every seal forever and the hot window would grow without bound, with
    // this test still green. Pin the recorded value against the file.
    let hots = walk_find(&cache_dir, &|n| n == "hot.parquet");
    assert_eq!(hots.len(), 1, "one hot file for the single resolution");
    let on_disk = std::fs::metadata(&hots[0]).unwrap().len();
    assert!(on_disk > 0, "hot.parquet must retain the recent window");
    assert_eq!(
        m["hot_bytes"].as_u64(),
        Some(on_disk),
        "manifest must record the hot file's actual size: {m}"
    );
    assert!(
        on_disk < crate::partial_aggregate_cache::SEAL_TARGET_BYTES,
        "the premise of this test is that hot is under the seal target"
    );

    {
        use tokio::io::AsyncWriteExt;
        let root = fs.root().await.unwrap();
        let mut writer = root
            .async_writer_path_with_type("/ingest/weather.csv", EntryType::FilePhysicalSeries)
            .await
            .unwrap();
        writer
            .write_all(b"timestamp,temperature\n1970-01-01T12:30:00,999.0\n")
            .await
            .unwrap();
        writer.set_temporal_metadata(45_000_000_000, 45_000_000_000, "timestamp".into());
        writer.shutdown().await.unwrap();
    }
    let corrected = daily_max(&reduce_ctx(&persistence, &cache_dir), default_target())
        .await
        .unwrap();
    assert_eq!(corrected.len(), 4);
    assert!(
        approx(corrected[0], 999.0),
        "sealed day was not repaired: {corrected:?}"
    );
    let corrected_sums = daily_max_col(
        &reduce_ctx(&persistence, &cache_dir),
        default_target(),
        "temperature.sum",
    )
    .await
    .unwrap();
    assert!(approx(corrected_sums[0], sums[0] + 999.0));
    assert_eq!(&corrected_sums[1..], &sums[1..]);
}

/// A backfill that lands INSIDE the allowed_lateness window (nothing older
/// than it has been sealed yet) is accepted and merged, in contrast to the
/// beyond-window backfill that hard-fails. Here a generous 10-day window
/// keeps everything hot, so day 1 arriving last still merges cleanly.
#[tokio::test]
async fn test_within_window_backfill_succeeds() {
    let _ = env_logger::try_init();
    let persistence = tinyfs::MemoryPersistence::default();
    let fs = tinyfs::FS::new(persistence.clone()).await.unwrap();
    {
        let root = fs.root().await.unwrap();
        _ = root.create_dir_path("/ingest").await.unwrap();
    }
    let tmp = tempfile::tempdir().unwrap();
    let cache_dir = tmp.path().to_path_buf();

    // Seed with day 5, then backfill day 1 (four days earlier) under a
    // 10-day lateness window: the watermark is far below day 1, so nothing
    // is sealed and the backfill is within the hot window.
    append_day_series(&fs, "/ingest/weather.csv", 5).await;
    let r1 = daily_max(
        &reduce_ctx(&persistence, &cache_dir),
        lateness_config(Some("10d")),
    )
    .await
    .unwrap();
    assert_eq!(r1.len(), 1);

    append_day_series(&fs, "/ingest/weather.csv", 1).await;
    let rows = daily_max(
        &reduce_ctx(&persistence, &cache_dir),
        lateness_config(Some("10d")),
    )
    .await
    .expect("within-window backfill must succeed");
    let approx = |a: f64, b: f64| (a - b).abs() < 1e-9;
    assert_eq!(rows.len(), 2, "day1 + day5, got {:?}", rows);
    assert!(
        approx(rows[0], 143.5) && approx(rows[1], 543.5),
        "within-window backfill values wrong: {:?}",
        rows
    );
}

/// Regression: a coarse level must unseal on a backfill even when the finer
/// level's change was already consumed by a SIBLING output file's build.
///
/// Each output file is a separate build over the shared cache, and
/// `res=1h.series` is read before `res=1d.series` here. The 1h build
/// unseals and absorbs the backfill; the 1d build that follows therefore
/// sees the 1h level report `Nothing` -- it genuinely did not move in that
/// call -- while the 1d level has never folded the backfilled day.
///
/// Keying the 1d level's unsealing on the finer level's in-call change alone
/// made it advance in place, recompute only its hot window, and record the
/// new finer digest, marking itself fresh forever with the backfilled day
/// missing from its sealed history. It now also compares the live source set
/// against the one it last folded, so the staleness is visible to it
/// directly.
#[tokio::test]
async fn test_coarse_unseals_backfill_consumed_by_sibling_build() {
    let _ = env_logger::try_init();
    let persistence = tinyfs::MemoryPersistence::default();
    let fs = tinyfs::FS::new(persistence.clone()).await.unwrap();
    {
        let root = fs.root().await.unwrap();
        _ = root.create_dir_path("/ingest").await.unwrap();
    }
    let tmp = tempfile::tempdir().unwrap();
    let cache_dir = tmp.path().to_path_buf();

    // Both resolutions, so the 1d level is built by folding the 1h level.
    // Zero lateness plus a zero seal target puts everything below the
    // newest bucket into sealed segments, which is where the defect hides:
    // a hot-window recompute alone cannot repair a sealed bucket.
    let config = || TemporalReduceConfig {
        resolutions: vec!["1h".to_string(), "1d".to_string()],
        ..lateness_config(Some("0s"))
    };

    async fn sums(
        provider_context: &crate::ProviderContext,
        config: TemporalReduceConfig,
        res_file: &str,
    ) -> Vec<f64> {
        let context = test_context(provider_context, FileID::root());
        let temporal_dir = TemporalReduceDirectory::new(config, context).unwrap();
        let temporal_handle = temporal_dir.create_handle();
        let weather_node = temporal_handle.get("weather").await.unwrap().unwrap();
        let NodeType::Directory(weather_dir) = &weather_node.node_type else {
            panic!("expected directory");
        };
        let node = weather_dir.get(res_file).await.unwrap().unwrap();
        let file_id = node.id;
        let NodeType::File(file_handle) = &node.node_type else {
            panic!("expected file node");
        };
        let file_arc = file_handle.get_file().await;
        let file_guard = file_arc.lock().await;
        let queryable = file_guard.as_queryable().expect("queryable");
        let table_provider = queryable
            .as_table_provider(file_id, provider_context)
            .await
            .expect("table provider");
        drop(file_guard);
        let ctx = &provider_context.datafusion_session;
        let table = format!("t_{}", res_file.replace(['=', '.'], "_"));
        _ = ctx.register_table(&table, table_provider).unwrap();
        let batches = ctx
            .sql(&format!(
                "SELECT \"temperature.sum\" FROM {} ORDER BY timestamp",
                table
            ))
            .await
            .unwrap()
            .collect()
            .await
            .unwrap();
        let mut rows = Vec::new();
        for b in &batches {
            let col = b
                .column_by_name("temperature.sum")
                .unwrap()
                .as_any()
                .downcast_ref::<Float64Array>()
                .unwrap()
                .clone();
            for i in 0..b.num_rows() {
                rows.push(col.value(i));
            }
        }
        _ = ctx.deregister_table(&table).unwrap();
        rows
    }

    // Seed both levels with days 3..=5, so the 1d level accumulates sealed
    // segments well above the day the backfill will land in.
    for day in 3..=5u32 {
        append_day_series(&fs, "/ingest/weather.csv", day).await;
    }
    let seeded = sums(
        &reduce_ctx(&persistence, &cache_dir),
        config(),
        "res=1d.series",
    )
    .await;
    assert_eq!(seeded.len(), 3, "days 3..=5 seeded, got {:?}", seeded);
    let _ = sums(
        &reduce_ctx(&persistence, &cache_dir),
        config(),
        "res=1h.series",
    )
    .await;

    // Backfill day 1: older than every sealed bucket in either level.
    append_day_series(&fs, "/ingest/weather.csv", 1).await;

    // The FINEST resolution is read first and consumes the change.
    let ctx = reduce_ctx(&persistence, &cache_dir);
    let hourly = sums(&ctx, config(), "res=1h.series").await;
    assert_eq!(
        hourly.len(),
        24 * 4,
        "four days of hourly buckets after the backfill, got {}",
        hourly.len()
    );

    // The COARSE resolution is read second, in the same session. Its finer
    // level now reports no change, but it has never folded day 1.
    let daily = sums(&ctx, config(), "res=1d.series").await;
    assert_eq!(
        daily.len(),
        4,
        "coarse level dropped the backfilled day, which its sealed segments \
         cannot repair by recomputing the hot window alone: {:?}",
        daily
    );
    let approx = |a: f64, b: f64| (a - b).abs() < 1e-6;
    for (i, day) in [1u32, 3, 4, 5].iter().copied().enumerate() {
        assert!(
            approx(daily[i], expected_day_sum(day)),
            "coarse day {} sum wrong (a double-count inflates, a lost \
             segment deflates): got {}, want {}",
            day,
            daily[i],
            expected_day_sum(day)
        );
    }
}

/// Seal gates fire per level, so sparse data under the one-day backlog gate
/// lets either level's sealed frontier pass the other's. A late correction
/// between the two frontiers is still hot in one level and sealed in the
/// other. Both levels must still equal a from-scratch rebuild, whichever
/// output file is built first after the correction.
#[tokio::test]
async fn crossed_seal_frontiers_repair_late_correction() {
    let _ = env_logger::try_init();
    for hourly_first in [false, true] {
        crossed_seal_frontiers_case(hourly_first).await;
    }
}

async fn crossed_seal_frontiers_case(hourly_first: bool) {
    const H: i64 = 3600;
    let persistence = tinyfs::MemoryPersistence::default();
    let fs = tinyfs::FS::new(persistence.clone()).await.unwrap();
    {
        let root = fs.root().await.unwrap();
        _ = root.create_dir_path("/ingest").await.unwrap();
    }
    let tmp = tempfile::tempdir().unwrap();
    let cache_dir = tmp.path().to_path_buf();

    // The real default seal target, so only the one-day backlog gate seals.
    let config = || TemporalReduceConfig {
        resolutions: vec!["1h".to_string(), "1d".to_string()],
        seal_target_bytes: None,
        ..lateness_config(Some("1d"))
    };

    async fn append(fs: &tinyfs::FS, rows: &[(i64, f64)]) {
        use tokio::io::AsyncWriteExt;
        let mut csv = String::from("timestamp,temperature\n");
        for (secs, v) in rows {
            let ts = chrono::DateTime::from_timestamp(*secs, 0).unwrap();
            csv.push_str(&format!("{},{v:.2}\n", ts.format("%Y-%m-%dT%H:%M:%S")));
        }
        let root = fs.root().await.unwrap();
        let mut w = root
            .async_writer_path_with_type("/ingest/weather.csv", EntryType::FilePhysicalSeries)
            .await
            .unwrap();
        w.write_all(csv.as_bytes()).await.unwrap();
        let lo = rows.iter().map(|r| r.0).min().unwrap() * 1_000_000;
        let hi = rows.iter().map(|r| r.0).max().unwrap() * 1_000_000;
        w.set_temporal_metadata(lo, hi, "timestamp".into());
        w.shutdown().await.unwrap();
    }

    async fn bucket_sums(
        provider_context: &crate::ProviderContext,
        config: TemporalReduceConfig,
        res: &str,
    ) -> Vec<(i64, f64)> {
        let context = test_context(provider_context, FileID::root());
        let temporal_dir = TemporalReduceDirectory::new(config, context).unwrap();
        let weather = temporal_dir
            .create_handle()
            .get("weather")
            .await
            .unwrap()
            .unwrap();
        let NodeType::Directory(weather_dir) = &weather.node_type else {
            panic!("expected directory");
        };
        let node = weather_dir
            .get(&format!("res={res}.series"))
            .await
            .unwrap()
            .unwrap();
        let NodeType::File(file_handle) = &node.node_type else {
            panic!("expected file node");
        };
        let file_arc = file_handle.get_file().await;
        let file_guard = file_arc.lock().await;
        let table_provider = file_guard
            .as_queryable()
            .expect("queryable")
            .as_table_provider(node.id, provider_context)
            .await
            .expect("table provider");
        drop(file_guard);
        let ctx = &provider_context.datafusion_session;
        let table = format!("crossed_{res}");
        _ = ctx.register_table(&table, table_provider).unwrap();
        let batches = ctx
            .sql(&format!(
                "SELECT to_unixtime(timestamp) AS secs, \"temperature.sum\" AS s \
                 FROM {table} ORDER BY timestamp"
            ))
            .await
            .unwrap()
            .collect()
            .await
            .unwrap();
        _ = ctx.deregister_table(&table).unwrap();
        let mut out = Vec::new();
        for b in &batches {
            let secs = arrow::compute::cast(b.column(0), &DataType::Int64).unwrap();
            let secs = secs
                .as_any()
                .downcast_ref::<arrow::array::Int64Array>()
                .unwrap();
            let sums = b.column(1).as_any().downcast_ref::<Float64Array>().unwrap();
            for i in 0..b.num_rows() {
                out.push((secs.value(i), sums.value(i)));
            }
        }
        out
    }

    let sealed_hi = |interval_secs: i64| -> Option<i64> {
        let dir = format!("res{interval_secs}");
        let manifests = walk_find(&cache_dir, &|n| n == "manifest.json");
        let path = manifests
            .iter()
            .find(|p| p.parent().unwrap().ends_with(&dir))
            .unwrap_or_else(|| panic!("no manifest for {dir}: {manifests:?}"));
        let m: crate::partial_aggregate_cache::SegmentManifest =
            serde_json::from_slice(&std::fs::read(path).unwrap()).unwrap();
        m.sealed_hi_secs
    };
    let frontiers = || (sealed_hi(H), sealed_hi(24 * H));

    let hours = |r: std::ops::RangeInclusive<i64>| -> Vec<(i64, f64)> {
        r.map(|h| (h * H, h as f64 + 0.25)).collect()
    };
    let mut all: Vec<(i64, f64)> = Vec::new();

    // Data starts mid-day, so the hourly backlog is measured from 12:00 and
    // the daily backlog from midnight: the two gates fire on different builds.
    // Each step: (rows, expected (hourly, daily) sealed_hi after the build).
    let steps = [
        // Daily seals day 1; hourly backlog is only 18h.
        (hours(12..=54), (None, Some(24 * H))),
        // Hourly passes daily: [12h, 36h) is now a full day of backlog.
        (hours(55..=60), (Some(36 * H), Some(24 * H))),
        // Daily passes hourly again: it seals day 2; hourly has only 12h.
        (hours(61..=72), (Some(36 * H), Some(48 * H))),
    ];
    for (rows, want) in steps {
        append(&fs, &rows).await;
        all.extend(rows);
        _ = bucket_sums(&reduce_ctx(&persistence, &cache_dir), config(), "1d").await;
        assert_eq!(frontiers(), want, "(hourly, daily) sealed_hi");
    }

    // Late, between the frontiers: hot in the hourly level, sealed in daily.
    let late = (42 * H + 30 * 60, 999.0);
    append(&fs, &[late]).await;
    all.push(late);

    let ctx = reduce_ctx(&persistence, &cache_dir);
    let (hourly, daily) = if hourly_first {
        let hourly = bucket_sums(&ctx, config(), "1h").await;
        (hourly, bucket_sums(&ctx, config(), "1d").await)
    } else {
        let daily = bucket_sums(&ctx, config(), "1d").await;
        (bucket_sums(&ctx, config(), "1h").await, daily)
    };

    let rebuild_dir = tempfile::tempdir().unwrap();
    let rebuild_ctx = reduce_ctx(&persistence, rebuild_dir.path());
    let rebuilt_daily = bucket_sums(&rebuild_ctx, config(), "1d").await;
    let rebuilt_hourly = bucket_sums(&rebuild_ctx, config(), "1h").await;

    let expected = |interval: i64| -> Vec<(i64, f64)> {
        let mut m = std::collections::BTreeMap::<i64, f64>::new();
        for (secs, v) in &all {
            *m.entry(secs.div_euclid(interval) * interval).or_default() += v;
        }
        m.into_iter().collect()
    };
    let label = if hourly_first { "1h first" } else { "1d first" };
    assert_eq!(daily, expected(24 * H), "{label}: daily sums");
    assert_eq!(hourly, expected(H), "{label}: hourly sums");
    assert_eq!(daily, rebuilt_daily, "{label}: daily vs rebuild");
    assert_eq!(hourly, rebuilt_hourly, "{label}: hourly vs rebuild");
    assert!(
        daily.contains(&(
            24 * H,
            (24..48).map(|h| h as f64 + 0.25).sum::<f64>() + 999.0
        )),
        "{label}: sealed daily segment was not repaired: {daily:?}"
    );
}

/// Changing `allowed_lateness` invalidates the sealed layout: the manifest
/// records the value it was built under, and a build with a different value
/// wipes the res dir and rebuilds from the retained partials. The rebuilt
/// manifest reflects the new lateness and the output is still correct.
#[tokio::test]
async fn test_allowed_lateness_change_resets_cache() {
    let _ = env_logger::try_init();
    let persistence = tinyfs::MemoryPersistence::default();
    let fs = tinyfs::FS::new(persistence.clone()).await.unwrap();
    {
        let root = fs.root().await.unwrap();
        _ = root.create_dir_path("/ingest").await.unwrap();
    }
    let tmp = tempfile::tempdir().unwrap();
    let cache_dir = tmp.path().to_path_buf();

    // Build days 1..=3 under a 1-day window (seals early runs).
    for day in 1..=3u32 {
        append_day_series(&fs, "/ingest/weather.csv", day).await;
        _ = daily_max(
            &reduce_ctx(&persistence, &cache_dir),
            lateness_config(Some("1d")),
        )
        .await
        .unwrap();
    }
    let manifests = walk_find(&cache_dir, &|n| n == "manifest.json");
    assert_eq!(manifests.len(), 1);
    let m: Value = serde_json::from_slice(&std::fs::read(&manifests[0]).unwrap()).unwrap();
    assert_eq!(m["allowed_lateness_secs"], 86400, "1d window recorded");

    // Rebuild the SAME data with a 3-day window: mismatch -> reset + rebuild.
    let rows = daily_max(
        &reduce_ctx(&persistence, &cache_dir),
        lateness_config(Some("3d")),
    )
    .await
    .expect("lateness change resets and rebuilds cleanly");
    let approx = |a: f64, b: f64| (a - b).abs() < 1e-9;
    assert_eq!(rows.len(), 3, "all three days after reset, got {:?}", rows);
    for (i, day) in (1..=3u32).enumerate() {
        assert!(
            approx(rows[i], 43.5 + day as f64 * 100.0),
            "day {day} max wrong after reset: {:?}",
            rows
        );
    }
    let m2: Value = serde_json::from_slice(&std::fs::read(&manifests[0]).unwrap()).unwrap();
    assert_eq!(
        m2["allowed_lateness_secs"], 259200,
        "manifest reflects the new 3d window after reset"
    );
}

/// Read-path memory bound: the segments + hot file are declared sorted on
/// the timestamp column, so a full-history `ORDER BY timestamp` over a
/// multi-run reduced series is satisfied by a streaming k-way merge, never a
/// `SortExec` that buffers the whole series. This is the O(1)-memory read
/// path from design §3. We assert the physical plan of a fresh consumer
/// session (target_partitions high enough that each file is its own
/// partition) contains a `SortPreservingMergeExec` and no `SortExec`.
#[tokio::test]
async fn test_sealed_read_uses_sort_preserving_merge() {
    let _ = env_logger::try_init();
    let persistence = tinyfs::MemoryPersistence::default();
    let fs = tinyfs::FS::new(persistence.clone()).await.unwrap();
    {
        let root = fs.root().await.unwrap();
        _ = root.create_dir_path("/ingest").await.unwrap();
    }
    let tmp = tempfile::tempdir().unwrap();
    let cache_dir = tmp.path().to_path_buf();

    // Grow history to several days under a 1-day window so multiple sealed
    // runs plus a hot file coexist.
    for day in 1..=6u32 {
        append_day_series(&fs, "/ingest/weather.csv", day).await;
        _ = daily_max(
            &reduce_ctx(&persistence, &cache_dir),
            lateness_config(Some("1d")),
        )
        .await
        .unwrap();
    }
    // At least one segment plus the hot file, i.e. two separately-ordered
    // inputs -- which is what the k-way merge has to reconcile. Only one run
    // survives here: MemoryPersistence records no event-time bounds, so every
    // source version reports an unknown range, every build's dirty range is
    // the whole axis, and the sealed segments are unsealed and re-sealed as
    // one. Under tlogfs the bounds are recorded and segments accumulate.
    let segs = walk_find(&cache_dir, &|n| {
        n.starts_with("seg-") && n.ends_with(".parquet")
    });
    assert!(
        !segs.is_empty(),
        "test needs a segment plus hot to exercise the merge, got none"
    );

    // Acquire the reduced table provider (built during the last rollup).
    let provider_context = reduce_ctx(&persistence, &cache_dir);
    let context = test_context(&provider_context, FileID::root());
    let temporal_dir = TemporalReduceDirectory::new(lateness_config(Some("1d")), context).unwrap();
    let temporal_handle = temporal_dir.create_handle();
    let weather_node = temporal_handle.get("weather").await.unwrap().unwrap();
    let NodeType::Directory(weather_dir) = &weather_node.node_type else {
        panic!("expected directory");
    };
    let daily_node = weather_dir.get("res=1d.series").await.unwrap().unwrap();
    let file_id = daily_node.id;
    let NodeType::File(file_handle) = &daily_node.node_type else {
        panic!("expected file node");
    };
    let file_arc = file_handle.get_file().await;
    let file_guard = file_arc.lock().await;
    let queryable = file_guard.as_queryable().expect("queryable");
    let table_provider = queryable
        .as_table_provider(file_id, &provider_context)
        .await
        .unwrap();
    drop(file_guard);

    // Fresh consumer session, independent of the build session, with enough
    // target partitions that each segment + hot lands in its own scan
    // partition, and statistics-based file-group splitting enabled (as the
    // rollup build enables on the shared production session) so the declared
    // per-file ordering is honored.
    let mut config = datafusion::prelude::SessionConfig::new().with_target_partitions(8);
    config
        .options_mut()
        .execution
        .split_file_groups_by_statistics = true;
    let consumer = datafusion::prelude::SessionContext::new_with_config(config);
    _ = consumer.register_table("reduced", table_provider).unwrap();
    let plan = consumer
        .sql("SELECT * FROM reduced ORDER BY \"timestamp\"")
        .await
        .unwrap()
        .create_physical_plan()
        .await
        .unwrap();
    let plan_str = datafusion::physical_plan::displayable(plan.as_ref())
        .indent(true)
        .to_string();
    assert!(
        !plan_str.contains("SortExec"),
        "full-history ORDER BY must NOT buffer via a global SortExec; plan was:\n{plan_str}"
    );
    assert!(
        !plan_str.contains("MemoryExec"),
        "typed reconstruction must retain the bounded file scan instead of materializing; plan was:\n{plan_str}"
    );
    // The ORDER BY must be satisfied by streaming: either a k-way
    // `SortPreservingMergeExec` across per-file partitions, or directly by the
    // scan's declared `output_ordering` when the disjoint, individually-sorted
    // run/hot files collapse into a single ordered file group. Both are
    // O(1)-memory (no whole-series buffering).
    assert!(
        plan_str.contains("SortPreservingMergeExec") || plan_str.contains("output_ordering"),
        "full-history ORDER BY must stream (SortPreservingMergeExec or scan output_ordering); plan was:\n{plan_str}"
    );

    // The plan must still produce correct, fully-ordered output.
    let batches = consumer
        .sql("SELECT \"temperature.max\" FROM reduced ORDER BY \"timestamp\"")
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();
    let mut rows = Vec::new();
    for b in &batches {
        let col = b
            .column_by_name("temperature.max")
            .unwrap()
            .as_any()
            .downcast_ref::<Float64Array>()
            .unwrap()
            .clone();
        for i in 0..b.num_rows() {
            rows.push(col.value(i));
        }
    }
    let approx = |a: f64, b: f64| (a - b).abs() < 1e-9;
    assert_eq!(rows.len(), 6, "six daily buckets");
    for (i, day) in (1..=6u32).enumerate() {
        assert!(
            approx(rows[i], 43.5 + day as f64 * 100.0),
            "day {day} max wrong: {:?}",
            rows
        );
    }
}

/// A SQL projection contributes its output columns and the physical records
/// behind them. Render the schema record the rollup actually wrote.
async fn derived_lineage_schema_golden(ctx: &crate::ProviderContext) -> String {
    use crate::cache_identity::Recipe;
    use crate::factory::sql_derived::{SqlDerivedConfig, SqlDerivedFile, SqlDerivedMode};
    use arrow::array::{ArrayRef, TimestampMicrosecondArray};
    use tinyfs::QueryableFile;
    use tinyfs::arrow::ParquetExt;

    let root = ctx.filesystem().root().await.unwrap();
    let samples = RecordBatch::try_from_iter([
        (
            "timestamp",
            Arc::new(TimestampMicrosecondArray::from(vec![10, 20])) as ArrayRef,
        ),
        (
            "reading",
            Arc::new(Float64Array::from(vec![2.0, 3.0])) as ArrayRef,
        ),
    ])
    .unwrap();
    _ = root
        .create_series_from_batch("/readings.series", &samples, Some("timestamp"))
        .await
        .unwrap();
    let source = root.get_node_path("/readings.series").await.unwrap().id();
    let versions = root.list_file_versions("/readings.series").await.unwrap();
    let [version] = versions.as_slice() else {
        panic!("expected one physical source record")
    };
    let physical_leaf = crate::provider_api::source_version_key(&source.node_id(), version);

    let sql = SqlDerivedConfig::new(
        HashMap::from([(
            "samples".into(),
            crate::Url::parse("series:///readings.series").unwrap(),
        )]),
        Some("SELECT timestamp, reading * 2 AS adjusted, reading AS original FROM samples".into()),
    )
    .with_timestamp_local("timestamp");
    let id = FileID::new_in_partition(source.part_id(), EntryType::TableDynamic, source.pond_id());
    let projection =
        SqlDerivedFile::new(sql, test_context(ctx, id), SqlDerivedMode::Series).unwrap();
    let lineage = projection.query_lineage(id, ctx).await.unwrap().unwrap();
    assert!(
        lineage.timestamp_local,
        "the SQL projection must preserve event time"
    );
    let sql_leaf = format!("recipe:{}", lineage.recipe_identity);
    _ = root
        .insert_node(
            "derived.series",
            tinyfs::Node::new(id, NodeType::File(projection.create_handle())),
        )
        .await
        .unwrap();
    let config = TemporalReduceConfig {
        in_pattern: crate::Url::parse("series:///derived.series").unwrap(),
        out_pattern: "weather".into(),
        ..cfg_with_aggs(vec![agg(AggregationType::Sum, &["adjusted"])])
    };
    assert_eq!(
        daily_max_col(ctx, config, "adjusted.sum").await.unwrap(),
        [10.0]
    );

    let dir = ctx
        .cache_dir()
        .unwrap()
        .join("temporal-reduce-lineage-schema");
    let paths = walk_find(&dir, &|name| name.ends_with(".json"));
    let [path] = paths.as_slice() else {
        panic!("expected one lineage-schema cache record in {dir:?}, found {paths:?}")
    };
    let mut record: Value = serde_json::from_slice(&std::fs::read(path).unwrap()).unwrap();

    // The marker contains this golden's own hash. Label it and the two
    // fixture-specific identities only after matching their actual values.
    assert_eq!(record["format"], Recipe::TemporalReduce.identity());
    record["format"] = "<reduce-recipe>".into();
    for leaf in record["leaves"]
        .as_array_mut()
        .expect("cached lineage leaves")
    {
        if leaf["identity"] == physical_leaf {
            leaf["identity"] = "<readings-record>".into();
        } else if leaf["identity"] == sql_leaf {
            leaf["identity"] = "recipe:<sql-recipe>".into();
        }
    }
    record.sort_all_objects();
    record.to_string()
}

/// Pin captured rows at two resolutions, Parquet layouts, and the schema
/// and source records written for both physical and derived inputs.
#[tokio::test]
async fn reduction_matches_the_declared_recipe() {
    use crate::cache_identity::{Recipe, assert_golden, render_batches};
    use std::collections::BTreeSet;

    let persistence = tinyfs::MemoryPersistence::default();
    let fs = tinyfs::FS::new(persistence.clone()).await.unwrap();
    _ = fs
        .root()
        .await
        .unwrap()
        .create_dir_path("/ingest")
        .await
        .unwrap();
    for day in 1..=4 {
        append_day_series(&fs, "/ingest/north.csv", day).await;
    }
    for day in 2..=3 {
        append_day_series(&fs, "/ingest/south.csv", day).await;
    }
    let tmp = tempfile::tempdir().unwrap();
    let provider_context = reduce_ctx(&persistence, tmp.path());
    let config = TemporalReduceConfig {
        in_pattern: crate::Url::parse("csv:///ingest/*.csv").unwrap(),
        out_pattern: "$0".to_string(),
        time_column: "timestamp".to_string(),
        group_by: Vec::new(),
        resolutions: vec!["1d".to_string(), "2d".to_string()],
        aggregations: vec![
            agg(AggregationType::Avg, &["temperature"]),
            agg(AggregationType::Min, &["temperature"]),
            agg(AggregationType::Max, &["temperature"]),
            agg(AggregationType::Count, &["temperature"]),
        ],
        output_aliases: None,
        transforms: None,
        allowed_lateness: Some("1d".to_string()),
        seal_target_bytes: Some(0),
        max_live_segments: None,
    };
    let handle =
        TemporalReduceDirectory::new(config, test_context(&provider_context, FileID::root()))
            .unwrap()
            .create_handle();

    let mut sites = Vec::new();
    let mut entries = handle.entries().await.unwrap();
    while let Some(entry) = entries.next().await {
        sites.push(entry.unwrap().name);
    }
    sites.sort();
    let mut rendered = String::new();
    for site in sites {
        let site_node = handle.get(&site).await.unwrap().unwrap();
        let NodeType::Directory(site_dir) = &site_node.node_type else {
            panic!("expected a directory for {site}");
        };
        for resolution in ["1d", "2d"] {
            let node = site_dir
                .get(&format!("res={resolution}.series"))
                .await
                .unwrap()
                .unwrap();
            let NodeType::File(file) = &node.node_type else {
                panic!("expected a file for {site} res={resolution}");
            };
            let file = file.get_file().await;
            let guard = file.lock().await;
            let table = guard
                .as_queryable()
                .expect("temporal-reduce output is queryable")
                .as_table_provider(node.id, &provider_context)
                .await
                .unwrap();
            drop(guard);
            let batches = provider_context
                .datafusion_session
                .read_table(table)
                .unwrap()
                .collect()
                .await
                .unwrap();
            rendered.push_str(&format!(
                "== {site} res={resolution}\n{}",
                render_batches(&batches)
            ));
        }
    }

    let mut layouts = BTreeSet::new();
    for path in walk_find(tmp.path(), &|name| name.ends_with(".parquet")) {
        let reader = parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder::try_new(
            std::fs::File::open(&path).unwrap(),
        )
        .unwrap();
        _ = layouts.insert(
            reader
                .schema()
                .fields()
                .iter()
                .map(|field| format!("{}: {}", field.name(), field.data_type()))
                .collect::<Vec<_>>()
                .join(", "),
        );
    }
    rendered.push_str("== parquet layouts\n");
    for layout in layouts {
        rendered.push_str(&format!("{layout}\n"));
    }

    let mut records = BTreeSet::new();
    for dir in ["temporal-reduce-source-schema", "temporal-reduce-sources"] {
        for path in walk_find(&tmp.path().join(dir), &|name| name.ends_with(".json")) {
            let record: Value = serde_json::from_slice(&std::fs::read(&path).unwrap()).unwrap();
            let ranges = record
                .get("sources")
                .and_then(Value::as_object)
                .map(|sources| {
                    let mut ranges = sources.values().map(Value::to_string).collect::<Vec<_>>();
                    ranges.sort();
                    ranges
                });
            _ = records.insert(format!(
                "{dir}: columns={:?} ranges={ranges:?}",
                record.get("columns").map(Value::to_string)
            ));
        }
    }
    rendered.push_str("== cache records\n");
    for record in records {
        rendered.push_str(&format!("{record}\n"));
    }
    rendered.push_str("== derived lineage schema\n");
    rendered.push_str(&derived_lineage_schema_golden(&provider_context).await);
    rendered.push('\n');
    assert_golden(Recipe::TemporalReduce, &rendered);
}
