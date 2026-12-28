// SPDX-FileCopyrightText: 2026 Caspar Water Company
//
// SPDX-License-Identifier: Apache-2.0

use arrow_array::cast::AsArray;
use arrow_array::types::Int64Type;
use chrono::{DateTime, Utc};
use provider::{DynamicFactory, FactoryContext, TemporaryTable};
use steward::{PondUserMetadata, Ship};
use tinyfs::{EntryType, ResultExt, arrow::ParquetExt};

pub const INPUT: &str = "water.series";
pub const STATE: &str = "state.series";

#[allow(unsafe_code)]
#[linkme::distributed_slice(provider::DYNAMIC_FACTORIES)]
static FIXTURE: DynamicFactory = DynamicFactory {
    name: "pre-commit-fixture",
    description: "Record changes in sample freshness",
    create_directory: None,
    create_file: None,
    validate_config: |raw| serde_json::from_slice(raw).map_other_context("fixture config"),
    validate_raw_config: None,
    try_as_queryable: None,
    initialize: None,
    execute: None,
    pre_commit: Some(|config, ctx, now| Box::pin(evaluate(config, ctx, now))),
    post_commit_access: None,
    apply_table_transform: None,
};

async fn evaluate(
    config: serde_json::Value,
    ctx: FactoryContext,
    now: DateTime<Utc>,
) -> tinyfs::Result<()> {
    let root = ctx.root().await?;
    let time = now.timestamp_micros();
    if config == "fail" {
        // This hook can only reach the injected error after the earlier hook ran.
        let pending = root.read_table_as_batch(STATE).await?;
        assert_eq!(pending.column(0).as_primitive::<Int64Type>().value(0), time);
        assert_eq!(
            pending.column(1).as_primitive::<Int64Type>().value(0),
            ctx.txn_seq
        );
        return Err(tinyfs::Error::Other("failure after staging".into()));
    }
    assert_eq!(config, "derive");
    let id = root.get_node_path(INPUT).await?.id();
    let input = provider::create_table_provider(id, &ctx.context, Default::default())
        .await
        .map_other_context("input provider")?;
    let session = &ctx.context.datafusion_session;
    let table = TemporaryTable::register(session, "hook_input", input)
        .map_other_context("register input")?;
    let sql = format!(
        r#"SELECT {time} AS "timestamp", {} AS source_seq, MAX(value) AS peak,
           MAX("timestamp") < {} AS overdue FROM hook_input"#,
        ctx.txn_seq,
        time - 5_000
    );
    let query = async { session.sql(&sql).await?.collect().await }.await;
    let batches = table
        .finish_with(query, datafusion::error::DataFusionError::Execution)
        .map_other_context("query input")?;
    let next = &batches[0];
    if root.entry(STATE).await?.is_some() {
        let previous = root.read_table_as_batch(STATE).await?;
        assert_ne!(
            previous.column(1).as_primitive::<Int64Type>().value(0),
            ctx.txn_seq,
            "hook ran twice in one transaction"
        );
        if previous.column(3).as_boolean().value(0) == next.column(3).as_boolean().value(0) {
            return Ok(());
        }
    }
    _ = root.write_series_from_batch(STATE, next, None).await?;
    Ok(())
}

pub fn clock(micros: i64) -> DateTime<Utc> {
    DateTime::from_timestamp_micros(micros).expect("fixture time")
}

pub async fn configure(ship: &mut Ship) -> anyhow::Result<()> {
    let meta = PondUserMetadata::new(vec!["test".into(), "configure".into()]);
    let tx = ship.begin_write(&meta).await?;
    let dir = tx.root().await?.create_dir_all("/system/precommit").await?;
    for name in ["derive", "fail"] {
        _ = dir
            .create_dynamic_path(
                name,
                EntryType::FileDynamic,
                FIXTURE.name,
                serde_json::to_vec(name)?,
            )
            .await?;
    }
    assert!(tx.commit().await?.is_some());
    Ok(())
}
