// SPDX-FileCopyrightText: 2026 Caspar Water Company
//
// SPDX-License-Identifier: Apache-2.0

use anyhow::{Context, Result, ensure};
use provider::testing::{query_batch, warm_series_rows, whole_otel_file};
use std::collections::BTreeMap;
use std::fs;
use std::path::{Path, PathBuf};
use std::process::Command;
use std::time::SystemTime;
use steward::{PondUserMetadata, Ship};

fn pond(path: &Path, args: &[&str]) -> Result<()> {
    let out = Command::new(env!("CARGO_BIN_EXE_pond"))
        .env("POND", path)
        .args(args)
        .output()?;
    ensure!(
        out.status.success(),
        "pond {args:?}: {}",
        String::from_utf8_lossy(&out.stderr)
    );
    Ok(())
}

fn rollup_files(dir: &Path) -> Result<BTreeMap<PathBuf, SystemTime>> {
    let mut result = BTreeMap::new();
    for item in fs::read_dir(dir)? {
        let item = item?;
        if item.file_type()?.is_dir() {
            result.extend(rollup_files(&item.path())?);
        } else if item.file_name() == "hot.parquet"
            || item.file_name().to_string_lossy().starts_with("seg-")
        {
            _ = result.insert(item.path(), item.metadata()?.modified()?);
        }
    }
    Ok(result)
}

async fn compare(path: &Path, bytes: &[u8]) -> Result<usize> {
    let mut ship = Ship::open_pond(path).await?;
    let tx = ship
        .begin_read(&PondUserMetadata::new(vec!["compare".into()]))
        .await?;
    let root = tx.root().await?;
    assert_eq!(
        root.read_file_path_to_vec("/ingest/active.json").await?,
        bytes
    );
    let versions = root.list_file_versions("/ingest/active.json").await?.len();
    let ctx = tx.provider_context()?;
    let raw = whole_otel_file(bytes.to_vec()).await;
    assert_eq!(
        warm_series_rows(&ctx, "oteljson:///ingest/active.json").await,
        raw
    );

    let _ = ctx.datafusion_session.register_batch("original", raw)?;
    let reference = ctx
        .datafusion_session
        .sql(
            r#"SELECT coalesce(arrow_cast(date_bin(INTERVAL '1 hour', timestamp,
               TIMESTAMP '1970-01-01'), 'Timestamp(Microsecond, None)'),
               arrow_cast(0, 'Timestamp(Microsecond, None)')) AS timestamp,
               sum(flow) AS "flow.sum"
           FROM original GROUP BY 1 ORDER BY 1"#,
        )
        .await?;
    assert_eq!(
        warm_series_rows(&ctx, "series:///rollup/all/res=1h.series").await,
        query_batch(reference).await,
    );
    _ = tx.commit().await?;
    Ok(versions)
}

#[tokio::test]
async fn ingest_boundaries_idle_retry_and_invalid_point_match_original_stream() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let path = dir.path().join("pond");
    let active = dir.path().join("active.json");
    let ingest = dir.path().join("ingest.yaml");
    let reduce = dir.path().join("reduce.yaml");
    fs::write(
        &ingest,
        format!(
            "archived_pattern: '{}.*'\nactive_pattern: '{}'\npond_path: /ingest\ntimestamp_field: timeUnixNano\ntimestamp_unit: nanoseconds\n",
            active.display(),
            active.display()
        ),
    )?;
    fs::write(
        &reduce,
        "in_pattern: oteljson:///ingest/*.json\nout_pattern: all\ntime_column: timestamp\nresolutions: [1h]\naggregations:\n- type: sum\n  columns: [flow]\n",
    )?;
    pond(&path, &["init", "--birthplace", "differential"])?;
    pond(&path, &["mkdir", "/ingest"])?;
    pond(
        &path,
        &[
            "mknod",
            "logfile-ingest",
            "/collect",
            "--config-path",
            ingest.to_str().context("ingest path")?,
        ],
    )?;
    pond(
        &path,
        &[
            "mknod",
            "temporal-reduce",
            "/rollup",
            "--config-path",
            reduce.to_str().context("reduce path")?,
        ],
    )?;
    let tick = || pond(&path, &["run", "/collect"]);

    let first = "{\"resourceMetrics\":[{\"scopeMetrics\":[{\"metrics\":[{\"name\":\"flow\",\"gauge\":{\"dataPoints\":[{\"timeUnixNano\":\"1000000\",\"asDouble\":1.0}]}}]}]}]}\n";
    fs::write(&active, first)?;
    tick()?;
    let before = compare(&path, first.as_bytes()).await?;
    let cache = path.join("cache");
    let files = rollup_files(&cache)?;
    assert!(!files.is_empty(), "expected a materialized rollup");

    let empty = format!("{first}{{\"resourceMetrics\":[]}}\n");
    fs::write(&active, &empty)?;
    tick()?;
    assert_eq!(compare(&path, empty.as_bytes()).await?, before + 1);
    tick()?;
    assert_eq!(compare(&path, empty.as_bytes()).await?, before + 1);
    assert_eq!(
        rollup_files(&cache)?,
        files,
        "empty and idle ticks must not rewrite aggregates"
    );

    let corrected = format!("{empty}{}", first.replace("1.0}", "2.0}"));
    fs::write(&active, &corrected)?;
    tick()?;
    let accepted = compare(&path, corrected.as_bytes()).await?;
    assert_eq!(accepted, before + 2);

    let invalid = first.replace("\"timeUnixNano\":\"1000000\",", "");
    fs::write(&active, format!("{corrected}{invalid}"))?;
    let message = tick().expect_err("missing point timestamp").to_string();
    assert!(
        message.contains(&format!("byte offset {}", corrected.len())),
        "{message}"
    );
    assert!(
        message.contains(active.to_str().context("source path")?),
        "{message}"
    );
    assert_eq!(compare(&path, corrected.as_bytes()).await?, accepted);
    Ok(())
}
