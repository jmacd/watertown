// SPDX-FileCopyrightText: 2026 Caspar Water Company
//
// SPDX-License-Identifier: Apache-2.0

//! Test-image producer. Each invocation opens the pond for one transaction.

mod fixture;
mod ledger_reads;
mod monitor;

use arrow_array::record_batch;
use steward::{PondUserMetadata, Ship};
use tinyfs::arrow::ParquetExt;

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    let mut ship = Ship::open_pond(std::env::var("POND")?).await?;
    let args: Vec<String> = std::env::args().collect();
    let (hooks, time, value) = match &args[1..] {
        [op] if op == "ledger-id" => return ledger_reads::identity(&mut ship).await,
        [op, count, prior] if op == "ledger-reads" => {
            return ledger_reads::measure(&mut ship, count.parse()?, prior).await;
        }
        [op] if op == "configure" => return fixture::configure(&mut ship).await,
        [op, path] if op == "monitor-config" || op == "alert-config" => {
            return monitor::configure(&mut ship, path, op == "alert-config").await;
        }
        [op, time]
            if matches!(
                op.as_str(),
                "ingest" | "snapshot" | "baseline" | "measure" | "measure-reads"
            ) =>
        {
            return monitor::run(&mut ship, op, fixture::clock(time.parse()?), None).await;
        }
        [op, time, dir, mode] if op == "notify" => {
            let mailbox = monitor::Mailbox::new(dir, mode)?;
            return monitor::run(
                &mut ship,
                "ingest",
                fixture::clock(time.parse()?),
                Some(mailbox),
            )
            .await;
        }
        [op, time] if op == "idle" => (&["derive"][..], time, None),
        [op, time, value] if op == "sample" => (&["derive"][..], time, Some(value.parse::<f64>()?)),
        [op, time, value] if op == "fail" => {
            (&["fail", "derive"][..], time, Some(value.parse::<f64>()?))
        }
        _ => anyhow::bail!(
            "expected configure, idle MICROS, (sample|fail) MICROS VALUE, \
             (monitor-config|alert-config) FILE, (ingest|snapshot|baseline|measure|measure-reads) MICROS, \
             notify MICROS DIRECTORY (ok|offline|lost-reply|stale-status), \
             ledger-id, or ledger-reads COUNT PRIOR"
        ),
    };
    let time = time.parse::<i64>()?;
    let meta = PondUserMetadata::new(args);
    let tx = ship
        .begin_write_with_hooks(&meta, hooks, fixture::clock(time))
        .await?;
    if let Some(value) = value {
        let batch = record_batch!(("timestamp", Int64, [time]), ("value", Float64, [value]))?;
        _ = tx
            .root()
            .await?
            .write_series_from_batch(fixture::INPUT, &batch, None)
            .await?;
    }
    _ = tx.commit().await?;
    Ok(())
}
