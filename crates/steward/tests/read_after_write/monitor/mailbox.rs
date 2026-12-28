// SPDX-FileCopyrightText: 2026 Caspar Water Company
//
// SPDX-License-Identifier: Apache-2.0

//! Local stand-ins for the public status endpoint and email provider.

use super::{ALERTS, HOOK, node};
use anyhow::{Context, Result, bail, ensure};
use serde::{Deserialize, Serialize};
use sitegen::monitor::{AlertEmail, AlertEvaluation};
use std::fs::{self, File, OpenOptions};
use std::io::{ErrorKind, Write};
use std::path::Path;
use steward::{PondUserMetadata, Ship};
use tempfile::NamedTempFile;
use url::Url;

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Progress {
    report: String,
    last_sent: i64,
}

pub struct Mailbox<'a> {
    directory: &'a Path,
    mode: &'a str,
}

impl<'a> Mailbox<'a> {
    pub fn new(directory: &'a str, mode: &'a str) -> Result<Self> {
        ensure!(
            matches!(mode, "ok" | "offline" | "lost-reply" | "stale-status"),
            "invalid sender mode"
        );
        ensure!(
            Path::new(directory).is_absolute(),
            "expected absolute mailbox path"
        );
        Ok(Self {
            directory: Path::new(directory),
            mode,
        })
    }

    pub async fn deliver(&self, pond: &Path, head: i64, alerts: &AlertEvaluation) -> Result<()> {
        fs::create_dir_all(self.directory)?;
        let lock = OpenOptions::new()
            .create(true)
            .truncate(false)
            .write(true)
            .open(self.directory.join("delivery.lock"))?;
        lock.lock()?;
        let report = alerts.report_id();
        let progress_path = self.directory.join("progress.json");
        let mut progress: Progress = match fs::read(&progress_path) {
            Ok(bytes) => serde_json::from_slice(&bytes).context("invalid delivery progress")?,
            Err(e) if e.kind() == ErrorKind::NotFound => {
                // Establish ownership even if the very first reply is lost.
                let initial = Progress {
                    report: report.clone(),
                    last_sent: 0,
                };
                store(&progress_path, &serde_json::to_vec(&initial)?, true)
                    .context("initialize delivery progress")?;
                initial
            }
            Err(e) => return Err(e.into()),
        };
        ensure!(
            progress.report == report,
            "delivery progress belongs to another pond or report"
        );
        if progress.last_sent == alerts.latest_transition.unwrap_or(0) {
            return Ok(());
        }

        let mut ship = Ship::open_pond(pond).await?;
        ensure!(
            ship.last_write_seq() == head,
            "newer commit; retry with a fresh evaluation"
        );
        let tx = ship
            .begin_read(&PondUserMetadata::new(vec!["delivery".into()]))
            .await?;
        let (context, _) = node(&tx, HOOK, ALERTS.name).await?;
        let status = self.directory.join("public/status.json");
        let link =
            Url::from_file_path(&status).map_err(|()| anyhow::anyhow!("invalid status link"))?;
        let messages = alerts
            .pending_emails(&context, progress.last_sent, &link)
            .await?;
        drop(context);
        _ = tx.commit().await?;
        let current = serde_json::to_vec(&alerts.snapshot(head)?)?;
        if self.mode != "stale-status" {
            store(&status, &current, false).context("publish current status")?;
        }
        ensure!(
            fs::read(&status)? == current,
            "published status did not match"
        );
        for message in messages {
            self.send_or_confirm(&message)?;
            progress.last_sent = message.transaction_sequence;
            store(&progress_path, &serde_json::to_vec(&progress)?, false)
                .context("record delivery progress")?;
        }
        Ok(())
    }

    fn send_or_confirm(&self, message: &AlertEmail) -> Result<()> {
        let seq = message.transaction_sequence;
        let receipt = self.directory.join(format!("inbox/{seq}.json"));
        let bytes = serde_json::to_vec(message)?;
        // The simulator has authoritative receipts. Real email needs an
        // equivalent reconciliation step before retrying an uncertain send.
        match fs::read(&receipt) {
            Ok(existing) => {
                ensure!(existing == bytes, "conflicting receipt for group {seq}");
                return Ok(());
            }
            Err(e) if e.kind() == ErrorKind::NotFound => {}
            Err(e) => return Err(e.into()),
        }
        if self.mode == "offline" {
            bail!("simulated email unavailable for group {seq}");
        }
        store(&receipt, &bytes, true)?;
        if self.mode == "lost-reply" {
            bail!("lost reply after accepting group {seq}");
        }
        Ok(())
    }
}

fn store(path: &Path, bytes: &[u8], exclusive: bool) -> Result<()> {
    let dir = path.parent().context("missing parent directory")?;
    fs::create_dir_all(dir)?;
    let mut file = NamedTempFile::new_in(dir)?;
    file.write_all(bytes)?;
    file.as_file().sync_all()?;
    if exclusive {
        drop(file.persist_noclobber(path)?);
    } else {
        drop(file.persist(path)?);
    }
    File::open(dir)?.sync_all()?;
    Ok(())
}
