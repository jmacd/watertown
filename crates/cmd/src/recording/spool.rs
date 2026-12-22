// SPDX-FileCopyrightText: 2026 Caspar Water Company
//
// SPDX-License-Identifier: Apache-2.0

//! A private, pre-provisioned instance directory opts in to automatic capture.

use crate::common::{TargetContext, classify_target};
use anyhow::{Context as _, Result, ensure};
use cmd::cli::{Cli, Commands};
use parquet::file::reader::{FileReader, SerializedFileReader};
use std::{
    env, fs, io,
    os::unix::fs::PermissionsExt,
    path::{Path, PathBuf},
    time::Instant,
};
use tempfile::TempDir;

const ROOT: &str = "/var/log/watertown-sprintr";
const MAX_RECORDINGS: usize = 256;
const MAX_BYTES: u64 = 1 << 30;

pub(crate) struct Capture {
    instance: String,
    command: &'static str,
    staging: TempDir,
    destination: PathBuf,
}

pub(crate) fn prepare(cli: &Cli) -> Option<Capture> {
    let instance = env::var_os("POND_INSTANCE")?;
    match reserve(Path::new(ROOT), &instance, cli) {
        Ok(capture) => capture,
        Err(error) => {
            log::warn!("automatic Sprintr capture paused under {ROOT}: {error:#}");
            None
        }
    }
}

fn reserve(root: &Path, instance: &std::ffi::OsStr, cli: &Cli) -> Result<Option<Capture>> {
    let command = match &cli.command {
        Commands::Maintain { .. } => "maintain",
        Commands::Run { path, .. } if matches!(classify_target(path)?, TargetContext::Pond(_)) => {
            "run"
        }
        _ => return Ok(None),
    };
    let instance = instance.to_str().context("invalid POND_INSTANCE")?;
    ensure!(
        !instance.is_empty()
            && instance
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_')),
        "invalid POND_INSTANCE"
    );
    let dir = root.join(instance);
    let metadata = match fs::symlink_metadata(&dir) {
        Err(e) if e.kind() == io::ErrorKind::NotFound => return Ok(None),
        result => result.with_context(|| format!("inspect {}", dir.display()))?,
    };
    ensure!(
        metadata.is_dir() && metadata.permissions().mode() & 0o777 == 0o700,
        "{} must be a private directory (0700)",
        dir.display()
    );

    // Serialize only admission. Count in-flight and abandoned staging
    // directories too; producers never delete another invocation's files.
    let lock = fs::File::open(&dir)?;
    lock.lock()?;
    let mut bytes = 0_u64;
    for (index, entry) in fs::read_dir(&dir)?.enumerate() {
        let entry = entry?;
        ensure!(
            index + 1 < MAX_RECORDINGS,
            "{instance} reached {MAX_RECORDINGS} recordings"
        );
        ensure!(
            entry.file_type()?.is_dir(),
            "unexpected file in {}",
            dir.display()
        );
        visit_files(&entry.path(), &mut |_, size| {
            bytes = bytes.saturating_add(size);
            ensure!(bytes < MAX_BYTES, "{instance} reached 1 GiB");
            Ok(())
        })?;
    }
    let guid = utilities::recording::execution_guid();
    let destination = dir.join(format!("{guid:032x}"));
    ensure!(
        !destination.try_exists()?,
        "recording already exists: {}",
        destination.display()
    );
    let staging = tempfile::Builder::new()
        .prefix(".pond-recording-")
        .permissions(fs::Permissions::from_mode(0o700))
        .tempdir_in(&dir)?;
    Ok(Some(Capture {
        instance: instance.to_owned(),
        command,
        staging,
        destination,
    }))
}

fn visit_files(dir: &Path, visit: &mut impl FnMut(&Path, u64) -> Result<()>) -> Result<()> {
    for entry in fs::read_dir(dir)? {
        let entry = entry?;
        let metadata = entry.metadata()?;
        if metadata.is_dir() {
            visit_files(&entry.path(), visit)?;
        } else {
            ensure!(
                metadata.is_file(),
                "unexpected spool entry: {}",
                entry.path().display()
            );
            visit(&entry.path(), metadata.len())?;
        }
    }
    Ok(())
}

impl Capture {
    fn start(&self) -> Result<super::ProcessRecording> {
        let directory = self.staging.path().join("capture");
        fs::create_dir(&directory)?;
        sprintr_prototype::set_stack_limit(0)?;
        super::set_join_set_tracer(&super::DataFusionTasks)?;
        utilities::recording::restrict_details();
        super::start_threaded(&directory)
    }

    pub(crate) fn run(self, work: impl FnOnce() -> Result<()>) -> Result<()> {
        let started = chrono::Utc::now();
        let timer = Instant::now();
        let recorder = match self.start() {
            Ok(recorder) => recorder,
            Err(error) => {
                log::warn!(
                    "cannot start Sprintr capture {}: {error:#}",
                    self.destination.display()
                );
                return work();
            }
        };
        let (command, finish) = super::execute(recorder, None, work);
        let elapsed = timer.elapsed();
        let publish = finish
            .context("finish recording")
            .and_then(|()| self.publish(started, elapsed, command.is_ok()));
        if let Err(error) = publish {
            // The command may already have committed. Never retry it for telemetry.
            log::error!(
                "cannot publish Sprintr capture {}: {error:#}",
                self.destination.display()
            );
        }
        command
    }

    fn publish(
        &self,
        started: chrono::DateTime<chrono::Utc>,
        elapsed: std::time::Duration,
        ok: bool,
    ) -> Result<()> {
        let finished = chrono::Utc::now();
        let root = self.staging.path();
        let mut files = std::collections::BTreeMap::new();
        let mut events = 0_i64;
        visit_files(&root.join("capture"), &mut |path, bytes| {
            let relative = path.strip_prefix(root)?;
            if relative.starts_with("capture/logs") {
                let reader = SerializedFileReader::new(fs::File::open(path)?)?;
                events += reader.metadata().file_metadata().num_rows();
            }
            let digest = blake3::Hasher::new()
                .update_reader(fs::File::open(path)?)?
                .finalize();
            _ = files.insert(
                relative.to_owned(),
                serde_json::json!({
                    "bytes": bytes, "blake3": digest.to_hex().as_str()
                }),
            );
            Ok(())
        })?;
        ensure!(events > 0, "empty automatic recording");
        let manifest = serde_json::json!({
            "format": "watertown.sprintr.v1",
            "instance": self.instance,
            "execution_guid": format!("{:032x}", utilities::recording::execution_guid()),
            "pond_version": env!("WATERTOWN_VERSION"),
            "command": self.command,
            "factory": crate::commands::run_summary::factory_name(),
            "command_outcome": if ok { "success" } else { "error" },
            "started_at": started.to_rfc3339(),
            "finished_at": finished.to_rfc3339(),
            "elapsed_ms": elapsed.as_millis(),
            "writer": "threaded",
            "stack_depth": 0,
            "events": events,
            "files": files,
        });
        serde_json::to_writer(fs::File::create_new(root.join("manifest.json"))?, &manifest)?;
        fs::rename(root, &self.destination)?;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use clap::Parser;
    use std::ffi::OsStr;

    fn request(root: &Path, args: &[&str]) -> Result<Option<Capture>> {
        let cli = Cli::try_parse_from(std::iter::once("pond").chain(args.iter().copied()))?;
        reserve(root, OsStr::new("water-staging"), &cli)
    }

    #[test]
    fn only_selected_commands_use_a_provisioned_private_directory() -> Result<()> {
        let root = tempfile::tempdir()?;
        let dir = root.path().join("water-staging");
        let capture = |args: &[&str]| request(root.path(), args);
        assert!(capture(&["maintain"])?.is_none());
        assert!(!dir.try_exists()?);
        fs::create_dir(&dir)?;
        fs::set_permissions(&dir, fs::Permissions::from_mode(0o755))?;
        assert!(capture(&["maintain"]).is_err());
        fs::set_permissions(&dir, fs::Permissions::from_mode(0o700))?;
        assert!(capture(&["list", "/"])?.is_none());
        assert!(capture(&["cat", "/sample"])?.is_none());
        assert!(capture(&["run", "host+sitegen:///site.yaml"])?.is_none());
        assert!(capture(&["run", "/etc/ingest"])?.is_some());
        assert!(capture(&["maintain", "--dry-run"])?.is_some());
        let cli = Cli::try_parse_from(["pond", "maintain"])?;
        assert!(reserve(root.path(), OsStr::new(".."), &cli).is_err());
        Ok(())
    }

    #[test]
    fn capacity_pauses_new_captures_without_removing_evidence() -> Result<()> {
        let root = tempfile::tempdir()?;
        let dir = root.path().join("water-staging");
        fs::create_dir(&dir)?;
        fs::set_permissions(&dir, fs::Permissions::from_mode(0o700))?;
        let capture = || request(root.path(), &["maintain"]);
        fs::create_dir(dir.join("0"))?;
        let evidence = fs::File::create_new(dir.join("0/data"))?;
        evidence.set_len(MAX_BYTES)?;
        assert!(capture().is_err());
        assert_eq!(evidence.metadata()?.len(), MAX_BYTES);
        evidence.set_len(1)?;
        for index in 1..MAX_RECORDINGS - 1 {
            fs::create_dir(dir.join(index.to_string()))?;
        }
        let active = capture()?.expect("one slot left");
        assert!(capture().is_err());
        assert_eq!(fs::read_dir(&dir)?.count(), MAX_RECORDINGS);
        drop(active);
        assert!(capture()?.is_some());
        Ok(())
    }
}
