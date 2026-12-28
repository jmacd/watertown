// SPDX-FileCopyrightText: 2026 Caspar Water Company
//
// SPDX-License-Identifier: Apache-2.0

//! Closed recordings in a private service spool or a caller-owned run directory.

use crate::common::{TargetContext, classify_target};
use anyhow::{Context as _, Result, ensure};
use clap::{CommandFactory, FromArgMatches, error::ErrorKind};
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
    command: String,
    argv: Vec<String>,
    staging: TempDir,
    destination: PathBuf,
}

/// One directory per invocation, even for concurrent calls and expected failures.
/// The caller owns retention; this is independent of the service spool and its limits.
pub(crate) fn record_each(root: &Path, args: Vec<String>) -> Result<()> {
    let parsed = Cli::command()
        .try_get_matches_from(&args)
        .and_then(|mut matches| {
            let command = matches.subcommand_name().unwrap_or("pond").to_owned();
            Cli::from_arg_matches_mut(&mut matches).map(|cli| (command, cli))
        });
    match parsed {
        Ok((command, cli)) => {
            log::debug!("CLI parsed successfully");
            let capture = per_command(root, command, &args);
            let work = || crate::dispatch(cli, args);
            match capture {
                Some(capture) => capture.run(work),
                None => work(),
            }
        }
        Err(error) => {
            // Clap normally exits during parsing. Close the recording before it
            // prints help, version information or the original usage diagnostic.
            let command = match error.kind() {
                ErrorKind::DisplayHelp => "help",
                ErrorKind::DisplayVersion => "version",
                _ => "usage",
            };
            if let Some(capture) = per_command(root, command.to_owned(), &args) {
                _ = capture.run(|| super::cli_result(&error));
            }
            error.exit()
        }
    }
}

fn per_command(root: &Path, command: String, args: &[String]) -> Option<Capture> {
    let prepare = || -> Result<Capture> {
        private_directory(root)?;
        let started = chrono::Utc::now().format("%Y%m%dT%H%M%S%.6fZ");
        let guid = utilities::recording::execution_guid();
        let destination = root.join(format!("{started}-{command}-{guid:032x}"));
        Ok(Capture {
            instance: root
                .file_name()
                .context("missing recording group")?
                .to_string_lossy()
                .into_owned(),
            command,
            argv: utilities::recording::recorded_args(args),
            staging: super::stage(&destination)?,
            destination,
        })
    };
    match prepare() {
        Ok(capture) => Some(capture),
        Err(error) => {
            log::warn!(
                "cannot record Sprintr invocation under {}: {error:#}",
                root.display()
            );
            None
        }
    }
}

fn private_directory(dir: &Path) -> io::Result<()> {
    let metadata = fs::symlink_metadata(dir)?;
    if !metadata.is_dir() || metadata.permissions().mode() & 0o777 != 0o700 {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "expected a private directory (0700)",
        ));
    }
    Ok(())
}

pub(crate) fn prepare(cli: &Cli, args: &[String]) -> Option<Capture> {
    let instance = env::var_os("POND_INSTANCE")?;
    match reserve(Path::new(ROOT), &instance, cli, args) {
        Ok(capture) => capture,
        Err(error) => {
            log::warn!("automatic Sprintr capture paused under {ROOT}: {error:#}");
            None
        }
    }
}

fn reserve(
    root: &Path,
    instance: &std::ffi::OsStr,
    cli: &Cli,
    args: &[String],
) -> Result<Option<Capture>> {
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
    match private_directory(&dir) {
        Err(e) if e.kind() == io::ErrorKind::NotFound => return Ok(None),
        result => result.with_context(|| format!("inspect {}", dir.display()))?,
    }

    // Serialize only admission. Count in-flight and abandoned staging
    // directories too; producers never delete another invocation's files.
    let lock = fs::File::open(&dir)?;
    lock.try_lock()
        .with_context(|| format!("cannot lock {} for admission", dir.display()))?;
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
    let staging = super::stage(&destination)?;
    Ok(Some(Capture {
        instance: instance.to_owned(),
        command: command.to_owned(),
        argv: utilities::recording::recorded_args(args),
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
        super::start_threaded(&directory)
    }

    pub(crate) fn run(self, work: impl FnOnce() -> Result<()>) -> Result<()> {
        let started = chrono::Utc::now();
        let timer = Instant::now();
        let (command, finish) = super::execute(self.start(), None, || {
            utilities::pond_trace_event!("pond {:s}", self.command);
            work()
        });
        let elapsed = timer.elapsed();
        let ok = command.is_ok();
        let status = finish.and_then(|()| self.write_manifest(started, elapsed, ok));
        super::publish(self.staging, &self.destination, status, ok);
        command
    }

    fn write_manifest(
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
                relative
                    .to_str()
                    .context("non-UTF-8 recording path")?
                    .to_owned(),
                serde_json::json!({
                    "bytes": bytes, "blake3": digest.to_hex().as_str()
                }),
            );
            Ok(())
        })?;
        ensure!(events > 0, "empty automatic recording");
        let manifest = serde_json::json!({
            "format": "watertown.sprintr.v1",
            "complete": true,
            "instance": self.instance,
            "execution_guid": format!("{:032x}", utilities::recording::execution_guid()),
            "pond_version": env!("WATERTOWN_VERSION"),
            "command": self.command,
            "argv": self.argv,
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
        let temp = root.join(".manifest.tmp");
        serde_json::to_writer(fs::File::create_new(&temp)?, &manifest)?;
        fs::rename(temp, root.join("manifest.json"))?;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use clap::Parser;
    use std::ffi::OsStr;

    fn request(root: &Path, args: &[&str]) -> Result<Option<Capture>> {
        let args: Vec<_> = std::iter::once("pond")
            .chain(args.iter().copied())
            .map(str::to_owned)
            .collect();
        let cli = Cli::try_parse_from(&args)?;
        reserve(root, OsStr::new("water-staging"), &cli, &args)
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
        assert!(reserve(root.path(), OsStr::new(".."), &cli, &[]).is_err());
        Ok(())
    }

    #[test]
    fn both_spools_keep_command_detail_without_credential_values() -> Result<()> {
        let root = tempfile::tempdir()?;
        let dir = root.path().join("water-staging");
        fs::create_dir(&dir)?;
        fs::set_permissions(&dir, fs::Permissions::from_mode(0o700))?;
        let args = [
            "pond",
            "run",
            "/etc/ingest",
            "--",
            "--access-key-id",
            "private-id",
            "--secret-access-key=private value",
            "--endpoint",
            "https://user:pass@example.org/data?sig=private&format=csv",
        ]
        .map(str::to_owned);
        let cli = Cli::try_parse_from(&args)?;
        let service = reserve(root.path(), OsStr::new("water-staging"), &cli, &args)?.unwrap();
        let grouped = per_command(&dir, "run".into(), &args).unwrap();
        assert_eq!(service.argv, grouped.argv);
        assert_eq!(
            service.argv,
            [
                "pond",
                "run",
                "/etc/ingest",
                "--",
                "--access-key-id",
                "<redacted>",
                "--secret-access-key=<redacted>",
                "--endpoint",
                "https://<redacted>@example.org/data?sig=<redacted>&format=csv",
            ]
        );
        assert_eq!(args[5], "private-id");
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
