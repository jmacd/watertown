// SPDX-FileCopyrightText: 2026 Caspar Water Company
//
// SPDX-License-Identifier: Apache-2.0

use anyhow::{Context as _, Result};
use datafusion_common_runtime::{JoinSetTracer, set_join_set_tracer};
use futures::future::BoxFuture;
use sprintr_otap::recording::{create_tables, start_pipeline};
#[cfg(feature = "sprintr-bench")]
use sprintr_otap::{BatchSink, Logger};
#[cfg(feature = "sprintr-bench")]
use sprintr_prototype::otap::Sink;
use sprintr_prototype::{Instrument, ProcessRecording, is_writing, span};
use std::num::{NonZeroU16, NonZeroUsize};
use std::sync::{Arc, RwLock};
use std::{any::Any, fs, path::Path};
use utilities::recording::{active, best_effort, failure, incomplete};

#[cfg(unix)]
pub(super) mod spool;

pub(super) struct LogCapture {
    active: RwLock<bool>,
    filter: env_filter::Filter,
    bridge: sprintr_prototype::log_bridge::LogBridge,
}

struct Outputs {
    stderr: env_logger::Logger,
    capture: Arc<LogCapture>,
}

impl log::Log for Outputs {
    fn enabled(&self, m: &log::Metadata<'_>) -> bool {
        self.stderr.enabled(m)
            || (!is_writing()
                && self.capture.filter.enabled(m)
                && failure().is_none()
                && best_effort(self.capture.active.read()).is_some_and(|gate| *gate))
    }
    fn log(&self, r: &log::Record<'_>) {
        self.stderr.log(r);
        if is_writing() || failure().is_some() || !self.capture.filter.matches(r) {
            return;
        }
        if let Some(gate) = best_effort(self.capture.active.read())
            && *gate
        {
            _ = best_effort(self.capture.bridge.record(r));
        }
    }
    fn flush(&self) {
        self.stderr.flush();
    }
}

fn parse_filter(spec: &std::ffi::OsStr) -> Result<env_filter::Filter> {
    let spec = spec
        .to_str()
        .filter(|s| !s.is_empty())
        .context("POND_SPRINTR_LOG must be a nonempty UTF-8 filter")?;
    Ok(env_filter::Builder::new()
        .try_parse(spec)
        .context("invalid POND_SPRINTR_LOG")?
        .build())
}

pub(super) fn init_logger(stderr: env_logger::Logger) -> Option<Arc<LogCapture>> {
    let mut max = stderr.filter();
    if std::env::var_os("POND_SPRINTR_DIR").is_some()
        && let Some(spec) = std::env::var_os("POND_SPRINTR_LOG")
        && let Some(filter) = best_effort(parse_filter(&spec))
    {
        max = max.max(filter.filter());
        let capture = Arc::new(LogCapture {
            active: RwLock::new(false),
            filter,
            bridge: Default::default(),
        });
        best_effort(log::set_boxed_logger(Box::new(Outputs {
            stderr,
            capture: Arc::clone(&capture),
        })))?;
        log::set_max_level(max);
        Some(capture)
    } else {
        best_effort(log::set_boxed_logger(Box::new(stderr)))?;
        log::set_max_level(max);
        None
    }
}

struct DataFusionTasks;
type Output = Box<dyn Any + Send>;

impl JoinSetTracer for DataFusionTasks {
    fn trace_future(&self, future: BoxFuture<'static, Output>) -> BoxFuture<'static, Output> {
        if !active() {
            return future;
        }
        let owner = span!("DataFusion task");
        Box::pin(
            async move {
                record_tokio_id();
                future.await
            }
            .instrument(owner),
        )
    }

    fn trace_block(
        &self,
        work: Box<dyn FnOnce() -> Output + Send>,
    ) -> Box<dyn FnOnce() -> Output + Send> {
        if !active() {
            return work;
        }
        let owner = span!("DataFusion blocking task");
        Box::new(move || {
            owner.in_scope(|| {
                record_tokio_id();
                work()
            })
        })
    }
}

fn record_tokio_id() {
    if let Some(id) = tokio::task::try_id() {
        sprintr_prototype::info!(
            "running on Tokio task {}",
            utilities::recording::tokio_task_id = id.to_string().as_str()
        );
    }
}

const SCOPE: &str = "watertown";
const BATCH_ROWS: NonZeroU16 = NonZeroU16::new(1024).expect("nonzero row budget");
const BATCH_BYTES: NonZeroUsize = NonZeroUsize::new(8 << 20).expect("nonzero batch budget");
const RECORD_BYTES: NonZeroUsize = NonZeroUsize::new(256 << 10).expect("nonzero record budget");

fn configure_stack() -> Result<usize> {
    let depth = match std::env::var("POND_SPRINTR_STACK_DEPTH") {
        Ok(value) => value
            .parse::<usize>()
            .context("POND_SPRINTR_STACK_DEPTH must be a nonnegative integer")?,
        Err(std::env::VarError::NotPresent) => sprintr_prototype::DEFAULT_STACK_DEPTH,
        Err(error) => return Err(error).context("invalid POND_SPRINTR_STACK_DEPTH"),
    };
    sprintr_prototype::set_stack_limit(depth).context("invalid POND_SPRINTR_STACK_DEPTH")?;
    Ok(depth)
}

#[cfg(feature = "sprintr-bench")]
fn batch_sink(
    publish: impl FnMut(&sprintr_otap::Logs) -> std::io::Result<()> + Send + 'static,
) -> Result<impl Sink + Send> {
    Ok(BatchSink::new(
        utilities::recording::execution_guid(),
        SCOPE.into(),
        BATCH_ROWS,
        BATCH_BYTES,
        publish,
    )?)
}

fn configure() -> Result<usize> {
    if let Some(error) = failure() {
        anyhow::bail!("{error}");
    }
    let depth = configure_stack()?;
    #[cfg(feature = "sprintr-bench")]
    if let Some(value) = std::env::var_os("POND_SPRINTR_PROFILE") {
        anyhow::ensure!(value == "1", "set POND_SPRINTR_PROFILE=1 or leave it unset");
        sprintr_prototype::otap::profile::enable();
    }
    set_join_set_tracer(&DataFusionTasks)?;
    Ok(depth)
}

fn execute(
    recorder: Result<ProcessRecording>,
    log_capture: Option<Arc<LogCapture>>,
    work: impl FnOnce() -> Result<()>,
) -> (Result<()>, Result<()>) {
    let recorder = match recorder {
        Ok(recorder) => recorder,
        Err(error) => return (work(), Err(error.context("start recording"))),
    };
    if let Some(logs) = &log_capture
        && let Some(mut gate) = best_effort(logs.active.write())
    {
        *gate = true;
    }
    let root = span!("pond");
    if root.reference().is_none() {
        incomplete("pond span start was not accepted");
    }
    let command = root.in_scope(work);
    root.end();
    if let Some(logs) = log_capture
        && let Some(mut gate) = best_effort(logs.active.write())
    {
        *gate = false;
    }
    let finish = recorder
        .finish()
        .context("finish recording")
        .and_then(|()| {
            if let Some(error) = failure() {
                anyhow::bail!("{error}");
            }
            Ok(())
        });
    (command, finish)
}

fn publish(staging: tempfile::TempDir, dest: &Path, status: Result<()>, command_ok: bool) {
    // Keep the hidden evidence even if the destination became unavailable during work.
    let staging = staging.keep();
    let mark_incomplete = || -> Result<()> {
        let marker = serde_json::json!({
            "complete": false,
            "command_outcome": if command_ok { "success" } else { "error" },
        });
        serde_json::to_writer(fs::File::create_new(staging.join("INCOMPLETE"))?, &marker)?;
        Ok(())
    };
    if let Err(error) = &status {
        log::error!(
            "Sprintr recording incomplete at {}: {error:#}",
            dest.display()
        );
        if let Err(error) = mark_incomplete() {
            log::error!("Cannot mark {} incomplete: {error:#}", staging.display());
            return;
        }
    }
    // Reserve the name exclusively before replacing our empty directory.
    if let Err(error) = fs::create_dir(dest).and_then(|()| fs::rename(&staging, dest)) {
        log::error!(
            "Sprintr recording incomplete: cannot publish {} to {}: {error:#}",
            staging.display(),
            dest.display()
        );
        if status.is_ok()
            && let Err(error) = mark_incomplete()
        {
            log::error!("Cannot mark {} incomplete: {error:#}", staging.display());
        }
    }
}

fn start_threaded(directory: &Path) -> Result<ProcessRecording> {
    create_tables(directory)?;
    Ok(start_pipeline(
        directory,
        utilities::recording::execution_guid(),
        SCOPE.into(),
        BATCH_ROWS,
        BATCH_BYTES,
        RECORD_BYTES,
    )?)
}

fn start_legible(directory: &Path) -> Result<ProcessRecording> {
    sprintr_prototype::attributes! {
        /// Execution identity used by qualified Sprintr references
        log_guid: str = "log.guid";
        /// Process producing this recording
        origin_process: entity(process) = "watertown.process";
    }
    sprintr_prototype::entities! {
        /// A process execution
        #[named(global, id = log_guid)]
        process = "log.process";
    }

    // The JSON reader discovers the owner of qualified links from startup.
    let guid = utilities::recording::execution_guid();
    let owner = process.named(format!("{guid:032x}"), serde_json::json!({}))?;
    let file = fs::File::create_new(directory.join("sprintr.jsonl"))?;
    let writer = std::io::BufWriter::new(file);
    Ok(origin_process
        .context(&owner)?
        .in_scope(|| sprintr_prototype::start_legible(writer, RECORD_BYTES))?)
}

fn stage(dest: &Path) -> Result<tempfile::TempDir> {
    anyhow::ensure!(!dest.as_os_str().is_empty(), "POND_SPRINTR_DIR is empty");
    anyhow::ensure!(
        !dest.try_exists()?,
        "recording destination already exists: {}",
        dest.display()
    );
    let parent = dest
        .parent()
        .filter(|p| !p.as_os_str().is_empty())
        .unwrap_or(Path::new("."));
    let mut builder = tempfile::Builder::new();
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        _ = builder.permissions(fs::Permissions::from_mode(0o700));
    }
    Ok(builder.prefix(".pond-recording-").tempdir_in(parent)?)
}

pub(super) fn record(
    dest: &Path,
    log_capture: Option<Arc<LogCapture>>,
    work: impl FnOnce() -> Result<()>,
) -> Result<()> {
    let staging = match stage(dest) {
        Ok(staging) => staging,
        Err(error) => {
            log::error!(
                "Sprintr recording incomplete at {}: {error:#}",
                dest.display()
            );
            return work();
        }
    };
    let mut depth = 0;
    let mut start = || {
        depth = configure()?;
        let directory = staging.path();
        if let Some(mode) = std::env::var_os("POND_SPRINTR_WRITER") {
            if mode == "legible" {
                return start_legible(directory);
            }
            anyhow::ensure!(
                mode == "threaded",
                "POND_SPRINTR_WRITER must be threaded or legible"
            );
        }
        start_threaded(directory)
    };
    let (command, finish) = execute(start(), log_capture, work);
    let status = finish.and_then(|()| {
        // Return PCs are meaningful only in this execution's address space.
        if depth != 0 {
            let guid = utilities::recording::execution_guid();
            let file =
                fs::File::create_new(staging.path().join(format!("modules-{guid:032x}.json")))?;
            serde_json::to_writer(
                file,
                &sprintr_prototype::symbols::ModuleMap::current_process()?,
            )?;
        }
        Ok(())
    });
    publish(staging, dest, status, command.is_ok());
    command
}

#[cfg(feature = "sprintr-bench")]
pub(super) fn benchmark(mode: &std::ffi::OsStr, work: impl FnOnce() -> Result<()>) -> Result<()> {
    use sprintr_otap::recording::benchmark::{copy_sink, queue_sink};
    use sprintr_prototype::otap::LogRow;
    use std::hint::black_box;
    use std::io::{self, Write};
    use std::sync::atomic::{AtomicUsize, Ordering};

    struct Counter<S> {
        rows: usize,
        stack_bytes: usize,
        sink: Option<S>,
    }

    impl<S: Sink> Sink for Counter<S> {
        fn accept(&mut self, row: LogRow<'_>) -> io::Result<()> {
            let stack_bytes = row.stack.len();
            if let Some(sink) = &mut self.sink {
                sink.accept(row)?;
            } else {
                _ = black_box(&row);
            }
            self.rows += 1;
            self.stack_bytes += stack_bytes;
            Ok(())
        }

        fn flush(&mut self) -> io::Result<()> {
            if let Some(sink) = &mut self.sink {
                sink.flush()?;
            }
            if self.rows != 0 {
                writeln!(
                    io::stderr().lock(),
                    "sprintr_rows={}\nsprintr_stack_bytes={}",
                    self.rows,
                    self.stack_bytes
                )?;
                self.rows = 0;
                self.stack_bytes = 0;
            }
            Ok(())
        }
    }

    fn counted(sink: Option<impl Sink + Send + 'static>) -> Result<ProcessRecording> {
        let counter = Counter {
            rows: 0,
            stack_bytes: 0,
            sink,
        };
        Ok(Logger::new(counter, RECORD_BYTES).start_process()?)
    }

    let sealed = Arc::new(AtomicUsize::new(0));
    let start = || {
        let sink = match mode.to_str() {
            Some("capture") => None,
            Some("copy") => return counted(Some(copy_sink())),
            Some("queue") => return counted(Some(queue_sink(BATCH_BYTES)?)),
            Some("batch") => {
                let sealed = Arc::clone(&sealed);
                Some(batch_sink(move |logs| {
                    _ = black_box(logs);
                    _ = sealed.fetch_add(1, Ordering::Relaxed);
                    Ok(())
                })?)
            }
            _ => anyhow::bail!("POND_SPRINTR_BENCH must be capture, copy, queue or batch"),
        };
        counted(sink)
    };
    // Benchmark controls are assertions about the measurement itself.
    _ = configure()?;
    let (command, finish) = execute(Ok(start()?), None, work);
    command?;
    finish?;
    writeln!(
        io::stderr().lock(),
        "sprintr_batches={}",
        sealed.load(Ordering::Relaxed)
    )?;
    Ok(())
}
