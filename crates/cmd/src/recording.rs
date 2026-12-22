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
use sprintr_prototype::{Context, Instrument, ProcessRecording, is_writing, span};
use std::num::{NonZeroU16, NonZeroUsize};
use std::sync::{Arc, Mutex, RwLock};
use std::{any::Any, fs, path::Path};

#[cfg(unix)]
pub(super) mod spool;

pub(super) struct LogCapture {
    active: RwLock<bool>,
    filter: env_filter::Filter,
    bridge: sprintr_prototype::log_bridge::LogBridge,
    failure: Mutex<Option<String>>,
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
                && *self.capture.active.read().expect("capture gate poisoned"))
    }
    fn log(&self, r: &log::Record<'_>) {
        self.stderr.log(r);
        if is_writing() || !self.capture.filter.matches(r) {
            return;
        }
        let active = self.capture.active.read().expect("capture gate poisoned");
        if *active && let Err(e) = self.capture.bridge.record(r) {
            _ = self
                .capture
                .failure
                .lock()
                .expect("capture error mutex poisoned")
                .get_or_insert_with(|| e.to_string());
        }
    }
    fn flush(&self) {
        self.stderr.flush();
    }
}

pub(super) fn init_logger(stderr: env_logger::Logger) -> Result<Option<Arc<LogCapture>>> {
    let mut max = stderr.filter();
    if std::env::var_os("POND_SPRINTR_DIR").is_some()
        && let Some(spec) = std::env::var_os("POND_SPRINTR_LOG")
    {
        let spec = spec
            .to_str()
            .filter(|s| !s.is_empty())
            .context("POND_SPRINTR_LOG must be a nonempty UTF-8 filter")?;
        let filter = env_filter::Builder::new()
            .try_parse(spec)
            .context("invalid POND_SPRINTR_LOG")?
            .build();
        max = max.max(filter.filter());
        let capture = Arc::new(LogCapture {
            active: RwLock::new(false),
            filter,
            bridge: Default::default(),
            failure: Mutex::default(),
        });
        log::set_boxed_logger(Box::new(Outputs {
            stderr,
            capture: Arc::clone(&capture),
        }))?;
        log::set_max_level(max);
        Ok(Some(capture))
    } else {
        log::set_boxed_logger(Box::new(stderr))?;
        log::set_max_level(max);
        Ok(None)
    }
}

struct DataFusionTasks;
type Output = Box<dyn Any + Send>;

impl JoinSetTracer for DataFusionTasks {
    fn trace_future(&self, future: BoxFuture<'static, Output>) -> BoxFuture<'static, Output> {
        if Context::current().span().is_none() {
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
        if Context::current().span().is_none() {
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

fn run(
    start: impl FnOnce() -> Result<ProcessRecording>,
    log_capture: Option<Arc<LogCapture>>,
    work: impl FnOnce() -> Result<()>,
    publish: impl FnOnce(usize) -> std::io::Result<()>,
) -> Result<()> {
    let depth = configure_stack()?;
    #[cfg(feature = "sprintr-bench")]
    if let Some(value) = std::env::var_os("POND_SPRINTR_PROFILE") {
        anyhow::ensure!(value == "1", "set POND_SPRINTR_PROFILE=1 or leave it unset");
        sprintr_prototype::otap::profile::enable();
    }
    set_join_set_tracer(&DataFusionTasks)?;
    let recorder = start()?;
    let (command, finish) = execute(recorder, log_capture, work);
    match (command, finish.and_then(|()| publish(depth))) {
        (Err(command), Err(recording)) => {
            Err(command.context(format!("recording also failed: {recording}")))
        }
        (result, Ok(())) => result,
        (Ok(()), Err(e)) => Err(e).context("could not publish Sprintr recording"),
    }
}

fn execute(
    recorder: ProcessRecording,
    log_capture: Option<Arc<LogCapture>>,
    work: impl FnOnce() -> Result<()>,
) -> (Result<()>, std::io::Result<()>) {
    if let Some(logs) = &log_capture {
        *logs.active.write().expect("capture gate poisoned") = true;
    }
    let command = span!("pond").in_scope(work);
    let failure = log_capture.and_then(|logs| {
        *logs.active.write().expect("capture gate poisoned") = false;
        logs.failure
            .lock()
            .expect("capture error mutex poisoned")
            .take()
    });
    let finish = recorder.finish().and_then(|()| {
        if let Some(message) = failure {
            return Err(std::io::Error::other(message));
        }
        Ok(())
    });
    (command, finish)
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

pub(super) fn record(
    dest: &Path,
    log_capture: Option<Arc<LogCapture>>,
    work: impl FnOnce() -> Result<()>,
) -> Result<()> {
    anyhow::ensure!(
        !dest.try_exists()?,
        "recording destination already exists: {}",
        dest.display()
    );
    let parent = dest
        .parent()
        .filter(|p| !p.as_os_str().is_empty())
        .unwrap_or(Path::new("."));
    let staging = tempfile::Builder::new()
        .prefix(".pond-recording-")
        .tempdir_in(parent)?;
    let start = || {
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
    run(start, log_capture, work, |depth| {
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
        // Reserve the requested name exclusively, then replace our empty
        // directory with the completed recording on the same filesystem.
        fs::create_dir(dest)?;
        fs::rename(staging.path(), dest)
    })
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
    run(start, None, work, |_| {
        writeln!(
            io::stderr().lock(),
            "sprintr_batches={}",
            sealed.load(Ordering::Relaxed)
        )
    })
}
