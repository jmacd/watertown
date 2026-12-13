// SPDX-FileCopyrightText: 2026 Caspar Water Company
//
// SPDX-License-Identifier: Apache-2.0

use anyhow::{Context as _, Result};
use datafusion_common_runtime::{JoinSetTracer, set_join_set_tracer};
use futures::future::BoxFuture;
use sprintr_otap::{
    BatchSink, Logger,
    recording::{create_tables, write_partition},
};
use sprintr_prototype::{Context, Instrument, span};
use std::sync::{Arc, Mutex, RwLock};
use std::{any::Any, fs, path::Path};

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
            || (!sprintr_prototype::otap::is_writing()
                && self.capture.filter.enabled(m)
                && *self.capture.active.read().expect("capture gate poisoned"))
    }
    fn log(&self, r: &log::Record<'_>) {
        self.stderr.log(r);
        if sprintr_prototype::otap::is_writing() || !self.capture.filter.matches(r) {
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
    create_tables(staging.path())?;
    let directory = staging.path().to_owned();
    let sink = BatchSink::new(
        utilities::recording::execution_guid(),
        "watertown".into(),
        1024u16.try_into()?,
        (8usize << 20).try_into()?,
        move |batch| write_partition(&directory, batch),
    )?;
    set_join_set_tracer(&DataFusionTasks)?;
    let recorder = Logger::new(sink, (256usize << 10).try_into()?).start_process()?;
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
    let publish = recorder.finish().and_then(|()| {
        if let Some(message) = failure {
            return Err(std::io::Error::other(message));
        }
        // Return PCs are meaningful only in this execution's address space.
        if sprintr_prototype::DEFAULT_STACK_DEPTH != 0 {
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
    });
    match (command, publish) {
        (Err(command), Err(recording)) => {
            Err(command.context(format!("recording also failed: {recording}")))
        }
        (result, Ok(())) => result,
        (Ok(()), Err(e)) => Err(e).context("could not publish OTAP recording"),
    }
}
