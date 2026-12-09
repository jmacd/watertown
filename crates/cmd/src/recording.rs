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
use std::{any::Any, fs, path::Path};

struct DataFusionTasks;
type Output = Box<dyn Any + Send>;

impl JoinSetTracer for DataFusionTasks {
    fn trace_future(&self, future: BoxFuture<'static, Output>) -> BoxFuture<'static, Output> {
        if Context::current().span().is_none() {
            return future;
        }
        Box::pin(future.instrument(span!("DataFusion task").into_owner()))
    }

    fn trace_block(
        &self,
        work: Box<dyn FnOnce() -> Output + Send>,
    ) -> Box<dyn FnOnce() -> Output + Send> {
        if Context::current().span().is_none() {
            return work;
        }
        let owner = span!("DataFusion blocking task").into_owner();
        Box::new(move || owner.in_scope(work))
    }
}

pub(super) fn record(dest: &Path, work: impl FnOnce() -> Result<()>) -> Result<()> {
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
        uuid::Uuid::new_v4().as_u128().try_into()?,
        "watertown".into(),
        1024u16.try_into()?,
        (8usize << 20).try_into()?,
        move |batch| write_partition(&directory, batch),
    )?;
    set_join_set_tracer(&DataFusionTasks)?;
    let recorder = Logger::new(sink, (256usize << 10).try_into()?).start_process()?;
    let command = span!("pond").in_scope(work);
    let publish = recorder.finish().and_then(|()| {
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
