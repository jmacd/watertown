// SPDX-FileCopyrightText: 2026 Caspar Water Company
//
// SPDX-License-Identifier: Apache-2.0

//! Per-store identities. A request owns the span; its submitting operation
//! and any nested oplog lookup keep their own, separate roles.

use crate::TinyFsPathBuilder;
use futures::{StreamExt, stream::BoxStream};
use object_store::{GetOptions, GetResult, GetResultPayload, ObjectMeta, Result};
use serde_json::json;
use std::{collections::HashMap, io, ops::Range, sync::Mutex, task::Poll};
use tinyfs::{FileID, FileVersionInfo, RecordName};
use utilities::{
    recording::{self, active, best_effort, execution_guid},
    sprintr::{self, Context, EntityContext, Instrument, Span, info, span},
};

sprintr::entities! {
    /// Registered TinyFS store instance
    #[anonymous]
    store = "object_store.store";
    /// File identity in the originating pond
    #[anonymous]
    file = "tinyfs.file";
    /// One live record of a file, including the occurrence rank
    #[anonymous]
    version = "tinyfs.file_version";
    /// Exact version address in this store
    #[anonymous]
    stored_object = "object_store.object";
}

sprintr::attributes! {
    /// Store serving the request
    store_role: entity(store) = "watertown.io.store";
    /// File being selected or read
    file_role: entity(file) = "watertown.io.file";
    /// Selected version of the file
    version_role: entity(version) = "watertown.io.version";
    /// Versioned object being accessed
    object_role: entity(stored_object) = "watertown.io.target";
    /// Original range or request kind, before clipping to object size
    requested: str = "watertown.io.requested";
    /// Completion of a storage operation
    outcome: str = "watertown.io.outcome";
    /// Reported object store error
    io_error: str = "watertown.io.error";
    /// Candidate's row and schema disposition
    disposition: str = "watertown.scan.disposition";
    /// Rule applied before row pruning
    selection: str = "watertown.scan.version_selection";
    /// Inclusive event-time lower limit, in microseconds
    time_lo: str = "watertown.scan.event_time_lo";
    /// Exclusive version watermark
    version_gt: str = "watertown.scan.version_gt";
    /// Uncoalesced ranges submitted by the reader
    ranges: [String] = "watertown.io.ranges";
}

#[derive(Default)]
pub(crate) struct StoreTrace(Mutex<Registry>);

#[derive(Default)]
struct Registry {
    store: Option<EntityContext>,
    files: HashMap<FileID, EntityContext>,
    objects: HashMap<(FileID, RecordName), EntityContext>,
    versions: HashMap<(FileID, RecordName, i64, Option<String>), EntityContext>,
}

impl StoreTrace {
    fn scope(
        &self,
        id: Option<FileID>,
        name: Option<RecordName>,
        info: Option<&FileVersionInfo>,
    ) -> io::Result<Context> {
        let mut cx = Context::current();
        for key in [&store_role, &file_role, &object_role, &version_role] {
            _ = cx.remove(key)?;
        }
        let mut reg = self
            .0
            .lock()
            .map_err(|_| io::Error::other("I/O registry poisoned"))?;
        let guid = execution_guid();
        if reg.store.is_none() {
            let target = cx.in_scope(|| {
                store.publish(
                    guid,
                    json!({"display.name":"TinyFS: tinyfs:///","url":"tinyfs:///"}),
                )
            })?;
            reg.store = Some(store_role.context(&target)?);
        }
        cx.insert(
            reg.store
                .as_ref()
                .ok_or_else(|| io::Error::other("missing store role"))?
                .clone(),
        );
        let Some(id) = id else { return Ok(cx) };
        if let std::collections::hash_map::Entry::Vacant(slot) = reg.files.entry(id) {
            let target =
                cx.in_scope(|| {
                    file.publish(guid, json!({
                    "display.name": format!("{}: {}", id.entry_type().as_str(), id.node_id()),
                    "file_id": id.to_string(),
                    "node": id.node_id().to_string(),
                    "partition": id.part_id().to_string(),
                    "pond": id.pond_id().to_string()
                }))
                })?;
            _ = slot.insert(file_role.context(&target)?);
        }
        cx.insert(reg.files[&id].clone());
        let Some(name) = name else { return Ok(cx) };
        let key = (id, name);
        if let std::collections::hash_map::Entry::Vacant(slot) = reg.objects.entry(key) {
            let target = cx.in_scope(|| {
                stored_object.publish(
                    guid,
                    json!({
                        "display.name":format!("{name}.parquet: {}",id.node_id()),
                        "location":TinyFsPathBuilder::specific_version(&id,name)
                    }),
                )
            })?;
            _ = slot.insert(object_role.context(&target)?);
        }
        cx.insert(reg.objects[&key].clone());
        // A requested address can be missing. Publish version facts only once
        // the persistence layer has supplied the actual record.
        let Some(v) = info else { return Ok(cx) };
        let record = (id, name, v.timestamp, v.blake3.clone());
        if let std::collections::hash_map::Entry::Vacant(slot) = reg.versions.entry(record.clone())
        {
            let (min, max) = v.event_times();
            let target = cx.in_scope(|| {
                version.publish(guid,json!({
                    "display.name": format!("Version {name}: {}", id.node_id()),
                    "version": v.version,
                    "occurrence": v.occurrence,
                    "size": v.size,
                    "timestamp_us": v.timestamp,
                    "blake3": v.blake3,
                    "schema_fingerprint": v.extended_metadata.as_ref().and_then(|m| m.series_schema_fingerprint.as_ref()),
                    "min_event_time": min,
                    "max_event_time": max
                }))
            })?;
            _ = slot.insert(version_role.context(&target)?);
        }
        cx.insert(reg.versions[&record].clone());
        Ok(cx)
    }

    pub fn for_session(context: &tinyfs::ProviderContext) -> Option<std::sync::Arc<Self>> {
        if !active() {
            return None;
        }
        context
            .datafusion_session
            .state_ref()
            .read()
            .config()
            .get_extension::<Self>()
    }

    pub fn selecting(
        &self,
        id: FileID,
        rule: &crate::VersionSelection,
        bounds: tinyfs::SeriesReadBounds,
    ) {
        let Some(cx) = best_effort(self.scope(Some(id), None, None)) else {
            return;
        };
        cx.in_scope(|| {
            info!(
                "select versions: {}",
                selection = rule.to_cache_string().as_str()
            );
            if let Some(lo) = bounds.event_time_lo {
                info!("event time >= {}", time_lo = lo.to_string().as_str());
            }
            if let Some(gt) = bounds.version_gt {
                info!("version > {}", version_gt = gt.to_string().as_str());
            }
        });
    }

    pub fn candidate(&self, id: FileID, info: &FileVersionInfo, decision: &str) -> Option<Context> {
        if !active() {
            return None;
        }
        let cx = best_effort(self.scope(Some(id), Some(info.record_name()), Some(info)))?;
        cx.in_scope(|| info!("version candidate: {}", disposition = decision));
        Some(cx)
    }

    pub fn metadata(&self, id: FileID, v: &FileVersionInfo, meta: &ObjectMeta) -> Option<Context> {
        if !active() {
            return None;
        }
        let cx = best_effort(self.scope(Some(id), Some(v.record_name()), Some(v)))?;
        cx.in_scope(|| {
            info!(
                "object metadata: {} bytes, last modified {}",
                recording::object_size = meta.size,
                recording::object_modified = meta.last_modified.to_rfc3339().as_str()
            )
        });
        Some(cx)
    }

    pub fn get(
        &self,
        id: Option<FileID>,
        name: Option<RecordName>,
        path: &str,
        options: &GetOptions,
    ) -> Option<Request> {
        let cx = best_effort(self.scope(id, name, None))?;
        let path = recording::detail(path);
        let owner = cx.in_scope(|| {
            if options.head {
                span!(attributes = [recording::object.bind(path)], "TinyFS HEAD")
            } else if let Some(range) = &options.range {
                span!(
                    attributes = [
                        recording::object.bind(path),
                        requested.bind(format!("{range:?}"))
                    ],
                    "TinyFS range GET"
                )
            } else {
                span!(attributes = [recording::object.bind(path)], "TinyFS GET")
            }
        });
        Request::new(owner)
    }

    pub fn batch(
        &self,
        id: Option<FileID>,
        name: Option<RecordName>,
        path: &str,
        parts: &[Range<u64>],
    ) -> Option<Request> {
        let cx = best_effort(self.scope(id, name, None))?;
        let path = recording::detail(path);
        let parts = parts
            .iter()
            .map(|r| format!("{}..{}", r.start, r.end))
            .collect::<Vec<_>>();
        Request::new(cx.in_scope(|| {
            span!(
                attributes = [recording::object.bind(path), ranges.bind(&parts)],
                "TinyFS get_ranges"
            )
        }))
    }

    pub fn list(&self, id: Option<FileID>, prefix: Option<&str>) -> Option<Request> {
        let cx = best_effort(self.scope(id, None, None))?;
        Request::new(cx.in_scope(|| {
            span!(
                attributes = [recording::object.bind(recording::detail(prefix.unwrap_or("")))],
                "TinyFS LIST"
            )
        }))
    }
}

pub(crate) fn input(scope: &Context, decision: &str) {
    scope.in_scope(|| info!("provider input: {}", disposition = decision));
}

pub(crate) struct Request {
    owner: Option<Span>,
    cx: Context,
}

impl Request {
    fn new(owner: Span) -> Option<Self> {
        let mut cx = owner.context().clone();
        cx.insert(recording::span_role(&owner, &recording::io_request)?);
        Some(Self {
            owner: Some(owner),
            cx,
        })
    }
    fn finish(&mut self, status: &str) {
        if let Some(owner) = self.owner.take() {
            self.cx.in_scope(|| info!("I/O {}", outcome = status));
            owner.end();
        }
    }
    fn check<T>(&mut self, result: Result<T>) -> Result<T> {
        if let Err(err) = &result {
            self.cx.in_scope(|| {
                info!(
                    "I/O error: {}",
                    io_error = recording::detail(&err.to_string())
                )
            });
            self.finish("failed");
        }
        result
    }
    pub async fn run<T>(&mut self, work: impl Future<Output = Result<T>>) -> Result<T> {
        let result = work.instrument(self.cx.clone()).await;
        self.check(result)
    }
    pub fn resolved(
        &mut self,
        trace: &StoreTrace,
        id: FileID,
        v: &FileVersionInfo,
        meta: &ObjectMeta,
    ) {
        if let Some(cx) = self.cx.in_scope(|| trace.metadata(id, v, meta)) {
            self.cx = cx;
        }
    }
    pub async fn batch<T>(mut self, work: impl Future<Output = Result<T>>) -> Result<T> {
        let result = self.run(work).await?;
        self.finish("complete");
        Ok(result)
    }
    pub fn response(mut self, mut result: GetResult, head: bool, ranged: bool) -> GetResult {
        if head || ranged {
            self.finish("complete");
        } else {
            let size = result.meta.size;
            let path = result.meta.location.clone();
            let GetResultPayload::Stream(inner) = result.payload else {
                recording::incomplete("cannot observe a non-streaming TinyFS body");
                return result;
            };
            let mut pos = result.range.start;
            result.payload = GetResultPayload::Stream(self.stream(inner, move |bytes| {
                let n = bytes.len() as u64;
                info!(
                    "read {} bytes from {} at {} of {}",
                    recording::bytes_read = n,
                    recording::object = recording::detail(path.as_ref()),
                    recording::byte_offset = pos,
                    recording::object_size = size
                );
                pos += n;
            }));
        }
        result
    }
    pub fn stream<T: Send + 'static>(
        self,
        inner: BoxStream<'static, Result<T>>,
        item: impl FnMut(&T) + Send + Unpin + 'static,
    ) -> BoxStream<'static, Result<T>> {
        ObservedStream {
            request: self,
            inner: Some(inner),
            item,
            failed: false,
        }
        .boxed()
    }
}
impl Drop for Request {
    fn drop(&mut self) {
        self.finish("cancelled");
    }
}
struct ObservedStream<T, F> {
    request: Request,
    inner: Option<BoxStream<'static, Result<T>>>,
    item: F,
    failed: bool,
}
impl<T, F: FnMut(&T) + Unpin> futures::Stream for ObservedStream<T, F> {
    type Item = Result<T>;
    fn poll_next(
        self: std::pin::Pin<&mut Self>,
        poll: &mut std::task::Context<'_>,
    ) -> Poll<Option<Self::Item>> {
        let this = self.get_mut();
        let Some(inner) = &mut this.inner else {
            return Poll::Ready(None);
        };
        let next = this.request.cx.in_scope(|| inner.as_mut().poll_next(poll));
        match &next {
            Poll::Ready(Some(Ok(value))) => this.request.cx.in_scope(|| (this.item)(value)),
            Poll::Ready(Some(Err(err))) => {
                this.failed = true;
                this.request.cx.in_scope(|| {
                    info!(
                        "stream error: {}",
                        io_error = recording::detail(&err.to_string())
                    )
                });
            }
            Poll::Ready(None) => {
                this.request.cx.in_scope(|| drop(this.inner.take()));
                this.request
                    .finish(if this.failed { "failed" } else { "complete" });
            }
            Poll::Pending => {}
        }
        next
    }
}
impl<T, F> Drop for ObservedStream<T, F> {
    fn drop(&mut self) {
        self.request.cx.in_scope(|| drop(self.inner.take()));
        if self.failed {
            self.request.finish("failed");
        }
    }
}
