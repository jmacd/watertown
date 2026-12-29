// SPDX-FileCopyrightText: 2025 Caspar Water Company
//
// SPDX-License-Identifier: Apache-2.0

//! A [`ContentSource`] whose physical storage traffic is charged to a budget.
//!
//! # What this wrapper is still for
//!
//! Not for charging: the budget is bound to the remote's URL for as long as
//! the guard lives, so every request the inner source makes is charged whether
//! it passes through this type or not.  A pull also reads the *local* pond,
//! and that traffic is structurally outside the budget because it goes to a
//! different remote -- a fact of where the bytes go rather than of when the
//! call was made.
//!
//! What is left is translation.  A budget's refusal reaches a caller flattened
//! into an `object_store` error, and [`Self::charged`] turns it back into
//! [`StewardError::RateLimited`] so an exhausted limit reads as a throttle
//! rather than as an outage.  Holding the guard here also ties the budget's
//! lifetime to the source's, which is what keeps a [`BlobReader`] metered
//! while it drains.

use std::collections::{HashMap, HashSet};
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll};

use async_trait::async_trait;
use tokio::io::{AsyncRead, ReadBuf};
use uuid::Uuid;

use crate::StewardError;
use crate::content_source::{BlobReader, ContentSource};
use crate::limiter::LimiterSet;
use crate::storage_meter::MeterGuard;
use sync_store::PublicationState;
use sync_store::content::{ObjectHash, PackDescriptor, PublicationRecord};

utilities::sprintr::attributes! {
    /// Content address requested through the metered source
    address: str = "watertown.pull.object";
    /// Kind of immutable data requested
    object_kind: str = "watertown.pull.kind";
    /// Bytes returned to the caller, independent of physical storage traffic
    bytes_returned: u64 = "watertown.pull.bytes_returned";
    /// Whether the reader observed EOF, a read error, or neither before drop
    stream_outcome: str = "watertown.pull.stream_outcome";
}

fn record_read(hash: ObjectHash, kind: &str, bytes: Option<&[u8]>) {
    if let Some(bytes) = bytes {
        utilities::pond_trace_event!(
            "read {} {}: {} bytes",
            object_kind = kind,
            address = hash.to_hex(),
            bytes_returned = bytes.len() as u64
        );
    } else {
        utilities::pond_trace_event!("opened {} {}", object_kind = kind, address = hash.to_hex());
    }
}

struct ObservedBlob {
    inner: BlobReader,
    hash: ObjectHash,
    bytes: u64,
    outcome: &'static str,
}

impl ObservedBlob {
    fn wrap(hash: ObjectHash, inner: BlobReader) -> BlobReader {
        if !utilities::recording::active() {
            return inner;
        }
        record_read(hash, "blob_stream", None);
        Box::new(Self {
            inner,
            hash,
            bytes: 0,
            outcome: "dropped",
        })
    }
}

impl AsyncRead for ObservedBlob {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<std::io::Result<()>> {
        let before = buf.remaining();
        let result = Pin::new(&mut self.inner).poll_read(cx, buf);
        match &result {
            Poll::Ready(Ok(())) if before > 0 => {
                let read = before - buf.remaining();
                self.bytes += read as u64;
                if read == 0 && self.outcome != "error" {
                    self.outcome = "eof";
                }
            }
            Poll::Ready(Err(_)) => self.outcome = "error",
            _ => {}
        }
        result
    }
}

impl Drop for ObservedBlob {
    fn drop(&mut self) {
        utilities::pond_trace_event!(
            "read {} {}: {} bytes ({})",
            object_kind = "blob_stream",
            address = self.hash.to_hex(),
            bytes_returned = self.bytes,
            stream_outcome = self.outcome
        );
    }
}

/// Wraps a source so every request it makes to a remote store is charged.
pub struct MeteredSource {
    inner: Arc<dyn ContentSource>,
    guard: MeterGuard,
}

impl MeteredSource {
    /// Take `limits` for the wrapper's lifetime, leaving the caller's set
    /// empty until [`Self::finish`] returns it.
    pub fn new(inner: Arc<dyn ContentSource>, url: &str, limits: &mut LimiterSet) -> Self {
        Self {
            inner,
            guard: MeterGuard::new(url, limits),
        }
    }

    /// Adopt a guard that is already charging, so the work that produced
    /// `inner` is billed to the same budget as the work done through it.
    ///
    /// Opening a remote is not a local act -- it lists the log and reads every
    /// commit since the last checkpoint -- so the open belongs inside the
    /// budget rather than in front of it.
    pub fn with_guard(inner: Arc<dyn ContentSource>, guard: MeterGuard) -> Self {
        Self { inner, guard }
    }

    /// Return the spending to `limits`, and report the refusal that stopped
    /// the work if a budget said no.
    pub fn finish(self, limits: &mut LimiterSet) -> Option<StewardError> {
        self.guard.finish(limits)
    }

    /// Map a storage-layer failure back to the refusal that caused it.
    ///
    /// The object store can only return its own error type, so a budget's
    /// "no" arrives flattened into a string.  Preferring the recorded refusal
    /// keeps [`StewardError::RateLimited`] intact, which is what tells an
    /// operator nothing is broken.
    fn charged<T>(&self, outcome: Result<T, StewardError>) -> Result<T, StewardError> {
        match outcome {
            Err(e) => Err(self.guard.refusal().unwrap_or(e)),
            ok => ok,
        }
    }
}

#[async_trait]
impl ContentSource for MeteredSource {
    fn pond_id(&self) -> Uuid {
        self.inner.pond_id()
    }

    async fn get_tip(&self, ref_name: &str) -> Result<Option<ObjectHash>, StewardError> {
        let outcome = self.inner.get_tip(ref_name).await;
        self.charged(outcome)
    }

    async fn get_publication_state(
        &self,
        ref_name: &str,
    ) -> Result<Option<PublicationState>, StewardError> {
        let outcome = self.inner.get_publication_state(ref_name).await;
        self.charged(outcome)
    }

    async fn get_publication_record(
        &self,
        hash: ObjectHash,
    ) -> Result<Option<PublicationRecord>, StewardError> {
        let record = self.charged(self.inner.get_publication_record(hash).await)?;
        if record.is_some() {
            record_read(hash, "publication", None);
        }
        Ok(record)
    }

    async fn get_publication_pack(
        &self,
        descriptor: PackDescriptor,
    ) -> Result<Option<Vec<u8>>, StewardError> {
        let bytes = self.charged(self.inner.get_publication_pack(descriptor).await)?;
        if let Some(data) = &bytes {
            record_read(descriptor.pack_hash, "pack_index", Some(data));
        }
        Ok(bytes)
    }

    async fn get_object(&self, hash: ObjectHash) -> Result<Option<Vec<u8>>, StewardError> {
        let bytes = self.charged(self.inner.get_object(hash).await)?;
        if let Some(data) = &bytes {
            record_read(hash, "object", Some(data));
        }
        Ok(bytes)
    }

    async fn object_size(&self, hash: ObjectHash) -> Result<Option<u64>, StewardError> {
        let outcome = self.inner.object_size(hash).await;
        self.charged(outcome)
    }

    async fn get_objects(
        &self,
        hashes: &[ObjectHash],
    ) -> Result<HashMap<ObjectHash, Vec<u8>>, StewardError> {
        let objects = self.charged(self.inner.get_objects(hashes).await)?;
        if utilities::recording::active() {
            for (&hash, data) in &objects {
                record_read(hash, "object", Some(data));
            }
        }
        Ok(objects)
    }

    async fn has_blob(&self, hash: ObjectHash) -> Result<bool, StewardError> {
        let outcome = self.inner.has_blob(hash).await;
        self.charged(outcome)
    }

    async fn list_blobs(&self) -> Result<HashSet<ObjectHash>, StewardError> {
        let outcome = self.inner.list_blobs().await;
        self.charged(outcome)
    }

    async fn get_blob_reader(&self, hash: ObjectHash) -> Result<Option<BlobReader>, StewardError> {
        let reader = self.charged(self.inner.get_blob_reader(hash).await)?;
        Ok(reader.map(|reader| ObservedBlob::wrap(hash, reader)))
    }

    async fn get_series_pack(
        &self,
        series_hash: ObjectHash,
    ) -> Result<Option<PackDescriptor>, StewardError> {
        let outcome = self.inner.get_series_pack(series_hash).await;
        self.charged(outcome)
    }

    async fn get_consolidated_series_pack(
        &self,
        series_hash: ObjectHash,
    ) -> Result<Option<PackDescriptor>, StewardError> {
        let outcome = self.inner.get_consolidated_series_pack(series_hash).await;
        self.charged(outcome)
    }

    async fn list_pack_hashes(
        &self,
        series_hash: ObjectHash,
    ) -> Result<HashSet<ObjectHash>, StewardError> {
        let outcome = self.inner.list_pack_hashes(series_hash).await;
        self.charged(outcome)
    }

    async fn get_pack_index(
        &self,
        series_hash: ObjectHash,
        pack_hash: ObjectHash,
    ) -> Result<Option<Vec<u8>>, StewardError> {
        let bytes = self.charged(self.inner.get_pack_index(series_hash, pack_hash).await)?;
        if let Some(data) = &bytes {
            record_read(pack_hash, "pack_index", Some(data));
        }
        Ok(bytes)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tokio::io::AsyncReadExt;
    use utilities::sprintr::{Argument, Logger, Message, span};

    #[test]
    fn blob_bytes_distinguish_partial_consumption_and_eof() {
        let mut logger = Logger::new(Vec::new());
        logger.start().unwrap();
        logger.with_default(|| {
            let _root = span!("pull").enter();
            futures::executor::block_on(async {
                let open =
                    || ObservedBlob::wrap(ObjectHash::of_bytes(b"hello"), Box::new(&b"hello"[..]));
                let mut prefix = open();
                let mut buf = [0; 2];
                _ = prefix.read_exact(&mut buf).await.unwrap();
                assert_eq!(&buf, b"he");
                assert_eq!(prefix.read(&mut []).await.unwrap(), 0);
                drop(prefix);
                let mut full = open();
                let mut data = Vec::new();
                _ = full.read_to_end(&mut data).await.unwrap();
                assert_eq!(data, b"hello");
            });
        });
        let closed: Vec<_> = serde_json::Deserializer::from_slice(&logger.into_inner())
            .into_iter::<Message>()
            .map(|e| e.unwrap().args)
            .filter(|args| args.len() == 4 && args[0] == Argument::String("blob_stream".into()))
            .map(|args| (args[2].clone(), args[3].clone()))
            .collect();
        assert_eq!(
            closed,
            [
                (Argument::Unsigned(2), Argument::String("dropped".into())),
                (Argument::Unsigned(5), Argument::String("eof".into())),
            ]
        );
    }
}
