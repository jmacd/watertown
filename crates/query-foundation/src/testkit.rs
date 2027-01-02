// SPDX-FileCopyrightText: 2026 Caspar Water Company
//
// SPDX-License-Identifier: Apache-2.0

//! Real-Parquet fixtures and an instrumented in-memory object store.

use std::fmt;
use std::sync::Arc;

use arrow::datatypes::SchemaRef;
use arrow::record_batch::RecordBatch;
use async_trait::async_trait;
use datafusion::error::{DataFusionError, Result};
use datafusion::execution::context::{SessionConfig, SessionContext};
use futures::stream::{self, BoxStream};
use futures::{StreamExt, TryStreamExt};
use object_store::memory::InMemory;
use object_store::path::Path;
use object_store::{
    CopyOptions, GetOptions, GetResult, ListResult, MultipartUpload, ObjectMeta, ObjectStore,
    ObjectStoreExt, PutMultipartOptions, PutOptions, PutPayload, PutResult,
};
use parquet::arrow::ArrowWriter;
use parquet::basic::Compression;
use parquet::file::properties::WriterProperties;
use url::Url;

use crate::metrics::ObjectStoreMetrics;
use crate::overlap::OverlapPolicy;
use crate::snapshot::{ChunkDescriptor, DatasetSnapshot, EventTimeContract, ObjectDescriptor};
use crate::statistics::TimeInterval;

const STORE_URL: &str = "memory://query-foundation";

/// Object store wrapper that measures successful read work.
#[derive(Debug)]
pub struct InstrumentedObjectStore {
    inner: Arc<dyn ObjectStore>,
    metrics: Arc<ObjectStoreMetrics>,
    ordered_listing: bool,
}

impl InstrumentedObjectStore {
    /// Wrap an object store with shared counters.
    #[must_use]
    pub fn new(inner: Arc<dyn ObjectStore>, metrics: Arc<ObjectStoreMetrics>) -> Self {
        Self {
            inner,
            metrics,
            ordered_listing: false,
        }
    }

    /// Match an ordered store URL when the underlying filesystem lists in
    /// directory order. `list_with_offset` filters this stream.
    #[must_use]
    pub fn with_ordered_listing(mut self) -> Self {
        self.ordered_listing = true;
        self
    }
}

fn ordered_listing(
    entries: BoxStream<'static, object_store::Result<ObjectMeta>>,
) -> BoxStream<'static, object_store::Result<ObjectMeta>> {
    stream::once(async move {
        let mut entries = entries.try_collect::<Vec<_>>().await?;
        entries.sort_unstable_by(|a, b| a.location.cmp(&b.location));
        Ok::<_, object_store::Error>(stream::iter(entries.into_iter().map(Ok)))
    })
    .try_flatten()
    .boxed()
}

impl fmt::Display for InstrumentedObjectStore {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(formatter, "InstrumentedObjectStore({})", self.inner)
    }
}

#[async_trait]
impl ObjectStore for InstrumentedObjectStore {
    async fn put_opts(
        &self,
        location: &Path,
        payload: PutPayload,
        options: PutOptions,
    ) -> object_store::Result<PutResult> {
        self.inner.put_opts(location, payload, options).await
    }

    async fn put_multipart_opts(
        &self,
        location: &Path,
        options: PutMultipartOptions,
    ) -> object_store::Result<Box<dyn MultipartUpload>> {
        self.inner.put_multipart_opts(location, options).await
    }

    async fn get_opts(
        &self,
        location: &Path,
        options: GetOptions,
    ) -> object_store::Result<GetResult> {
        let metadata_only = options.head;
        let ranged = options.range.is_some();
        let result = self.inner.get_opts(location, options).await?;
        if metadata_only {
            self.metrics.record_metadata_call();
        } else {
            self.metrics.record_read(
                location.as_ref(),
                result.range.end - result.range.start,
                ranged,
            );
        }
        Ok(result)
    }

    fn delete_stream(
        &self,
        locations: BoxStream<'static, object_store::Result<Path>>,
    ) -> BoxStream<'static, object_store::Result<Path>> {
        self.inner.delete_stream(locations)
    }

    fn list(&self, prefix: Option<&Path>) -> BoxStream<'static, object_store::Result<ObjectMeta>> {
        self.metrics.record_list_call();
        let entries = self.inner.list(prefix);
        if self.ordered_listing {
            ordered_listing(entries)
        } else {
            entries
        }
    }

    async fn list_with_delimiter(&self, prefix: Option<&Path>) -> object_store::Result<ListResult> {
        self.metrics.record_list_call();
        self.inner.list_with_delimiter(prefix).await
    }

    async fn copy_opts(
        &self,
        from: &Path,
        to: &Path,
        options: CopyOptions,
    ) -> object_store::Result<()> {
        self.inner.copy_opts(from, to, options).await
    }
}

/// Isolated fixture for publishing Parquet chunks and building exact snapshots.
#[derive(Debug)]
pub struct FoundationFixture {
    inner: Arc<InMemory>,
    store: Arc<InstrumentedObjectStore>,
    schema: SchemaRef,
    metrics: Arc<ObjectStoreMetrics>,
}

impl FoundationFixture {
    /// Create an empty fixture with one dataset schema.
    #[must_use]
    pub fn new(schema: SchemaRef) -> Self {
        let inner = Arc::new(InMemory::new());
        let metrics = Arc::new(ObjectStoreMetrics::default());
        let delegate: Arc<dyn ObjectStore> = inner.clone();
        let store = Arc::new(InstrumentedObjectStore::new(delegate, Arc::clone(&metrics)));
        Self {
            inner,
            store,
            schema,
            metrics,
        }
    }

    /// Shared physical-work counters.
    #[must_use]
    pub fn metrics(&self) -> &Arc<ObjectStoreMetrics> {
        &self.metrics
    }

    /// Create a DataFusion context registered with this fixture's store.
    pub fn context(&self) -> Result<SessionContext> {
        #[allow(
            clippy::disallowed_methods,
            reason = "test fixture owns its instrumented object store and explicitly controls partitions"
        )]
        let context =
            SessionContext::new_with_config(SessionConfig::new().with_target_partitions(1));
        let url =
            Url::parse(STORE_URL).map_err(|error| DataFusionError::External(Box::new(error)))?;
        _ = context.register_object_store(&url, self.store.clone());
        Ok(context)
    }

    /// Publish batches as one real Parquet object and return its byte size.
    pub async fn put_parquet(
        &self,
        path: &str,
        batches: &[RecordBatch],
        max_row_group_size: usize,
    ) -> Result<u64> {
        let schema = batches
            .first()
            .map(RecordBatch::schema)
            .ok_or_else(|| DataFusionError::Plan("Parquet fixture requires a batch".to_owned()))?;
        if batches.iter().any(|batch| batch.schema() != schema) {
            return Err(DataFusionError::Plan(
                "all batches in one Parquet fixture must share a schema".to_owned(),
            ));
        }
        let properties = WriterProperties::builder()
            .set_max_row_group_row_count(Some(max_row_group_size))
            .set_compression(Compression::UNCOMPRESSED)
            .set_dictionary_enabled(false)
            .build();
        let mut bytes = Vec::new();
        {
            let mut writer = ArrowWriter::try_new(&mut bytes, schema, Some(properties))?;
            for batch in batches {
                writer.write(batch)?;
            }
            _ = writer.close()?;
        }
        let size = bytes.len() as u64;
        _ = self.inner.put(&Path::from(path), bytes.into()).await?;
        Ok(size)
    }

    /// Capture exact current membership without consulting later store listings.
    pub fn snapshot(&self, snapshot_id: &str, chunks: &[(&str, u64)]) -> Result<DatasetSnapshot> {
        let chunks = chunks
            .iter()
            .enumerate()
            .map(|(sequence, (path, logical_count))| {
                Ok(ChunkDescriptor::new(
                    *path,
                    sequence as u64,
                    ObjectDescriptor::new(self.object_url(path)?),
                    Arc::clone(&self.schema),
                    *logical_count,
                    None,
                ))
            })
            .collect::<Result<Vec<_>>>()?;
        DatasetSnapshot::try_new(
            snapshot_id,
            Arc::clone(&self.schema),
            chunks,
            None,
            OverlapPolicy::PreserveAll,
        )
    }

    /// Capture exact timeseries membership with per-chunk event-time statistics.
    pub fn timeseries_snapshot(
        &self,
        snapshot_id: &str,
        event_time_column: &str,
        chunks: &[(&str, u64, Option<TimeInterval>)],
    ) -> Result<DatasetSnapshot> {
        let chunks = chunks
            .iter()
            .enumerate()
            .map(|(sequence, (path, logical_count, bounds))| {
                Ok(ChunkDescriptor::new(
                    *path,
                    sequence as u64,
                    ObjectDescriptor::new(self.object_url(path)?),
                    Arc::clone(&self.schema),
                    *logical_count,
                    *bounds,
                ))
            })
            .collect::<Result<Vec<_>>>()?;
        DatasetSnapshot::try_new(
            snapshot_id,
            Arc::clone(&self.schema),
            chunks,
            Some(EventTimeContract::new(event_time_column)),
            OverlapPolicy::PreserveAll,
        )
    }

    /// Construct an exact descriptor for an object in this fixture.
    pub fn object_descriptor(&self, path: &str) -> Result<ObjectDescriptor> {
        Ok(ObjectDescriptor::new(self.object_url(path)?))
    }

    fn object_url(&self, path: &str) -> Result<datafusion::datasource::listing::ListingTableUrl> {
        datafusion::datasource::listing::ListingTableUrl::parse(format!("{STORE_URL}/{path}"))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn resolving_a_selected_chunk_checks_presence_once() -> Result<()> {
        use crate::snapshot::ObjectResolver;
        use datafusion::datasource::listing::ListingTableUrl;

        struct Checked {
            store: Arc<InstrumentedObjectStore>,
            url: ListingTableUrl,
        }

        #[async_trait]
        impl ObjectResolver for Checked {
            async fn resolve(&self, _: &ChunkDescriptor) -> Result<ListingTableUrl> {
                _ = self.store.head(self.url.prefix()).await?;
                Ok(self.url.clone())
            }
        }

        let batch = RecordBatch::try_from_iter([(
            "ts",
            Arc::new(arrow::array::Int64Array::from(vec![7])) as arrow::array::ArrayRef,
        )])?;
        let fixture = FoundationFixture::new(batch.schema());
        let ctx = fixture.context()?;
        let name = "tables/checked.parquet";
        _ = fixture.put_parquet(name, &[batch], 1).await?;
        let resolver = Checked {
            store: fixture.store.clone(),
            url: fixture.object_url(name)?,
        };
        for object in [
            fixture.object_descriptor(name)?,
            ObjectDescriptor::Deferred(Arc::new(resolver)),
        ] {
            fixture.metrics.reset();
            let chunk = ChunkDescriptor::new("checked", 0, object, fixture.schema.clone(), 1, None);
            _ = chunk.scan_url(&ctx.state()).await?;
            assert_eq!(fixture.metrics.snapshot().metadata_calls, 1);
        }
        Ok(())
    }

    #[tokio::test]
    async fn unordered_commit_listing_preserves_gaps_and_errors() -> object_store::Result<()> {
        let commit = |v| ObjectMeta {
            location: Path::from(format!("_delta_log/{v:020}.json")),
            last_modified: Default::default(),
            size: 1,
            e_tag: None,
            version: None,
        };
        let input = stream::iter([Ok(commit(8)), Ok(commit(5)), Ok(commit(6))]);
        let entries = ordered_listing(input.boxed())
            .try_collect::<Vec<_>>()
            .await?;
        assert_eq!(entries, [commit(5), commit(6), commit(8)]);

        let error = object_store::Error::Generic {
            store: "fixture",
            source: "listing failed".into(),
        };
        let partial = stream::iter([Ok(commit(8)), Err(error)]);
        let failure = ordered_listing(partial.boxed())
            .try_next()
            .await
            .expect_err("incomplete listing");
        assert!(failure.to_string().contains("listing failed"));
        Ok(())
    }
}
