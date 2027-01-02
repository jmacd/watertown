// SPDX-FileCopyrightText: 2026 Caspar Water Company
//
// SPDX-License-Identifier: Apache-2.0

//! TinyFS immutable-version adapter for the query foundation.

use std::collections::{BTreeMap, HashMap};
use std::ops::Range;
use std::sync::Arc;

use arrow::datatypes::{DataType, SchemaRef};
use arrow::record_batch::RecordBatch;
use async_trait::async_trait;
use bytes::Bytes;
use datafusion::datasource::TableProvider;
use datafusion::datasource::listing::ListingTableUrl;
use datafusion::error::{DataFusionError, Result};
use datafusion::prelude::SessionContext;
use futures::FutureExt;
use futures::future::BoxFuture;
use parquet::arrow::async_reader::MetadataFetch;
use parquet::arrow::parquet_to_arrow_schema;
use parquet::errors::ParquetError;
use parquet::file::metadata::{ParquetMetaData, ParquetMetaDataReader};
use query_foundation::materialize::{
    MaterializationCommit, MaterializationProgress, MaterializationPublication,
    TransactionalBatchWriter, TransactionalMaterializationSink,
};
use query_foundation::overlap::OverlapPolicy;
use query_foundation::snapshot::{
    ChunkDescriptor, DatasetSnapshot, EventTimeContract, ObjectDescriptor, ObjectResolver,
};
use query_foundation::statistics::TimeInterval;
use serde::{Deserialize, Serialize};
use tinyfs::arrow::parquet::StreamingSeriesWriter;
use tinyfs::persistence::TableLeafResolver;
use tinyfs::{
    CoherenceState, EntryType, FileID, FileVersionInfo, PersistenceLayer, ProviderContext,
    RecordName, ResultExt, WD,
};

use crate::TinyFsPathBuilder;
use crate::cache_identity::Recipe;

mod pages;
use pages::Page;

/// Exact TinyFS membership captured in one persistence generation.
#[derive(Clone)]
pub struct TinyFsDatasetSnapshot {
    snapshot: DatasetSnapshot,
    session: Arc<SessionContext>,
    coherence: Option<Arc<CoherenceState>>,
    generation: Option<u64>,
}

impl TinyFsDatasetSnapshot {
    /// Foundation snapshot and exact immutable chunk membership.
    #[must_use]
    pub fn snapshot(&self) -> &DatasetSnapshot {
        &self.snapshot
    }

    /// Build a provider that rejects execution after its persistence
    /// generation becomes stale or closes.
    pub fn table_provider(&self) -> Result<Arc<dyn TableProvider>> {
        let provider = self.snapshot.table_provider()?;
        Ok(tinyfs::coherent_table_provider(
            provider,
            self.coherence.clone(),
            self.generation,
        ))
    }

    /// Read all rows tied for the latest non-null event time in the captured
    /// generation. Window endpoints are inclusive, in the column's native units.
    pub async fn latest_by_event_time(&self, window: Option<TimeInterval>) -> Result<RecordBatch> {
        let current = self.coherence.as_ref().zip(self.generation);
        let _query = current
            .map(|(state, generation)| state.begin_query(generation))
            .transpose()
            .map_err(external_error)?;
        let latest = self
            .snapshot
            .latest_by_event_time(&self.session, window)
            .await?;
        if let Some((state, generation)) = current {
            state
                .ensure_generation(generation)
                .map_err(external_error)?;
        }
        Ok(latest)
    }
}

/// Transactional append-only materialization sink backed by TinyFS versions.
///
/// Output metadata is the durable checkpoint. A no-output commit therefore
/// writes nothing; an empty source observation cannot settle delayed logs.
pub struct TinyFsMaterializationSink {
    root: WD,
    coherence: Option<Arc<CoherenceState>>,
    event_time: Arc<str>,
}

impl TinyFsMaterializationSink {
    /// Bind materialization writes to one TinyFS working directory.
    #[must_use]
    pub fn new(root: WD, context: &ProviderContext, event_time: impl Into<Arc<str>>) -> Self {
        Self {
            root,
            coherence: context.persistence.coherence_state(),
            event_time: event_time.into(),
        }
    }
}

#[async_trait]
impl TransactionalMaterializationSink for TinyFsMaterializationSink {
    async fn begin(
        &self,
        output_id: &str,
        publication: &MaterializationPublication,
    ) -> Result<Box<dyn TransactionalBatchWriter>> {
        if matches!(publication, MaterializationPublication::Replace { .. }) {
            return Err(DataFusionError::Plan(
                "TinyFS native-v2 materialization is append-only and cannot publish replacement \
                 ranges"
                    .to_owned(),
            ));
        }
        if self.event_time.is_empty() {
            return Err(DataFusionError::Plan(
                "TinyFS materialization event-time column must not be empty".to_owned(),
            ));
        }
        let generation = if let Some(state) = &self.coherence {
            state.ensure_open().map_err(external_error)?;
            Some(state.generation())
        } else {
            None
        };
        Ok(Box::new(TinyFsMaterializationWriter {
            root: self.root.clone(),
            coherence: self.coherence.clone(),
            generation,
            output_id: output_id.to_owned(),
            event_time: Arc::clone(&self.event_time),
            writer: None,
        }))
    }
}

struct TinyFsMaterializationWriter {
    root: WD,
    coherence: Option<Arc<CoherenceState>>,
    generation: Option<u64>,
    output_id: String,
    event_time: Arc<str>,
    writer: Option<StreamingSeriesWriter>,
}

impl TinyFsMaterializationWriter {
    fn ensure_coherent(&self) -> Result<()> {
        if let (Some(coherence), Some(generation)) = (&self.coherence, self.generation) {
            coherence
                .ensure_generation(generation)
                .map_err(external_error)?;
        }
        Ok(())
    }

    fn refresh_generation(&mut self) {
        self.generation = self
            .coherence
            .as_ref()
            .map(|coherence| coherence.generation());
    }
}

#[async_trait]
impl TransactionalBatchWriter for TinyFsMaterializationWriter {
    async fn write(&mut self, batch: &RecordBatch) -> Result<()> {
        self.ensure_coherent()?;
        if self.writer.is_none() {
            self.writer = Some(
                StreamingSeriesWriter::try_new(
                    &self.root,
                    &self.output_id,
                    batch.schema(),
                    self.event_time.as_ref(),
                )
                .await
                .map_err(external_error)?,
            );
            self.refresh_generation();
        }
        self.writer
            .as_mut()
            .expect("writer initialized")
            .write(batch)
            .await
            .map_err(external_error)
    }

    async fn close(&mut self) -> Result<()> {
        self.ensure_coherent()?;
        if let Some(writer) = &mut self.writer {
            writer.flush().await.map_err(external_error)?;
        }
        Ok(())
    }

    async fn commit(mut self: Box<Self>, commit: MaterializationCommit) -> Result<()> {
        self.ensure_coherent()?;
        match (commit.output.as_ref(), self.writer.as_mut()) {
            (Some(output), Some(writer)) => {
                if !matches!(
                    commit.publication,
                    MaterializationPublication::Append { .. }
                ) {
                    return Err(DataFusionError::Execution(
                        "TinyFS staged output requires append publication".to_owned(),
                    ));
                }
                if output.output_id() != self.output_id {
                    return Err(DataFusionError::Execution(format!(
                        "TinyFS staged output identity {:?} does not match commit identity {:?}",
                        self.output_id,
                        output.output_id()
                    )));
                }
                let expected = (
                    output.event_time_bounds().min(),
                    output.event_time_bounds().max(),
                    output.rows(),
                );
                let actual = writer
                    .output_metadata()
                    .map_err(external_error)?
                    .ok_or_else(|| {
                        DataFusionError::Execution(
                            "TinyFS staged output has no rows at commit".to_owned(),
                        )
                    })?;
                if actual != expected {
                    return Err(DataFusionError::Execution(format!(
                        "TinyFS staged output metadata {actual:?} does not match commit metadata \
                         {expected:?}"
                    )));
                }
                writer
                    .set_logical_attributes(materialization_attributes(
                        &commit.progress,
                        &self.event_time,
                    )?)
                    .map_err(external_error)?;
                self.ensure_coherent()?;
                let writer = self.writer.take().expect("matched staged writer");
                _ = writer.finish().await.map_err(external_error)?;
                Ok(())
            }
            (None, None) => {
                if !matches!(commit.publication, MaterializationPublication::NoOutput) {
                    return Err(DataFusionError::Execution(
                        "TinyFS empty materialization requires NoOutput publication".to_owned(),
                    ));
                }
                Ok(())
            }
            (Some(_), None) => Err(DataFusionError::Execution(
                "TinyFS materialization commit names output but no rows were staged".to_owned(),
            )),
            (None, Some(_)) => Err(DataFusionError::Execution(
                "TinyFS materialization staged rows but commit names no output".to_owned(),
            )),
        }
    }

    async fn abort(mut self: Box<Self>) -> Result<()> {
        _ = self.writer.take();
        Ok(())
    }
}

fn materialization_attributes(
    progress: &MaterializationProgress,
    event_time: &str,
) -> Result<tinyfs::LogicalAttributes> {
    let mut attributes = BTreeMap::new();
    _ = attributes.insert(
        "watertown.materialization.observed_through",
        serde_json::json!(progress.settled().observed_through()),
    );
    _ = attributes.insert(
        "watertown.materialization.recipe_id",
        serde_json::json!(progress.recipe_id()),
    );
    _ = attributes.insert(
        "watertown.materialization.settled_through",
        serde_json::json!(progress.settled().settled_through()),
    );
    _ = attributes.insert(
        "watertown.materialization.source_state_id",
        serde_json::json!(progress.source_state_id()),
    );
    _ = attributes.insert(
        tinyfs::version_metadata::TIMESTAMP_COLUMN,
        serde_json::json!(event_time),
    );
    tinyfs::LogicalAttributes::from_value(serde_json::json!(attributes)).map_err(external_error)
}

/// Capture logical membership in one generation. Only selected leaves need
/// their saved record hints resolved against the current storage layout.
pub async fn capture_tinyfs_snapshot(
    context: &ProviderContext,
    file_id: FileID,
    snapshot_id: impl Into<Arc<str>>,
    schema: SchemaRef,
    event_time: Option<EventTimeContract>,
    overlap: OverlapPolicy,
) -> Result<TinyFsDatasetSnapshot> {
    let coherence = context.persistence.coherence_state();
    let generation = coherence.as_ref().map(|state| state.generation());
    if let Some(state) = &coherence {
        state.ensure_open().map_err(external_error)?;
    }
    let chunks = with_index(context, file_id, event_time.as_ref(), async |index| {
        index
            .all_chunks(context, file_id, event_time.as_ref())
            .await
    })
    .await?;
    if let (Some(state), Some(generation)) = (&coherence, generation) {
        state
            .ensure_generation(generation)
            .map_err(external_error)?;
    }
    let snapshot = DatasetSnapshot::try_new(snapshot_id, schema, chunks, event_time, overlap)?;
    Ok(TinyFsDatasetSnapshot {
        snapshot,
        session: Arc::clone(&context.datafusion_session),
        coherence,
        generation,
    })
}

/// Read every tied latest row without materializing a full snapshot. This
/// path preserves all occurrences; windows use inclusive native column units.
pub async fn latest_tinyfs_by_event_time(
    context: &ProviderContext,
    file_id: FileID,
    schema: SchemaRef,
    event_time: EventTimeContract,
    window: Option<TimeInterval>,
) -> Result<RecordBatch> {
    let coherence = context.persistence.coherence_state();
    let current = coherence.as_ref().map(|state| (state, state.generation()));
    let _query = current
        .map(|(state, generation)| state.begin_query(generation))
        .transpose()
        .map_err(external_error)?;
    let rows = with_index(context, file_id, Some(&event_time), async |index| {
        index
            .latest(context, file_id, schema.clone(), &event_time, window)
            .await
    })
    .await?;
    if let Some((state, generation)) = current {
        state
            .ensure_generation(generation)
            .map_err(external_error)?;
    }
    Ok(rows)
}

async fn with_index<T>(
    context: &ProviderContext,
    file_id: FileID,
    event_time: Option<&EventTimeContract>,
    mut read: impl AsyncFnMut(Footers) -> Result<Option<T>>,
) -> Result<T> {
    for rebuild in [false, true] {
        let mut source = "footers";
        let footers = if let Some(contract) = event_time
            && file_id.entry_type() == EntryType::TablePhysicalSeries
            && context.cache_dir().is_some()
            && context.persistence.coherence_state().is_some()
        {
            source = "summary";
            crate::version_cache::table_leaf_summary::<Footers>(
                context,
                file_id,
                Recipe::EventTimeIndex.name(),
                &(Recipe::EventTimeIndex.identity(), contract.column()),
                rebuild,
                async |previous, current| {
                    if let (Some((mut saved, prior)), Some(identity)) = (previous, current) {
                        if let Some(through) = saved.through
                            && let Some(versions) = context
                                .verified_table_suffix(file_id, &prior, through, identity)
                                .await?
                        {
                            saved
                                .extend(
                                    context,
                                    file_id,
                                    Some(contract),
                                    versions,
                                    context.cache_dir(),
                                )
                                .await
                                .map_other_context(format!("extend footers for {file_id}"))?;
                            source = "verified_suffix";
                            return Ok(saved);
                        }
                        log::info!(
                            "Cannot verify the saved prefix for {file_id}; reading all footers"
                        );
                    }
                    source = "footers";
                    capture_footers(context, file_id, Some(contract), current)
                        .await
                        .map_other_context(format!("capture footers for {file_id}"))
                },
            )
            .await
            .map_err(external_error)?
        } else {
            capture_footers(context, file_id, event_time, None).await?
        };
        let count = footers.len();
        if let Some(value) = read(footers).await? {
            utilities::sprintr::attributes! {
                /// Source of validated per-version evidence for this snapshot
                evidence: str = "watertown.snapshot.evidence";
                /// Number of live chunks in the validated snapshot
                members: u64 = "watertown.snapshot.chunks";
            }
            utilities::pond_trace_event!(
                "captured {} from {} ({} chunks)",
                utilities::recording::file = file_id.to_string(),
                evidence = source,
                members = count as u64
            );
            return Ok(value);
        }
        log::warn!("Missing range page for {file_id}; rebuilding from live versions");
    }
    Err(DataFusionError::Execution(format!(
        "range page missing after rebuilding {file_id}"
    )))
}

#[derive(Default, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Footers {
    schemas: Vec<SchemaRef>,
    roots: Vec<Page>,
    members: Vec<Member>,
    through: Option<u64>,
    #[serde(skip)]
    fresh: usize,
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Member {
    chunk_id: String,
    schema: usize,
    rows: u64,
    range: Option<(i64, i64)>,
    hint: RecordHint,
}

#[derive(Serialize, Deserialize)]
struct RecordHint {
    version: u64,
    occurrence: u32,
    blob: Option<String>,
}

impl RecordHint {
    fn name(&self) -> RecordName {
        RecordName {
            version: self.version,
            occurrence: self.occurrence,
        }
    }
}

struct StoredLeaves {
    file_id: FileID,
    persistence: Arc<dyn PersistenceLayer>,
    records: TableLeafResolver,
    event_time: Option<EventTimeContract>,
}

struct StoredLeaf {
    series: Arc<StoredLeaves>,
    hint: RecordHint,
}

#[async_trait]
impl ObjectResolver for StoredLeaf {
    async fn resolve(&self, chunk: &ChunkDescriptor) -> Result<ListingTableUrl> {
        let position = chunk.sequence() as usize;
        let hint = &self.hint;
        let series = &self.series;
        let version = series
            .records
            .resolve(position, chunk.chunk_id(), hint.name())
            .await
            .map_err(external_error)?;
        let _ = logical_chunk_id(&version, series.file_id, chunk.logical_count())?;
        // Logical equality permits re-encoding, but the physical Parquet
        // policy and schema must still hold for the object we actually open.
        if hint.blob.is_none() || hint.blob != version.blake3 {
            let (schema, rows, range) = version_footer(
                series.persistence.clone(),
                series.file_id,
                &version,
                series.event_time.as_ref(),
            )
            .await?;
            if &schema != chunk.schema()
                || rows != chunk.logical_count()
                || range
                    .zip(chunk.event_time_bounds())
                    .is_some_and(|(new, old)| new != old)
            {
                return Err(DataFusionError::Execution(format!(
                    "Parquet metadata disagrees with {} leaf {position}",
                    series.file_id
                )));
            }
        }
        ListingTableUrl::parse(TinyFsPathBuilder::url_specific_version(
            &series.file_id,
            version.record_name(),
        ))
    }
}

impl Footers {
    async fn extend(
        &mut self,
        context: &ProviderContext,
        file_id: FileID,
        event_time: Option<&EventTimeContract>,
        versions: Vec<FileVersionInfo>,
        cache: Option<&std::path::Path>,
    ) -> Result<()> {
        let mut indices: HashMap<_, _> = self
            .schemas
            .iter()
            .cloned()
            .enumerate()
            .map(|(index, schema)| (schema, index))
            .collect();
        for version in versions {
            let (schema, rows, range) = version_footer(
                Arc::clone(&context.persistence),
                file_id,
                &version,
                event_time,
            )
            .await?;
            let schema = *indices.entry(Arc::clone(&schema)).or_insert_with(|| {
                let index = self.schemas.len();
                self.schemas.push(schema);
                index
            });
            self.members.push(Member {
                chunk_id: logical_chunk_id(&version, file_id, rows)?,
                hint: RecordHint {
                    version: version.version,
                    occurrence: version.occurrence,
                    blob: version.blake3,
                },
                schema,
                rows,
                range: range.map(|r| (r.min(), r.max())),
            });
            self.fresh += 1;
            self.through = Some(version.version);
            if let Some(dir) = cache {
                self.seal_page(dir).await?;
            }
        }
        Ok(())
    }

    fn resolver(
        &self,
        context: &ProviderContext,
        file_id: FileID,
        event_time: Option<&EventTimeContract>,
    ) -> Result<Option<Arc<StoredLeaves>>> {
        if self.len() > self.fresh {
            Ok(Some(Arc::new(StoredLeaves {
                file_id,
                persistence: context.persistence.clone(),
                records: TableLeafResolver::new(context.persistence.clone(), file_id)
                    .map_err(external_error)?,
                event_time: event_time.cloned(),
            })))
        } else {
            Ok(None)
        }
    }
}

impl Member {
    fn chunk(
        self,
        file_id: FileID,
        schemas: &[SchemaRef],
        position: usize,
        resolver: Option<&Arc<StoredLeaves>>,
    ) -> Result<ChunkDescriptor> {
        let schema = schemas.get(self.schema).ok_or_else(|| {
            DataFusionError::Execution(format!(
                "Missing footer schema {} for {file_id} leaf {position}",
                self.schema
            ))
        })?;
        let object = if let Some(series) = resolver {
            ObjectDescriptor::Deferred(Arc::new(StoredLeaf {
                series: series.clone(),
                hint: self.hint,
            }))
        } else {
            ObjectDescriptor::new(ListingTableUrl::parse(
                TinyFsPathBuilder::url_specific_version(&file_id, self.hint.name()),
            )?)
        };
        Ok(ChunkDescriptor::new(
            self.chunk_id,
            position as u64,
            object,
            Arc::clone(schema),
            self.rows,
            self.range
                .map(|(lo, hi)| TimeInterval::try_new(lo, hi))
                .transpose()?,
        ))
    }
}

async fn capture_footers(
    context: &ProviderContext,
    file_id: FileID,
    event_time: Option<&EventTimeContract>,
    identity: Option<&str>,
) -> Result<Footers> {
    let versions = context
        .persistence
        .list_file_versions(file_id)
        .await
        .map_err(external_error)?;
    if let Some(identity) = identity {
        context
            .verify_table_members(file_id, identity, &versions)
            .map_err(external_error)?;
    }
    let mut footers = Footers::default();
    footers
        .extend(
            context,
            file_id,
            event_time,
            versions,
            identity.and(context.cache_dir()),
        )
        .await?;
    Ok(footers)
}

async fn version_footer(
    persistence: Arc<dyn PersistenceLayer>,
    file_id: FileID,
    version: &FileVersionInfo,
    event_time: Option<&EventTimeContract>,
) -> Result<(SchemaRef, u64, Option<TimeInterval>)> {
    if version.size == 0 {
        return Err(DataFusionError::Plan(format!(
            "TinyFS Parquet version {} for {file_id} is empty",
            version.version
        )));
    }
    let metadata = read_metadata(persistence, file_id, version.record_name(), version.size).await?;
    let file_metadata = metadata.file_metadata();
    let arrow_schema = Arc::new(
        parquet_to_arrow_schema(
            file_metadata.schema_descr(),
            file_metadata.key_value_metadata(),
        )
        .map_err(external_error)?,
    );
    utilities::parquet_policy::validate_metadata(&arrow_schema, &metadata)
        .map_err(external_error)?;
    let logical_count = u64::try_from(file_metadata.num_rows()).map_err(|_| {
        DataFusionError::Plan(format!(
            "TinyFS Parquet version {} for {file_id} has a negative row count",
            version.version
        ))
    })?;
    let event_time_bounds = match event_time {
        Some(contract) if logical_count != 0 => {
            parquet_event_time_bounds(&metadata, &arrow_schema, contract.column())?
        }
        _ => None,
    };
    Ok((arrow_schema, logical_count, event_time_bounds))
}

fn logical_chunk_id(
    version: &FileVersionInfo,
    file_id: FileID,
    footer_count: u64,
) -> Result<String> {
    let metadata = version.extended_metadata.as_ref();
    let hash = metadata.and_then(|m| m.logical_leaf_hash.as_ref());
    let count = metadata.and_then(|m| m.logical_count);
    let fingerprint = metadata.and_then(|m| m.series_schema_fingerprint.as_ref());
    match (hash, count, fingerprint) {
        (Some(hash), Some(count), Some(fingerprint)) => {
            if !is_blake3_hex(hash) {
                return Err(DataFusionError::Plan(format!(
                    "TinyFS version {} for {file_id} has invalid logical leaf hash {hash:?}",
                    version.version
                )));
            }
            if !is_blake3_hex(fingerprint) {
                return Err(DataFusionError::Plan(format!(
                    "TinyFS version {} for {file_id} has invalid series schema fingerprint \
                     {fingerprint:?}",
                    version.version
                )));
            }
            if count != footer_count {
                return Err(DataFusionError::Plan(format!(
                    "TinyFS version {} for {file_id} declares logical count {count}, but its \
                     Parquet footer contains {footer_count} rows",
                    version.version
                )));
            }
            Ok(hash.clone())
        }
        (None, None, None) => Ok(format!("legacy:{file_id}@{}", version.version)),
        _ => Err(DataFusionError::Plan(format!(
            "TinyFS version {} for {file_id} has incomplete native-v2 logical leaf metadata",
            version.version
        ))),
    }
}

fn is_blake3_hex(value: &str) -> bool {
    value.len() == 64
        && value
            .bytes()
            .all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte))
}

async fn read_metadata(
    persistence: Arc<dyn PersistenceLayer>,
    file_id: FileID,
    version: RecordName,
    size: u64,
) -> Result<ParquetMetaData> {
    let fetch = TinyFsMetadataFetch {
        persistence,
        file_id,
        version,
    };
    let mut reader = ParquetMetaDataReader::new();
    reader.try_load(fetch, size).await.map_err(external_error)?;
    reader.finish().map_err(external_error)
}

struct TinyFsMetadataFetch {
    persistence: Arc<dyn PersistenceLayer>,
    file_id: FileID,
    version: RecordName,
}

impl MetadataFetch for TinyFsMetadataFetch {
    fn fetch(&mut self, range: Range<u64>) -> BoxFuture<'_, parquet::errors::Result<Bytes>> {
        let persistence = Arc::clone(&self.persistence);
        let file_id = self.file_id;
        let version = self.version;
        async move {
            persistence
                .read_file_version_range(file_id, version, range)
                .await
                .map_err(|error| ParquetError::External(Box::new(error)))
        }
        .boxed()
    }
}

fn parquet_event_time_bounds(
    metadata: &ParquetMetaData,
    schema: &SchemaRef,
    event_time: &str,
) -> Result<Option<TimeInterval>> {
    let field_index = schema.index_of(event_time).map_err(|_| {
        DataFusionError::Plan(format!(
            "TinyFS Parquet schema is missing event-time column '{event_time}'"
        ))
    })?;
    if !matches!(
        schema.field(field_index).data_type(),
        DataType::Int64 | DataType::Date64 | DataType::Timestamp(_, _)
    ) {
        return Err(DataFusionError::Plan(format!(
            "TinyFS Parquet event-time column '{event_time}' has unsupported type {}",
            schema.field(field_index).data_type()
        )));
    }
    tinyfs::arrow::parquet::parquet_time_range(metadata, event_time)
        .map_err(external_error)?
        .map(|(lo, hi)| TimeInterval::try_new(lo, hi))
        .transpose()
}

fn external_error(error: impl std::error::Error + Send + Sync + 'static) -> DataFusionError {
    DataFusionError::External(Box::new(error))
}

#[cfg(test)]
mod tests {
    use super::*;
    use tinyfs::arrow::ParquetExt;

    #[tokio::test]
    async fn event_time_recipe_tracks_native_footer_evidence() -> Result<()> {
        let storage = tinyfs::MemoryPersistence::default();
        let fs = tinyfs::FS::new(storage.clone())
            .await
            .map_err(external_error)?;
        let root = fs.root().await.map_err(external_error)?;
        let batch =
            arrow_array::record_batch!(("ts", Int64, [11, -4, 0]), ("other", Int64, [1, 3, 2]))?;
        _ = root
            .write_series_from_batch("/sample", &batch, Some("ts"))
            .await
            .map_err(external_error)?;
        let id = root
            .get_node_path("/sample")
            .await
            .map_err(external_error)?
            .id();
        let context = ProviderContext::new(Arc::new(SessionContext::new()), Arc::new(storage));
        let mut rendered = Vec::new();
        for column in ["ts", "other"] {
            let index =
                capture_footers(&context, id, Some(&EventTimeContract::new(column)), None).await?;
            let chunks = index
                .all_chunks(&context, id, None)
                .await?
                .expect("resident");
            let chunk = &chunks[0];
            let range = chunk.event_time_bounds().expect("complete statistics");
            let field = chunk.schema().field_with_name(column)?;
            rendered.push(format!(
                "{column}:{:?}:{}:{}:{}",
                field.data_type(),
                chunk.logical_count(),
                range.min(),
                range.max()
            ));
        }
        crate::cache_identity::assert_golden(Recipe::EventTimeIndex, &rendered.join(";"));
        Ok(())
    }
}
