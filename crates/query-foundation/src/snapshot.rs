// SPDX-FileCopyrightText: 2026 Caspar Water Company
//
// SPDX-License-Identifier: Apache-2.0

//! Immutable query snapshot membership.

use std::sync::{Arc, OnceLock};

use arrow::datatypes::{DataType, SchemaRef};
use arrow::record_batch::RecordBatch;
use async_trait::async_trait;
use datafusion::datasource::TableProvider;
use datafusion::datasource::listing::ListingTableUrl;
use datafusion::error::{DataFusionError, Result};
use datafusion::logical_expr::SortExpr;
use datafusion::prelude::SessionContext;

use crate::metrics::ChunkPruningMetrics;
use crate::overlap::OverlapPolicy;
use crate::provider::ChunkTableProvider;
use crate::statistics::{RangeIndex, TimeInterval};

/// Event-time column used for conservative chunk pruning.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct EventTimeContract {
    column: Arc<str>,
}

impl EventTimeContract {
    /// Declare the event-time column.
    #[must_use]
    pub fn new(column: impl Into<Arc<str>>) -> Self {
        Self {
            column: column.into(),
        }
    }

    /// Event-time column name.
    #[must_use]
    pub fn column(&self) -> &str {
        &self.column
    }

    /// Physical columns whose native values can be compared to range endpoints.
    #[must_use]
    pub fn supports(data_type: &DataType) -> bool {
        matches!(
            data_type,
            DataType::Int64 | DataType::Date64 | DataType::Timestamp(_, _)
        )
    }
}

/// Verify that a selected occurrence is present in the snapshot that supplied
/// its metadata, returning its exact URL. A missing object must be an error.
#[async_trait]
pub trait ObjectResolver: Send + Sync {
    async fn resolve(&self, chunk: &ChunkDescriptor) -> Result<ListingTableUrl>;
}

/// An exact object or a snapshot-scoped resolver shared by its logical chunks.
#[derive(Clone)]
pub enum ObjectDescriptor {
    Exact(Arc<ListingTableUrl>),
    Deferred(Arc<dyn ObjectResolver>),
}

impl std::fmt::Debug for ObjectDescriptor {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Exact(url) => url.fmt(f),
            Self::Deferred(_) => f.write_str("Deferred"),
        }
    }
}

impl ObjectDescriptor {
    /// Construct an object descriptor from an exact URL.
    #[must_use]
    pub fn new(url: ListingTableUrl) -> Self {
        Self::Exact(Arc::new(url))
    }
}

/// A query uses an Arrow schema (or its index) and complete, native-unit
/// statistics for the requested column. A missing interval stays eligible.
pub type QueryLeaf<S = SchemaRef> = series_core::Leaf<Arc<str>, S, Option<TimeInterval>>;

/// Immutable logical chunk and its conservative metadata.
#[derive(Clone, Debug)]
pub struct ChunkDescriptor {
    leaf: QueryLeaf,
    sequence: u64,
    object: ObjectDescriptor,
    ordering: Vec<SortExpr>,
}

impl ChunkDescriptor {
    /// Construct a chunk descriptor.
    #[must_use]
    pub fn new(
        chunk_id: impl Into<Arc<str>>,
        sequence: u64,
        object: ObjectDescriptor,
        schema: SchemaRef,
        logical_count: u64,
        event_time_bounds: Option<TimeInterval>,
    ) -> Self {
        Self::from_leaf(
            QueryLeaf {
                id: chunk_id.into(),
                count: logical_count,
                schema,
                range: event_time_bounds,
            },
            sequence,
            object,
        )
    }

    #[must_use]
    pub fn from_leaf(leaf: QueryLeaf, sequence: u64, object: ObjectDescriptor) -> Self {
        Self {
            leaf,
            sequence,
            object,
            ordering: Vec::new(),
        }
    }

    /// Declare physical ordering proven for this chunk.
    #[must_use]
    pub fn with_ordering(mut self, ordering: Vec<SortExpr>) -> Self {
        self.ordering = ordering;
        self
    }

    /// Logical content identity. Identical appends share this ID.
    #[must_use]
    pub fn chunk_id(&self) -> &str {
        &self.leaf.id
    }

    /// Unique occurrence in this snapshot's publication order.
    #[must_use]
    pub fn sequence(&self) -> u64 {
        self.sequence
    }

    /// Resolve the exact object only after this occurrence survives pruning.
    pub async fn object_url(&self) -> Result<ListingTableUrl> {
        match &self.object {
            ObjectDescriptor::Exact(url) => Ok(url.as_ref().clone()),
            ObjectDescriptor::Deferred(resolver) => {
                let url = resolver.resolve(self).await?;
                self.validate_url(&url)?;
                Ok(url)
            }
        }
    }

    pub(crate) async fn scan_url(
        &self,
        state: &dyn datafusion::catalog::Session,
    ) -> Result<ListingTableUrl> {
        use object_store::ObjectStoreExt;

        let url = self.object_url().await?;
        // A deferred lookup already checked this record. A bare URL still
        // needs an existence check before ListingTable can treat it as empty.
        if matches!(self.object, ObjectDescriptor::Exact(_)) {
            let store = state.runtime_env().object_store(url.object_store())?;
            _ = store.head(url.prefix()).await?;
        }
        Ok(url)
    }

    fn validate_url(&self, url: &ListingTableUrl) -> Result<()> {
        if url.is_collection() {
            return Err(DataFusionError::Plan(format!(
                "chunk '{}' must reference an exact object, not collection URL {url}",
                self.chunk_id()
            )));
        }
        Ok(())
    }

    /// Schema stored in this physical chunk.
    #[must_use]
    pub fn schema(&self) -> &SchemaRef {
        &self.leaf.schema
    }

    /// Logical rows represented by this chunk.
    #[must_use]
    pub fn logical_count(&self) -> u64 {
        self.leaf.count
    }

    /// Inclusive event-time statistics, when known.
    #[must_use]
    pub fn event_time_bounds(&self) -> Option<TimeInterval> {
        self.leaf.range
    }

    /// Physical ordering proven for this chunk.
    #[must_use]
    pub fn ordering(&self) -> &[SortExpr] {
        &self.ordering
    }
}

/// Exact immutable Parquet object membership captured for one query snapshot.
#[derive(Clone, Debug)]
pub struct DatasetSnapshot {
    snapshot_id: Arc<str>,
    schema: SchemaRef,
    chunks: Arc<[ChunkDescriptor]>,
    ranges: Arc<OnceLock<RangeIndex>>,
    event_time: Option<EventTimeContract>,
    overlap: OverlapPolicy,
}

impl DatasetSnapshot {
    /// Capture an exact ordered set of immutable chunks.
    ///
    /// # Errors
    ///
    /// Returns an error for invalid identity, membership order, event-time
    /// contracts, collection URLs, or incompatible chunk schemas.
    pub fn try_new(
        snapshot_id: impl Into<Arc<str>>,
        schema: SchemaRef,
        chunks: Vec<ChunkDescriptor>,
        event_time: Option<EventTimeContract>,
        overlap: OverlapPolicy,
    ) -> Result<Self> {
        let snapshot_id = snapshot_id.into();
        if snapshot_id.is_empty() {
            return Err(DataFusionError::Plan(
                "snapshot identity must not be empty".to_owned(),
            ));
        }
        validate_event_time(&schema, event_time.as_ref())?;
        validate_chunks(&schema, &chunks, event_time.as_ref())?;
        overlap.validate(&schema, &chunks, event_time.as_ref())?;
        Ok(Self {
            snapshot_id,
            schema,
            chunks: chunks.into(),
            ranges: Arc::new(OnceLock::new()),
            event_time,
            overlap,
        })
    }

    /// Stable identity supplied by the snapshot publisher.
    #[must_use]
    pub fn snapshot_id(&self) -> &str {
        &self.snapshot_id
    }

    /// Dataset schema captured with the snapshot.
    #[must_use]
    pub fn schema(&self) -> &SchemaRef {
        &self.schema
    }

    /// Exact ordered chunks visible to this snapshot.
    #[must_use]
    pub fn chunks(&self) -> &[ChunkDescriptor] {
        &self.chunks
    }

    /// Event-time contract, when this is a timeseries dataset.
    #[must_use]
    pub fn event_time(&self) -> Option<&EventTimeContract> {
        self.event_time.as_ref()
    }

    /// Declared overlap and row-identity behavior.
    #[must_use]
    pub fn overlap(&self) -> &OverlapPolicy {
        &self.overlap
    }

    /// Read every row tied at the greatest non-null event time within the
    /// optional inclusive interval, in the column's native units. The empty
    /// result retains the snapshot schema. Clones share the lazy range index.
    ///
    /// Requires an event-time contract and a preserve-all or disjoint snapshot.
    /// Row identity and duplicate resolution must be applied before this query.
    pub async fn latest_by_event_time(
        &self,
        session: &SessionContext,
        window: Option<TimeInterval>,
    ) -> Result<RecordBatch> {
        let contract = self.event_time().ok_or_else(|| {
            DataFusionError::Plan("latest by event time requires an event-time column".into())
        })?;
        if !matches!(
            self.overlap(),
            OverlapPolicy::PreserveAll | OverlapPolicy::RequireDisjoint
        ) {
            return Err(DataFusionError::Plan(
                "latest by event time requires resolved row identities".into(),
            ));
        }
        self.ranges
            .get_or_init(|| RangeIndex::new(self.chunks()))
            .latest_rows(self, session, contract, window)
            .await
    }

    /// Build a chunk-aware DataFusion provider with fresh pruning counters.
    pub fn table_provider(&self) -> Result<Arc<dyn TableProvider>> {
        Ok(Arc::new(ChunkTableProvider::new(
            self.clone(),
            Arc::new(ChunkPruningMetrics::default()),
        )))
    }

    /// Build a chunk-aware provider with caller-visible pruning counters.
    #[must_use]
    pub fn table_provider_with_metrics(
        &self,
        metrics: Arc<ChunkPruningMetrics>,
    ) -> Arc<dyn TableProvider> {
        Arc::new(ChunkTableProvider::new(self.clone(), metrics))
    }
}

pub(crate) fn validate_event_time(
    schema: &SchemaRef,
    event_time: Option<&EventTimeContract>,
) -> Result<()> {
    let Some(event_time) = event_time else {
        return Ok(());
    };
    let field = schema.field_with_name(event_time.column()).map_err(|_| {
        DataFusionError::Plan(format!(
            "event-time column '{}' is absent from the snapshot schema",
            event_time.column()
        ))
    })?;
    if !EventTimeContract::supports(field.data_type()) {
        return Err(DataFusionError::Plan(format!(
            "event-time column '{}' has unsupported type {}",
            event_time.column(),
            field.data_type()
        )));
    }
    Ok(())
}

fn validate_chunks(
    schema: &SchemaRef,
    chunks: &[ChunkDescriptor],
    event_time: Option<&EventTimeContract>,
) -> Result<()> {
    let mut previous_sequence = None;
    for chunk in chunks {
        if chunk.chunk_id().is_empty() {
            return Err(DataFusionError::Plan(
                "chunk identity must not be empty".to_owned(),
            ));
        }
        if previous_sequence.is_some_and(|sequence| chunk.sequence() <= sequence) {
            return Err(DataFusionError::Plan(format!(
                "chunk sequence {} is not strictly greater than its predecessor",
                chunk.sequence()
            )));
        }
        previous_sequence = Some(chunk.sequence());
        if let ObjectDescriptor::Exact(url) = &chunk.object {
            chunk.validate_url(url)?;
        }
        if chunk.logical_count() == 0 && chunk.event_time_bounds().is_some() {
            return Err(DataFusionError::Plan(format!(
                "empty chunk '{}' must not declare event-time bounds",
                chunk.chunk_id()
            )));
        }
        if event_time.is_none() && chunk.event_time_bounds().is_some() {
            return Err(DataFusionError::Plan(format!(
                "non-timeseries chunk '{}' must not declare event-time bounds",
                chunk.chunk_id()
            )));
        }
        validate_chunk_schema(schema, chunk.schema(), chunk.chunk_id(), event_time)?;
        for sort in chunk.ordering() {
            let Some(column) = sort.expr.try_as_col() else {
                return Err(DataFusionError::Plan(format!(
                    "chunk '{}' ordering must use direct column expressions",
                    chunk.chunk_id()
                )));
            };
            if chunk.schema().field_with_name(&column.name).is_err() {
                return Err(DataFusionError::Plan(format!(
                    "chunk '{}' ordering references missing column '{}'",
                    chunk.chunk_id(),
                    column.name
                )));
            }
        }
    }
    Ok(())
}

pub(crate) fn validate_chunk_schema(
    schema: &SchemaRef,
    fields: &SchemaRef,
    id: &str,
    event_time: Option<&EventTimeContract>,
) -> Result<()> {
    for field in fields.fields() {
        let snapshot_field = schema.field_with_name(field.name()).map_err(|_| {
            DataFusionError::Plan(format!(
                "chunk '{id}' contains undeclared column '{}'",
                field.name()
            ))
        })?;
        if snapshot_field.data_type() != field.data_type() {
            return Err(DataFusionError::Plan(format!(
                "chunk '{id}' column '{}' has type {}, expected {}",
                field.name(),
                field.data_type(),
                snapshot_field.data_type()
            )));
        }
        if field.is_nullable() && !snapshot_field.is_nullable() {
            return Err(DataFusionError::Plan(format!(
                "chunk '{id}' column '{}' is nullable but the snapshot field is required",
                field.name()
            )));
        }
    }
    for field in schema.fields() {
        if fields.field_with_name(field.name()).is_err() && !field.is_nullable() {
            return Err(DataFusionError::Plan(format!(
                "chunk '{id}' is missing required column '{}'",
                field.name()
            )));
        }
    }
    if let Some(event_time) = event_time
        && fields.field_with_name(event_time.column()).is_err()
    {
        return Err(DataFusionError::Plan(format!(
            "chunk '{id}' is missing event-time column '{}'",
            event_time.column()
        )));
    }
    Ok(())
}
