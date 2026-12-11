// SPDX-FileCopyrightText: 2025 Caspar Water Company
//
// SPDX-License-Identifier: Apache-2.0

use super::TemporalReduceConfig;
use super::membership::{CapturedPartition, update_schema_hash};
use super::sql::AggSqlPieces;
use crate::cache_identity::Recipe;
use crate::factory::sql_derived::{SqlDerivedConfig, SqlDerivedFile};
use datafusion::common::Column;
use datafusion::logical_expr::{col, lit};
use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;
use tinyfs::{Node, Result as TinyFSResult, ResultExt};

/// Deferred SQL file that generates temporal reduction SQL when schema is discovered
/// This avoids the marker-based approach by deferring SQL generation until
/// the source schema can be properly discovered
pub struct TemporalReduceSqlFile {
    pub(super) config: TemporalReduceConfig,
    pub(super) duration: Duration,
    pub(super) source_path: String,
    pub(super) pattern_url: String,
    pub(super) partition: Option<Arc<CapturedPartition>>,
    pub(super) context: crate::FactoryContext,
    // Lazy-initialized actual SQL file
    inner: Arc<tokio::sync::Mutex<Option<SqlDerivedFile>>>,
    // CACHE: Discovered columns to avoid repeated schema discovery
    // This prevents the O(N) cascade where discover_source_columns() triggers
    // as_table_provider() on each layer for every export operation
    pub(super) discovered_columns: Arc<tokio::sync::Mutex<Option<Vec<String>>>>,
}

impl TemporalReduceSqlFile {
    fn pattern_name(&self) -> String {
        let sanitized: String = self
            .source_path
            .chars()
            .map(|c| if c.is_ascii_alphanumeric() { c } else { '_' })
            .collect();
        format!("source_{sanitized}").to_lowercase()
    }

    #[must_use]
    pub fn new(
        config: TemporalReduceConfig,
        duration: Duration,
        _source_node: Node,
        source_path: String,
        pattern_url: String,
        context: crate::FactoryContext,
    ) -> Self {
        Self::new_direct(config, duration, source_path, pattern_url, context)
    }

    #[must_use]
    pub(super) fn new_direct(
        config: TemporalReduceConfig,
        duration: Duration,
        source_path: String,
        pattern_url: String,
        context: crate::FactoryContext,
    ) -> Self {
        Self {
            config,
            duration,
            source_path,
            pattern_url,
            partition: None,
            context,
            inner: Arc::new(tokio::sync::Mutex::new(None)),
            discovered_columns: Arc::new(tokio::sync::Mutex::new(None)),
        }
    }

    async fn ensure_inner(&self) -> TinyFSResult<()> {
        crate::factory::lazy_sql_file::ensure_inner_series(&self.inner, &self.context, || async {
            // Create unique pattern name based on source path to avoid collisions
            // when multiple temporal reduce files are active in the same session
            // CRITICAL: Lowercase to match DataFusion's case-insensitive table name handling
            // Replace ALL non-alphanumeric characters with underscore so the name is
            // a valid unquoted SQL identifier (spaces, parens, slashes, etc.).
            let pattern_name = self.pattern_name();

            let source_url = crate::Url::parse(&self.pattern_url)
                .map_other_context(format!("Invalid pattern URL '{}'", self.pattern_url))?;

            let sql_config = SqlDerivedConfig::new(
                {
                    let mut patterns = HashMap::new();
                    _ = patterns.insert(pattern_name.clone(), source_url);
                    patterns
                },
                None,
            )
            .with_transforms(self.config.transforms.clone());

            Ok(sql_config)
        })
        .await
    }

    async fn typed_single_pass_provider(
        &self,
        id: tinyfs::FileID,
        context: &tinyfs::ProviderContext,
    ) -> TinyFSResult<Arc<dyn datafusion::catalog::TableProvider>> {
        context.record_non_incremental_plan();
        log::info!(
            "query-plan visibility: node={id} locality=timestamp-local incremental=false reason=temporal-reduce-cache-unavailable"
        );
        let filled = self.filled_config().await?;
        let pieces = AggSqlPieces::build(&filled)?;
        let empty_source = self.schema_source().await?.is_none();
        let source = if empty_source {
            let mut fields = vec![arrow::datatypes::Field::new(
                &filled.time_column,
                arrow::datatypes::DataType::Timestamp(
                    arrow::datatypes::TimeUnit::Microsecond,
                    Some("UTC".into()),
                ),
                true,
            )];
            fields.extend(
                self.configured_empty_source_columns()?
                    .into_iter()
                    .map(|column| {
                        arrow::datatypes::Field::new(
                            column,
                            arrow::datatypes::DataType::Float64,
                            true,
                        )
                    }),
            );
            let empty = datafusion::datasource::MemTable::try_new(
                Arc::new(arrow::datatypes::Schema::new(fields)),
                vec![vec![]],
            )
            .map_other_context("create empty temporal-reduce source")?;
            context
                .datafusion_session
                .read_table(Arc::new(empty))
                .map_other_context("open empty temporal-reduce source")?
        } else {
            self.ensure_inner().await?;
            let pattern_name = self.pattern_name();
            let inner = self.inner.lock().await;
            let inner = inner.as_ref().expect("inner initialized by ensure_inner");
            if self.partition.is_some() {
                let table = self
                    .read_source(
                        context,
                        &context.datafusion_session,
                        tinyfs::SeriesReadBounds::NONE,
                    )
                    .await?;
                context
                    .datafusion_session
                    .read_table(inner.apply_transforms(table, &pattern_name).await?)
            } else {
                let (tables, _) = inner.register_source_tables(id, context).await?;
                let table = tables.get(&pattern_name).ok_or_else(|| {
                    tinyfs::Error::Other(format!(
                        "temporal-reduce source table is missing for pattern '{pattern_name}'"
                    ))
                })?;
                context.datafusion_session.table(table).await
            }
            .map_other_context("failed to open temporal-reduce source")?
        };
        let partials = query_foundation::plans::reduce::reduce_timestamp_windows(
            source,
            &pieces
                .timestamp_recipe(self.duration, &filled.time_column)
                .map_other_context("temporal-reduce single-pass recipe")?,
        )
        .map_other_context("temporal-reduce single-pass partial planning")?;
        let output = pieces
            .reconstruct_bucketed_frame(partials, &filled.time_column)
            .map_other_context("temporal-reduce single-pass reconstruction")?;
        let provider: Arc<dyn datafusion::catalog::TableProvider> = if empty_source {
            Arc::new(
                datafusion::datasource::MemTable::try_new(
                    Arc::new(output.schema().as_arrow().clone()),
                    vec![vec![]],
                )
                .map_other_context("create empty temporal-reduce output")?,
            )
        } else {
            Arc::new(datafusion::catalog::view::ViewTable::new(
                output.logical_plan().clone(),
                Some("typed temporal-reduce single-pass".to_owned()),
            ))
        };
        let cache_key = crate::TableProviderKey::new(id, crate::VersionSelection::LatestVersion)
            .to_cache_string();
        context.set_table_provider_cache(cache_key, Arc::clone(&provider))?;
        Ok(provider)
    }

    #[must_use]
    pub fn create_handle(self) -> tinyfs::FileHandle {
        tinyfs::FileHandle::new(Arc::new(tokio::sync::Mutex::new(Box::new(self))))
    }
}

crate::factory::lazy_sql_file::impl_lazy_sql_derived_file_metadata!(TemporalReduceSqlFile);

#[async_trait::async_trait]
impl tinyfs::QueryableFile for TemporalReduceSqlFile {
    // Bounded reads filter the reduced output on its own bucket column; no
    // bound is forwarded to the inputs, so no input axis needs proving here.
    fn event_time_column(&self) -> Option<&str> {
        Some(&self.config.time_column)
    }

    async fn as_table_provider(
        &self,
        id: tinyfs::FileID,
        context: &tinyfs::ProviderContext,
    ) -> tinyfs::Result<Arc<dyn datafusion::catalog::TableProvider>> {
        let cache_key = crate::TableProviderKey::new(id, crate::VersionSelection::LatestVersion)
            .to_cache_string();
        if let Some(cached) = context.get_table_provider_cache(&cache_key) {
            return Ok(cached);
        }

        // Prefer the incremental partial-aggregate cache. A rollup error is
        // propagated rather than masked by the single-pass delegate, so any
        // rollup bug surfaces instead of silently degrading to O(history) reads.
        if let Some(provider) = self.try_partial_aggregate_provider(id, context).await? {
            return Ok(provider);
        }

        log::debug!("planning typed single-pass temporal-reduce: id={id}");
        self.typed_single_pass_provider(id, context).await
    }

    async fn as_table_provider_bounded(
        &self,
        id: tinyfs::FileID,
        context: &tinyfs::ProviderContext,
        bounds: tinyfs::SeriesReadBounds,
    ) -> tinyfs::Result<Arc<dyn datafusion::catalog::TableProvider>> {
        let provider = self.as_table_provider(id, context).await?;
        let Some(event_time_lo) = bounds.event_time_lo else {
            return Ok(provider);
        };
        let frame = context
            .datafusion_session
            .read_table(provider)
            .map_other_context("read temporal-reduce output for bounded plan")?
            .filter(col(Column::from_name(&self.config.time_column)).gt_eq(lit(
                datafusion::scalar::ScalarValue::TimestampMicrosecond(Some(event_time_lo), None),
            )))
            .map_other_context("apply temporal-reduce output bound")?;
        Ok(Arc::new(datafusion::catalog::view::ViewTable::new(
            frame.logical_plan().clone(),
            Some("bounded typed temporal-reduce output".to_owned()),
        )))
    }

    async fn query_lineage(
        &self,
        _id: tinyfs::FileID,
        context: &tinyfs::ProviderContext,
    ) -> TinyFSResult<Option<tinyfs::QueryLineage>> {
        if context.cache_dir().is_none()
            || self
                .config
                .transforms
                .as_ref()
                .is_some_and(|transforms| !transforms.is_empty())
        {
            return Ok(None);
        }

        let config = serde_json::to_value(&self.config)
            .map_other_context("temporal-reduce lineage config")?;
        let recipe =
            serde_json::to_vec(&config).map_other_context("temporal-reduce lineage recipe")?;
        let mut recipe_hasher = Recipe::TemporalReduce.hasher();
        update_schema_hash(&mut recipe_hasher, &recipe);
        update_schema_hash(&mut recipe_hasher, &self.duration.as_micros().to_le_bytes());
        update_schema_hash(&mut recipe_hasher, self.source_path.as_bytes());
        update_schema_hash(&mut recipe_hasher, self.source_key().as_bytes());

        let root = self.context.root().await?;
        let fs = self.context.context.filesystem();
        let provider =
            crate::Provider::with_context(Arc::new(fs), Arc::new(context.clone())).with_root(root);
        let Some(nested) = self.source_lineage(&provider).await? else {
            return Ok(None);
        };
        let mut lineage = tinyfs::QueryLineage::new(recipe_hasher.finalize().to_hex().to_string());
        lineage.extend(nested);
        Ok(Some(lineage))
    }
}
