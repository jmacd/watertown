// SPDX-FileCopyrightText: 2025 Caspar Water Company
//
// SPDX-License-Identifier: Apache-2.0

use super::config::match_column_pattern;
use super::{AggregationType, TemporalReduceConfig, TemporalReduceSqlFile};
use crate::cache_identity::Recipe;
use serde::{Deserialize, Serialize};
use std::sync::Arc;
use tinyfs::{EntryType, Result as TinyFSResult, ResultExt};

pub(super) struct CapturedPartition {
    pub(super) key: String,
    pub(super) name: String,
}

pub(super) type CapturedSites =
    std::collections::BTreeMap<String, Result<Vec<tinyfs::NodePath>, String>>;

impl TemporalReduceConfig {
    pub(super) async fn captured_sites(
        &self,
        context: &crate::FactoryContext,
    ) -> TinyFSResult<Arc<CapturedSites>> {
        let root = context.root().await?.as_root();
        let pattern = self.in_pattern.path();
        let key = format!(
            "temporal-reduce:sites:{}:{:?}",
            root.node_path().id(),
            (self.in_pattern.full_scheme(), pattern, &self.out_pattern)
        );
        if let Some(sites) = context.context.get_transaction_memo::<CapturedSites>(&key) {
            return Ok(sites);
        }
        let mut sites = CapturedSites::new();
        let mut seen = std::collections::HashSet::new();
        let types = source_entry_types(&self.in_pattern)?;
        // The partition name comes from the matched path; membership and
        // deduplication use the file a link actually reads. A match that
        // cannot be a source fails its own partition.
        for matched in
            crate::sources::resolve_pattern(&root, &self.in_pattern, Some(&types)).await?
        {
            let captures = match &matched {
                Ok(member) => &member.captures,
                Err(failure) => &failure.captures,
            };
            let mut site = self.out_pattern.clone();
            for (i, capture) in captures.iter().enumerate() {
                site = site.replace(&format!("${i}"), capture);
            }
            match matched {
                Ok(member) => {
                    if seen.insert((site.clone(), member.node.id()))
                        && let Ok(files) = sites.entry(site).or_insert_with(|| Ok(Vec::new()))
                    {
                        files.push(member.node);
                    }
                }
                Err(failure) => {
                    _ = sites.insert(site, Err(failure.reason));
                }
            }
        }
        let sites = Arc::new(sites);
        context
            .context
            .set_transaction_memo(key, Arc::clone(&sites))?;
        Ok(sites)
    }
}

#[derive(Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct LineageSchemaCache {
    format: String,
    leaves: Vec<tinyfs::QuerySourceLeaf>,
    columns: Vec<String>,
}

#[derive(Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct SourceSchemaCache {
    format: String,
    snapshot: String,
    columns: Vec<String>,
}

#[derive(Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct SourceIdentityCache {
    format: String,
    snapshot: String,
    sources: std::collections::BTreeMap<String, crate::partial_aggregate_cache::SourceRange>,
}

pub(super) fn update_schema_hash(hasher: &mut blake3::Hasher, value: &[u8]) {
    _ = hasher.update(&(value.len() as u64).to_le_bytes());
    _ = hasher.update(value);
}

fn sorted_lineage_leaves(mut leaves: Vec<tinyfs::QuerySourceLeaf>) -> Vec<tinyfs::QuerySourceLeaf> {
    leaves.sort_by(|left, right| {
        (&left.identity, left.min_event_time, left.max_event_time).cmp(&(
            &right.identity,
            right.min_event_time,
            right.max_event_time,
        ))
    });
    leaves
}

impl TemporalReduceSqlFile {
    /// Build the full source URL string, preserving the in_pattern's URL scheme.
    ///
    /// For format providers (oteljson://, csv://, etc.) this returns the original URL.
    /// For builtin schemes (series://, table://, file://) it re-applies the scheme to
    /// the source_path. This ensures that schema discovery and SQL execution both use
    /// the correct format provider for the source data.
    pub(super) fn source_url(&self) -> String {
        self.source_url_for_path(&self.source_path)
    }

    pub(super) fn source_key(&self) -> &str {
        self.partition
            .as_ref()
            .map_or(&self.pattern_url, |p| &p.key)
    }

    pub(super) async fn source_lineage(
        &self,
        provider: &crate::Provider,
    ) -> TinyFSResult<Option<tinyfs::QueryLineage>> {
        match &self.partition {
            Some(_) => {
                provider
                    .query_lineage_for_nodes(
                        &self.config.in_pattern,
                        self.resolve_source_files().await?,
                        true,
                    )
                    .await
            }
            None => provider.query_lineage_for_url(&self.pattern_url).await,
        }
        .map_other_context("temporal-reduce lineage source")
    }

    pub(super) async fn read_source(
        &self,
        context: &tinyfs::ProviderContext,
        session: &datafusion::prelude::SessionContext,
        bounds: tinyfs::SeriesReadBounds,
    ) -> TinyFSResult<Arc<dyn datafusion::catalog::TableProvider>> {
        let provider = crate::Provider::with_context(
            Arc::new(context.filesystem()),
            Arc::new(context.clone()),
        )
        .with_root(self.context.root().await?);
        match &self.partition {
            Some(_) => {
                provider
                    .create_provider_for_nodes_bounded(
                        &self.config.in_pattern,
                        &self.resolve_source_files().await?,
                        session,
                        bounds,
                    )
                    .await
            }
            None => {
                provider
                    .create_provider_for_url_bounded(&self.pattern_url, session, bounds)
                    .await
            }
        }
        .map_other()
    }

    fn source_url_for_path(&self, source_path: &str) -> String {
        // Use full_scheme() to preserve compression and entry type suffixes
        // (e.g., "csv+gzip", "file+series", "file+table").
        let scheme = self.config.in_pattern.full_scheme();
        if source_path.starts_with('/') {
            format!("{scheme}://{source_path}")
        } else {
            format!("{scheme}:///{source_path}")
        }
    }

    pub(super) fn lineage_schema_cache_path(
        &self,
        cache_dir: &std::path::Path,
        lineage: &tinyfs::QueryLineage,
    ) -> std::path::PathBuf {
        let mut hasher = Recipe::TemporalReduce.hasher();
        update_schema_hash(&mut hasher, self.source_url().as_bytes());
        if let Some(partition) = &self.partition {
            update_schema_hash(&mut hasher, partition.key.as_bytes());
        }
        update_schema_hash(&mut hasher, self.config.time_column.as_bytes());
        update_schema_hash(&mut hasher, lineage.recipe_identity.as_bytes());
        cache_dir
            .join("temporal-reduce-lineage-schema")
            .join(format!("{}.json", hasher.finalize().to_hex()))
    }

    fn source_schema_cache_path(&self, cache_dir: &std::path::Path) -> std::path::PathBuf {
        let mut hasher = Recipe::TemporalReduce.hasher();
        if let Some(row_recipe) = crate::FormatRegistry::row_recipe(self.config.in_pattern.scheme())
        {
            update_schema_hash(&mut hasher, row_recipe.as_bytes());
        }
        update_schema_hash(&mut hasher, self.source_key().as_bytes());
        update_schema_hash(&mut hasher, self.config.time_column.as_bytes());
        cache_dir
            .join("temporal-reduce-source-schema")
            .join(format!("{}.json", hasher.finalize().to_hex()))
    }

    pub(super) fn source_identity_cache_path(
        &self,
        cache_dir: &std::path::Path,
    ) -> std::path::PathBuf {
        let mut hasher = Recipe::TemporalReduce.hasher();
        update_schema_hash(&mut hasher, self.source_key().as_bytes());
        cache_dir
            .join("temporal-reduce-sources")
            .join(format!("{}.json", hasher.finalize().to_hex()))
    }

    pub(super) async fn load_source_identity_cache(
        &self,
        path: &std::path::Path,
        snapshot: &str,
    ) -> TinyFSResult<
        Option<std::collections::BTreeMap<String, crate::partial_aggregate_cache::SourceRange>>,
    > {
        if !tokio::fs::try_exists(path)
            .await
            .map_other_context(format!("check source identity cache '{}'", path.display()))?
        {
            return Ok(None);
        }
        let bytes = tokio::fs::read(path)
            .await
            .map_other_context(format!("read source identity cache '{}'", path.display()))?;
        let record: SourceIdentityCache = serde_json::from_slice(&bytes)
            .map_other_context(format!("parse source identity cache '{}'", path.display()))?;
        if record.format != Recipe::TemporalReduce.identity() {
            return Err(tinyfs::Error::Other(format!(
                "unsupported source identity cache format '{}' in '{}'",
                record.format,
                path.display()
            )));
        }
        Ok((record.snapshot == snapshot).then_some(record.sources))
    }

    pub(super) async fn write_source_identity_cache(
        &self,
        path: &std::path::Path,
        snapshot: &str,
        sources: &std::collections::BTreeMap<String, crate::partial_aggregate_cache::SourceRange>,
    ) -> TinyFSResult<()> {
        let record = SourceIdentityCache {
            format: Recipe::TemporalReduce.identity().to_owned(),
            snapshot: snapshot.to_owned(),
            sources: sources.clone(),
        };
        let bytes = serde_json::to_vec_pretty(&record)
            .map_other_context("serialize source identity cache")?;
        let parent = path.parent().ok_or_else(|| {
            tinyfs::Error::Other(format!(
                "source identity cache path '{}' has no parent",
                path.display()
            ))
        })?;
        tokio::fs::create_dir_all(parent)
            .await
            .map_other_context(format!(
                "create source identity cache directory '{}'",
                parent.display()
            ))?;
        let tmp = std::path::PathBuf::from(format!("{}.tmp-{}", path.display(), uuid7::uuid7()));
        tokio::fs::write(&tmp, bytes)
            .await
            .map_other_context(format!(
                "write source identity cache temporary file '{}'",
                tmp.display()
            ))?;
        tokio::fs::rename(&tmp, path)
            .await
            .map_other_context(format!(
                "publish source identity cache '{}'",
                path.display()
            ))?;
        Ok(())
    }

    async fn load_source_schema_cache(
        &self,
        path: &std::path::Path,
        snapshot: &str,
    ) -> TinyFSResult<Option<Vec<String>>> {
        if !tokio::fs::try_exists(path)
            .await
            .map_other_context(format!("check source schema cache '{}'", path.display()))?
        {
            return Ok(None);
        }
        let bytes = tokio::fs::read(path)
            .await
            .map_other_context(format!("read source schema cache '{}'", path.display()))?;
        let record: SourceSchemaCache = serde_json::from_slice(&bytes)
            .map_other_context(format!("parse source schema cache '{}'", path.display()))?;
        if record.format != Recipe::TemporalReduce.identity() {
            return Err(tinyfs::Error::Other(format!(
                "unsupported source schema cache format '{}' in '{}'",
                record.format,
                path.display()
            )));
        }
        if record.columns.is_empty() {
            return Err(tinyfs::Error::Other(format!(
                "source schema cache '{}' contains no columns",
                path.display()
            )));
        }
        Ok((record.snapshot == snapshot).then_some(record.columns))
    }

    async fn write_source_schema_cache(
        &self,
        path: &std::path::Path,
        snapshot: &str,
        columns: &[String],
    ) -> TinyFSResult<()> {
        let record = SourceSchemaCache {
            format: Recipe::TemporalReduce.identity().to_owned(),
            snapshot: snapshot.to_owned(),
            columns: columns.to_vec(),
        };
        let bytes = serde_json::to_vec_pretty(&record)
            .map_other_context("serialize source schema cache")?;
        let parent = path.parent().ok_or_else(|| {
            tinyfs::Error::Other(format!(
                "source schema cache path '{}' has no parent",
                path.display()
            ))
        })?;
        tokio::fs::create_dir_all(parent)
            .await
            .map_other_context(format!(
                "create source schema cache directory '{}'",
                parent.display()
            ))?;
        let tmp = std::path::PathBuf::from(format!("{}.tmp-{}", path.display(), uuid7::uuid7()));
        tokio::fs::write(&tmp, bytes)
            .await
            .map_other_context(format!(
                "write source schema cache temporary file '{}'",
                tmp.display()
            ))?;
        tokio::fs::rename(&tmp, path)
            .await
            .map_other_context(format!("publish source schema cache '{}'", path.display()))?;
        Ok(())
    }

    async fn cached_source_columns(&self) -> TinyFSResult<Option<Vec<String>>> {
        let Some(snapshot) = self.context.context.persistence.snapshot_identity().await? else {
            return Ok(None);
        };
        let Some(cache_dir) = self.context.context.cache_dir() else {
            return Ok(None);
        };
        self.load_source_schema_cache(&self.source_schema_cache_path(cache_dir), &snapshot)
            .await
    }

    pub(super) async fn load_lineage_schema_cache(
        &self,
        path: &std::path::Path,
        lineage: &tinyfs::QueryLineage,
    ) -> TinyFSResult<bool> {
        if !tokio::fs::try_exists(path)
            .await
            .map_other_context(format!("check lineage schema cache '{}'", path.display()))?
        {
            return Ok(false);
        }
        let bytes = tokio::fs::read(path)
            .await
            .map_other_context(format!("read lineage schema cache '{}'", path.display()))?;
        let record: LineageSchemaCache = serde_json::from_slice(&bytes)
            .map_other_context(format!("parse lineage schema cache '{}'", path.display()))?;
        if record.format != Recipe::TemporalReduce.identity() {
            return Err(tinyfs::Error::Other(format!(
                "unsupported lineage schema cache format '{}' in '{}'",
                record.format,
                path.display()
            )));
        }
        if record.columns.is_empty() {
            return Err(tinyfs::Error::Other(format!(
                "lineage schema cache '{}' contains no columns",
                path.display()
            )));
        }
        if sorted_lineage_leaves(record.leaves) != sorted_lineage_leaves(lineage.leaves.clone()) {
            return Ok(false);
        }
        *self.discovered_columns.lock().await = Some(record.columns);
        log::debug!(
            "temporal-reduce lineage schema cache hit for '{}'",
            self.source_path
        );
        Ok(true)
    }

    pub(super) async fn write_lineage_schema_cache(
        &self,
        path: &std::path::Path,
        lineage: &tinyfs::QueryLineage,
    ) -> TinyFSResult<()> {
        let columns = self
            .discovered_columns
            .lock()
            .await
            .clone()
            .ok_or_else(|| {
                tinyfs::Error::Other(
                    "cannot persist lineage schema before column discovery".to_owned(),
                )
            })?;
        let record = LineageSchemaCache {
            format: Recipe::TemporalReduce.identity().to_owned(),
            leaves: sorted_lineage_leaves(lineage.leaves.clone()),
            columns,
        };
        let bytes = serde_json::to_vec_pretty(&record)
            .map_other_context("serialize lineage schema cache")?;
        let parent = path.parent().ok_or_else(|| {
            tinyfs::Error::Other(format!(
                "lineage schema cache path '{}' has no parent",
                path.display()
            ))
        })?;
        tokio::fs::create_dir_all(parent)
            .await
            .map_other_context(format!(
                "create lineage schema cache directory '{}'",
                parent.display()
            ))?;
        let tmp = std::path::PathBuf::from(format!("{}.tmp-{}", path.display(), uuid7::uuid7()));
        tokio::fs::write(&tmp, bytes)
            .await
            .map_other_context(format!(
                "write lineage schema cache temporary file '{}'",
                tmp.display()
            ))?;
        tokio::fs::rename(&tmp, path)
            .await
            .map_other_context(format!("publish lineage schema cache '{}'", path.display()))?;
        Ok(())
    }

    /// Discover source columns by accessing the source node directly
    /// CACHED: Only performs discovery once per TemporalReduceSqlFile instance
    async fn discover_source_columns(&self) -> TinyFSResult<Vec<String>> {
        // Check cache first - avoid repeated schema discovery cascade
        let mut columns_guard = self.discovered_columns.lock().await;

        if let Some(columns) = self.cached_source_columns().await? {
            log::debug!(
                "temporal-reduce source schema cache hit for '{}'",
                self.source_path
            );
            *columns_guard = Some(columns.clone());
            return Ok(columns);
        }
        let Some(representative) = self.schema_source().await? else {
            // These columns belong to the aggregation config, not the shared
            // source schema cache for this input.
            return self.configured_empty_source_columns();
        };
        if let Some(cached_columns) = &*columns_guard {
            return Ok(cached_columns.clone());
        }
        let snapshot = self.context.context.persistence.snapshot_identity().await?;
        let source_schema_cache = self
            .context
            .context
            .cache_dir()
            .zip(snapshot.as_deref())
            .map(|(cache_dir, snapshot)| {
                (
                    self.source_schema_cache_path(cache_dir),
                    snapshot.to_owned(),
                )
            });

        // Use the Provider API to create a table provider, respecting the in_pattern URL scheme.
        // This is critical for format providers like oteljson://, csv://, excelhtml:// where the
        // raw file bytes need format-specific parsing to produce a queryable table.
        // Previously this went directly through as_queryable() on the raw file node, which
        // assumes Parquet format and fails for non-Parquet data files.
        let source_url = self.source_url_for_path(&representative.path.to_string_lossy());
        log::debug!(
            "TemporalReduceFile: discovering columns via Provider API with URL '{}'",
            source_url
        );

        let fs = self.context.context.filesystem();
        let datafusion_ctx = Arc::new(utilities::query_session::isolated(
            &self.context.context.datafusion_session,
        ));
        crate::register_datafusion_functions(&datafusion_ctx)
            .map_other_context("register functions for temporal-reduce schema discovery")?;
        let mut discovery_context = tinyfs::ProviderContext::new(
            Arc::clone(&datafusion_ctx),
            Arc::clone(&self.context.context.persistence),
        );
        if let Some(cache_dir) = self
            .context
            .context
            .cache_dir()
            .map(std::path::Path::to_path_buf)
        {
            discovery_context = discovery_context.with_cache_dir(cache_dir);
        }
        if let Some(pond_path) = self.context.context.pond_path.clone() {
            discovery_context = discovery_context.with_pond_path(pond_path);
        }
        let mut provider = crate::Provider::with_context(Arc::new(fs), Arc::new(discovery_context));
        if let Ok(root) = self.context.root().await {
            provider = provider.with_root(root);
        }

        let table_provider = provider
            .create_table_provider(&source_url, &datafusion_ctx)
            .await
            .map_other_context(format!(
                "Failed to create table provider for source '{}'",
                source_url
            ))?;

        // Get schema and extract all column names, filtering out only the timestamp column
        // We include all columns (numeric and non-numeric) and let the aggregation functions
        // handle what they can aggregate - SQL will naturally ignore non-aggregatable columns
        let schema = table_provider.schema();
        let columns: Vec<String> = schema
            .fields()
            .iter()
            .map(|field| field.name().clone())
            .filter(|name| name != &self.config.time_column)
            .collect();

        // Fail fast if no columns are discovered (following Watertown's fail-fast architectural principles)
        if columns.is_empty() {
            return Err(tinyfs::Error::Other(format!(
                "Schema discovery failed: no columns found in source file '{}'. \
                Table provider returned schema with {} total fields. \
                This indicates a problem with the table provider configuration or the source URL scheme.",
                self.source_path,
                schema.fields().len()
            )));
        }

        if let Some((path, snapshot)) = &source_schema_cache {
            self.write_source_schema_cache(path, snapshot, &columns)
                .await?;
        }

        // Cache the discovered columns for future calls
        *columns_guard = Some(columns.clone());
        log::debug!(
            "[SAVE] CACHED: Stored {} discovered columns for temporal reduce source '{}'",
            columns.len(),
            self.source_path
        );

        Ok(columns)
    }

    /// Resolve the config's aggregation column patterns against the discovered
    /// source schema, returning a config whose every aggregation has concrete
    /// column lists. This is the shared input to both the single-pass SQL and
    /// the rollup partial/merge SQL.
    pub(super) async fn filled_config(&self) -> TinyFSResult<TemporalReduceConfig> {
        // Consult the snapshot-bound schema cache before resolving source
        // membership. On a warm literal-output rollup, resolving the glob is
        // exactly the history-sized work the cache is intended to avoid.
        let discovered_columns = self.discover_source_columns().await?;
        log::debug!(
            "TemporalReduceFile: discovered {} columns: {:?}",
            discovered_columns.len(),
            discovered_columns
        );

        // Create a modified config with discovered columns filled in
        let mut modified_config = self.config.clone();

        for agg in &mut modified_config.aggregations {
            match agg.columns.take() {
                None => {
                    // Use all discovered columns for this aggregation
                    agg.columns = Some(
                        discovered_columns
                            .iter()
                            .filter(|name| !self.config.group_by.contains(name))
                            .cloned()
                            .collect(),
                    );
                    log::debug!(
                        "TemporalReduceFile: filled {} aggregation with {} columns",
                        agg.agg_type.to_sql(),
                        discovered_columns.len()
                    );
                }
                Some(patterns) => {
                    // Special case: COUNT with ["*"] means COUNT(*), not glob expansion
                    if matches!(agg.agg_type, AggregationType::Count)
                        && patterns.len() == 1
                        && patterns[0] == "*"
                    {
                        agg.columns = Some(vec!["*".to_string()]);
                        log::debug!("TemporalReduceFile: COUNT aggregation preserved as COUNT(*)");
                        continue;
                    }

                    // Apply glob matching to filter discovered columns
                    let mut matched_columns = Vec::new();
                    for pattern in &patterns {
                        for column in &discovered_columns {
                            if match_column_pattern(column, pattern) {
                                // Avoid duplicates
                                if !matched_columns.contains(column) {
                                    matched_columns.push(column.clone());
                                }
                            }
                        }
                    }

                    // Replace the patterns with the matched columns
                    agg.columns = Some(matched_columns.clone());
                    log::debug!(
                        "TemporalReduceFile: {} aggregation matched {} patterns to {} columns",
                        agg.agg_type.to_sql(),
                        patterns.len(),
                        matched_columns.len()
                    );
                }
            }
        }

        Ok(modified_config)
    }

    pub(super) fn configured_empty_source_columns(&self) -> TinyFSResult<Vec<String>> {
        if !self.config.group_by.is_empty() {
            return Err(tinyfs::Error::Other(format!(
                "temporal-reduce source '{}' matched no files; group column types cannot be inferred",
                self.pattern_url
            )));
        }
        let mut columns = std::collections::BTreeSet::new();
        for aggregation in &self.config.aggregations {
            let configured = aggregation.columns.as_ref().ok_or_else(|| {
                tinyfs::Error::Other(format!(
                    "temporal-reduce source '{}' matched no files and aggregation {} \
                     does not declare columns; an empty output schema cannot be inferred",
                    self.pattern_url,
                    aggregation.agg_type.to_sql()
                ))
            })?;
            for column in configured {
                if column == "*" {
                    continue;
                }
                if column.contains(['*', '?', '[']) {
                    return Err(tinyfs::Error::Other(format!(
                        "temporal-reduce source '{}' matched no files and configured column \
                         pattern '{}' cannot be resolved without a source schema",
                        self.pattern_url, column
                    )));
                }
                _ = columns.insert(column.clone());
            }
        }
        Ok(columns.into_iter().collect())
    }

    /// Read every source's selected live versions (caching format-backed
    /// parses) and the content identity of the set: blake3 -> event-time range.
    pub(super) async fn discover_sources(
        &self,
        provider_api: &crate::Provider,
        source_files: &[tinyfs::NodePath],
        format_provider: Option<&dyn crate::FormatProvider>,
        cache_dir: &std::path::Path,
    ) -> TinyFSResult<DiscoveredSources> {
        let scheme = self.config.in_pattern.scheme();
        let mut sources = Vec::with_capacity(source_files.len());
        for node_path in source_files {
            let file_url = crate::Url::parse(&node_file_url(scheme, node_path)).map_other()?;
            sources.push((file_url, node_path.clone()));
        }
        let listed = provider_api
            .discover_node_contents(&sources, format_provider, Some(cache_dir))
            .await
            .map_other()?;

        let mut discovered = DiscoveredSources {
            source_nodes: Vec::with_capacity(listed.len()),
            identities: std::collections::BTreeMap::new(),
        };
        let rule = crate::contribution::ContributionRule::for_scheme(scheme);
        for (node_path, (source_node_id, versions)) in source_files.iter().zip(listed) {
            if rule.proves_empty_series(&versions) {
                continue;
            }
            // Series versions are disjoint chunks. Non-series sources must
            // select one revision, not merge replacement history. Format-backed
            // files were narrowed to current contents above; keep the guard
            // for other sources still exposing multiple non-series versions.
            let is_series = matches!(
                node_path.id().entry_type(),
                EntryType::FilePhysicalSeries | EntryType::TablePhysicalSeries
            );
            if !is_series && versions.len() > 1 {
                return Err(tinyfs::Error::Other(format!(
                    "temporal-reduce rollup: source '{}' is a non-series file with \
                 {} selected versions. Each version is a full re-snapshot, so they \
                 overlap and cannot be aggregated together without \
                 double-counting. Use a series entry type for incrementally \
                 appended data, or reduce a single-version source.",
                    node_path.path().display(),
                    versions.len()
                )));
            }

            for v in &versions {
                // A proven-empty append changes the byte stream, not the input
                // rows. Leaving it out of the source map permits Plan::Reuse.
                let Some(range) = source_range(rule.of(v)) else {
                    continue;
                };
                let _ = discovered.identities.insert(
                    crate::provider_api::source_version_key(&source_node_id, v),
                    range,
                );
            }
            discovered.source_nodes.push((source_node_id, versions));
        }
        Ok(discovered)
    }

    /// Identity of the root this reduce resolves its pattern against; imported
    /// nodes resolve against their own pond's root.
    pub(super) async fn root_identity(&self) -> TinyFSResult<tinyfs::FileID> {
        Ok(self
            .context
            .root()
            .await
            .map_other_context("Failed to get root")?
            .node_path()
            .id())
    }

    /// Resolve this partition's `pattern_url` to concrete source file
    /// NodePaths, deduplicated by node id. Directories and non-file nodes are
    /// skipped. Memoized for the transaction: schema discovery, config filling
    /// and source discovery all ask for the same set.
    pub(super) async fn resolve_source_files(&self) -> TinyFSResult<Vec<tinyfs::NodePath>> {
        if let Some(partition) = &self.partition {
            return self
                .config
                .captured_sites(&self.context)
                .await?
                .get(&partition.name)
                .cloned()
                .transpose()
                .map(Option::unwrap_or_default)
                .map_err(tinyfs::Error::Other);
        }
        let memo_key = format!(
            "temporal-reduce:resolve:{}:{}",
            self.root_identity().await?,
            self.pattern_url
        );
        let context = &self.context.context;
        if let Some(files) = context.get_transaction_memo::<Vec<tinyfs::NodePath>>(&memo_key) {
            return Ok(files.as_ref().clone());
        }

        let files = self.resolve_source_files_uncached().await?;
        context.set_transaction_memo(memo_key, Arc::new(files.clone()))?;
        Ok(files)
    }

    pub(super) async fn schema_source(&self) -> TinyFSResult<Option<tinyfs::NodePath>> {
        let key = format!(
            "temporal-reduce:schema-source:{}:{}",
            self.root_identity().await?,
            self.source_key()
        );
        let context = &self.context.context;
        if let Some(file) = context.get_transaction_memo::<Option<tinyfs::NodePath>>(&key) {
            return Ok(file.as_ref().clone());
        }
        let provider = crate::Provider::with_context(
            Arc::new(context.filesystem()),
            Arc::new(context.clone()),
        )
        .with_root(self.context.root().await?);
        let file = schema_representative(
            self.resolve_source_files().await?,
            &self.config.in_pattern,
            &provider,
            context.cache_dir(),
        )
        .await?;
        context.set_transaction_memo(key, Arc::new(file.clone()))?;
        Ok(file)
    }

    async fn resolve_source_files_uncached(&self) -> TinyFSResult<Vec<tinyfs::NodePath>> {
        let url = crate::Url::parse(&self.pattern_url)
            .map_other_context(format!("Invalid pattern URL '{}'", self.pattern_url))?;
        let root = self
            .context
            .root()
            .await
            .map_other_context("Failed to get root")?;
        let types = source_entry_types(&url)?;
        let matches = crate::sources::resolve_pattern(&root, &url, Some(&types)).await?;
        Ok(crate::sources::require_members(&url, matches)?
            .into_iter()
            .map(|member| member.node)
            .collect())
    }
}

/// One transaction's discovery of a source pattern, shared by every reduce of
/// that pattern.
pub(super) struct DiscoveredSources {
    pub(super) source_nodes: Vec<(tinyfs::NodeID, Vec<tinyfs::FileVersionInfo>)>,
    pub(super) identities:
        std::collections::BTreeMap<String, crate::partial_aggregate_cache::SourceRange>,
}

/// Build the full source URL string for a matched source file under a format
/// provider scheme. Mirrors `SqlDerivedFile::node_file_url`.
fn node_file_url(scheme: &str, node_path: &tinyfs::NodePath) -> String {
    format!("{}://{}", scheme, node_path.path().display())
}

/// The entry types a temporal-reduce source pattern reads: series sources,
/// and tables when the pattern reads tables or raw files.
fn source_entry_types(url: &crate::Url) -> TinyFSResult<Vec<EntryType>> {
    let mut requested = vec![EntryType::TablePhysicalSeries, EntryType::TableDynamic];
    if url.entry_type() == Some("table") || url.full_scheme() == "file" {
        requested.push(EntryType::TablePhysicalVersion);
    }
    crate::sources::readable_entry_types(url, &requested)
}

/// Prefer the newest filename in this output partition. A rotated file whose
/// versions are all proven to add no rows cannot supply columns; a file with
/// even one older row-bearing (or unclassified) version can.
async fn schema_representative(
    mut files: Vec<tinyfs::NodePath>,
    url: &crate::Url,
    provider: &crate::Provider,
    cache_dir: Option<&std::path::Path>,
) -> TinyFSResult<Option<tinyfs::NodePath>> {
    let by_name =
        |a: &tinyfs::NodePath, b: &tinyfs::NodePath| a.path.as_os_str().cmp(b.path.as_os_str());
    let Some(rule) = crate::contribution::ContributionRule::for_format_scheme(url.scheme()) else {
        return Ok(files.into_iter().max_by(by_name));
    };
    // Sidecars are written when a cache exists; the listing is the same.
    let format = cache_dir.and(crate::FormatRegistry::get_provider(url.scheme()));

    files.sort_unstable_by(by_name);
    while let Some(file) = files.pop() {
        if file.id().entry_type() != EntryType::FilePhysicalSeries {
            return Ok(Some(file));
        }
        let file_url = url.with_path(&file.path().to_string_lossy());
        let (_, versions) = provider
            .discover_node_contents(&[(file_url, file.clone())], format.as_deref(), cache_dir)
            .await
            .map_other()?
            .remove(0);
        if !rule.proves_empty_series(&versions) {
            return Ok(Some(file));
        }
    }
    Ok(None)
}

/// Event-time range covered by one source version's rows (epoch
/// microseconds, `max` inclusive), or `None` for a version proven to add none.
///
/// A version without both bounds gets the whole axis. That is not a special
/// case to test for later: it makes any dirty range containing it unbounded, so
/// the build falls back to reading everything -- correct, merely not pruned.
fn source_range(
    contribution: crate::contribution::Contribution,
) -> Option<crate::partial_aggregate_cache::SourceRange> {
    if contribution == crate::contribution::Contribution::Empty {
        return None;
    }
    Some(match contribution.range() {
        Some((min_us, max_us)) => crate::partial_aggregate_cache::SourceRange { min_us, max_us },
        None => crate::partial_aggregate_cache::SourceRange::UNKNOWN,
    })
}

/// Preserve the ListingTable's rejection of incompatible field types, rather
/// than letting UNION coerce them. Metadata is removed first: it does not
/// affect compatibility, and `try_merge` rejects differing values for a key.
pub(super) fn check_source_schema_types(
    schemas: Vec<arrow::datatypes::Schema>,
) -> TinyFSResult<()> {
    use arrow::datatypes::{DataType, Field, Fields, Schema};
    fn strip(field: &Field) -> Field {
        let data_type = match field.data_type() {
            DataType::Struct(children) => DataType::Struct(
                children
                    .iter()
                    .map(|child| strip(child))
                    .collect::<Fields>(),
            ),
            DataType::List(child) => DataType::List(Arc::new(strip(child))),
            DataType::LargeList(child) => DataType::LargeList(Arc::new(strip(child))),
            DataType::FixedSizeList(child, size) => {
                DataType::FixedSizeList(Arc::new(strip(child)), *size)
            }
            DataType::Map(child, sorted) => DataType::Map(Arc::new(strip(child)), *sorted),
            other => other.clone(),
        };
        Field::new(field.name(), data_type, field.is_nullable())
    }
    let schemas = schemas
        .iter()
        .map(|schema| Schema::new(schema.fields().iter().map(|f| strip(f)).collect::<Fields>()));
    _ = Schema::try_merge(schemas).map_other()?;
    Ok(())
}

/// The cached source Parquets to aggregate, pruned to versions that can reach
/// `read_lo_us` (epoch µs). `None` reads every live version.
/// A provider over the pond-native Parquet source versions that a rebuild of
/// the current range can reach.
///
/// The format-cache route scans sidecar Parquets, because a text source must be
/// parsed before it can be aggregated. A pond-native source needs no sidecar:
/// its own version files are already the columnar leaves, and re-encoding them
/// into the cache would store the same rows twice. Both routes prune by the
/// same event-time bound, so the "do not rescan old versions" property that
/// makes the build incremental is identical -- only the files differ.
pub(super) async fn builtin_source_provider(
    context: &tinyfs::ProviderContext,
    source_ids: &[tinyfs::FileID],
    read_lo_us: Option<i64>,
) -> TinyFSResult<Arc<dyn datafusion::catalog::TableProvider>> {
    let bounds = read_lo_us.map_or(
        tinyfs::SeriesReadBounds::NONE,
        tinyfs::SeriesReadBounds::from_event_time_lo,
    );

    // Keep per-node schema discovery ahead of row pruning, including for
    // globs. A list of only the retained version URLs loses historical columns.
    if let [only] = source_ids {
        return crate::create_table_provider(
            *only,
            context,
            crate::TableProviderOptions {
                bounds,
                ..Default::default()
            },
        )
        .await
        .map_other();
    }

    let mut frames = Vec::with_capacity(source_ids.len());
    let mut schemas = Vec::with_capacity(source_ids.len());
    for id in source_ids {
        let provider = crate::create_table_provider(
            *id,
            context,
            crate::TableProviderOptions {
                bounds,
                ..Default::default()
            },
        )
        .await
        .map_other()?;
        schemas.push(provider.schema().as_ref().clone());
        frames.push(
            context
                .datafusion_session
                .read_table(provider)
                .map_other()?,
        );
    }
    check_source_schema_types(schemas)?;
    let mut frames = frames.into_iter();
    let mut combined = frames.next().ok_or_else(|| {
        tinyfs::Error::Other("temporal-reduce has no native source files".to_owned())
    })?;
    for frame in frames {
        combined = combined.union_by_name(frame).map_other()?;
    }
    Ok(Arc::new(datafusion::catalog::view::ViewTable::new(
        combined.logical_plan().clone(),
        None,
    )))
}

pub(super) fn bounded_source_set(
    cache_dir: &std::path::Path,
    scheme: &str,
    source_nodes: &[(tinyfs::NodeID, Vec<tinyfs::FileVersionInfo>)],
    read_lo_us: Option<i64>,
) -> crate::format_cache::FormatCachedSet {
    let bounds = read_lo_us.map_or(tinyfs::SeriesReadBounds::NONE, |lo| {
        tinyfs::SeriesReadBounds::from_event_time_lo(lo)
    });
    crate::format_cache::glob_cached_set_bounded(cache_dir, scheme, source_nodes, &bounds)
}

/// Reject a source set that does not cover every live version it will claim.
///
/// The build that follows records `now` -- the digest of every selected source
/// version -- as the coverage of what it wrote. A selected version whose sidecar
/// vanished contributes no rows, so the manifest would assert coverage the
/// cache does not have. That undercount then agrees with itself forever: the
/// next build compares `sources == now`, finds them equal, reuses, and never
/// recomputes. Failing here is what keeps a lost race from becoming permanent
/// wrong output; the retry re-caches the version and succeeds.
///
/// It is a race, not a data error. `cache_url_contents` writes a sidecar for
/// every selected version before this point, so a single build cannot reach this by
/// itself -- only a concurrent reconciler deleting a sidecar this reader still
/// considers live can, and neither side takes a lock.
///
/// Split out from the call site so the check has a name and a test: the
/// condition it guards is by construction unreachable in-process, which is
/// exactly the kind of guard that rots unnoticed.
pub(super) fn require_complete_coverage(
    set: &crate::format_cache::FormatCachedSet,
) -> TinyFSResult<()> {
    if set.missing().is_empty() {
        return Ok(());
    }
    Err(tinyfs::Error::Other(format!(
        "temporal-reduce rollup: {} live source version(s) have no cached \
         Parquet (first: {}). This is a lost race with cache \
         reconciliation, not a data error; re-run the read.",
        set.missing().len(),
        set.missing()[0].display(),
    )))
}
