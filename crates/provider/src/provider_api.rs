// SPDX-FileCopyrightText: 2025 Caspar Water Company
//
// SPDX-License-Identifier: Apache-2.0

//! Layer 3: Provider API - URL-based TableProvider creation
//!
//! Bridges FormatProviders (Layer 2) with DataFusion TableProviders.
//! Handles:
//! - URL pattern expansion (glob support)
//! - Format provider lookup by scheme
//! - Multi-file union for patterns
//! - Table registration in DataFusion
//!
//! This enables using `csv:///path/*.csv` in factory configs like timeseries_join.

use crate::{Error, FormatProvider, FormatRegistry, Result, Url};
use datafusion::catalog::view::ViewTable;
use datafusion::datasource::MemTable;
use datafusion::prelude::SessionContext;
use futures::StreamExt;
use query_foundation::overlap::OverlapPolicy;
use query_foundation::plans::combine::{CombineInput, combine_same_scope};
use std::future::Future;
use std::sync::Arc;

fn observed_provider(
    table: Arc<dyn datafusion::catalog::TableProvider>,
    url: &Url,
    files: &[tinyfs::NodePath],
    bounds: tinyfs::SeriesReadBounds,
) -> Arc<dyn datafusion::catalog::TableProvider> {
    utilities::recording::resolved_provider(
        table,
        url,
        files
            .iter()
            .map(|f| (f.path.display().to_string(), f.id().to_string())),
        bounds.event_time_lo,
        bounds.version_gt,
    )
}

/// Provider for creating DataFusion TableProviders from URL patterns
///
/// Supports:
/// - Single file: `csv:///data/file.csv`
/// - Glob patterns: `csv:///data/**/*.csv`
/// - Compression: `csv+gzip:///data/*.csv.gz`
/// - Format options: `csv:///data/file.csv?delimiter=;`
/// - Builtin types: `file:///path`, `series:///path`, `table:///path`
pub struct Provider {
    /// TinyFS for file access
    fs: Arc<tinyfs::FS>,
    /// Optional ProviderContext for builtin type support (requires active transaction)
    provider_context: Option<Arc<tinyfs::ProviderContext>>,
    /// Optional root WD that respects effective_root (cross-pond imports).
    /// When set, path resolution uses this instead of fs.root().
    root_wd: Option<tinyfs::WD>,
    format_state: crate::format::FormatReaderState,
}

impl Provider {
    /// Create a new Provider with TinyFS (without ProviderContext)
    /// This will only support external format providers (csv, oteljson, etc.)
    #[must_use]
    pub fn new(fs: Arc<tinyfs::FS>) -> Self {
        Self {
            fs,
            provider_context: None,
            root_wd: None,
            format_state: Default::default(),
        }
    }

    /// Create a new Provider with ProviderContext (supports all types)
    /// Use this when you have an active transaction and want to query builtin types
    #[must_use]
    pub fn with_context(
        fs: Arc<tinyfs::FS>,
        provider_context: Arc<tinyfs::ProviderContext>,
    ) -> Self {
        Self {
            fs,
            provider_context: Some(provider_context),
            root_wd: None,
            format_state: Default::default(),
        }
    }

    /// Set the root WD for path resolution (respects effective_root).
    #[must_use]
    pub fn with_root(mut self, root: tinyfs::WD) -> Self {
        self.root_wd = Some(root);
        self
    }

    /// Get the root WD, using the effective_root if set, otherwise fs.root().
    pub(crate) async fn root(&self) -> tinyfs::Result<tinyfs::WD> {
        if let Some(ref wd) = self.root_wd {
            Ok(wd.clone())
        } else {
            self.fs.root().await
        }
    }

    /// Create a TableProvider from a URL pattern
    ///single-file URL
    ///
    /// Uses global format registry to look up format providers by scheme.
    /// Streams data into MemTable.
    ///
    /// Reads one file. A pattern URL is an error that names
    /// [`Provider::create_provider_for_url`], which expands the pattern through
    /// the source resolver.
    ///
    /// # Arguments
    ///
    /// * `url_str` - URL like `csv:///data/file.csv` (NO wildcards)
    /// * `ctx` - DataFusion session context for registration
    ///
    /// # Returns
    ///
    /// TableProvider that can be registered and queried
    pub async fn create_table_provider(
        &self,
        url_str: &str,
        ctx: &SessionContext,
    ) -> Result<Arc<dyn datafusion::catalog::TableProvider>> {
        self.create_table_provider_bounded(url_str, ctx, tinyfs::SeriesReadBounds::NONE)
            .await
    }

    /// As [`Provider::create_table_provider`], but for append-only series read
    /// the supplied [`tinyfs::SeriesReadBounds`] prune versions (event-time
    /// lower bound and/or version watermark). The bounds apply to the no-cache
    /// MemTable path (`async_reader_bounded`), the cached-`ListingTable` path and the
    /// builtin pond path (in both, only the retained version Parquets are
    /// listed).
    pub async fn create_table_provider_bounded(
        &self,
        url_str: &str,
        _ctx: &SessionContext,
        bounds: tinyfs::SeriesReadBounds,
    ) -> Result<Arc<dyn datafusion::catalog::TableProvider>> {
        self.table_for_file(url_str, bounds).await
    }

    async fn table_for_file(
        &self,
        url_str: &str,
        bounds: tinyfs::SeriesReadBounds,
    ) -> Result<Arc<dyn datafusion::catalog::TableProvider>> {
        let url = Url::parse(url_str)?;

        // Check for wildcards - caller should expand patterns
        let path = url.path();
        if !crate::sources::is_exact(path) {
            return Err(Error::InvalidUrl(format!(
                "URL '{}' contains wildcards; read a pattern with create_provider_for_url(), which expands it through the source resolver",
                url_str
            )));
        }

        let scheme = url.scheme();

        // Host files explicitly typed as table/series with the default
        // (Parquet) format -- `host+table:///snapshot.parquet`,
        // `host+series:///readings.parquet` (both have scheme `file`) -- are
        // raw bytes on the host filesystem, but the URL asserts they are
        // queryable Parquet.  Read them directly as Parquet rather than
        // routing through the tinyfs builtin path, which classifies host
        // files as raw `FilePhysicalVersion` and rejects them as
        // "not queryable".
        //
        // The `scheme == "file"` guard is essential: a non-default format
        // such as `host+csv+series:///data.csv` also carries entry_type
        // `series` but must be parsed by its format provider (CSV here), NOT
        // read as Parquet.
        if url.is_host()
            && scheme == "file"
            && matches!(url.entry_type(), Some("table") | Some("series"))
        {
            return Ok(observed_provider(
                self.create_host_parquet_table_provider(&url).await?,
                &url,
                &[],
                bounds,
            ));
        }

        if crate::SchemeRegistry::is_builtin(scheme) {
            // Explicit `+series`/`+table` cast over a node that is not natively
            // queryable (a data archetype, e.g. a git-ingested FileDynamic
            // Parquet file) reinterprets its bytes as Parquet.  This is the pond
            // analogue of the host cast above and requires no ProviderContext.
            // See docs/planning/0057-hydrovu-archive/url-entry-type-casting.md.
            if matches!(url.entry_type(), Some("table") | Some("series"))
                && let Some(provider) = self.try_cast_data_node_to_parquet(&url, bounds).await?
            {
                return Ok(provider);
            }

            let provider_context = self.provider_context.as_ref().ok_or_else(|| {
                Error::InvalidUrl(format!(
                    "Builtin type '{}' requires ProviderContext. Use Provider::with_context()",
                    scheme
                ))
            })?;
            return self
                .create_builtin_table_provider(&url, provider_context, bounds)
                .await;
        }

        // External format providers (csv, oteljson, excelhtml, etc.)
        let format_provider = FormatRegistry::get_provider(scheme)
            .ok_or_else(|| Error::InvalidUrl(format!("Unknown format: {}", scheme)))?;

        // Try cache path if ProviderContext with cache_dir is available
        if let Some(ref provider_context) = self.provider_context
            && let Some(cache_dir) = provider_context.cache_dir()
        {
            return self
                .create_cached_table_from_url(
                    &url,
                    format_provider.as_ref(),
                    cache_dir,
                    &provider_context.datafusion_session,
                    bounds,
                )
                .await;
        }

        // No cache available -- fall back to MemTable
        self.create_memtable_from_url(&url, format_provider.as_ref(), bounds)
            .await
    }

    /// Create a `MemTable` from a host filesystem file read as Parquet.
    ///
    /// Used for `host+table:///x.parquet` / `host+series:///x.parquet`: the
    /// file lives on the host filesystem (raw bytes, no tinyfs entry-type
    /// metadata), but the URL asserts it is Parquet.  We read the bytes
    /// through the host file provider and decode them with the Parquet
    /// reader, which validates the format (a non-Parquet file yields a
    /// clear "not a valid Parquet file" error rather than the opaque
    /// "not queryable" error from the tinyfs builtin path).
    async fn create_host_parquet_table_provider(
        &self,
        url: &Url,
    ) -> Result<Arc<dyn datafusion::catalog::TableProvider>> {
        use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
        use tokio::io::AsyncReadExt;

        // Read the whole host file into memory (host files are local and
        // `pond cat`-sized).  `open_host_url` reads the local filesystem
        // directly (with optional `+gzip`/`+zstd` decompression), so this
        // does not depend on `self.fs` being a host-mount.
        let mut reader = crate::open_host_url(url).await?;
        let mut buf = Vec::new();
        let _ = reader.read_to_end(&mut buf).await.map_err(|e| {
            Error::InvalidUrl(format!("Failed to read host file '{}': {}", url.path(), e))
        })?;

        let builder =
            ParquetRecordBatchReaderBuilder::try_new(bytes::Bytes::from(buf)).map_err(|e| {
                Error::InvalidUrl(format!(
                    "Host file '{}' is not a valid Parquet file: {}",
                    url.path(),
                    e
                ))
            })?;
        let schema = builder.schema().clone();
        let batch_reader = builder.build().map_err(|e| {
            Error::InvalidUrl(format!(
                "Failed to read Parquet from host file '{}': {}",
                url.path(),
                e
            ))
        })?;

        let mut batches = Vec::new();
        for batch in batch_reader {
            batches.push(batch.map_err(|e| {
                Error::InvalidUrl(format!(
                    "Failed to decode Parquet batch from host file '{}': {}",
                    url.path(),
                    e
                ))
            })?);
        }

        let table = MemTable::try_new(schema, vec![batches])?;
        Ok(Arc::new(table))
    }

    /// If `url` resolves to a node that is not natively queryable (a data
    /// archetype such as a git-ingested `FileDynamic` Parquet file), read its
    /// bytes and decode them as a Parquet `MemTable` (the `+series`/`+table`
    /// cast).
    ///
    /// Returns `Ok(None)` **only** when the node is natively queryable, so
    /// the caller can fall through to the normal `as_queryable()` path.
    /// Every other condition -- resolve error, missing node, file-handle
    /// error, parquet decode error -- propagates as `Err`.  Silent
    /// fallthrough on "missing path" was hiding real lookup errors as a
    /// misleading "requires ProviderContext" downstream (the next handler
    /// requires a `ProviderContext`, which the contextless cast caller --
    /// e.g. hydrovu resume -- does not have).
    ///
    /// Requires no `ProviderContext`: the cast reads bytes via the node's
    /// `async_reader()`, exactly like the host cast.
    async fn try_cast_data_node_to_parquet(
        &self,
        url: &Url,
        bounds: tinyfs::SeriesReadBounds,
    ) -> Result<Option<Arc<dyn datafusion::catalog::TableProvider>>> {
        use tinyfs::Lookup;

        // Wildcards are already rejected upstream by `create_table_provider`
        // (the only caller); this is dead-code-defensive.
        let path = url.path();

        let root = self.root().await?;
        let (_, lookup_result) = root.resolve_path(path).await.map_err(|e| {
            Error::InvalidUrl(format!(
                "Failed to resolve path '{}' for {}://  cast: {}",
                path,
                url.scheme(),
                e
            ))
        })?;
        let node_path = match lookup_result {
            Lookup::Found(np) => np,
            _ => {
                return Err(Error::InvalidUrl(format!(
                    "File not found for {}:// cast: {}",
                    url.scheme(),
                    path
                )));
            }
        };

        // Physical snapshot handles also expose QueryableFile, but its version
        // listing is not snapshot replacement. Explicit casts read current bytes.
        let is_queryable = {
            let file_handle = node_path
                .as_file()
                .await
                .map_err(|e| Error::InvalidUrl(format!("Failed to get file handle: {}", e)))?;
            let file_arc = file_handle.handle.get_file().await;
            let file_guard = file_arc.lock().await;
            file_guard.as_queryable().is_some()
        };
        if is_queryable && node_path.id().entry_type() != tinyfs::EntryType::FilePhysicalVersion {
            return Ok(None);
        }

        let provider = utilities::pond_file_trace_await!(
            read_pond_node_as_parquet(&node_path),
            node_path,
            "open Parquet file"
        )?;
        Ok(Some(observed_provider(
            provider,
            url,
            std::slice::from_ref(&node_path),
            bounds,
        )))
    }

    /// Create TableProvider from builtin TinyFS file using QueryableFile trait
    async fn create_builtin_table_provider(
        &self,
        url: &Url,
        provider_context: &tinyfs::ProviderContext,
        bounds: tinyfs::SeriesReadBounds,
    ) -> Result<Arc<dyn datafusion::catalog::TableProvider>> {
        use tinyfs::Lookup;

        let root = self.root().await?;
        let path = url.path();

        let (_, lookup_result) = root
            .resolve_path(path)
            .await
            .map_err(|e| Error::InvalidUrl(format!("Failed to resolve path '{}': {}", path, e)))?;

        let node_path = match lookup_result {
            Lookup::Found(np) => np,
            _ => return Err(Error::InvalidUrl(format!("File not found: {}", path))),
        };

        let file_handle = node_path
            .as_file()
            .await
            .map_err(|e| Error::InvalidUrl(format!("Failed to get file handle: {}", e)))?;

        let file_arc = file_handle.handle.get_file().await;
        let file_guard = file_arc.lock().await;

        let queryable_file = file_guard.as_queryable().ok_or_else(|| {
            Error::InvalidUrl(format!(
                "File '{}' is not queryable (type: {:?})",
                path,
                node_path.id().entry_type()
            ))
        })?;

        let table_provider = utilities::pond_file_trace_await!(
            queryable_file.as_table_provider_bounded(node_path.id(), provider_context, bounds),
            node_path,
            "open table provider"
        )
        .map_err(|e| Error::InvalidUrl(format!("Failed to create table provider: {}", e)))?;

        drop(file_guard);
        Ok(observed_provider(
            table_provider,
            url,
            std::slice::from_ref(&node_path),
            bounds,
        ))
    }

    /// Expand pattern and invoke callback for each matched file
    ///
    /// For patterns with wildcards, expands using TinyFS and creates a TableProvider
    /// for each match, calling the callback with the provider and file path.
    /// For single files, calls callback once.
    ///
    /// # Arguments
    ///
    /// * `url_str` - URL pattern (e.g., `excelhtml:///data/*.htm` or `csv:///file.csv`)
    /// * `callback` - Called for each match with (TableProvider, file_path)
    ///
    /// # Returns
    ///
    /// Number of files matched
    pub async fn for_each_match<F, Fut>(&self, url_str: &str, callback: F) -> Result<usize>
    where
        F: FnMut(Arc<dyn datafusion::catalog::TableProvider>, String) -> Fut,
        Fut: Future<Output = Result<()>>,
    {
        self.for_each_match_bounded(url_str, tinyfs::SeriesReadBounds::NONE, callback)
            .await
    }

    async fn for_each_match_bounded<F, Fut>(
        &self,
        url_str: &str,
        bounds: tinyfs::SeriesReadBounds,
        mut callback: F,
    ) -> Result<usize>
    where
        F: FnMut(Arc<dyn datafusion::catalog::TableProvider>, String) -> Fut,
        Fut: Future<Output = Result<()>>,
    {
        let url = Url::parse(url_str)?;
        let path = url.path();

        if !crate::sources::is_exact(path) {
            let matches = self.glob_members(&url).await?;
            if matches.is_empty() {
                return Err(Error::NoFilesMatched(url_str.to_string()));
            }

            for node_path in &matches {
                let file_path = node_path.path();
                let file_url = url.with_path(&file_path.to_string_lossy());
                let file_url_str = file_url.to_string();

                let table_provider = self.table_for_file(&file_url_str, bounds).await?;
                callback(table_provider, file_path.display().to_string()).await?;
            }

            Ok(matches.len())
        } else {
            // Single file
            let table_provider = self.table_for_file(url_str, bounds).await?;
            callback(table_provider, path.to_string()).await?;
            Ok(1)
        }
    }

    /// Create a MemTable by streaming a single file
    async fn create_memtable_from_url(
        &self,
        url: &Url,
        format_provider: &dyn FormatProvider,
        bounds: tinyfs::SeriesReadBounds,
    ) -> Result<Arc<dyn datafusion::catalog::TableProvider>> {
        let root = self.root().await?;
        let node = root.get_node_path(url.path()).await?;
        if bounds != tinyfs::SeriesReadBounds::NONE
            && node.entry_type() == tinyfs::EntryType::FilePhysicalSeries
            && let Some(batch) = format_provider
                .read_bounded_series(&root, url, &bounds, &self.format_state)
                .await?
        {
            return Ok(observed_provider(
                Arc::new(MemTable::try_new(batch.schema(), vec![vec![batch]])?),
                url,
                std::slice::from_ref(&node),
                bounds,
            ));
        }
        let reader = crate::open_pond_node_bounded(&root, &node, url, bounds).await?;

        // Stream data with format provider
        let (schema, mut stream) = format_provider.open_stream(reader, url).await?;

        // Collect all batches
        let mut batches = Vec::new();
        while let Some(result) = stream.next().await {
            batches.push(result?);
        }

        // Create MemTable
        let table = MemTable::try_new(schema, vec![batches])?;
        Ok(observed_provider(
            Arc::new(table),
            url,
            std::slice::from_ref(&node),
            bounds,
        ))
    }

    /// Create a cached table from a format URL.
    ///
    /// For each query-selected version, checks if a cached Parquet file
    /// exists.  Uncached versions are parsed via the format provider and
    /// streamed to cache Parquet files.  Returns a `ListingTable` over the
    /// cache directory, pruned to the versions retained by `bounds` (so a
    /// bounded series reader scans only the hot version Parquets).
    async fn create_cached_table_from_url(
        &self,
        url: &Url,
        format_provider: &dyn FormatProvider,
        cache_dir: &std::path::Path,
        ctx: &SessionContext,
        bounds: tinyfs::SeriesReadBounds,
    ) -> Result<Arc<dyn datafusion::catalog::TableProvider>> {
        let scheme = url.scheme();
        let (node, versions) = self
            .cached_url_node(url, format_provider, cache_dir)
            .await?;

        // Bounds prune the query's selected versions, not the file's history.
        let table = crate::format_cache::listing_table_from_cache_bounded(
            cache_dir,
            scheme,
            &node.id().node_id(),
            &versions,
            &bounds,
            ctx,
        )
        .await?;
        Ok(observed_provider(
            table,
            url,
            std::slice::from_ref(&node),
            bounds,
        ))
    }

    /// A table union reads each matching target once, regardless of aliases.
    async fn glob_members(&self, url: &Url) -> Result<Vec<tinyfs::NodePath>> {
        let root = self.root().await?;
        let mut members = crate::sources::named_tables(&root, url, None).await?;
        crate::sources::dedup_members(&mut members);
        Ok(members.into_iter().map(|member| member.node).collect())
    }

    async fn resolve_url_node(&self, url: &Url) -> Result<tinyfs::NodePath> {
        use tinyfs::Lookup;

        let path = url.path();
        let root = self.root().await?;
        let (_, lookup_result) = root
            .resolve_path(path)
            .await
            .map_err(|e| Error::InvalidUrl(format!("Failed to resolve path '{}': {}", path, e)))?;

        match lookup_result {
            Lookup::Found(np) => Ok(np),
            _ => Err(Error::InvalidUrl(format!("File not found: {}", path))),
        }
    }

    /// Cache all live versions for callers explicitly inspecting version history.
    #[cfg(test)]
    pub(crate) async fn cache_url_all_live_versions(
        &self,
        url: &Url,
        format_provider: &dyn FormatProvider,
        cache_dir: &std::path::Path,
    ) -> Result<(tinyfs::NodeID, Vec<tinyfs::FileVersionInfo>)> {
        self.cache_url_versions(url, format_provider, cache_dir, false)
            .await
    }

    /// Cache and return the versions comprising the node's logical current contents.
    /// FilePhysicalVersion contributes only its current content; series
    /// contribute all live chunks. Historical cache entries remain available.
    pub(crate) async fn cache_url_contents(
        &self,
        url: &Url,
        format_provider: &dyn FormatProvider,
        cache_dir: &std::path::Path,
    ) -> Result<(tinyfs::NodeID, Vec<tinyfs::FileVersionInfo>)> {
        let (node, versions) = self
            .cached_url_node(url, format_provider, cache_dir)
            .await?;
        Ok((node.id().node_id(), versions))
    }

    async fn cached_url_node(
        &self,
        url: &Url,
        format_provider: &dyn FormatProvider,
        cache_dir: &std::path::Path,
    ) -> Result<(tinyfs::NodePath, Vec<tinyfs::FileVersionInfo>)> {
        let source = [(url.clone(), self.resolve_url_node(url).await?)];
        let mut records = utilities::pond_file_trace_await!(
            self.discover_node_contents(&source, Some(format_provider), Some(cache_dir)),
            source[0].1,
            "resolve cached file versions"
        )?;
        let [(_, node)] = source;
        Ok((node, records.remove(0).1))
    }

    /// The records a read of each source contributes from: every live record
    /// of a series, and the current revision of a `FilePhysicalVersion` file.
    /// With a format provider, missing format sidecars are written first,
    /// which needs `cache_dir`.
    ///
    /// This is the one listing of a source's records. Discovery, schema
    /// selection, lineage and reads take it from here, and it is memoized for
    /// the transaction's current state, so they see the same records. Nodes
    /// not yet listed in this state are read with one batched persistence
    /// listing. Results are in input order.
    pub(crate) async fn discover_node_contents(
        &self,
        sources: &[(Url, tinyfs::NodePath)],
        format_provider: Option<&dyn FormatProvider>,
        cache_dir: Option<&std::path::Path>,
    ) -> Result<Vec<(tinyfs::NodeID, Vec<tinyfs::FileVersionInfo>)>> {
        type Records = (tinyfs::NodeID, Vec<tinyfs::FileVersionInfo>);
        let context = self
            .provider_context
            .as_ref()
            .expect("version listing requires ProviderContext");
        let generation = context
            .persistence
            .coherence_state()
            .map(|s| s.generation());
        // A listing that wrote format sidecars cannot stand in for one that
        // did not, so the key records which kind it is.
        let key = |url: &Url, node_path: &tinyfs::NodePath| {
            format!(
                "source-records:{}:{}:{}",
                url.full_scheme(),
                format_provider.is_some(),
                node_path.id()
            )
        };
        let needs_projection = |node: &tinyfs::NodePath| {
            format_provider.is_some() || node.id().entry_type().is_dynamic()
        };
        let mut discovered: Vec<Option<Records>> = sources
            .iter()
            .map(|(url, node_path)| {
                if !needs_projection(node_path) {
                    return None;
                }
                context
                    .get_transaction_memo::<Records>(&key(url, node_path))
                    .map(|records| (*records).clone())
            })
            .collect();
        let persisted: Vec<tinyfs::FileID> = sources
            .iter()
            .zip(&discovered)
            .filter(|(_, memo)| memo.is_none())
            .map(|((_, node_path), _)| node_path.id())
            .filter(|id| !id.entry_type().is_dynamic())
            .collect();
        let mut listed = crate::version_cache::LiveVersions::load_many(context, &persisted)
            .await
            .map_err(|e| Error::InvalidUrl(format!("Failed to list versions: {}", e)))?
            .into_iter()
            .map(|live| Arc::unwrap_or_clone(live).into_versions());

        for ((url, node_path), slot) in sources.iter().zip(&mut discovered) {
            if slot.is_some() {
                continue;
            }
            let file_id = node_path.id();
            let format = match format_provider {
                Some(fp) => Some((
                    fp,
                    cache_dir.ok_or_else(|| {
                        Error::InvalidUrl(format!(
                            "format source '{url}' requires a format cache directory"
                        ))
                    })?,
                )),
                None => None,
            };
            let versions = if file_id.entry_type().is_dynamic() {
                let version = dynamic_version_info(node_path).await?;
                if let Some((fp, cache_dir)) = format {
                    self.cache_dynamic_version(url, node_path, &version, fp, cache_dir)
                        .await?;
                }
                vec![version]
            } else {
                let mut versions = require_versions(
                    url,
                    listed
                        .next()
                        .expect("batched listing returns one entry per persisted node"),
                )?;
                match format {
                    Some((fp, cache_dir)) => {
                        self.cache_listed_versions(url, file_id, versions, fp, cache_dir, true)
                            .await?
                    }
                    None => {
                        retain_file_query_versions(file_id, &mut versions);
                        versions
                    }
                }
            };
            let records = (file_id.node_id(), versions);
            if needs_projection(node_path) {
                context.set_transaction_memo_at(
                    key(url, node_path),
                    Arc::new(records.clone()),
                    generation,
                )?;
            }
            *slot = Some(records);
        }
        Ok(discovered
            .into_iter()
            .map(|records| records.expect("every source is listed"))
            .collect())
    }

    fn version_persistence(&self) -> &Arc<dyn tinyfs::PersistenceLayer> {
        &self
            .provider_context
            .as_ref()
            .expect("version listing requires ProviderContext")
            .persistence
    }

    #[cfg(test)]
    async fn cache_url_versions(
        &self,
        url: &Url,
        format_provider: &dyn FormatProvider,
        cache_dir: &std::path::Path,
        current_contents_only: bool,
    ) -> Result<(tinyfs::NodeID, Vec<tinyfs::FileVersionInfo>)> {
        let node_path = self.resolve_url_node(url).await?;
        let file_id = node_path.id();
        let node_id = file_id.node_id();

        // Dynamic files (e.g., git-ingest blobs) are ephemeral and have no
        // persistence records.  Read them directly via their File handle and
        // synthesize a single version from metadata.
        if file_id.entry_type().is_dynamic() {
            let version_info = dynamic_version_info(&node_path).await?;
            self.cache_dynamic_version(url, &node_path, &version_info, format_provider, cache_dir)
                .await?;
            return Ok((node_id, vec![version_info]));
        }

        let versions = self
            .version_persistence()
            .list_file_versions(file_id)
            .await
            .map_err(|e| Error::InvalidUrl(format!("Failed to list versions: {}", e)))?;
        let versions = require_versions(url, versions)?;
        let versions = self
            .cache_listed_versions(
                url,
                file_id,
                versions,
                format_provider,
                cache_dir,
                current_contents_only,
            )
            .await?;
        Ok((node_id, versions))
    }

    /// Parse a dynamic file once into the format cache, unless already cached.
    async fn cache_dynamic_version(
        &self,
        url: &Url,
        node_path: &tinyfs::NodePath,
        version_info: &tinyfs::FileVersionInfo,
        format_provider: &dyn FormatProvider,
        cache_dir: &std::path::Path,
    ) -> Result<()> {
        let scheme = url.scheme();
        let node_id = node_path.id().node_id();
        let uncached = crate::format_cache::find_uncached_versions(
            cache_dir,
            scheme,
            &node_id,
            std::slice::from_ref(version_info),
        );
        if uncached.is_empty() {
            return Ok(());
        }
        log::info!(
            "[SAVE] Format cache: writing dynamic file {}://{}",
            scheme,
            url.path()
        );

        let file_node = node_path
            .as_file()
            .await
            .map_err(|e| Error::InvalidUrl(format!("Dynamic node is not a file: {}", e)))?;
        let reader = file_node
            .async_reader()
            .await
            .map_err(|e| Error::InvalidUrl(format!("Failed to read dynamic file: {}", e)))?;
        let reader: std::pin::Pin<Box<dyn tokio::io::AsyncRead + Send>> = reader;
        let reader = crate::format::compression::decompress(reader, url.compression())?;
        let (schema, stream) = format_provider.open_stream(reader, url).await?;
        let _ = crate::format_cache::cache_write_version(
            cache_dir,
            scheme,
            &node_id,
            version_info,
            schema,
            stream,
        )
        .await?;
        Ok(())
    }

    /// Reconcile a persisted node's complete live version list against the
    /// format cache, parse whatever is missing, and return the selected
    /// versions.
    async fn cache_listed_versions(
        &self,
        url: &Url,
        file_id: tinyfs::FileID,
        mut versions: Vec<tinyfs::FileVersionInfo>,
        format_provider: &dyn FormatProvider,
        cache_dir: &std::path::Path,
        current_contents_only: bool,
    ) -> Result<Vec<tinyfs::FileVersionInfo>> {
        let scheme = url.scheme();
        let path = url.path();
        let node_id = file_id.node_id();

        // Reconcile, not merely check: `versions` is this node's complete live
        // set, so this is the one place that can also retire the sidecars of
        // versions a collapse superseded. Without it the cache only ever grew.
        let mut uncached =
            crate::format_cache::reconcile_cached_versions(cache_dir, scheme, &node_id, &versions)?;

        if current_contents_only && file_id.entry_type() == tinyfs::EntryType::FilePhysicalVersion {
            retain_file_query_versions(file_id, &mut versions);
            uncached.retain(|version| versions.iter().any(|v| v.version == version.version));
        }

        if uncached.is_empty() {
            log::debug!(
                "[GO] Format cache: all {} versions cached for {}://{}",
                versions.len(),
                scheme,
                path
            );
        } else {
            log::info!(
                "[SAVE] Format cache: writing {} of {} versions for {}://{}",
                uncached.len(),
                versions.len(),
                scheme,
                path
            );

            for version in &uncached {
                // Read this listed record's raw bytes
                let bytes = self
                    .version_persistence()
                    .read_file_version(file_id, version.record_name())
                    .await
                    .map_err(|e| {
                        Error::InvalidUrl(format!(
                            "Failed to read version {}: {}",
                            version.version, e
                        ))
                    })?;

                // Wrap bytes as AsyncRead for format provider
                let reader: std::pin::Pin<Box<dyn tokio::io::AsyncRead + Send>> =
                    Box::pin(std::io::Cursor::new(bytes));

                // Apply decompression if needed
                let reader = crate::format::compression::decompress(reader, url.compression())?;

                // Parse through format provider
                let (schema, stream) = format_provider.open_stream(reader, url).await?;

                // Stream to cache Parquet -- not collected into memory
                let _ = crate::format_cache::cache_write_version(
                    cache_dir, scheme, &node_id, version, schema, stream,
                )
                .await?;
            }
        }

        Ok(versions)
    }

    /// Create a single `TableProvider` for a URL that may contain wildcards.
    ///
    /// For external format schemes (`csv`, `oteljson`, ...) with an available
    /// format cache, individual file versions are cached as Parquet and a
    /// single streaming `ListingTable` is returned -- avoiding full
    /// materialization.
    ///
    /// For builtin types (`file`/`series`/`table`) or when no cache is
    /// available, falls back to a typed, non-materializing same-scope combine.
    pub async fn create_provider_for_url(
        &self,
        url_str: &str,
        ctx: &SessionContext,
    ) -> Result<Arc<dyn datafusion::catalog::TableProvider>> {
        self.create_provider_for_url_bounded(url_str, ctx, tinyfs::SeriesReadBounds::NONE)
            .await
    }

    /// As [`Provider::create_provider_for_url`], but applies the supplied
    /// [`tinyfs::SeriesReadBounds`] to every file matched by the URL. Cached
    /// external-format globs retain only matching source versions in their
    /// `ListingTable`; fallback unions construct each member with the same
    /// bounds.
    pub async fn create_provider_for_url_bounded(
        &self,
        url_str: &str,
        ctx: &SessionContext,
        bounds: tinyfs::SeriesReadBounds,
    ) -> Result<Arc<dyn datafusion::catalog::TableProvider>> {
        let url = Url::parse(url_str)?;
        if crate::sources::is_exact(url.path()) {
            // Single file -- delegate directly
            return self
                .create_table_provider_bounded(url_str, ctx, bounds)
                .await;
        }
        let files = self.glob_members(&url).await?;
        self.create_provider_for_nodes_bounded(&url, &files, ctx, bounds)
            .await
    }

    pub(crate) async fn create_provider_for_nodes_bounded(
        &self,
        url: &Url,
        files: &[tinyfs::NodePath],
        ctx: &SessionContext,
        bounds: tinyfs::SeriesReadBounds,
    ) -> Result<Arc<dyn datafusion::catalog::TableProvider>> {
        if files.is_empty() {
            return Err(Error::NoFilesMatched(url.to_string()));
        }
        if let [file] = files {
            let file_url = url.with_path(&file.path().to_string_lossy());
            return self
                .create_table_provider_bounded(&file_url.to_string(), ctx, bounds)
                .await;
        }
        let scheme = url.scheme();

        // For external formats with cache: glob-cache path
        if !crate::SchemeRegistry::is_builtin(scheme)
            && let Some(ref provider_context) = self.provider_context
            && let Some(cache_dir) = provider_context.cache_dir()
        {
            let format_provider = FormatRegistry::get_provider(scheme)
                .ok_or_else(|| Error::InvalidUrl(format!("Unknown format: {}", scheme)))?;

            // Multi-file: cache and scan each file's query-selected versions.
            let mut nodes = Vec::with_capacity(files.len());
            for node_path in files {
                let file_url = url.with_path(&node_path.path().to_string_lossy());

                nodes.push(
                    self.cache_url_contents(&file_url, format_provider.as_ref(), cache_dir)
                        .await?,
                );
            }

            let set =
                crate::format_cache::glob_cached_set_bounded(cache_dir, scheme, &nodes, &bounds);
            log::debug!(
                "[OK] Glob cache ListingTable for {} files (pattern '{}')",
                files.len(),
                url,
            );
            return Ok(observed_provider(
                set.table_provider(ctx).await?,
                url,
                files,
                bounds,
            ));
        }

        // Without a format cache: individual providers + typed same-scope combine.
        let mut table_providers = Vec::with_capacity(files.len());
        for file in files {
            let path = file.path();
            let file_url = url.with_path(&path.to_string_lossy());
            let provider = self
                .create_table_provider_bounded(&file_url.to_string(), ctx, bounds)
                .await?;
            table_providers.push((path.display().to_string(), provider));
        }

        if scheme == "hledger" {
            let schemas = table_providers
                .iter()
                .map(|(_, table)| table.schema().as_ref().clone());
            _ = arrow::datatypes::Schema::try_merge(schemas).map_err(|e| {
                Error::Hledger(format!("Incompatible annotation schemas for '{url}': {e}"))
            })?;
        }

        let inputs = table_providers
            .iter()
            .enumerate()
            .map(|(sequence, (path, table_provider))| {
                Ok(CombineInput::new(
                    path.as_str(),
                    u64::try_from(sequence).map_err(|_| {
                        Error::SessionContext(
                            "wildcard source count exceeds supported sequence range".to_owned(),
                        )
                    })?,
                    ctx.read_table(Arc::clone(table_provider))?,
                ))
            })
            .collect::<Result<Vec<_>>>()?;
        let combined = combine_same_scope(inputs, &OverlapPolicy::PreserveAll).await?;
        let provider = observed_provider(
            Arc::new(ViewTable::new(
                combined.logical_plan().clone(),
                Some(format!(
                    "typed PreserveAll combine for wildcard source {url}"
                )),
            )),
            url,
            files,
            bounds,
        );
        utilities::recording::provider_inputs(&provider, &table_providers);
        Ok(provider)
    }

    /// Resolve a shared event-time axis without constructing source providers.
    ///
    /// Native metadata, explicit dynamic contracts, and proven format mappings
    /// are authoritative. Unknown transformations cannot establish an axis.
    pub(crate) async fn event_time_column_for_url(&self, url_str: &str) -> Result<Option<String>> {
        Ok(self
            .event_time_axis_for_url(url_str)
            .await?
            .map(|axis| axis.column))
    }

    pub(crate) async fn event_time_axis_for_url(
        &self,
        url_str: &str,
    ) -> Result<Option<crate::format::EventTimeAxis>> {
        let url = Url::parse(url_str)?;
        if url.is_host() {
            return Ok(None);
        }
        let format = FormatRegistry::get_provider(url.scheme());
        if format.is_none() && !crate::SchemeRegistry::is_builtin(url.scheme()) {
            return Ok(None);
        }
        let Some(context) = self.provider_context.as_ref() else {
            return Ok(None);
        };
        let nodes = if crate::sources::is_exact(url.path()) {
            vec![self.resolve_url_node(&url).await?]
        } else {
            self.glob_members(&url).await?
        };
        let mut common = None;
        let mut legacy_nodes = Vec::new();
        for node in nodes {
            let id = node.id();
            let mut legacy = Vec::new();
            let column = if id.entry_type().is_dynamic() && format.is_none() {
                let file = node.as_file().await.map_err(|error| {
                    Error::InvalidUrl(format!(
                        "Event-time source '{}': {error}",
                        node.path().display()
                    ))
                })?;
                let handle = file.handle.get_file().await;
                let guard = handle.lock().await;
                guard
                    .as_queryable()
                    .and_then(|queryable| queryable.event_time_column())
                    .map(|column| crate::format::EventTimeAxis {
                        column: column.to_owned(),
                        encoding: None,
                    })
            } else if id.entry_type() == tinyfs::EntryType::TablePhysicalSeries
                || (format.is_some() && id.entry_type() == tinyfs::EntryType::FilePhysicalSeries)
            {
                let versions = crate::version_cache::LiveVersions::load(context, id)
                    .await
                    .map_err(|error| {
                        Error::InvalidUrl(format!("Event-time metadata for {id}: {error}"))
                    })?;
                if crate::contribution::ContributionRule::for_scheme(url.scheme())
                    .proves_empty_series(versions.as_slice())
                {
                    continue; // This file contributes no rows to the common axis.
                }
                let mut column = None;
                for version in versions
                    .as_slice()
                    .iter()
                    .filter(|version| version.size > 0)
                {
                    if format.is_some()
                        && crate::format_cache::version_max_event_time(version).is_none()
                    {
                        // Unindexed legacy versions cannot be pruned anyway.
                        continue;
                    }
                    let attributes = version.attributes();
                    let recorded = if let Some(format) = &format {
                        attributes.and_then(|attrs| format.event_time_axis(attrs))
                    } else {
                        attributes
                            .and_then(tinyfs::LogicalAttributes::timestamp_column)
                            .map(|column| crate::format::EventTimeAxis {
                                column: column.to_owned(),
                                encoding: None,
                            })
                    };
                    let Some(recorded) = recorded else {
                        if url.full_scheme() == "jsonlogs"
                            && id.entry_type() == tinyfs::EntryType::FilePhysicalSeries
                            && let Some(hint) =
                                crate::format::jsonlogs::legacy_bounds::candidate_column(attributes)
                        {
                            legacy.push((hint.map(str::to_owned), version.clone()));
                            continue;
                        }
                        return Ok(None);
                    };
                    if column
                        .as_ref()
                        .is_some_and(|previous| previous != &recorded)
                    {
                        return Ok(None);
                    }
                    column = Some(recorded);
                }
                column
            } else {
                None
            };
            if !legacy.is_empty() {
                legacy_nodes.push((id, legacy));
                if column.is_none() {
                    continue; // Another matched node may supply the declared axis.
                }
            }
            let Some(column) = column else {
                return Ok(None);
            };
            if common.as_ref().is_some_and(|previous| previous != &column) {
                return Ok(None);
            }
            common = Some(column);
        }
        if !legacy_nodes.is_empty() {
            let Some(axis) = common.as_ref().filter(|axis| {
                axis.encoding == Some(query_foundation::sql::EventTimeEncoding::Microseconds)
            }) else {
                return Ok(None);
            };
            let Some(cache) = context.cache_dir() else {
                return Ok(None);
            };
            for (id, legacy) in legacy_nodes {
                if legacy
                    .iter()
                    .any(|(hint, _)| hint.as_ref().is_some_and(|name| name != &axis.column))
                {
                    return Ok(None);
                }
                let versions: Vec<_> = legacy.into_iter().map(|(_, v)| v).collect();
                if !crate::format::jsonlogs::legacy_bounds::verify(
                    context.persistence.as_ref(),
                    cache,
                    id,
                    &axis.column,
                    &versions,
                )
                .await?
                {
                    return Ok(None);
                }
            }
        }
        Ok(common)
    }

    /// Resolve the immutable physical lineage of a URL pattern.
    ///
    /// Dynamic query nodes must explicitly expose recursive lineage and bounded
    /// planning. A dynamic node without that contract returns `None`, forcing
    /// callers onto their conservative non-incremental path.
    pub(crate) async fn query_lineage_for_url(
        &self,
        url_str: &str,
    ) -> Result<Option<tinyfs::QueryLineage>> {
        let Some(context) = self.provider_context.as_ref() else {
            return self.query_lineage_for_url_uncached(url_str).await;
        };
        let root_id = self.root().await?.node_path().id();
        let cache_key = format!("{root_id}:{url_str}");
        if let Some(lineage) = context.get_query_lineage_cache(&cache_key) {
            return Ok(lineage);
        }
        let lineage = self.query_lineage_for_url_uncached(url_str).await?;
        context.set_query_lineage_cache(cache_key, lineage.clone())?;
        Ok(lineage)
    }

    async fn query_lineage_for_url_uncached(
        &self,
        url_str: &str,
    ) -> Result<Option<tinyfs::QueryLineage>> {
        let url = Url::parse(url_str)?;
        let files = if crate::sources::is_exact(url.path()) {
            vec![self.resolve_url_node(&url).await?]
        } else {
            self.glob_members(&url).await?
        };
        self.query_lineage_for_nodes(&url, files, false).await
    }

    pub(crate) async fn query_lineage_for_nodes(
        &self,
        url: &Url,
        mut files: Vec<tinyfs::NodePath>,
        captured_partition: bool,
    ) -> Result<Option<tinyfs::QueryLineage>> {
        files.sort_by_key(tinyfs::NodePath::path);
        files.dedup_by_key(|node| node.id());
        let recipe = match FormatRegistry::row_recipe(url.scheme()) {
            Some(row_recipe) => format!("{row_recipe}:pattern:{url}"),
            None => format!("pattern:{url}"),
        };
        let mut lineage = tinyfs::QueryLineage::new(recipe);
        lineage.timestamp_local = true;
        for node_path in files {
            let file_id = node_path.id();
            if file_id.entry_type().is_dynamic() {
                let file_node = node_path.as_file().await.map_err(|error| {
                    Error::InvalidUrl(format!(
                        "Dynamic lineage node '{}' is not a file: {error}",
                        node_path.path().display()
                    ))
                })?;
                let file = file_node.handle.get_file().await;
                let guard = file.lock().await;
                if let Some(queryable) = guard.as_queryable() {
                    let context = self
                        .provider_context
                        .as_ref()
                        .expect("dynamic lineage requires ProviderContext");
                    let Some(mut nested) = queryable.query_lineage(file_id, context).await? else {
                        log::debug!(
                            "query lineage unavailable for dynamic source '{}'",
                            node_path.path().display()
                        );
                        return Ok(None);
                    };
                    // PreserveAll reads each matched file, even if two use the
                    // same recipe and physical inputs. Keep their contributions distinct.
                    if captured_partition {
                        let source = format!("@{file_id}");
                        nested.recipe_identity.push_str(&source);
                        for leaf in &mut nested.leaves {
                            leaf.identity.push_str(&source);
                        }
                    }
                    lineage.extend(nested);
                    continue;
                }
            }

            let matched_url = url.with_path(&node_path.path().to_string_lossy());
            let format_provider = FormatRegistry::get_provider(url.scheme());
            let cache_dir = self
                .provider_context
                .as_ref()
                .and_then(|context| context.cache_dir());
            if format_provider.is_some() && cache_dir.is_none() {
                return Ok(None);
            }
            let (node_id, versions) = self
                .discover_node_contents(
                    &[(matched_url, node_path.clone())],
                    format_provider.as_deref(),
                    cache_dir,
                )
                .await?
                .remove(0);
            let rule = crate::contribution::ContributionRule::for_scheme(url.scheme());
            for version in versions {
                let crate::contribution::Contribution::Rows {
                    min_event_time,
                    max_event_time,
                } = rule.of(&version)
                else {
                    continue;
                };
                lineage.leaves.push(tinyfs::QuerySourceLeaf {
                    identity: source_version_key(&node_id, &version),
                    min_event_time,
                    max_event_time,
                });
            }
        }
        Ok(Some(lineage))
    }
}

/// A repeated append contributes again even when its chunk hash already
/// exists, and a repeated record contributes once per occurrence.
pub(crate) fn source_version_key(node_id: &tinyfs::NodeID, v: &tinyfs::FileVersionInfo) -> String {
    let key = match &v.blake3 {
        Some(hash)
            if matches!(
                v.entry_type,
                tinyfs::EntryType::FilePhysicalSeries | tinyfs::EntryType::TablePhysicalSeries
            ) =>
        {
            format!("{node_id}:v{}:{hash}", v.version)
        }
        Some(hash) => format!("{node_id}:{hash}"),
        None => format!("{node_id}:v{}", v.version),
    };
    key + &v.occurrence_suffix()
}

fn retain_file_query_versions(
    file_id: tinyfs::FileID,
    versions: &mut Vec<tinyfs::FileVersionInfo>,
) {
    if file_id.entry_type() == tinyfs::EntryType::FilePhysicalVersion {
        // Match the byte reader: zero-byte temporal override records are not content.
        let current = versions
            .iter()
            .filter(|version| version.size > 0)
            .map(|version| version.version)
            .max();
        versions.retain(|version| Some(version.version) == current);
    }
}

/// Dynamic nodes have no persistence records; synthesize the one version their
/// metadata describes.
async fn dynamic_version_info(node_path: &tinyfs::NodePath) -> Result<tinyfs::FileVersionInfo> {
    let file_node = node_path
        .as_file()
        .await
        .map_err(|e| Error::InvalidUrl(format!("Dynamic node is not a file: {}", e)))?;
    let metadata = file_node
        .metadata()
        .await
        .map_err(|e| Error::InvalidUrl(format!("Failed to get metadata: {}", e)))?;
    Ok(tinyfs::FileVersionInfo {
        version: metadata.version,
        timestamp: metadata.timestamp,
        size: metadata.size.unwrap_or(0),
        blake3: None,
        entry_type: metadata.entry_type,
        extended_metadata: None,
        occurrence: 0,
    })
}

fn require_versions(
    url: &Url,
    versions: Vec<tinyfs::FileVersionInfo>,
) -> Result<Vec<tinyfs::FileVersionInfo>> {
    if versions.is_empty() {
        return Err(Error::InvalidUrl(format!(
            "No versions found for file: {}",
            url.path()
        )));
    }
    Ok(versions)
}

/// Read a non-queryable data-archetype node (e.g. a git-ingested `FileDynamic`
/// Parquet archive) by streaming its bytes and decoding them as a Parquet
/// `MemTable`.  This is the shared implementation behind both the pond
/// `+series`/`+table` cast (`Provider::try_cast_data_node_to_parquet`) and the
/// timeseries-join builtin path (`SqlDerivedFile::cast_data_node_to_parquet_provider`).
/// Requires no `ProviderContext`.  See `docs/planning/0057-hydrovu-archive/url-entry-type-casting.md`.
pub(crate) async fn read_pond_node_as_parquet(
    node_path: &tinyfs::NodePath,
) -> Result<Arc<dyn datafusion::catalog::TableProvider>> {
    use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
    use tokio::io::AsyncReadExt;

    let file_handle = node_path
        .as_file()
        .await
        .map_err(|e| Error::InvalidUrl(format!("Failed to get file handle for cast: {}", e)))?;
    let mut reader = file_handle
        .handle
        .async_reader()
        .await
        .map_err(|e| Error::InvalidUrl(format!("Failed to open reader for cast: {}", e)))?;
    let mut buf = Vec::new();
    let _ = reader.read_to_end(&mut buf).await.map_err(|e| {
        Error::InvalidUrl(format!(
            "Failed to read '{}' for Parquet cast: {}",
            node_path.path().display(),
            e
        ))
    })?;

    let builder =
        ParquetRecordBatchReaderBuilder::try_new(bytes::Bytes::from(buf)).map_err(|e| {
            Error::InvalidUrl(format!(
                "File '{}' is not a valid Parquet file: {}",
                node_path.path().display(),
                e
            ))
        })?;
    let schema = builder.schema().clone();
    let batch_reader = builder.build().map_err(|e| {
        Error::InvalidUrl(format!(
            "Failed to read Parquet from '{}': {}",
            node_path.path().display(),
            e
        ))
    })?;

    let mut batches = Vec::new();
    for batch in batch_reader {
        batches.push(batch.map_err(|e| {
            Error::InvalidUrl(format!(
                "Failed to decode Parquet batch from '{}': {}",
                node_path.path().display(),
                e
            ))
        })?);
    }

    let table = MemTable::try_new(schema, vec![batches])?;
    Ok(Arc::new(table))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::factory::test_factory::{InfiniteCsvConfig, InfiniteCsvFile};
    use crate::factory::test_support::{create_file_with_type, create_test_environment};
    use tinyfs::{File, MemoryPersistence};

    async fn format_query_values(provider: &Provider, url: &str) -> Vec<String> {
        let ctx = SessionContext::new();
        let table = provider.create_provider_for_url(url, &ctx).await.unwrap();
        let batches = ctx.read_table(table).unwrap().collect().await.unwrap();
        let mut values = Vec::new();
        for batch in batches {
            let column = batch.column_by_name("value").unwrap();
            for row in 0..batch.num_rows() {
                values.push(
                    arrow::util::display::array_value_to_string(column.as_ref(), row).unwrap(),
                );
            }
        }
        values.sort();
        values
    }

    #[tokio::test]
    async fn one_source_listing_narrows_a_version_file_and_follows_writes() {
        let (fs, context) = create_test_environment().await;
        let fs = Arc::new(fs);
        for content in ["one", "two"] {
            _ = create_file_with_type(
                &fs,
                "/v",
                content.into(),
                tinyfs::EntryType::FilePhysicalVersion,
            )
            .await
            .unwrap();
        }
        let provider = Provider::with_context(fs.clone(), Arc::new(context));
        let url = Url::parse("file:///v").unwrap();
        let node = fs.root().await.unwrap().get_node_path("/v").await.unwrap();
        let sources = [(url, node)];
        let listed = provider
            .discover_node_contents(&sources, None, None)
            .await
            .unwrap();
        assert_eq!(
            listed[0].1.iter().map(|v| v.version).collect::<Vec<_>>(),
            [2]
        );

        _ = create_file_with_type(
            &fs,
            "/v",
            b"three".to_vec(),
            tinyfs::EntryType::FilePhysicalVersion,
        )
        .await
        .unwrap();
        let listed = provider
            .discover_node_contents(&sources, None, None)
            .await
            .unwrap();
        assert_eq!(
            listed[0].1.iter().map(|v| v.version).collect::<Vec<_>>(),
            [3],
            "a write invalidates the transaction's listing"
        );
    }

    #[tokio::test]
    async fn bounded_otel_reads_reassemble_split_records() {
        let (fs, context) = create_test_environment().await;
        let line = br#"{"resourceMetrics":[{"scopeMetrics":[{"metrics":[{"name":"flow","gauge":{"dataPoints":[{"timeUnixNano":"1000","asDouble":7}]}}]}]}]}"#;
        let split = line.windows(4).position(|w| w == b"flow").unwrap() + 2;
        for bytes in [&line[..split], &line[split..]] {
            _ = create_file_with_type(
                &fs,
                "/split",
                bytes.to_vec(),
                tinyfs::EntryType::FilePhysicalSeries,
            )
            .await
            .unwrap();
        }
        let reader = Provider::new(Arc::new(fs));
        let ctx = &context.datafusion_session;
        for bounds in [
            tinyfs::SeriesReadBounds::NONE,
            tinyfs::SeriesReadBounds::from_version_gt(0),
        ] {
            let table = reader
                .create_table_provider_bounded("oteljson:///split", ctx, bounds)
                .await
                .unwrap();
            let batches = ctx.read_table(table).unwrap().collect().await.unwrap();
            assert_eq!(batches.len(), 1);
            assert_eq!(batches[0].num_rows(), 1);
            let flow = batches[0]
                .column_by_name("flow")
                .unwrap()
                .as_any()
                .downcast_ref::<arrow::array::Float64Array>()
                .unwrap();
            assert_eq!(flow.value(0), 7.0);
        }
    }

    #[tokio::test]
    async fn warm_legacy_watermarks_extend_only_newline_terminated_schema_prefixes() {
        let persistence = MemoryPersistence::default();
        let fs = Arc::new(tinyfs::FS::new(persistence.clone()).await.unwrap());
        let reader = Provider::new(fs.clone());
        let session = SessionContext::new();
        let line = |name| {
            format!(
                "{}\n",
                serde_json::json!({"resourceMetrics":[{"scopeMetrics":[{"metrics":[{
                    "name":name, "gauge":{"dataPoints":[{"timeUnixNano":"1000","asDouble":1}]}
                }]}]}]})
            )
        };
        let spanning = line("spanning");
        let split = spanning.find("spanning").unwrap() + 2;
        for partial in [false, true] {
            let path = format!("/legacy-{partial}");
            let url = format!("oteljson://{path}");
            let mut first = line("old");
            let mut second = String::new();
            if partial {
                first.push_str(&spanning[..split]);
                second.push_str(&spanning[split..]);
            }
            second.push_str(&line("new"));
            let kind = tinyfs::EntryType::FilePhysicalSeries;
            _ = create_file_with_type(&fs, &path, first.into_bytes(), kind)
                .await
                .unwrap();
            let first_table = reader
                .create_table_provider_bounded(
                    &url,
                    &session,
                    tinyfs::SeriesReadBounds::from_version_gt(0),
                )
                .await
                .unwrap();
            assert!(first_table.schema().field_with_name("old").is_ok());
            _ = create_file_with_type(&fs, &path, second.into_bytes(), kind)
                .await
                .unwrap();
            for retry in [false, true] {
                persistence.reset_metrics();
                let table = reader
                    .create_table_provider_bounded(
                        &url,
                        &session,
                        tinyfs::SeriesReadBounds::from_version_gt(1),
                    )
                    .await
                    .unwrap();
                assert!(table.schema().field_with_name("old").is_ok());
                assert!(table.schema().field_with_name("new").is_ok());
                assert_eq!(table.schema().field_with_name("spanning").is_ok(), partial);
                assert_eq!(session.read_table(table).unwrap().count().await.unwrap(), 1);
                if !partial || retry {
                    assert_eq!(persistence.metrics().version_reads, 1);
                }
            }
        }
    }

    #[tokio::test]
    async fn cached_otel_reads_skip_zero_point_versions_before_io() {
        use tinyfs::PersistenceLayer;
        use tokio::io::AsyncWriteExt;

        let persistence = MemoryPersistence::default();
        let fs = Arc::new(tinyfs::FS::new(persistence.clone()).await.unwrap());
        let root = fs.root().await.unwrap();
        let cache = tempfile::tempdir().unwrap();
        let session = Arc::new(SessionContext::new());
        let context = crate::ProviderContext::new(session.clone(), Arc::new(persistence.clone()))
            .with_cache_dir(cache.path().to_owned());
        let provider = Provider::with_context(fs.clone(), Arc::new(context));

        for path in ["/one.json", "/two.json"] {
            let mut writer = root
                .async_writer_path_with_type(path, tinyfs::EntryType::FilePhysicalSeries)
                .await
                .unwrap();
            writer
                .write_all(b"{\"resourceMetrics\":[]}\n")
                .await
                .unwrap();
            writer.set_logical_attributes(
                if path == "/two.json" {
                    tinyfs::LogicalAttributes::parse(br#"{ "watertown.oteljson.point_time":"v2", "watertown.oteljson.metric_points":"0" }"#).unwrap()
                } else {
                    tinyfs::LogicalAttributes::otlp_empty()
                },
            ).unwrap();
            writer.shutdown().await.unwrap();
        }
        // A previous build may already have written a sidecar for this version.
        let id = root.get_node_path("/one.json").await.unwrap().id();
        let version = persistence
            .list_file_versions(id)
            .await
            .unwrap()
            .pop()
            .unwrap();
        let obsolete = crate::format_cache::cache_version_path(
            cache.path(),
            "oteljson",
            &id.node_id(),
            &version,
        );
        std::fs::create_dir_all(obsolete.parent().unwrap()).unwrap();
        std::fs::write(&obsolete, b"obsolete sidecar").unwrap();

        persistence.reset_metrics();
        for url in ["oteljson:///one.json", "oteljson:///*.json"] {
            let table = provider
                .create_provider_for_url(url, &session)
                .await
                .unwrap();
            let schema = table.schema();
            assert_eq!(schema.fields().len(), 1);
            assert_eq!(schema.field(0).name(), "timestamp");
            assert_eq!(
                schema.field(0).data_type(),
                &arrow::datatypes::DataType::Timestamp(
                    arrow::datatypes::TimeUnit::Nanosecond,
                    None
                )
            );
            assert_eq!(session.read_table(table).unwrap().count().await.unwrap(), 0);
        }
        assert_eq!(
            persistence.metrics().version_reads,
            0,
            "no OTLP input needed parsing"
        );
        assert!(
            !obsolete.exists(),
            "reconciliation retires the obsolete OTLP sidecar"
        );

        let raw = provider
            .create_provider_for_url("jsonlogs:///*.json", &session)
            .await
            .unwrap();
        assert_eq!(session.read_table(raw).unwrap().count().await.unwrap(), 2);

        let point = br#"{"resourceMetrics":[{"scopeMetrics":[{"metrics":[{"name":"flow","gauge":{"dataPoints":[{"timeUnixNano":"1000","asDouble":7}]}}]}]}]}"#;
        _ = create_file_with_type(
            &fs,
            "/two.json",
            point.to_vec(),
            tinyfs::EntryType::FilePhysicalSeries,
        )
        .await
        .unwrap();
        persistence.reset_metrics();
        let mixed = provider
            .create_provider_for_url("oteljson:///*.json", &session)
            .await
            .unwrap();
        assert!(mixed.schema().field_with_name("flow").is_ok());
        assert_eq!(session.read_table(mixed).unwrap().count().await.unwrap(), 1);
        assert_eq!(
            persistence.metrics().version_reads,
            1,
            "only the new data version needs a sidecar"
        );
    }

    #[tokio::test]
    async fn format_queries_distinguish_replacement_files_from_series() {
        for entry_type in [
            tinyfs::EntryType::FilePhysicalVersion,
            tinyfs::EntryType::FilePhysicalSeries,
        ] {
            let (fs, context) = create_test_environment().await;
            let fs = Arc::new(fs);
            let cache = tempfile::tempdir().unwrap();
            let context = Arc::new(context.with_cache_dir(cache.path().to_path_buf()));
            let cached = Provider::with_context(fs.clone(), context.clone());
            let uncached = Provider::new(fs.clone());
            let path = "/data.jsonl";
            let url = "jsonlogs:///data.jsonl";
            let old = b"{\"value\":\"old\"}\n{\"value\":\"retired\"}\n".to_vec();
            let id = create_file_with_type(&fs, path, old.clone(), entry_type)
                .await
                .unwrap();
            assert_eq!(format_query_values(&cached, url).await, ["old", "retired"]);
            let old_lineage = cached.query_lineage_for_url(url).await.unwrap().unwrap();
            let old_version = context
                .persistence
                .list_file_versions(id)
                .await
                .unwrap()
                .remove(0);
            let old_cache = crate::format_cache::cache_version_path(
                cache.path(),
                "jsonlogs",
                &id.node_id(),
                &old_version,
            );
            assert!(old_cache.exists());

            _ = create_file_with_type(&fs, path, b"{\"value\":\"current\"}\n".to_vec(), entry_type)
                .await
                .unwrap();
            let expected = if entry_type == tinyfs::EntryType::FilePhysicalVersion {
                vec!["current"]
            } else {
                vec!["current", "old", "retired"]
            };
            assert_eq!(format_query_values(&uncached, url).await, expected);
            for _ in 0..2 {
                assert_eq!(format_query_values(&cached, url).await, expected);
            }
            let lineage = cached.query_lineage_for_url(url).await.unwrap().unwrap();
            assert_ne!(lineage, old_lineage);
            assert_eq!(
                lineage.leaves.len(),
                if entry_type == tinyfs::EntryType::FilePhysicalSeries {
                    2
                } else {
                    1
                }
            );
            if entry_type == tinyfs::EntryType::FilePhysicalVersion {
                assert!(
                    !lineage
                        .leaves
                        .iter()
                        .any(|leaf| leaf.identity == old_lineage.leaves[0].identity)
                );
            }

            assert_eq!(
                context
                    .persistence
                    .list_file_versions(id)
                    .await
                    .unwrap()
                    .len(),
                2
            );
            assert_eq!(
                context
                    .persistence
                    .read_file_version(id, old_version.record_name())
                    .await
                    .unwrap(),
                old
            );
            assert!(
                old_cache.exists(),
                "selecting current content must not delete cached history"
            );
            let (_, history) = cached
                .cache_url_all_live_versions(
                    &Url::parse(url).unwrap(),
                    FormatRegistry::get_provider("jsonlogs").unwrap().as_ref(),
                    cache.path(),
                )
                .await
                .unwrap();
            assert_eq!(
                history.len(),
                2,
                "explicit history consumers still receive all live versions"
            );
        }
    }

    #[tokio::test]
    async fn format_glob_queries_select_each_files_versions() {
        let (fs, context) = create_test_environment().await;
        let fs = Arc::new(fs);
        for (path, entry_type) in [
            ("/snapshot.jsonl", tinyfs::EntryType::FilePhysicalVersion),
            ("/series.jsonl", tinyfs::EntryType::FilePhysicalSeries),
        ] {
            for value in ["old", "current"] {
                _ = create_file_with_type(
                    &fs,
                    path,
                    format!("{{\"value\":\"{path}:{value}\"}}\n").into_bytes(),
                    entry_type,
                )
                .await
                .unwrap();
            }
        }
        let cache = tempfile::tempdir().unwrap();
        let cached = Provider::with_context(
            fs.clone(),
            Arc::new(context.with_cache_dir(cache.path().to_path_buf())),
        );
        let expected = [
            "/series.jsonl:current",
            "/series.jsonl:old",
            "/snapshot.jsonl:current",
        ];
        assert_eq!(
            format_query_values(&Provider::new(fs), "jsonlogs:///*.jsonl").await,
            expected
        );
        assert_eq!(
            format_query_values(&cached, "jsonlogs:///*.jsonl").await,
            expected
        );
        assert_eq!(
            cached
                .query_lineage_for_url("jsonlogs:///*.jsonl")
                .await
                .unwrap()
                .unwrap()
                .leaves
                .len(),
            3,
        );
    }

    #[tokio::test]
    async fn format_snapshot_query_does_not_parse_historical_content() {
        let (fs, context) = create_test_environment().await;
        for content in [b"not JSON\n".as_slice(), b"{\"value\":\"current\"}\n"] {
            _ = create_file_with_type(
                &fs,
                "/snapshot.jsonl",
                content.to_vec(),
                tinyfs::EntryType::FilePhysicalVersion,
            )
            .await
            .unwrap();
        }
        let cache = tempfile::tempdir().unwrap();
        let provider = Provider::with_context(
            Arc::new(fs),
            Arc::new(context.with_cache_dir(cache.path().to_path_buf())),
        );
        assert_eq!(
            format_query_values(&provider, "jsonlogs:///snapshot.jsonl").await,
            ["current"],
        );
    }

    async fn create_test_fs() -> Arc<tinyfs::FS> {
        let persistence = MemoryPersistence::default();
        Arc::new(tinyfs::FS::new(persistence).await.unwrap())
    }

    async fn create_csv_file(fs: &tinyfs::FS, path: &str, config: InfiniteCsvConfig) -> Result<()> {
        let root = fs.root().await?;

        // Create parent directories
        if let Some(parent) = std::path::Path::new(path).parent()
            && parent.to_str() != Some("/")
            && !parent.as_os_str().is_empty()
        {
            let path_parts: Vec<_> = parent
                .components()
                .filter_map(|c| match c {
                    std::path::Component::Normal(name) => name.to_str(),
                    _ => None,
                })
                .collect();

            let mut current_path = String::from("/");
            for part in path_parts {
                if !current_path.ends_with('/') {
                    current_path.push('/');
                }
                current_path.push_str(part);
                let _ = root.create_dir_path(&current_path).await;
            }
        }

        // Generate CSV data
        let infinite_file = InfiniteCsvFile::new(config);
        let mut reader = infinite_file.async_reader().await?;

        use tokio::io::AsyncReadExt;
        let mut csv_data = Vec::new();
        let _ = reader.read_to_end(&mut csv_data).await?;

        // Write to TinyFS
        let mut file_writer = root
            .async_writer_path_with_type(path, tinyfs::EntryType::FileDynamic)
            .await?;
        use tokio::io::AsyncWriteExt;
        file_writer.write_all(&csv_data).await?;
        file_writer.flush().await?;
        file_writer.shutdown().await?;

        Ok(())
    }

    #[tokio::test]
    async fn test_provider_create_table_single_file() {
        let fs = create_test_fs().await;

        // Create CSV file
        let config = InfiniteCsvConfig {
            row_count: 50,
            batch_size: 1024,
            columns: vec!["id".to_string(), "value".to_string()],
        };
        create_csv_file(&fs, "/data/test.csv", config)
            .await
            .unwrap();

        // Create provider (uses global registry with CSV pre-registered)
        let provider = Provider::new(fs.clone());

        // Create TableProvider from URL
        let ctx = SessionContext::new();
        let table = provider
            .create_table_provider("csv:///data/test.csv", &ctx)
            .await
            .unwrap();

        // Register and query
        let _ = ctx.register_table("test", table).unwrap();
        let df = ctx.sql("SELECT COUNT(*) as count FROM test").await.unwrap();
        let results = df.collect().await.unwrap();

        assert!(!results.is_empty());
    }

    #[tokio::test]
    async fn test_provider_with_compression() {
        let fs = create_test_fs().await;

        // Create CSV file (we'll simulate compression in URL)
        let config = InfiniteCsvConfig {
            row_count: 30,
            batch_size: 1024,
            columns: vec!["timestamp".to_string(), "temperature".to_string()],
        };
        create_csv_file(&fs, "/sensors/temp.csv", config)
            .await
            .unwrap();

        let provider = Provider::new(fs.clone());

        let ctx = SessionContext::new();
        let table = provider
            .create_table_provider("csv:///sensors/temp.csv?batch_size=10", &ctx)
            .await
            .unwrap();

        let _ = ctx.register_table("sensors", table).unwrap();
        let df = ctx.sql("SELECT COUNT(*) FROM sensors").await.unwrap();
        let results = df.collect().await.unwrap();

        assert!(!results.is_empty());
    }

    #[test]
    fn test_provider_uses_linkme_registry() {
        // Test that Provider uses linkme format registry
        let csv_provider = FormatRegistry::get_provider("csv");

        // CSV should be registered via linkme
        assert!(csv_provider.is_some());
        assert_eq!(csv_provider.unwrap().name(), "csv");
    }

    #[tokio::test]
    async fn test_layer_3_complete() -> Result<()> {
        // Full Layer 3 integration test: URL -> Provider -> FormatProvider -> TableProvider
        let fs = create_test_fs().await;

        // Create test CSV file in memory
        create_csv_file(
            &fs,
            "data.csv",
            InfiniteCsvConfig {
                row_count: 2,
                batch_size: 1024,
                columns: vec!["id".to_string(), "name".to_string()],
            },
        )
        .await?;

        let provider = Provider::new(fs);
        let ctx = SessionContext::new();

        // Create table from CSV URL
        let table = provider
            .create_table_provider("csv:///data.csv", &ctx)
            .await?;

        // Register and query
        let _ = ctx.register_table("users", table)?;
        let df = ctx.sql("SELECT COUNT(*) as cnt FROM users").await?;
        let results = df.collect().await?;

        assert_eq!(results.len(), 1);
        Ok(())
    }

    #[tokio::test]
    async fn test_glob_pattern_expansion() -> Result<()> {
        // Test that Provider correctly rejects glob patterns
        // Glob expansion should be handled by the factory layer
        let fs = create_test_fs().await;

        // Create multiple CSV files
        for i in 1..=3 {
            create_csv_file(
                &fs,
                &format!("data{}.csv", i),
                InfiniteCsvConfig {
                    row_count: 5,
                    batch_size: 100,
                    columns: vec!["id".to_string(), "value".to_string()],
                },
            )
            .await?;
        }

        let provider = Provider::new(fs);
        let ctx = SessionContext::new();

        // Provider should reject glob patterns - factory handles iteration
        let result = provider
            .create_table_provider("csv:///data*.csv", &ctx)
            .await;
        assert!(result.is_err(), "Provider should reject glob patterns");

        let err_msg = result.unwrap_err().to_string();
        assert!(
            err_msg.contains("contains wildcards"),
            "Error should explain wildcards are not allowed"
        );
        assert!(
            err_msg.contains("create_provider_for_url()"),
            "Error should name the pattern reader: {err_msg}"
        );

        Ok(())
    }

    #[tokio::test]
    async fn test_host_table_reads_parquet_directly() {
        use arrow::array::{Int64Array, StringArray};
        use arrow::datatypes::{DataType, Field, Schema};
        use arrow::record_batch::RecordBatch;
        use parquet::arrow::ArrowWriter;

        // Write a real Parquet file to the host filesystem.
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("snapshot.parquet");
        let schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("name", DataType::Utf8, false),
        ]));
        let batch = RecordBatch::try_new(
            schema.clone(),
            vec![
                Arc::new(Int64Array::from(vec![1, 2, 3])),
                Arc::new(StringArray::from(vec!["a", "b", "c"])),
            ],
        )
        .unwrap();
        {
            let file = std::fs::File::create(&path).unwrap();
            let mut writer = ArrowWriter::try_new(file, schema, None).unwrap();
            writer.write(&batch).unwrap();
            let _ = writer.close().unwrap();
        }

        // A plain pond FS is enough: host+table reads the host file directly.
        let fs = create_test_fs().await;
        let provider = Provider::new(fs);
        let ctx = SessionContext::new();

        let url = format!("host+table://{}", path.display());
        let table = provider
            .create_table_provider(&url, &ctx)
            .await
            .expect("host+table parquet must be queryable");
        let _ = ctx.register_table("source", table).unwrap();

        let results = ctx
            .sql("SELECT count(*) AS n, sum(id) AS s FROM source")
            .await
            .unwrap()
            .collect()
            .await
            .unwrap();
        let batch = &results[0];
        let n = batch
            .column(0)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap()
            .value(0);
        let s = batch
            .column(1)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap()
            .value(0);
        assert_eq!(n, 3);
        assert_eq!(s, 6);
    }

    #[tokio::test]
    async fn test_host_table_rejects_non_parquet() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("data.txt");
        std::fs::write(&path, b"this is not parquet").unwrap();

        let fs = create_test_fs().await;
        let provider = Provider::new(fs);
        let ctx = SessionContext::new();

        let url = format!("host+table://{}", path.display());
        let err = provider
            .create_table_provider(&url, &ctx)
            .await
            .expect_err("non-Parquet host+table must error");
        assert!(
            err.to_string().contains("not a valid Parquet file"),
            "error should be a clear Parquet error, got: {}",
            err
        );
    }

    /// Regression: `host+csv+series://` carries entry_type `series` but a
    /// non-default format scheme (`csv`); it must route to the CSV format
    /// provider, NOT the Parquet host path.  (Caught by testsuite 301.)
    #[tokio::test]
    async fn test_host_csv_series_does_not_use_parquet_path() {
        let dir = tempfile::tempdir().unwrap();
        // Even pointing at a real Parquet file, csv+series must NOT take the
        // Parquet path -- the `csv` format scheme wins over the entry type.
        let path = dir.path().join("data.parquet");
        std::fs::write(&path, b"PAR1 not really").unwrap();

        let fs = create_test_fs().await;
        let provider = Provider::new(fs);
        let ctx = SessionContext::new();

        let url = format!("host+csv+series://{}", path.display());
        let err = provider
            .create_table_provider(&url, &ctx)
            .await
            .expect_err("csv+series over a plain test FS cannot read the host path");
        // The error must NOT be the Parquet-path error: that would mean the
        // routing incorrectly treated this CSV URL as Parquet.
        assert!(
            !err.to_string().contains("not a valid Parquet file"),
            "host+csv+series must not take the Parquet path, got: {}",
            err
        );
    }

    /// `read_pond_node_as_parquet` decodes a pond node's raw bytes as Parquet
    /// with NO ProviderContext.  This is the byte path behind the
    /// `series://`/`table://` cast over a git-ingested data archetype, used by
    /// hydrovu find_youngest to read archive max(timestamp).
    #[tokio::test]
    async fn test_read_pond_node_as_parquet_contextless() {
        use arrow::array::Int64Array;
        use arrow::datatypes::{DataType, Field, Schema};
        use arrow::record_batch::RecordBatch;
        use parquet::arrow::ArrowWriter;
        use tinyfs::Lookup;
        use tokio::io::AsyncWriteExt;

        // Build real Parquet bytes (timestamp in seconds, like the archives).
        let schema = Arc::new(Schema::new(vec![Field::new(
            "timestamp",
            DataType::Int64,
            false,
        )]));
        let batch = RecordBatch::try_new(
            schema.clone(),
            vec![Arc::new(Int64Array::from(vec![100i64, 200, 1_770_000_000]))],
        )
        .unwrap();
        let mut parquet_bytes = Vec::new();
        {
            let mut writer = ArrowWriter::try_new(&mut parquet_bytes, schema, None).unwrap();
            writer.write(&batch).unwrap();
            let _ = writer.close().unwrap();
        }

        // Write those bytes into a pond node as a FileDynamic, mirroring
        // git-ingest archives.
        let fs = create_test_fs().await;
        let root = fs.root().await.unwrap();
        let _ = root.create_dir_path("/hydrovu-archive").await;
        {
            let mut w = root
                .async_writer_path_with_type(
                    "/hydrovu-archive/dev.series",
                    tinyfs::EntryType::FileDynamic,
                )
                .await
                .unwrap();
            w.write_all(&parquet_bytes).await.unwrap();
            w.flush().await.unwrap();
            w.shutdown().await.unwrap();
        }

        let node_path = match root
            .resolve_path("/hydrovu-archive/dev.series")
            .await
            .unwrap()
        {
            (_, Lookup::Found(np)) => np,
            _ => panic!("archive node not found"),
        };

        // No ProviderContext is involved -- bytes are read directly.
        let table = read_pond_node_as_parquet(&node_path)
            .await
            .expect("data node bytes must decode as Parquet");

        let ctx = SessionContext::new();
        let _ = ctx.register_table("arch", table).unwrap();
        let results = ctx
            .sql("SELECT max(timestamp) AS m FROM arch")
            .await
            .unwrap()
            .collect()
            .await
            .unwrap();
        let m = results[0]
            .column(0)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap()
            .value(0);
        assert_eq!(m, 1_770_000_000);
    }

    /// A `series://`/`table://` cast over a path that does not exist must
    /// hard-fail with a clear "File not found" error, NOT silently fall
    /// through to the next handler (which, in the contextless cast caller --
    /// e.g. hydrovu resume -- would emit a misleading "requires
    /// ProviderContext" message and hide the real bug).
    #[tokio::test]
    async fn test_series_cast_over_missing_path_hard_fails() {
        let fs = create_test_fs().await;
        let provider = Provider::new(fs);
        let ctx = SessionContext::new();

        let err = provider
            .create_table_provider("series:///does/not/exist.series", &ctx)
            .await
            .expect_err("missing path under series:// cast must error");
        let msg = err.to_string();
        assert!(
            msg.contains("File not found") || msg.contains("Failed to resolve path"),
            "missing-path error should name the lookup failure, got: {msg}"
        );
        assert!(
            !msg.contains("requires ProviderContext"),
            "missing-path error must not be masked as 'requires ProviderContext', got: {msg}"
        );
    }
}
