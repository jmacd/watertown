// SPDX-FileCopyrightText: 2025 Caspar Water Company
//
// SPDX-License-Identifier: Apache-2.0

//! TableProvider creation for Watertown
//!
//! This module provides the core logic for creating DataFusion TableProviders from FileID references.
//! It abstracts away persistence implementation details by accepting ProviderContext instead of State.

use datafusion::datasource::TableProvider;
use datafusion::datasource::file_format::parquet::ParquetFormat;
use datafusion::datasource::listing::{
    ListingOptions, ListingTable, ListingTableConfig, ListingTableUrl,
};
use datafusion::error::DataFusionError;
use log::debug;
use std::collections::{HashMap, HashSet};
use std::sync::Arc;
use tinyfs::{FileID, ProviderContext};

use crate::Result;
use crate::query_foundation_adapter::WindowTable;
use crate::recording_io::StoreTrace;
use crate::version_cache::LiveVersions;
use crate::{TableProviderKey, TableProviderOptions, VersionSelection};

/// Create a TableProvider from a FileID with configurable options
///
/// This is the core table creation function that:
/// 1. Checks cache for existing providers (if no additional_urls)
/// 2. Creates ListingTableConfig from URL pattern(s)
/// 3. Infers schema using DataFusion (merges across versions, skips 0-byte files)
/// 4. Caches result for future queries (if no additional_urls)
///
/// # Arguments
/// * `file_id` - FileID containing node_id and part_id for partition pruning
/// * `context` - ProviderContext for session access and caching
/// * `options` - Configuration (version_selection, additional_urls)
///
/// # Returns
/// Arc<dyn TableProvider> ready for DataFusion query execution
///
/// # Example
/// ```ignore
/// use provider::{create_table_provider, TableProviderOptions, VersionSelection};
/// use tinyfs::{FileID, ProviderContext};
///
/// let options = TableProviderOptions {
///     version_selection: VersionSelection::LatestVersion,
///     additional_urls: vec![],
/// };
/// let provider = create_table_provider(file_id, &context, options).await?;
/// ```
/// The tinyfs URLs of exactly those version Parquets of `file_id` that a read
/// bounded by `bounds` can reach, or `None` when the node has no versions to
/// prune (the caller should fall back to the whole-version pattern).
///
/// This shares one predicate with the read path and the format cache
/// (`tinyfs::SeriesReadBounds::retains_version`), so all three prune identically.
///
/// The prune is a conservative superset, never a correctness filter: a version
/// with no recorded `max_event_time` is retained, and the caller still applies
/// its own time predicate. When it would retain nothing, the newest live
/// version is kept so an empty result still carries a real schema and an idle
/// pass does not fall back to rescanning all history.
pub async fn pruned_version_urls(
    file_id: FileID,
    context: &ProviderContext,
    bounds: tinyfs::SeriesReadBounds,
) -> Result<Option<Vec<String>>> {
    let live = LiveVersions::load(context, file_id).await?;
    let urls: Vec<_> =
        selected_versions(file_id, context, live.as_slice(), Inputs::Records, bounds)
            .into_iter()
            .filter(|input| input.retained)
            .map(|input| input.url)
            .collect();
    Ok(if urls.is_empty() { None } else { Some(urls) })
}

// A record listing includes empty entries; a Parquet scan requires bytes.
enum Inputs<'a> {
    Records,
    Parquet(&'a VersionSelection),
}

struct SelectedVersion {
    record: tinyfs::RecordName,
    scope: Option<utilities::sprintr::Context>,
    url: String,
    schema_fingerprint: Option<String>,
    retained: bool,
}

fn selected_versions(
    file_id: FileID,
    context: &ProviderContext,
    versions: &[tinyfs::FileVersionInfo],
    inputs: Inputs<'_>,
    bounds: tinyfs::SeriesReadBounds,
) -> Vec<SelectedVersion> {
    let selection = match inputs {
        Inputs::Records => &VersionSelection::AllVersions,
        Inputs::Parquet(selection) => selection,
    };
    let trace = StoreTrace::for_session(context);
    if let Some(t) = &trace {
        t.selecting(file_id, selection, bounds);
    }
    let mut selected: Vec<_> = versions
        .iter()
        .filter(|version| matches!(inputs, Inputs::Records) || version.size > 0)
        .collect();

    match selection {
        VersionSelection::AllVersions => {}
        VersionSelection::LatestVersion => {
            if let Some(latest) = selected.iter().max_by_key(|version| version.version) {
                selected = vec![*latest];
            }
        }
        VersionSelection::SpecificVersion(target) => {
            selected.retain(|version| version.version == *target);
        }
    }
    let fallback = selected
        .iter()
        .enumerate()
        .max_by_key(|(_, version)| version.version)
        .map(|(index, _)| index);
    let mut selected: Vec<_> = selected
        .into_iter()
        .map(|version| SelectedVersion {
            record: version.record_name(),
            scope: None,
            url: crate::TinyFsPathBuilder::url_specific_version(&file_id, version.record_name()),
            schema_fingerprint: version
                .extended_metadata
                .as_ref()
                .and_then(|metadata| metadata.series_schema_fingerprint.clone()),
            retained: bounds.retains_version(version, version.recorded_contribution()),
        })
        .collect();
    // Keep the existing conservative row fallback, but never let pruning
    // remove a live version from the logical schema.
    let fallback = fallback.filter(|_| !selected.iter().any(|version| version.retained));
    if let Some(index) = fallback {
        selected[index].retained = true;
    }
    if let Some(t) = trace {
        let mut choices = selected.iter_mut().enumerate().peekable();
        for v in versions {
            if let Some((index, s)) = choices.next_if(|(_, s)| s.record == v.record_name()) {
                let decision = if Some(index) == fallback {
                    "fallback"
                } else if s.retained {
                    "retained"
                } else {
                    "pruned"
                };
                s.scope = t.candidate(file_id, v, decision);
            } else {
                _ = t.candidate(
                    file_id,
                    v,
                    if v.size == 0 {
                        "empty"
                    } else {
                        "excluded by selection"
                    },
                );
            }
        }
    }
    utilities::pond_trace_event!(
        "file {}: retained {} of {} version inputs",
        utilities::recording::file = file_id.to_string().as_str(),
        utilities::recording::retained = selected.iter().filter(|v| v.retained).count() as u64,
        utilities::recording::candidates = selected.len() as u64
    );
    selected
}

async fn listing_config_with_merged_schema(
    context: &ProviderContext,
    table_urls: Vec<ListingTableUrl>,
    schema_urls: &[ListingTableUrl],
) -> Result<ListingTableConfig> {
    let listing_options = ListingOptions::new(Arc::new(ParquetFormat::default()));
    let mut schemas = Vec::with_capacity(schema_urls.len());
    for table_url in schema_urls {
        let inferred = ListingTableConfig::new(table_url.clone())
            .with_listing_options(listing_options.clone())
            .infer_schema(&context.datafusion_session.state())
            .await?;
        let schema = inferred.file_schema.ok_or_else(|| {
            DataFusionError::Plan(format!("Could not infer schema for {table_url}"))
        })?;
        schemas.push(schema.as_ref().clone());
    }
    let schema = arrow::datatypes::Schema::try_merge(schemas)
        .map_err(|error| DataFusionError::ArrowError(Box::new(error), None))?;
    Ok(ListingTableConfig::new_with_multi_paths(table_urls)
        .with_listing_options(listing_options)
        .with_schema(Arc::new(schema)))
}

pub async fn create_table_provider(
    file_id: FileID,
    context: &ProviderContext,
    options: TableProviderOptions,
) -> Result<Arc<dyn TableProvider>> {
    create_provider(file_id, context, options, None).await
}

/// Scan exactly the provided records. A suffix must never enter the
/// all-versions provider cache, and an unpruned scan must not select itself.
pub(crate) async fn membership_provider(
    file_id: FileID,
    context: &ProviderContext,
    versions: &[tinyfs::FileVersionInfo],
) -> Result<Arc<dyn TableProvider>> {
    create_provider(
        file_id,
        context,
        TableProviderOptions::default(),
        Some(versions),
    )
    .await
}

async fn create_provider(
    file_id: FileID,
    context: &ProviderContext,
    options: TableProviderOptions,
    membership: Option<&[tinyfs::FileVersionInfo]>,
) -> Result<Arc<dyn TableProvider>> {
    debug!(
        "create_table_provider called for file_id: {}",
        file_id.node_id()
    );

    // Use centralized debug logging to eliminate duplication
    options.version_selection.log_debug(&file_id.node_id());
    let coherence = context.persistence.coherence_state();
    let provider_generation = coherence.as_ref().map(|state| state.generation());

    // Check cache first (only for simple cases without additional_urls)
    let cacheable = membership.is_none() && options.additional_urls.is_empty();
    if cacheable {
        let cache_key = TableProviderKey::with_bounds(
            file_id,
            options.version_selection.clone(),
            options.bounds,
        )
        .to_cache_string();

        if let Some(cached_provider) = context.get_table_provider_cache(&cache_key) {
            if let Some(role) = utilities::recording::provider_role(&cached_provider) {
                role.in_scope(|| utilities::sprintr::info!("reused cached TinyFS provider"));
            }
            debug!(
                "[GO] CACHE HIT: Returning cached TableProvider for file_id: {}",
                file_id.node_id()
            );
            return Ok(cached_provider);
        } else {
            debug!(
                "[SAVE] CACHE MISS: Creating new TableProvider for file_id: {}",
                file_id.node_id()
            );
        }
    } else {
        debug!("CACHE BYPASS: explicit inputs, creating fresh TableProvider");
    }

    let can_index = cacheable
        && file_id.entry_type() == tinyfs::EntryType::TablePhysicalSeries
        && options.version_selection == VersionSelection::AllVersions
        && options.bounds == tinyfs::SeriesReadBounds::NONE
        && context.cache_dir().is_some()
        && coherence.is_some();
    let reopened = if can_index {
        WindowTable::reopen(file_id, context).await?
    } else {
        None
    };
    let mut event_time = None;
    let selected_versions = if reopened.is_none() && options.additional_urls.is_empty() {
        let live;
        let latest;
        let versions = match membership {
            Some(versions) => versions,
            None if options.version_selection == VersionSelection::LatestVersion => {
                latest = context
                    .persistence
                    .latest_version_candidates(file_id)
                    .await?;
                &latest
            }
            None => {
                live = LiveVersions::load(context, file_id).await?;
                if can_index {
                    event_time = WindowTable::common_axis(live.as_slice());
                }
                live.as_slice()
            }
        };
        Some(selected_versions(
            file_id,
            context,
            versions,
            Inputs::Parquet(&options.version_selection),
            options.bounds,
        ))
    } else {
        None
    };
    let mut schema_records = HashSet::new();

    // Use explicit version URLs so DataFusion's list-files cache cannot hide a
    // version completed after an earlier provider was built.
    let table_provider = if let Some(table) = reopened {
        utilities::pond_trace_event!(
            "reopened SQL schema from the event-time index for {}",
            utilities::recording::file = file_id.to_string()
        );
        table
    } else {
        let (table_urls, schema_sources, debug_info) = if let Some(versions) = &selected_versions {
            if versions.is_empty() {
                return Err(crate::Error::TinyFs(tinyfs::Error::not_found(format!(
                    "No readable versions found for {file_id}"
                ))));
            }
            // Prefer a retained representative of each schema, avoiding historical
            // footer reads when the hot versions already describe it.
            let retained_schemas: HashMap<_, _> = versions
                .iter()
                .filter(|version| version.retained)
                .filter_map(|version| {
                    version
                        .schema_fingerprint
                        .as_ref()
                        .map(|fingerprint| (fingerprint, version))
                })
                .collect();
            let mut table_urls = Vec::new();
            let mut schema_sources = Vec::new();
            let mut seen_schemas = HashSet::new();
            for version in versions {
                if version.retained {
                    table_urls.push(ListingTableUrl::parse(&version.url)?);
                }
                if let Some(fingerprint) = &version.schema_fingerprint
                    && !seen_schemas.insert(fingerprint)
                {
                    continue;
                }
                let representative = version
                    .schema_fingerprint
                    .as_ref()
                    .and_then(|fingerprint| retained_schemas.get(fingerprint).copied())
                    .unwrap_or(version);
                schema_sources.push(ListingTableUrl::parse(&representative.url)?);
                if representative.scope.is_some() {
                    _ = schema_records.insert(representative.record);
                }
            }

            let debug_info = format!("{} explicit version URL(s)", table_urls.len());
            (table_urls, schema_sources, debug_info)
        } else {
            // Multiple URLs provided via options - use only the provided URLs, not the default pattern
            let mut table_urls = Vec::new();

            // Add only the additional URLs (no default pattern when explicit URLs are provided)
            for url_str in &options.additional_urls {
                table_urls.push(ListingTableUrl::parse(url_str)?);
            }

            let urls_str: Vec<String> = table_urls.iter().map(|u| u.to_string()).collect();
            let schema_sources = table_urls.clone();
            (
                table_urls,
                schema_sources,
                format!("multiple URLs: [{}]", urls_str.join(", ")),
            )
        };

        debug!("Creating table provider with {debug_info}");

        // Merge the logical schema before restricting the data files. Bounds
        // select rows, not columns; explicit version selection still scopes both.
        let config =
            listing_config_with_merged_schema(context, table_urls, &schema_sources).await?;
        let table: Arc<dyn TableProvider> = Arc::new(ListingTable::try_new(config)?);
        match event_time {
            Some(contract) => WindowTable::wrap(file_id, context, contract, table),
            None => table,
        }
    };
    if let (Some(coherence), Some(generation)) = (&coherence, provider_generation) {
        coherence.ensure_generation(generation)?;
    }

    let table_provider =
        tinyfs::coherent_table_provider(table_provider, coherence, provider_generation);
    let table_provider = utilities::recording::resolved_provider(
        table_provider,
        &file_id,
        std::iter::empty(),
        options.bounds.event_time_lo,
        options.bounds.version_gt,
    );
    if let Some(role) = utilities::recording::provider_role(&table_provider) {
        if let Some(versions) = selected_versions {
            for v in versions {
                if let Some(mut scope) = v.scope {
                    scope.insert(role.clone());
                    if v.retained {
                        crate::recording_io::input(&scope, "rows");
                    }
                    if schema_records.contains(&v.record) {
                        crate::recording_io::input(&scope, "schema");
                    }
                }
            }
        } else {
            let _provider = role.enter();
            for url in &options.additional_urls {
                utilities::sprintr::info!(
                    "explicit schema and row input {}",
                    utilities::recording::object =
                        utilities::recording::redact_credentials(url).as_ref()
                );
            }
        }
    }

    log::debug!("[LIST] CREATED TableProvider: file_id={file_id}");

    // Cache the result (only for simple cases without additional_urls)
    if cacheable {
        let cache_key = TableProviderKey::with_bounds(
            file_id,
            options.version_selection.clone(),
            options.bounds,
        )
        .to_cache_string();

        context.set_table_provider_cache_at(
            cache_key,
            table_provider.clone(),
            provider_generation,
        )?;
        debug!("[SAVE] CACHED: Stored TableProvider for file_id: {file_id}");
    }

    Ok(table_provider)
}

// [OK] Thin convenience wrappers for backward compatibility (no logic duplication)
// Following anti-duplication guidelines: use main function with default options

/// Create a table provider with default options (all versions)
/// Thin wrapper around create_table_provider() with default options
pub async fn create_listing_table_provider(
    file_id: FileID,
    context: &ProviderContext,
) -> Result<Arc<dyn TableProvider>> {
    let options = TableProviderOptions {
        version_selection: VersionSelection::AllVersions,
        additional_urls: vec![],
        bounds: tinyfs::SeriesReadBounds::NONE,
    };
    create_table_provider(file_id, context, options).await
}

/// Create a table provider for the latest version only
/// Thin wrapper around create_table_provider() with Latest version selection
pub async fn create_latest_table_provider(
    file_id: FileID,
    context: &ProviderContext,
) -> Result<Arc<dyn TableProvider>> {
    let options = TableProviderOptions {
        version_selection: VersionSelection::LatestVersion,
        additional_urls: vec![],
        bounds: tinyfs::SeriesReadBounds::NONE,
    };
    create_table_provider(file_id, context, options).await
}
