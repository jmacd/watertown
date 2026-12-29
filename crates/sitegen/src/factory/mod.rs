// SPDX-FileCopyrightText: 2025 Caspar Water Company
//
// SPDX-License-Identifier: Apache-2.0

//! Sitegen factory -- registered as an executable factory, invoked via `pond run`.
//!
//! ```bash
//! pond run /etc/site.yaml build ./dist
//! ```
//!
//! The execute function:
//! 1. Parses the site.yaml config from the pond
//! 2. Runs export stages to produce ExportContext per stage
//! 3. Expands the route tree into page jobs
//! 4. Renders each page: markdown -> shortcodes -> HTML -> layout
//! 5. Writes the complete site to the output directory

use crate::analytics::{self, BuildRegistry, Catalog, CatalogEntry};
use crate::config::SiteConfig;
use crate::documentation;
use crate::layouts::{self, LayoutContext};
use crate::markdown::{preprocess_shortcodes, render_markdown};
use crate::routes::{self, ContentContext, ContentPage};
use crate::shortcodes::{self, ExportContext, Health, PondStatus, ShortcodeContext, classify};
use crate::status_summary;
use log::{debug, info, warn};
use provider::registry::FactoryError;
use provider::{ExecutionContext, FactoryContext, register_executable_factory};
use serde::Deserialize;
use serde_json::Value;
use std::collections::BTreeMap;
use std::path::{Component, Path, PathBuf};
use std::sync::Arc;
use std::time::Instant;
use tinyfs::ResultExt;
use utilities::sprintr;

// ---------------------------------------------------------------------------
// Clap command parsing
// ---------------------------------------------------------------------------

use clap::{Parser, Subcommand};

#[derive(Debug, Parser)]
struct SitegenCommand {
    #[command(subcommand)]
    command: SitegenSubcommand,
}

#[derive(Debug, Subcommand)]
enum SitegenSubcommand {
    /// Build the complete static site
    Build {
        /// Output directory for generated files
        output_dir: String,
        /// Quick mode: skip data exports and subsites (content pages only)
        #[arg(long)]
        quick: bool,
        /// Fail on incomplete routes, navigation, includes, and local links
        #[arg(long)]
        strict: bool,
        /// Disable analytics for the entire build, including independent subsites
        #[arg(long)]
        no_analytics: bool,
    },
    /// Render a named report without sending it
    Report {
        /// Name from the config's reports map
        name: String,
        /// Directory for report.html, report.txt, and chart PNGs
        output_dir: String,
    },
}

// ---------------------------------------------------------------------------
// Factory registration
// ---------------------------------------------------------------------------

fn validate_config(config: &[u8]) -> tinyfs::Result<Value> {
    // Try parsing as standalone SiteConfig first
    if let Ok(config) = serde_yaml::from_slice::<SiteConfig>(config) {
        analytics::validate(&config).map_err(tinyfs::Error::Other)?;
        if let Some(documentation) = &config.documentation {
            documentation::validate_config(documentation).map_err(tinyfs::Error::Other)?;
        }
        crate::report::validate_reports(&config).map_err(tinyfs::Error::Other)?;
        return serde_json::to_value(&config).map_other_context("Config serialization error");
    }

    // Fall back: extract sitegen config from a multi-doc pond config file.
    // Looks for a document with `kind: mknod` and `spec.factory: sitegen`,
    // then uses `spec.config` as the SiteConfig.
    extract_sitegen_from_pond_config(config)
}

/// Extract the sitegen factory config from a multi-document pond config file.
///
/// Scans YAML documents for one with `kind: mknod` and `spec.factory: sitegen`,
/// then parses `spec.config` as a `SiteConfig`. This lets `host+sitegen://`
/// read directly from `config/site.yaml` without a separate config file.
fn extract_sitegen_from_pond_config(config: &[u8]) -> tinyfs::Result<Value> {
    let config_str = std::str::from_utf8(config).map_other_context("Non-UTF8 config")?;

    for doc in serde_yaml::Deserializer::from_str(config_str) {
        let value = match Value::deserialize(doc) {
            Ok(v) => v,
            Err(_) => continue,
        };

        if value.get("kind").and_then(|v| v.as_str()) != Some("mknod") {
            continue;
        }

        let factory = value
            .get("spec")
            .and_then(|s| s.get("factory"))
            .and_then(|f| f.as_str());

        if factory != Some("sitegen") {
            continue;
        }

        if let Some(inner_config) = value.get("spec").and_then(|s| s.get("config")) {
            let site_config: SiteConfig =
                serde_json::from_value(inner_config.clone()).map_err(|e| {
                    tinyfs::Error::Other(format!("Invalid sitegen config in pond YAML: {}", e))
                })?;
            crate::report::validate_reports(&site_config).map_err(tinyfs::Error::Other)?;
            analytics::validate(&site_config).map_err(tinyfs::Error::Other)?;

            return serde_json::to_value(&site_config)
                .map_other_context("Config serialization error");
        }
    }

    Err(tinyfs::Error::Other(
        "No sitegen factory config found in YAML (expected standalone SiteConfig or pond config with factory: sitegen)".to_string(),
    ))
}

async fn initialize(_config: Value, _context: FactoryContext) -> Result<(), tinyfs::Error> {
    Ok(())
}

async fn execute(
    config: Value,
    context: FactoryContext,
    ctx: ExecutionContext,
) -> Result<(), FactoryError> {
    let mut config: SiteConfig =
        serde_json::from_value(config).map_other_context("Invalid config")?;
    if let Some(documentation) = &config.documentation {
        documentation::validate_config(documentation).map_err(tinyfs::Error::Other)?;
    }

    // Parse command
    let args: Vec<String> = std::iter::once("factory".to_string())
        .chain(ctx.args().iter().cloned())
        .collect();
    let cmd = SitegenCommand::try_parse_from(args).map_other()?;

    match cmd.command {
        SitegenSubcommand::Build {
            output_dir,
            quick,
            strict,
            no_analytics,
        } => {
            config.strict |= strict;
            let output_path = std::path::PathBuf::from(&output_dir);
            let root_base_url = config.site.base_url.clone();
            // Ensure the output root exists before any write.  `sitegen build
            // <dir>` owns its target directory; creating it here makes the
            // build self-contained (callers need not pre-create it) and
            // avoids a transient ENOENT on the first write.
            std::fs::create_dir_all(&output_path).map_err(|e| {
                tinyfs::Error::Other(format!("mkdir output dir {:?}: {}", output_path, e))
            })?;
            let root = context.root().await?;
            let provider_ctx = &context.context;
            let mut registry = BuildRegistry::default();

            if quick {
                info!("Quick mode: skipping exports and subsites");
                // Clear exports and subsites so build_site_from_root skips them
                let mut quick_config = config.clone();
                quick_config.exports.clear();
                quick_config.subsites.clear();
                quick_config.analytics = None;

                build_site_from_root(
                    &quick_config,
                    &root,
                    provider_ctx,
                    &output_path,
                    &quick_config.site.base_url,
                    &mut registry,
                )
                .await?;

                write_shared_assets(&output_path, quick_config.documentation.is_some())?;
                write_theme_css(&output_path, &quick_config.theme)?;
            } else {
                build_site_tree(
                    &config,
                    &root,
                    provider_ctx,
                    &output_path,
                    &config.site.base_url,
                    no_analytics,
                    &mut registry,
                )
                .await?;
                write_shared_assets(&output_path, config.documentation.is_some())?;
            }

            registry.finish().map_err(tinyfs::Error::Other)?;
            check_generated_html(&output_path, &root_base_url, quick)?;
            if config.strict {
                documentation::checked(|| {
                    documentation::validate_output(&output_path, &root_base_url)
                })?;
            }
            Ok(())
        }
        SitegenSubcommand::Report { name, output_dir } => {
            let root = context.root().await?;
            let report = crate::report::render_named_report(
                &config,
                &root,
                &context.context,
                &name,
                chrono::Utc::now(),
            )
            .await?;
            crate::report::write_preview(&report, std::path::Path::new(&output_dir))?;
            info!("Report '{}' written to {}", name, output_dir);
            Ok(())
        }
    }
}

#[allow(clippy::too_many_arguments)]
async fn build_site_tree(
    config: &SiteConfig,
    root: &tinyfs::WD,
    provider_ctx: &tinyfs::ProviderContext,
    output: &Path,
    root_base_url: &str,
    no_analytics: bool,
    registry: &mut BuildRegistry,
) -> Result<(), FactoryError> {
    let mut config = config.clone();
    if no_analytics {
        config.analytics = None;
    }
    build_site_from_root(&config, root, provider_ctx, output, root_base_url, registry).await?;
    write_theme_css(output, &config.theme)?;

    for subsite in &config.subsites {
        let config_path = format!("{}{}", subsite.path, subsite.config);
        let bytes = root.read_file_path_to_vec(&config_path).await?;
        let mut child: SiteConfig = serde_yaml::from_slice(&bytes)
            .map_other_context(format!("Invalid subsite config '{config_path}'"))?;
        child.strict |= config.strict;
        let old_base = child.site.base_url.clone();
        // The mount is a publishing concern; analytics settings stay site-owned.
        if let Some(base) = &subsite.base_url {
            child.site.base_url = base.clone();
            child.rewrite_sidebar_urls(&old_base, base);
        }
        let parent_base = config.site.base_url.trim_matches('/');
        let sub_base = subsite
            .base_url
            .as_deref()
            .unwrap_or(&subsite.name)
            .trim_matches('/');
        let subdir = sub_base
            .strip_prefix(parent_base)
            .unwrap_or(sub_base)
            .trim_start_matches('/');
        if !no_analytics
            && analytics::enabled(&child).is_some()
            && child.site.base_url != format!("{}{subdir}/", config.site.base_url)
        {
            return Err(tinyfs::Error::Other(format!(
                "analytics subsite '{}' base_url must match its emitted mount",
                subsite.name
            ))
            .into());
        }
        if Path::new(subdir)
            .components()
            .any(|c| !matches!(c, Component::Normal(_)))
        {
            return Err(tinyfs::Error::Other(format!("invalid subsite mount '{subdir}'")).into());
        }
        let child_output = output.join(subdir);
        std::fs::create_dir_all(&child_output).map_other()?;
        let child_root = root.open_dir_path(&subsite.path).await?.as_root();
        Box::pin(build_site_tree(
            &child,
            &child_root,
            provider_ctx,
            &child_output,
            root_base_url,
            no_analytics,
            registry,
        ))
        .await?;
    }
    Ok(())
}

/// Build a single site from a WD root.
///
/// Runs the full sitegen pipeline: export stages, content stages, route
/// expansion, page rendering, and static asset copying. Does NOT write
/// shared build assets (CSS/JS/vendor) or theme.css -- those are handled
/// by the caller.
///
/// asset references (style.css, chart.js, vendor/). For standalone sites
/// this equals the config's base_url. For subsites it's the parent's
/// base_url.
async fn build_site_from_root(
    config: &SiteConfig,
    root: &tinyfs::WD,
    provider_ctx: &tinyfs::ProviderContext,
    output_dir: &std::path::Path,
    root_base_url: &str,
    registry: &mut BuildRegistry,
) -> Result<(), FactoryError> {
    analytics::validate(config).map_err(tinyfs::Error::Other)?;
    let build_started = Instant::now();

    // Run export stages
    let phase_started = Instant::now();
    let exports = run_export_stages(config, root, provider_ctx, output_dir).await?;
    log_sitegen_phase(config, output_dir, "exports", phase_started);

    // Run content stages
    let phase_started = Instant::now();
    let content = run_content_stages(config, root).await?;
    if config.strict {
        documentation::validate_routes(config, &content).map_err(tinyfs::Error::Other)?;
    }
    log_sitegen_phase(config, output_dir, "content", phase_started);

    // Run pond status grid queries (no-op when not configured).
    // We compute these once per site build and pass them through to
    // every page; the shortcode renders nothing when the option is
    // None, so unrelated pages aren't affected.
    let phase_started = Instant::now();
    let pond_statuses = run_status_grid_queries(config, root, provider_ctx).await?;
    log_sitegen_phase(config, output_dir, "status-grid", phase_started);
    let generated_at = chrono::Utc::now()
        .format("%Y-%m-%d %H:%M:%S UTC")
        .to_string();

    let phase_started = Instant::now();

    // Pre-read all files from the pond into a map
    let mut file_cache: BTreeMap<String, String> = BTreeMap::new();

    // Collect all page paths from route expansion
    let expansion = routes::expand_routes(config, &exports, &content);
    let jobs = expansion.jobs;
    for job in &jobs {
        if !file_cache.contains_key(&job.page_source) {
            let data = root
                .read_file_path_to_vec(&job.page_source)
                .await
                .map_err(|e| {
                    tinyfs::Error::Other(format!("Cannot read page '{}': {}", job.page_source, e))
                })?;
            let text = String::from_utf8(data).map_err(|e| {
                tinyfs::Error::Other(format!("Non-UTF8 page '{}': {}", job.page_source, e))
            })?;
            file_cache.insert(job.page_source.clone(), text);
        }
    }

    // Collect partials
    for path in config.partials.values() {
        if !file_cache.contains_key(path) {
            match root.read_file_path_to_vec(path).await {
                Ok(data) => {
                    let text = String::from_utf8(data)
                        .map_other_context(format!("Non-UTF8 partial '{path}'"))?;
                    file_cache.insert(path.clone(), text);
                }
                Err(e) => {
                    if config.strict {
                        return Err(tinyfs::Error::Other(format!(
                            "Cannot read partial '{path}': {e}"
                        ))
                        .into());
                    }
                    warn!("Cannot read partial '{}': {}", path, e);
                }
            }
        }
    }

    if let Some(documentation) = &config.documentation {
        let mut requested = BTreeMap::new();
        for (page, text) in &file_cache {
            for (path, region) in documentation::checked(|| {
                documentation::source_requests(text, documentation)
                    .map_err(|e| format!("{page}: {e}"))
            })? {
                requested
                    .entry(path)
                    .or_insert_with(|| (page.clone(), region));
            }
        }
        for (path, (page, region)) in requested {
            let data = root.read_file_path_to_vec(&path).await;
            let data = documentation::checked(|| {
                data.map_err(|e| {
                    documentation::rejected("include_read", &page, &path);
                    format!(
                        "{page}: cannot include source '{path}' region '{}': {e}",
                        region.as_deref().unwrap_or("<complete file>")
                    )
                })
            })?;
            let text = String::from_utf8(data)
                .map_other_context(format!("{page}: non-UTF8 source '{path}'"))?;
            file_cache.insert(path, text);
        }
    }

    // Collect static assets via glob
    let mut static_assets: BTreeMap<String, Vec<u8>> = BTreeMap::new();
    for asset in &config.static_assets {
        let matches = provider::sources::named_files(root, &asset.pattern).await?;
        if matches.is_empty() {
            if config.strict {
                return Err(tinyfs::Error::Other(format!(
                    "No files matched static pattern '{}'",
                    asset.pattern
                ))
                .into());
            }
            warn!("No files matched static pattern '{}'", asset.pattern);
        }
        for source in &matches {
            let path_str = source.matched.to_string_lossy().to_string();
            if let std::collections::btree_map::Entry::Vacant(entry) =
                static_assets.entry(path_str.clone())
            {
                match root.read_file_path_to_vec(&path_str).await {
                    Ok(data) => {
                        entry.insert(data);
                    }
                    Err(e) => {
                        if config.strict {
                            return Err(tinyfs::Error::Other(format!(
                                "Cannot read static asset '{path_str}': {e}"
                            ))
                            .into());
                        }
                        warn!("Cannot read static asset '{}': {}", path_str, e);
                    }
                }
            }
        }
    }

    registry
        .record(config, &jobs, static_assets.keys())
        .map_err(tinyfs::Error::Other)?;

    // Simple lookup closure
    let read_pond_file = |path: &str| -> Result<String, String> {
        file_cache
            .get(path)
            .cloned()
            .ok_or_else(|| format!("File not in cache: {}", path))
    };

    let matrix = crate::matrix::load(config.matrix.as_ref(), root, provider_ctx).await?;
    documentation::checked(|| {
        generate_site(
            config,
            &exports,
            &content,
            &read_pond_file,
            output_dir,
            root_base_url,
            pond_statuses,
            &generated_at,
            matrix,
        )
    })?;

    // Copy static assets to output, preserving directory structure
    copy_static_assets(&static_assets, output_dir)?;

    log_sitegen_phase(config, output_dir, "render", phase_started);
    info!(
        "Sitegen build summary: site={:?} output={:?} elapsed_s={:.3}",
        config.site.title,
        output_dir,
        build_started.elapsed().as_secs_f64(),
    );

    Ok(())
}

fn log_sitegen_phase(config: &SiteConfig, output_dir: &Path, phase: &str, started: Instant) {
    info!(
        "Sitegen phase summary: site={:?} output={:?} phase={} elapsed_s={:.3}",
        config.site.title,
        output_dir,
        phase,
        started.elapsed().as_secs_f64(),
    );
}

#[derive(Debug, Eq, PartialEq)]
struct PlanMetricsDelta {
    global_plans: u64,
    non_incremental_plans: u64,
    dynamic_source_executions: u64,
    bounded_dynamic_source_executions: u64,
    export_source_executions: u64,
    export_partitions_reused: u64,
    export_partitions_written: u64,
}

fn plan_metrics_delta(
    before: tinyfs::PlanVisibilityMetricsSnapshot,
    after: tinyfs::PlanVisibilityMetricsSnapshot,
) -> PlanMetricsDelta {
    PlanMetricsDelta {
        global_plans: after.global_plans.saturating_sub(before.global_plans),
        non_incremental_plans: after
            .non_incremental_plans
            .saturating_sub(before.non_incremental_plans),
        dynamic_source_executions: after
            .dynamic_source_executions
            .saturating_sub(before.dynamic_source_executions),
        bounded_dynamic_source_executions: after
            .bounded_dynamic_source_executions
            .saturating_sub(before.bounded_dynamic_source_executions),
        export_source_executions: after
            .export_source_executions
            .saturating_sub(before.export_source_executions),
        export_partitions_reused: after
            .export_partitions_reused
            .saturating_sub(before.export_partitions_reused),
        export_partitions_written: after
            .export_partitions_written
            .saturating_sub(before.export_partitions_written),
    }
}

fn log_export_work(
    level: &str,
    stage: &str,
    source: Option<&str>,
    started: Instant,
    before: tinyfs::PlanVisibilityMetricsSnapshot,
    after: tinyfs::PlanVisibilityMetricsSnapshot,
) {
    let delta = plan_metrics_delta(before, after);
    info!(
        "Sitegen export summary: level={} stage={:?} source={:?} elapsed_s={:.3} \
         global_plans={} non_incremental_plans={} dynamic_source_executions={} \
         bounded_dynamic_source_executions={} export_source_executions={} \
         export_partitions_reused={} export_partitions_written={} \
         cumulative_minimum_dynamic_event_time_lo={:?}",
        level,
        stage,
        source,
        started.elapsed().as_secs_f64(),
        delta.global_plans,
        delta.non_incremental_plans,
        delta.dynamic_source_executions,
        delta.bounded_dynamic_source_executions,
        delta.export_source_executions,
        delta.export_partitions_reused,
        delta.export_partitions_written,
        after.minimum_dynamic_event_time_lo,
    );
}

/// Run export stages: glob-match pond files, export as Hive-partitioned parquet,
/// scan output for real files with start_time/end_time.
///
/// Uses `provider::export::export_series_to_parquet` -- the same DataFusion
/// `COPY TO ... PARTITIONED BY` pipeline used by `pond export`.
///
/// # Automatic Partitioning
///
/// For each stage, the export:
///
/// 1. Discovers all resolutions from glob matches (looking for `res=Xh` in
///    capture groups).
/// 2. Computes per-resolution partition plans using
///    `partitions::compute_partitions()` -- each resolution gets the finest
///    temporal partition that satisfies the <= 2 file invariant for its
///    maximum viewport width.
/// 3. Exports each match with its resolution-specific temporal partition.
async fn run_export_stages(
    config: &SiteConfig,
    root: &tinyfs::WD,
    provider_ctx: &tinyfs::ProviderContext,
    output_dir: &std::path::Path,
) -> Result<BTreeMap<String, ExportContext>, FactoryError> {
    let data_dir = output_dir.join("data");
    let mut exports = BTreeMap::new();

    for stage in &config.exports {
        let started = Instant::now();
        let before = provider_ctx.plan_visibility_metrics();

        // Detect format-provider URL patterns vs bare pond glob paths
        if stage.pattern.contains("://") {
            let (by_key, columns) =
                run_format_provider_export(stage, root, provider_ctx, &data_dir, config).await?;
            exports.insert(stage.name.clone(), ExportContext { by_key, columns });
        } else {
            let (by_key, columns) =
                run_queryable_file_export(stage, root, &data_dir, provider_ctx, config).await?;
            exports.insert(stage.name.clone(), ExportContext { by_key, columns });
        }

        log_export_work(
            "stage",
            &stage.name,
            None,
            started,
            before,
            provider_ctx.plan_visibility_metrics(),
        );
    }

    let metrics = provider_ctx.plan_visibility_metrics();
    info!(
        "Query execution summary: global_plans={} non_incremental_plans={} \
         dynamic_source_executions={} bounded_dynamic_source_executions={} \
         minimum_dynamic_event_time_lo={:?} export_source_executions={} \
         export_partitions_reused={} export_partitions_written={}",
        metrics.global_plans,
        metrics.non_incremental_plans,
        metrics.dynamic_source_executions,
        metrics.bounded_dynamic_source_executions,
        metrics.minimum_dynamic_event_time_lo,
        metrics.export_source_executions,
        metrics.export_partitions_reused,
        metrics.export_partitions_written,
    );

    Ok(exports)
}

/// Resolve configured data-explorer datasets against the export stages.
///
/// Each `SiteConfig.explore.datasets` entry names an export stage; this
/// flattens that stage's files across all `$0` keys and pairs them with the
/// stage's unioned column names so the explorer can register the dataset and
/// show its schema without a DESCRIBE round-trip. Datasets whose `export`
/// stage produced no files are skipped (empty datasets are not useful).
fn resolve_explore_datasets(
    config: &SiteConfig,
    exports: &BTreeMap<String, ExportContext>,
) -> Vec<shortcodes::ResolvedExploreDataset> {
    let Some(explore) = &config.explore else {
        return vec![];
    };
    let mut resolved = Vec::new();
    for ds in &explore.datasets {
        let Some(ctx) = exports.get(&ds.export) else {
            warn!(
                "explore dataset '{}' references unknown export stage '{}'; skipping",
                ds.table, ds.export
            );
            continue;
        };
        let files: Vec<shortcodes::ExportedFile> = ctx.by_key.values().flatten().cloned().collect();
        if files.is_empty() {
            continue;
        }
        resolved.push(shortcodes::ResolvedExploreDataset {
            table: ds.table.clone(),
            label: ds.label.clone(),
            files,
            columns: ctx.columns.clone(),
        });
    }
    resolved
}

fn check_export_result(
    stage: &crate::config::ExportStage,
    source: &str,
    files: &[(Vec<String>, provider::export::ExportOutput)],
) -> Result<(), FactoryError> {
    sprintr::attributes! {
        /// Matched source for which a required export produced no files
        export_source: str = "watertown.sitegen.export_source";
    }
    if files.is_empty() && !stage.allow_empty {
        return Err(sprintr::reason!(
            "Other: No files were exported for: {}",
            export_source = source
        )
        .into());
    }
    Ok(())
}

/// Export via format-provider URL pattern (e.g., `jsonlogs:///path/*.jsonl`).
///
/// Uses the provider API to expand the pattern, create table providers
/// through the format provider registry, and export each matched file
/// as Hive-partitioned Parquet.
async fn run_format_provider_export(
    stage: &crate::config::ExportStage,
    root: &tinyfs::WD,
    provider_ctx: &tinyfs::ProviderContext,
    data_dir: &std::path::Path,
    config: &SiteConfig,
) -> Result<(BTreeMap<String, Vec<shortcodes::ExportedFile>>, Vec<String>), FactoryError> {
    let fs = provider_ctx.filesystem();
    let provider = provider::Provider::with_context(Arc::new(fs), Arc::new(provider_ctx.clone()))
        .with_root(root.clone());

    // Use UrlPatternMatcher to expand the pattern and get matched files
    let matcher = provider::UrlPatternMatcher::new(provider);
    let matched_files = match matcher.match_pattern(&stage.pattern, provider_ctx).await {
        Ok(files) => files,
        Err(e @ provider::Error::NoFilesMatched(_)) => {
            // No matches is not fatal for log exports (logs may not exist yet)
            warn!(
                "Export stage '{}': pattern '{}' matched no files: {}",
                stage.name, stage.pattern, e
            );
            return Ok((BTreeMap::new(), vec![]));
        }
        Err(e) => {
            return Err(tinyfs::Error::Other(format!("export '{}': {e}", stage.name)).into());
        }
    };

    info!(
        "Export stage '{}': {} matches for '{}'",
        stage.name,
        matched_files.len(),
        stage.pattern,
    );

    let ctx = &provider_ctx.datafusion_session;
    let url = provider::Url::parse(&stage.pattern).map_err(|e| {
        tinyfs::Error::Other(format!("Invalid URL pattern '{}': {}", stage.pattern, e))
    })?;
    let scheme = url.scheme();
    let timestamp_column = &stage.timestamp_column;

    // For format-provider exports: skip temporal partitioning.
    // Raw log data (all-Utf8 columns) needs casting before date_part works.
    // Export as a single parquet file per source file.
    let temporal_parts: Vec<String> = vec![];

    let mut by_key: BTreeMap<String, Vec<shortcodes::ExportedFile>> = BTreeMap::new();
    let mut columns: std::collections::BTreeSet<String> = std::collections::BTreeSet::new();
    let mut journal_schema = None::<datafusion::arrow::datatypes::Schema>;
    let base = config.site.base_url.trim_end_matches('/');

    for matched in &matched_files {
        let path_str = matched.path().to_string_lossy().to_string();
        let key = matched.captures.first().cloned().unwrap_or_default();
        let started = Instant::now();
        let before = provider_ctx.plan_visibility_metrics();

        let rel = series_path_to_data_rel(&path_str);
        let export_dir = data_dir.join(&rel);

        // Create table provider via format provider
        let file_url_str = url.with_path(&path_str).to_string();
        let table_provider = matcher
            .provider()
            .create_table_provider(&file_url_str, ctx)
            .await
            .map_err(|e| {
                tinyfs::Error::Other(format!(
                    "Failed to create table provider for '{}': {}",
                    file_url_str, e
                ))
            })?;

        if scheme == "hledger" {
            let current = table_provider.schema().as_ref().clone();
            let schemas = match journal_schema.take() {
                Some(previous) => vec![previous, current],
                None => vec![current],
            };
            journal_schema = Some(
                datafusion::arrow::datatypes::Schema::try_merge(schemas).map_err(|e| {
                    tinyfs::Error::Other(format!(
                        "Incompatible journal annotation schemas in export '{}': {e}",
                        stage.name
                    ))
                })?,
            );
        }

        let (export_outputs, schema) = provider::export::export_table_provider_to_parquet(
            table_provider,
            &path_str,
            &export_dir,
            &temporal_parts,
            &matched.captures,
            data_dir,
            provider_ctx,
            timestamp_column,
            None,
        )
        .await
        .map_other_context(format!("export '{}'", path_str))?;
        check_export_result(stage, &path_str, &export_outputs)?;

        for field in &schema.fields {
            columns.insert(field.name.clone());
        }

        for (_caps, export_output) in &export_outputs {
            let mut temporal = BTreeMap::new();
            for component in export_output.file.components() {
                let s = component.as_os_str().to_string_lossy();
                if let Some((k, v)) = s.split_once('=')
                    && temporal_parts.contains(&k.to_string())
                {
                    temporal.insert(k.to_string(), v.to_string());
                }
            }

            by_key
                .entry(key.clone())
                .or_default()
                .push(shortcodes::ExportedFile {
                    path: path_str.clone(),
                    file: format!("{}/data/{}", base, export_output.file.to_string_lossy()),
                    captures: matched.captures.clone(),
                    temporal,
                    start_time: export_output.start_time.unwrap_or(0),
                    end_time: export_output.end_time.unwrap_or(0),
                });
        }

        info!(
            "  {} -> {} partitioned files ({:?})",
            path_str,
            export_outputs.len(),
            temporal_parts,
        );
        log_export_work(
            "source",
            &stage.name,
            Some(&path_str),
            started,
            before,
            provider_ctx.plan_visibility_metrics(),
        );
    }

    Ok((by_key, columns.into_iter().collect()))
}

/// Run the pond status grid queries (when `SiteConfig.status_grid` is
/// set), producing one `PondStatus` per matching journal `.jsonl` file.
///
/// Returns `Ok(None)` when the feature isn't configured -- the
/// shortcode renders nothing in that case.  An empty `Vec` means the
/// feature *is* configured but discovery turned up zero files
/// (e.g. journal-ingest hasn't run yet); the shortcode renders an
/// empty-state.  A failed discovery or unit query fails the build, so
/// the grid never omits a unit it could not read.
async fn run_status_grid_queries(
    config: &SiteConfig,
    root: &tinyfs::WD,
    provider_ctx: &tinyfs::ProviderContext,
) -> Result<Option<Vec<PondStatus>>, tinyfs::Error> {
    let Some(grid_cfg) = &config.status_grid else {
        return Ok(None);
    };

    let pattern_url = provider::Url::parse(&grid_cfg.journal_pattern).map_err(|e| {
        tinyfs::Error::Other(format!(
            "status_grid: invalid journal_pattern '{}': {}",
            grid_cfg.journal_pattern, e
        ))
    })?;
    let path_pattern = pattern_url.path().to_string();

    // Narrow the canonical journal wildcard with unit_globs before TinyFS
    // loads matching child nodes. A selfmon journal directory can contain
    // thousands of unrelated unit files; collecting `*.jsonl` first and
    // filtering afterward pays to reconstruct every one of them.
    let unit_globs: Vec<&str> = grid_cfg.unit_globs.iter().map(String::as_str).collect();
    let narrowed_patterns = status_grid_discovery_patterns(&path_pattern, &unit_globs);
    let discovery_started = Instant::now();
    let matches = if let Some(patterns) = &narrowed_patterns {
        let mut unique = BTreeMap::new();
        for pattern in patterns {
            for source in provider::sources::named_tables(root, &pattern_url, Some(pattern)).await?
            {
                _ = unique.insert(source.matched.clone(), source);
            }
        }
        unique.into_values().collect()
    } else {
        provider::sources::named_tables(root, &pattern_url, None).await?
    };
    info!(
        "Sitegen status-grid discovery summary: pattern={:?} mode={} \
         discovery_patterns={} matches={} elapsed_s={:.3}",
        path_pattern,
        if narrowed_patterns.is_some() {
            "unit-globs"
        } else {
            "generic"
        },
        narrowed_patterns.as_ref().map_or(1, Vec::len),
        matches.len(),
        discovery_started.elapsed().as_secs_f64(),
    );

    // Filter basenames against unit_globs (simple `*` wildcard).
    let matches_unit = |unit: &str| -> bool {
        if unit_globs.is_empty() {
            return true;
        }
        unit_globs.iter().any(|g| simple_glob_match(g, unit))
    };

    let fs = provider_ctx.filesystem();
    // Format-provider URLs (jsonlogs://) only need a root-bound
    // Provider; builtin schemes (series://) require a full
    // ProviderContext.  We build both: `journal_provider` for the
    // jsonlogs:// per-unit journal lookup, and `perf_provider` for
    // the series:// per-pond perf-series lookup when configured.
    let journal_provider = provider::Provider::new(Arc::new(fs.clone())).with_root(root.clone());
    let journal_matcher = provider::UrlPatternMatcher::new(journal_provider);
    let perf_provider =
        provider::Provider::with_context(Arc::new(fs), Arc::new(provider_ctx.clone()))
            .with_root(root.clone());
    let ctx = &provider_ctx.datafusion_session;
    let tail_lines = grid_cfg.tail_lines;
    let perf_pattern = grid_cfg.perf_pattern.as_deref();
    let now_us = chrono::Utc::now().timestamp_micros();

    // Event-time lower bound (epoch µs) for the journal series read: prune
    // versions whose newest event predates `now - hot_window` so per-render
    // memory stays bounded regardless of retained history. A malformed
    // configured duration is a hard error.
    let hot_window_us = grid_cfg.hot_window_secs()? * 1_000_000;
    let window_bounds = tinyfs::SeriesReadBounds::from_event_time_lo(now_us - hot_window_us);

    let mut statuses: Vec<PondStatus> = Vec::new();

    for source in &matches {
        let basename = source
            .matched
            .file_name()
            .and_then(|name| name.to_str())
            .ok_or_else(|| {
                tinyfs::Error::Other(format!(
                    "status_grid: invalid journal filename '{}'",
                    source.matched.display()
                ))
            })?;
        let unit = basename.trim_end_matches(".jsonl").to_string();
        if !matches_unit(&unit) {
            continue;
        }

        let path_str = source.matched.to_string_lossy();
        let file_url = pattern_url.with_path(&path_str).to_string();
        // Per-file unique table name so concurrent registrations don't collide
        // and stale registrations don't leak through.
        let table_name = status_table_name(&unit);

        // With a filesystem cache available, maintain a durable per-unit summary
        // via a version watermark (bounded per-build scan, correct for fields
        // older than the hot window). Without a cache (e.g. memory ponds/tests),
        // fall back to the bounded hot-window read.
        let status_res = if let Some(cache_dir) = provider_ctx.cache_dir() {
            maintain_unit_summary(
                &journal_matcher,
                ctx,
                root,
                cache_dir,
                &file_url,
                &path_str,
                &unit,
                &table_name,
                tail_lines,
                now_us,
                hot_window_us,
            )
            .await
        } else {
            render_unit_windowed(
                &journal_matcher,
                ctx,
                &file_url,
                &unit,
                &table_name,
                window_bounds,
                tail_lines,
            )
            .await
        };
        let mut status = status_res
            .map_err(|e| tinyfs::Error::Other(format!("status_grid: unit '{unit}' failed: {e}")))?;

        // Enrich with perf-series data when configured.  Failures are
        // logged at warn level and leave the perf fields as None,
        // which in turn keeps `health` at Unknown -- the page still
        // renders, the card just lacks a colour.
        if let Some(pattern) = perf_pattern
            && let Some(pond_name) = extract_pond_name(&unit)
        {
            let perf_url = pattern.replace("{pond}", pond_name);
            populate_perf_fields(&perf_provider, ctx, &perf_url, window_bounds, &mut status).await;
        }

        status.health = classify(
            now_us,
            status.last_ok_us,
            status.last_err_us,
            status.timer_active,
            status.timer_interval_s,
            status.run_wall_s,
        );

        statuses.push(status);
    }

    statuses.sort_by(|a, b| a.unit.cmp(&b.unit));
    Ok(Some(statuses))
}

/// Per-unit journal table name, sanitized to a valid SQL identifier.
fn status_table_name(unit: &str) -> String {
    format!(
        "status_grid_{}",
        unit.replace(
            [
                '@', '.', '-', ':', '/', '\\', ' ', '+', '=', ',', ';', '(', ')',
            ],
            "_"
        )
    )
}

/// Create a bounded journal `TableProvider` for `file_url` and register it under
/// `table_name` in `ctx`.
async fn register_bounded_journal<'a>(
    journal_matcher: &provider::UrlPatternMatcher,
    ctx: &'a datafusion::prelude::SessionContext,
    file_url: &str,
    table_name: &str,
    bounds: tinyfs::SeriesReadBounds,
) -> Result<provider::TemporaryTable<'a>, tinyfs::Error> {
    let tp = journal_matcher
        .provider()
        .create_table_provider_bounded(file_url, ctx, bounds)
        .await
        .map_err(|e| {
            tinyfs::Error::Other(format!("create_table_provider('{}'): {}", file_url, e))
        })?;
    provider::TemporaryTable::register(ctx, table_name, tp)
        .map_other_context(format!("register_table('{table_name}')"))
}

/// Fallback render path (no filesystem cache): read the bounded hot window and
/// build the card directly from that scan. Correct for fields within the
/// window; used for memory ponds / tests where no durable summary is possible.
async fn render_unit_windowed(
    journal_matcher: &provider::UrlPatternMatcher,
    ctx: &datafusion::prelude::SessionContext,
    file_url: &str,
    unit: &str,
    table_name: &str,
    window_bounds: tinyfs::SeriesReadBounds,
    tail_lines: usize,
) -> Result<PondStatus, tinyfs::Error> {
    let registration =
        register_bounded_journal(journal_matcher, ctx, file_url, table_name, window_bounds).await?;
    let status = query_pond_status(ctx, table_name, unit, tail_lines).await;
    registration.finish_with(status, tinyfs::Error::Other)
}

/// Maintain the durable per-unit summary via a version watermark, then render
/// the card from it.
///
/// - First run (`processed_version == 0`): a one-time backfill bounded by the
///   hot window keeps memory bounded on the initial seed.
/// - Steady state: fold only versions strictly above the watermark (one or a
///   few per build), so the per-build scan is bounded while the summary keeps
///   fields older than the window (a unit silent since an error keeps its card).
#[allow(clippy::too_many_arguments)]
async fn maintain_unit_summary(
    journal_matcher: &provider::UrlPatternMatcher,
    ctx: &datafusion::prelude::SessionContext,
    root: &tinyfs::WD,
    cache_dir: &std::path::Path,
    file_url: &str,
    path_str: &str,
    unit: &str,
    table_name: &str,
    tail_lines: usize,
    now_us: i64,
    hot_window_us: i64,
) -> Result<PondStatus, tinyfs::Error> {
    let versions = root
        .list_file_versions(path_str)
        .await
        .map_err(|e| tinyfs::Error::Other(format!("list_file_versions('{}'): {}", path_str, e)))?;
    let max_version = versions.iter().map(|v| v.version).max().unwrap_or(0);

    let prior = match status_summary::load(cache_dir, unit) {
        Ok(Some(s)) => s,
        Ok(None) => status_summary::UnitSummary::default(),
        Err(e) => {
            // Corrupt sidecar: re-seed rather than break the dashboard.
            warn!("status_grid: {} (re-seeding from backfill)", e);
            status_summary::UnitSummary::default()
        }
    };

    if max_version <= prior.processed_version {
        // No new versions since the last fold -- render from the durable summary.
        return Ok(summary_to_pond_status(&prior, unit));
    }

    let bounds = if prior.processed_version == 0 {
        // One-time backfill: bound the seed read by the hot window so the initial
        // O(N) build doesn't materialize all of history at once.
        tinyfs::SeriesReadBounds::from_event_time_lo(now_us - hot_window_us)
    } else {
        // Steady state: only versions the summary hasn't seen yet.
        tinyfs::SeriesReadBounds::from_version_gt(prior.processed_version as i64)
    };

    let registration =
        register_bounded_journal(journal_matcher, ctx, file_url, table_name, bounds).await?;
    let fold = fold_unit_versions(ctx, table_name, tail_lines).await;
    let fold = registration.finish_with(fold, tinyfs::Error::Other)?;

    let merged = status_summary::merge(prior, fold, max_version, tail_lines);
    if let Err(e) = status_summary::save(cache_dir, unit, &merged) {
        warn!("status_grid: save summary for '{}' failed: {}", unit, e);
    }
    Ok(summary_to_pond_status(&merged, unit))
}

/// Build a `PondStatus` (journal-derived fields only; perf/health filled by the
/// caller) from a durable summary.
fn summary_to_pond_status(summary: &status_summary::UnitSummary, unit: &str) -> PondStatus {
    let peak_rss_bytes = summary
        .last_peak_msg
        .as_deref()
        .and_then(parse_peak_memory_bytes);
    // Summary tail is newest-first; the card renders oldest -> newest.
    let mut tail = summary.tail.clone();
    tail.sort_by_key(|a| a.ts_us);
    let tail_messages = tail.into_iter().map(|t| t.msg).collect();

    PondStatus {
        unit: unit.to_string(),
        last_seen_us: summary.last_seen_us,
        last_ok_us: summary.last_ok_us,
        last_ok_msg: summary.last_ok_msg.clone(),
        last_err_us: summary.last_err_us,
        last_err_msg: summary.last_err_msg.clone(),
        peak_rss_bytes,
        tail_messages,
        timer_active: None,
        last_run_seconds_ago: None,
        timer_interval_s: None,
        run_wall_s: None,
        health: Health::Unknown,
    }
}

/// Extract the bare pond name (the `{pond}` placeholder substitution)
/// from a systemd unit basename.  Strips the systemd template prefixes
/// `user-pond-selfmon@` and `user-pond@`, then the `.service` suffix.
/// Returns `None` for any unit that doesn't match the expected shape
/// -- the caller leaves `Health::Unknown` rather than guessing.
fn extract_pond_name(unit: &str) -> Option<&str> {
    let stripped = unit
        .strip_prefix("user-pond-selfmon@")
        .or_else(|| unit.strip_prefix("user-pond@"))
        .or_else(|| unit.strip_prefix("pond-selfmon@"))
        .or_else(|| unit.strip_prefix("pond@"))?;
    Some(stripped.strip_suffix(".service").unwrap_or(stripped))
}

/// Look up the per-pond perf series and fill in `timer_active`,
/// `last_run_seconds_ago`, `timer_interval_s`, and `run_wall_s` on `status`. All
/// failures are warned and swallowed; missing perf data is not a
/// build error.  Registers the table under a per-unit name so
/// concurrent invocations don't collide.
async fn populate_perf_fields(
    perf_provider: &provider::Provider,
    ctx: &datafusion::prelude::SessionContext,
    perf_url: &str,
    bounds: tinyfs::SeriesReadBounds,
    status: &mut PondStatus,
) {
    let table_provider = match perf_provider
        .create_table_provider_bounded(perf_url, ctx, bounds)
        .await
    {
        Ok(tp) => tp,
        Err(e) => {
            warn!(
                "status_grid: perf provider for '{}' failed: {}",
                perf_url, e
            );
            return;
        }
    };

    let perf_table = format!(
        "status_grid_perf_{}",
        status.unit.replace(
            [
                '@', '.', '-', ':', '/', '\\', ' ', '+', '=', ',', ';', '(', ')',
            ],
            "_"
        )
    );
    if let Err(e) =
        populate_perf_fields_from_provider(ctx, table_provider, &perf_table, status).await
    {
        warn!("status_grid: perf query for '{}' failed: {}", perf_url, e);
    }
}

async fn populate_perf_fields_from_provider(
    ctx: &datafusion::prelude::SessionContext,
    table_provider: Arc<dyn datafusion::catalog::TableProvider>,
    perf_table: &str,
    status: &mut PondStatus,
) -> Result<(), tinyfs::Error> {
    use datafusion::arrow::array::{Array, Int64Array};

    // `run.wall_s` was added after the established liveness columns. Older
    // series omit it entirely, so project a typed NULL in the same query rather
    // than paying for a second latest-row scan or losing the other fields.
    let run_wall = if table_provider
        .schema()
        .field_with_name("run.wall_s")
        .is_ok()
    {
        "\"run.wall_s\""
    } else {
        "CAST(NULL AS BIGINT)"
    };
    let registration = provider::TemporaryTable::register(ctx, perf_table, table_provider)
        .map_err(|e| {
            tinyfs::Error::Other(format!(
                "status_grid perf register_table('{}'): {}",
                perf_table, e
            ))
        })?;

    let sql = format!(
        "SELECT \"timer.active\" AS timer_active, \
                \"last_run.seconds_ago\" AS last_run_seconds_ago, \
                \"timer.interval_s\" AS timer_interval_s, \
                {run_wall} AS run_wall_s \
         FROM {perf_table} \
         ORDER BY timestamp DESC LIMIT 1"
    );
    let result = async {
        let df = ctx.sql(&sql).await?;
        df.collect().await
    }
    .await;
    let batches = registration.finish_with(
        result.map_other_context("status_grid perf latest-row query"),
        tinyfs::Error::Other,
    )?;
    let scalar_i64 =
        |batches: &[datafusion::arrow::array::RecordBatch], col: usize| -> Option<i64> {
            batches.iter().find_map(|b| {
                if b.num_rows() == 0 {
                    return None;
                }
                let arr = b.column(col).as_any().downcast_ref::<Int64Array>()?;
                if arr.is_null(0) {
                    None
                } else {
                    Some(arr.value(0))
                }
            })
        };

    let get_i64 = |col: usize| -> Option<i64> { scalar_i64(&batches, col) };

    if let Some(v) = get_i64(0) {
        status.timer_active = Some(v != 0);
    }
    status.last_run_seconds_ago = get_i64(1);
    status.timer_interval_s = get_i64(2).filter(|&v| v > 0);
    status.run_wall_s = get_i64(3).filter(|&v| v > 0);
    Ok(())
}

/// Run the per-unit DataFusion queries for the status grid.
///
/// `table_name` must already be registered in `ctx` as the journal
/// table for this unit (single-file `jsonlogs://` provider).  The
/// table schema has all-Utf8 columns including `__REALTIME_TIMESTAMP`
/// (microseconds since epoch as a string) and `MESSAGE`.
async fn query_pond_status(
    ctx: &datafusion::prelude::SessionContext,
    table_name: &str,
    unit: &str,
    tail_lines: usize,
) -> Result<PondStatus, tinyfs::Error> {
    use datafusion::arrow::array::{Array, Int64Array, StringArray};

    let to_err = |e: datafusion::error::DataFusionError, q: &str| -> tinyfs::Error {
        tinyfs::Error::Other(format!("status_grid sql ({}): {}", q, e))
    };

    // Combined status query.  We extract:
    //   * last_seen_us       -- MAX(ts) overall
    //   * last_ok_us/msg     -- last `Run summary ... outcome=ok` line
    //   * last_err_us/msg    -- last `Run summary ... outcome=err` line
    //   * last_peak_msg      -- last `Peak memory usage: ...` line
    //
    // The earlier `Started %` / `Stopped %` / `Failed %` patterns came
    // from systemd itself and are emitted under `_SYSTEMD_UNIT=init.scope`
    // (not the unit's own journal), so they never appeared in a
    // per-unit `.jsonl` and the fields were always blank.  The
    // `Run summary` line is emitted by pond on every run and is the
    // authoritative outcome marker.
    //
    // Each `_msg` column is paired to the SAME row as its matching max
    // timestamp via `first_value(... ORDER BY ts DESC)`.  A prior version
    // took `MAX(MESSAGE)` independently of `MAX(ts)`, which returned the
    // lexicographically-greatest message rather than the message of the
    // most-recent matching line -- so a card could show an old/ wrong
    // summary.  `NULLS LAST` on the DESC ordering keeps the non-matching
    // rows (NULL sort key) after the real ones, so `first_value` lands on
    // the newest matching row; when no rows match, the column is NULL.
    let status_sql = format!(
        "SELECT \
            MAX(ts) AS last_seen, \
            MAX(CASE WHEN MESSAGE LIKE '%Run summary %outcome=ok%' THEN ts END) AS last_ok_us, \
            first_value(CASE WHEN MESSAGE LIKE '%Run summary %outcome=ok%' THEN MESSAGE END \
                ORDER BY CASE WHEN MESSAGE LIKE '%Run summary %outcome=ok%' THEN ts END DESC NULLS LAST) AS last_ok_msg, \
            MAX(CASE WHEN MESSAGE LIKE '%Run summary %outcome=err%' THEN ts END) AS last_err_us, \
            first_value(CASE WHEN MESSAGE LIKE '%Run summary %outcome=err%' THEN MESSAGE END \
                ORDER BY CASE WHEN MESSAGE LIKE '%Run summary %outcome=err%' THEN ts END DESC NULLS LAST) AS last_err_msg, \
            first_value(CASE WHEN MESSAGE LIKE '%Peak memory usage:%' THEN MESSAGE END \
                ORDER BY CASE WHEN MESSAGE LIKE '%Peak memory usage:%' THEN ts END DESC NULLS LAST) AS last_peak_msg \
         FROM (SELECT CAST(\"__REALTIME_TIMESTAMP\" AS BIGINT) AS ts, \"MESSAGE\" AS MESSAGE FROM {}) t",
        table_name
    );

    let df = ctx
        .sql(&status_sql)
        .await
        .map_err(|e| to_err(e, "status"))?;
    let batches = df.collect().await.map_err(|e| to_err(e, "status"))?;

    let get_i64 =
        |batches: &[datafusion::arrow::record_batch::RecordBatch], col: usize| -> Option<i64> {
            batches.iter().find_map(|b| {
                if b.num_rows() == 0 {
                    return None;
                }
                let arr = b.column(col).as_any().downcast_ref::<Int64Array>()?;
                if arr.is_null(0) {
                    None
                } else {
                    Some(arr.value(0))
                }
            })
        };
    let get_str =
        |batches: &[datafusion::arrow::record_batch::RecordBatch], col: usize| -> Option<String> {
            batches.iter().find_map(|b| {
                if b.num_rows() == 0 {
                    return None;
                }
                let arr = b.column(col).as_any().downcast_ref::<StringArray>()?;
                if arr.is_null(0) {
                    None
                } else {
                    Some(arr.value(0).to_string())
                }
            })
        };

    let last_seen_us = get_i64(&batches, 0);
    let last_ok_us = get_i64(&batches, 1);
    let last_ok_msg = get_str(&batches, 2);
    let last_err_us = get_i64(&batches, 3);
    let last_err_msg = get_str(&batches, 4);
    let last_peak_msg = get_str(&batches, 5);
    let peak_rss_bytes = last_peak_msg.as_deref().and_then(parse_peak_memory_bytes);

    // Tail query: most recent N messages, oldest -> newest in display.
    //
    // Filter out the verbose memory-profile diagnostic that pond emits
    // on every run -- lines like `=== Large Allocations ...`,
    // `=== Total: N large allocations ===`, and `  #N: NN.NN MB @ 0x...`.
    // These crowd out the meaningful Run summary / error lines and make
    // every healthy pond look like it's crashing.
    let tail_sql = format!(
        "SELECT MESSAGE FROM (\
            SELECT CAST(\"__REALTIME_TIMESTAMP\" AS BIGINT) AS ts, \"MESSAGE\" AS MESSAGE FROM {} \
            WHERE \"MESSAGE\" NOT LIKE '=== Large Allocations%' \
              AND \"MESSAGE\" NOT LIKE '=== Total:%large allocations%' \
              AND \"MESSAGE\" NOT LIKE '  #%MB @ 0x%' \
            ORDER BY ts DESC LIMIT {}\
         ) t ORDER BY ts ASC",
        table_name, tail_lines
    );
    let df = ctx.sql(&tail_sql).await.map_err(|e| to_err(e, "tail"))?;
    let batches = df.collect().await.map_err(|e| to_err(e, "tail"))?;
    let mut tail_messages: Vec<String> = Vec::new();
    for b in &batches {
        if b.num_columns() == 0 {
            continue;
        }
        if let Some(arr) = b.column(0).as_any().downcast_ref::<StringArray>() {
            for i in 0..arr.len() {
                if !arr.is_null(i) {
                    tail_messages.push(arr.value(i).to_string());
                }
            }
        }
    }

    Ok(PondStatus {
        unit: unit.to_string(),
        last_seen_us,
        last_ok_us,
        last_ok_msg,
        last_err_us,
        last_err_msg,
        peak_rss_bytes,
        tail_messages,
        timer_active: None,
        last_run_seconds_ago: None,
        timer_interval_s: None,
        run_wall_s: None,
        health: Health::Unknown,
    })
}

/// Fold the currently-registered journal table (already bounded to the versions
/// above the watermark, or the backfill window) into a
/// [`status_summary::FoldResult`].
///
/// Mirrors [`query_pond_status`] but returns the peak timestamp and per-line
/// tail timestamps so successive folds can be merged across build boundaries.
async fn fold_unit_versions(
    ctx: &datafusion::prelude::SessionContext,
    table_name: &str,
    tail_lines: usize,
) -> Result<status_summary::FoldResult, tinyfs::Error> {
    use datafusion::arrow::array::{Array, Int64Array, StringArray};

    let to_err = |e: datafusion::error::DataFusionError, q: &str| -> tinyfs::Error {
        tinyfs::Error::Other(format!("status_grid fold sql ({}): {}", q, e))
    };

    // Same pairing logic as query_pond_status, plus last_peak_us so folds merge
    // by timestamp.
    let status_sql = format!(
        "SELECT \
            MAX(ts) AS last_seen, \
            MAX(CASE WHEN MESSAGE LIKE '%Run summary %outcome=ok%' THEN ts END) AS last_ok_us, \
            first_value(CASE WHEN MESSAGE LIKE '%Run summary %outcome=ok%' THEN MESSAGE END \
                ORDER BY CASE WHEN MESSAGE LIKE '%Run summary %outcome=ok%' THEN ts END DESC NULLS LAST) AS last_ok_msg, \
            MAX(CASE WHEN MESSAGE LIKE '%Run summary %outcome=err%' THEN ts END) AS last_err_us, \
            first_value(CASE WHEN MESSAGE LIKE '%Run summary %outcome=err%' THEN MESSAGE END \
                ORDER BY CASE WHEN MESSAGE LIKE '%Run summary %outcome=err%' THEN ts END DESC NULLS LAST) AS last_err_msg, \
            MAX(CASE WHEN MESSAGE LIKE '%Peak memory usage:%' THEN ts END) AS last_peak_us, \
            first_value(CASE WHEN MESSAGE LIKE '%Peak memory usage:%' THEN MESSAGE END \
                ORDER BY CASE WHEN MESSAGE LIKE '%Peak memory usage:%' THEN ts END DESC NULLS LAST) AS last_peak_msg \
         FROM (SELECT CAST(\"__REALTIME_TIMESTAMP\" AS BIGINT) AS ts, \"MESSAGE\" AS MESSAGE FROM {}) t",
        table_name
    );

    let df = ctx
        .sql(&status_sql)
        .await
        .map_err(|e| to_err(e, "status"))?;
    let batches = df.collect().await.map_err(|e| to_err(e, "status"))?;

    let get_i64 = |col: usize| -> Option<i64> {
        batches.iter().find_map(|b| {
            if b.num_rows() == 0 {
                return None;
            }
            let arr = b.column(col).as_any().downcast_ref::<Int64Array>()?;
            if arr.is_null(0) {
                None
            } else {
                Some(arr.value(0))
            }
        })
    };
    let get_str = |col: usize| -> Option<String> {
        batches.iter().find_map(|b| {
            if b.num_rows() == 0 {
                return None;
            }
            let arr = b.column(col).as_any().downcast_ref::<StringArray>()?;
            if arr.is_null(0) {
                None
            } else {
                Some(arr.value(0).to_string())
            }
        })
    };

    // Tail query: newest N (ts, MESSAGE), newest-first, excluding the verbose
    // memory-profile diagnostic lines (see query_pond_status).
    let tail_sql = format!(
        "SELECT ts, MESSAGE FROM (\
            SELECT CAST(\"__REALTIME_TIMESTAMP\" AS BIGINT) AS ts, \"MESSAGE\" AS MESSAGE FROM {} \
            WHERE \"MESSAGE\" NOT LIKE '=== Large Allocations%' \
              AND \"MESSAGE\" NOT LIKE '=== Total:%large allocations%' \
              AND \"MESSAGE\" NOT LIKE '  #%MB @ 0x%' \
            ORDER BY ts DESC LIMIT {}\
         ) t ORDER BY ts DESC",
        table_name, tail_lines
    );
    let df = ctx.sql(&tail_sql).await.map_err(|e| to_err(e, "tail"))?;
    let tail_batches = df.collect().await.map_err(|e| to_err(e, "tail"))?;
    let mut tail: Vec<status_summary::TailLine> = Vec::new();
    for b in &tail_batches {
        if b.num_columns() < 2 {
            continue;
        }
        let ts_arr = b.column(0).as_any().downcast_ref::<Int64Array>();
        let msg_arr = b.column(1).as_any().downcast_ref::<StringArray>();
        if let (Some(ts_arr), Some(msg_arr)) = (ts_arr, msg_arr) {
            for i in 0..b.num_rows() {
                if !ts_arr.is_null(i) && !msg_arr.is_null(i) {
                    tail.push(status_summary::TailLine {
                        ts_us: ts_arr.value(i),
                        msg: msg_arr.value(i).to_string(),
                    });
                }
            }
        }
    }

    Ok(status_summary::FoldResult {
        last_seen_us: get_i64(0),
        last_ok_us: get_i64(1),
        last_ok_msg: get_str(2),
        last_err_us: get_i64(3),
        last_err_msg: get_str(4),
        last_peak_us: get_i64(5),
        last_peak_msg: get_str(6),
        tail,
    })
}

/// Parse "Peak memory usage: 12.34 MB" / "Peak memory usage: 1.5 GB"
/// (and KB/B variants) into a byte count.  Returns `None` for any
/// unrecognized shape -- callers fall back to "unknown" in the UI.
fn parse_peak_memory_bytes(msg: &str) -> Option<u64> {
    let rest = msg.strip_prefix("Peak memory usage:")?.trim();
    let mut it = rest.split_whitespace();
    let num_str = it.next()?;
    let unit = it.next().unwrap_or("B");
    let num: f64 = num_str.parse().ok()?;
    let mult: f64 = match unit.to_ascii_uppercase().as_str() {
        "B" | "BYTES" => 1.0,
        "K" | "KB" | "KIB" => 1024.0,
        "M" | "MB" | "MIB" => 1024.0 * 1024.0,
        "G" | "GB" | "GIB" => 1024.0 * 1024.0 * 1024.0,
        "T" | "TB" | "TIB" => 1024.0_f64.powi(4),
        _ => return None,
    };
    let bytes = (num * mult).round();
    if bytes.is_finite() && bytes >= 0.0 {
        Some(bytes as u64)
    } else {
        None
    }
}

/// Minimal shell-style glob matcher (supports `*` only) used to filter
/// journal basenames against `status_grid.unit_globs`.  Sufficient for
/// systemd template-unit names like `user-pond@*.service`; we
/// intentionally avoid pulling in a full glob crate just for this.
fn simple_glob_match(pattern: &str, s: &str) -> bool {
    // Iterative two-pointer scan with backtracking on `*`.
    let p = pattern.as_bytes();
    let t = s.as_bytes();
    let (mut pi, mut ti) = (0usize, 0usize);
    let (mut star, mut match_idx): (Option<usize>, usize) = (None, 0);
    while ti < t.len() {
        if pi < p.len() && p[pi] == b'*' {
            star = Some(pi);
            match_idx = ti;
            pi += 1;
        } else if pi < p.len() && p[pi] == t[ti] {
            pi += 1;
            ti += 1;
        } else if let Some(sp) = star {
            pi = sp + 1;
            match_idx += 1;
            ti = match_idx;
        } else {
            return false;
        }
    }
    while pi < p.len() && p[pi] == b'*' {
        pi += 1;
    }
    pi == p.len()
}

/// For the status grid's canonical journal layout, intersect the broad
/// `*.jsonl` filename glob with configured unit globs before node loading.
/// Other layouts retain the generic TinyFS traversal.
fn status_grid_discovery_patterns(path_pattern: &str, unit_globs: &[&str]) -> Option<Vec<PathBuf>> {
    if unit_globs.is_empty() {
        return None;
    }
    let path = Path::new(path_pattern);
    if path.file_name()?.to_str()? != "*.jsonl" {
        return None;
    }
    let parent = path.parent()?;
    let parent_text = parent.to_string_lossy();
    if parent_text.contains(['*', '?', '[', ']'])
        || unit_globs.iter().any(|glob| {
            glob.is_empty() || glob.contains(['/', '\\', '?', '[', ']']) || glob.ends_with(".jsonl")
        })
    {
        return None;
    }
    Some(
        unit_globs
            .iter()
            .map(|glob| parent.join(format!("{glob}.jsonl")))
            .collect(),
    )
}

/// Export queryable pond files (original path: bare glob patterns).
async fn run_queryable_file_export(
    stage: &crate::config::ExportStage,
    root: &tinyfs::WD,
    data_dir: &std::path::Path,
    provider_ctx: &tinyfs::ProviderContext,
    config: &SiteConfig,
) -> Result<(BTreeMap<String, Vec<shortcodes::ExportedFile>>, Vec<String>), FactoryError> {
    let url = provider::Url::from_pond_path(&stage.pattern);
    let matches = provider::sources::named_tables(root, &url, None).await?;
    info!(
        "Export stage '{}': {} matches for '{}'",
        stage.name,
        matches.len(),
        stage.pattern
    );

    let target_points = stage.target_points;
    let display = crate::partitions::DisplayConfig { target_points };

    // Discover resolutions from matches
    let mut resolutions = Vec::new();
    for source in &matches {
        if let Some(res) = crate::partitions::extract_resolution_from_captures(&source.captures)
            && !resolutions.contains(&res)
        {
            resolutions.push(res);
        }
    }

    // Compute per-resolution partition plans
    let partition_plans = if resolutions.is_empty() {
        warn!(
            "Export stage '{}': no resolutions found in captures. \
             Using default temporal partition ['year'].",
            stage.name
        );
        None
    } else {
        // max_width = coarsest_resolution * target_points
        // This is the widest viewport the coarsest resolution will serve.
        let mut max_res_secs = 0u64;
        for res in &resolutions {
            if let Some(secs) = crate::partitions::parse_duration_secs(res) {
                max_res_secs = max_res_secs.max(secs);
            }
        }
        let max_width_secs = max_res_secs * target_points;

        let (partitions, warnings) =
            crate::partitions::compute_partitions(&resolutions, &display, max_width_secs);

        for w in &warnings {
            warn!("Export stage '{}': {}", stage.name, w);
        }

        info!(
            "Export stage '{}': auto-partitioning {} resolutions ({:?})",
            stage.name,
            partitions.len(),
            resolutions,
        );
        for (res, plan) in &partitions {
            info!(
                "  {} -> {:?} (partition ~= {}s, max {} pts/file)",
                res, plan.temporal, plan.partition_width_secs, plan.max_points_per_file
            );
        }

        Some(partitions)
    };

    let mut by_key: BTreeMap<String, Vec<shortcodes::ExportedFile>> = BTreeMap::new();
    let mut columns: std::collections::BTreeSet<String> = std::collections::BTreeSet::new();

    for source in &matches {
        let captures = &source.captures;
        let path_str = source.matched.to_string_lossy().to_string();
        let key = captures.first().cloned().unwrap_or_default();
        let started = Instant::now();
        let before = provider_ctx.plan_visibility_metrics();

        let rel = series_path_to_data_rel(&path_str);
        let export_dir = data_dir.join(&rel);

        // Look up resolution-specific temporal partition
        let temporal_parts: Vec<String> = if let Some(ref partitions) = partition_plans {
            if let Some(res) = crate::partitions::extract_resolution_from_captures(captures) {
                if let Some(plan) = partitions.get(&res) {
                    plan.temporal.clone()
                } else {
                    warn!(
                        "  {} -- resolution '{}' not in partition plan, using ['year']",
                        path_str, res
                    );
                    vec!["year".to_string()]
                }
            } else {
                vec!["year".to_string()]
            }
        } else {
            // No resolutions discovered -- single partition
            vec!["year".to_string()]
        };

        let (export_outputs, schema) = provider::export::export_series_to_parquet(
            root,
            &path_str,
            &export_dir,
            &temporal_parts,
            captures,
            data_dir,
            provider_ctx,
        )
        .await
        .map_err(|e| {
            tinyfs::Error::Other(format!("export_series_to_parquet '{}': {}", path_str, e))
        })?;
        check_export_result(stage, &path_str, &export_outputs)?;

        for field in &schema.fields {
            columns.insert(field.name.clone());
        }

        for (_caps, export_output) in &export_outputs {
            let mut temporal = BTreeMap::new();
            for component in export_output.file.components() {
                let s = component.as_os_str().to_string_lossy();
                if let Some((k, v)) = s.split_once('=')
                    && temporal_parts.contains(&k.to_string())
                {
                    temporal.insert(k.to_string(), v.to_string());
                }
            }

            let base = config.site.base_url.trim_end_matches('/');
            by_key
                .entry(key.clone())
                .or_default()
                .push(shortcodes::ExportedFile {
                    path: path_str.clone(),
                    file: format!("{}/data/{}", base, export_output.file.to_string_lossy()),
                    captures: captures.clone(),
                    temporal,
                    start_time: export_output.start_time.unwrap_or(0),
                    end_time: export_output.end_time.unwrap_or(0),
                });
        }

        info!(
            "  {} -> {} partitioned files ({:?})",
            path_str,
            export_outputs.len(),
            temporal_parts,
        );
        log_export_work(
            "source",
            &stage.name,
            Some(&path_str),
            started,
            before,
            provider_ctx.plan_visibility_metrics(),
        );
    }

    Ok((by_key, columns.into_iter().collect()))
}

/// Run content stages: glob-match markdown data files, parse frontmatter for metadata.
///
/// Each content stage globs for data files in the pond, reads their frontmatter
/// to extract title/weight/slug/hidden, and returns a `ContentContext` with pages
/// sorted by (weight, title).
async fn run_content_stages(
    config: &SiteConfig,
    root: &tinyfs::WD,
) -> Result<BTreeMap<String, ContentContext>, tinyfs::Error> {
    let mut content = BTreeMap::new();

    for stage in &config.content {
        let matches = provider::sources::named_files(root, &stage.pattern).await?;
        info!(
            "Content stage '{}': {} matches for '{}'",
            stage.name,
            matches.len(),
            stage.pattern
        );

        let mut pages = Vec::new();
        for source in &matches {
            let path_str = source.matched.to_string_lossy().to_string();
            let default_slug = if let Some(documentation) = &config.documentation {
                match documentation::content_slug(documentation, &path_str)
                    .map_err(tinyfs::Error::Other)?
                {
                    Some(slug) => slug,
                    None => continue,
                }
            } else {
                slug_from_path(&path_str)
            };

            // Read the file to extract frontmatter
            let data = root.read_file_path_to_vec(&path_str).await.map_err(|e| {
                tinyfs::Error::Other(format!("Cannot read content file '{}': {}", path_str, e))
            })?;
            let text = String::from_utf8(data).map_err(|e| {
                tinyfs::Error::Other(format!("Non-UTF8 content file '{}': {}", path_str, e))
            })?;

            let (fm_yaml, _body) = split_frontmatter(&text);
            let fm: Frontmatter = if fm_yaml.is_empty() {
                Frontmatter {
                    analytics: None,
                    title: slug_from_path(&path_str),
                    layout: default_layout(),
                    weight: default_weight(),
                    slug: None,
                    hidden: false,
                    section: None,
                    date: None,
                    summary: None,
                    image: None,
                }
            } else {
                serde_yaml::from_str(&fm_yaml).map_err(|e| {
                    tinyfs::Error::Other(format!(
                        "Bad frontmatter in content file '{}': {}",
                        path_str, e
                    ))
                })?
            };

            let slug = fm.slug.unwrap_or(default_slug);

            pages.push(ContentPage {
                title: if fm.title.is_empty() {
                    slug.clone()
                } else {
                    fm.title
                },
                slug,
                weight: fm.weight,
                hidden: fm.hidden,
                section: fm.section,
                source_path: path_str,
                date: fm.date,
                summary: fm.summary,
                image: fm.image,
                url_path: String::new(),
            });
        }

        // Sort by (weight, title) for stable ordering
        pages.sort_by(|a, b| a.weight.cmp(&b.weight).then_with(|| a.title.cmp(&b.title)));

        info!(
            "Content stage '{}': {} pages resolved",
            stage.name,
            pages.len()
        );

        content.insert(stage.name.clone(), ContentContext { pages });
    }

    Ok(content)
}

/// Derive a URL slug from a pond path (filename without extension).
///
/// e.g. "/pages/water-system.md" -> "water-system"
fn slug_from_path(path: &str) -> String {
    let filename = path.rsplit('/').next().unwrap_or(path);
    filename
        .strip_suffix(".md")
        .or_else(|| filename.strip_suffix(".markdown"))
        .unwrap_or(filename)
        .to_string()
}

/// Copy static assets to the output directory, preserving path structure.
///
/// Each key in `assets` is a pond path like "/img/photo.jpg". The leading
/// "/" is stripped so the file is written to `output_dir/img/photo.jpg`.
fn copy_static_assets(
    assets: &BTreeMap<String, Vec<u8>>,
    output_dir: &Path,
) -> Result<(), tinyfs::Error> {
    for (path, data) in assets {
        // Strip leading slash to get a relative path
        let rel = path.strip_prefix('/').unwrap_or(path);
        let out_path = output_dir.join(rel);
        if let Some(parent) = out_path.parent() {
            std::fs::create_dir_all(parent).map_other_context(format!("mkdir {:?}", parent))?;
        }
        std::fs::write(&out_path, data).map_other_context(format!("write {:?}", out_path))?;
        debug!("copied static asset: {}", rel);
    }
    Ok(())
}

/// Check output HTML after all sites and assets are written. Missing local
/// images fail the build; retained analytics only warn in quick mode.
fn check_generated_html(
    output_root: &Path,
    base_url: &str,
    quick: bool,
) -> Result<(), tinyfs::Error> {
    let image_src = regex::Regex::new(r#"(?is)<img\b[^>]*?\s+src\s*=\s*["']([^"']+)["']"#).unwrap();
    let mut html_files = Vec::new();
    collect_html_files(output_root, &mut html_files)?;
    html_files.sort();

    let mut missing = Vec::new();
    for html_path in html_files {
        let html = std::fs::read_to_string(&html_path)
            .map_other_context(format!("read generated HTML {:?}", html_path))?;
        if quick && html.contains(r#"data-watertown-analytics="1""#) {
            warn!(
                "Quick build retained analytics instrumentation in {}. Use a fresh output directory for an analytics-free preview.",
                html_path.display()
            );
        }
        for captures in image_src.captures_iter(&html) {
            let src = captures.get(1).unwrap().as_str();
            if is_nonlocal_image_source(src) {
                continue;
            }
            let target = resolve_local_image_path(output_root, &html_path, base_url, src);
            if target.as_ref().is_none_or(|target| !target.is_file()) {
                let page = html_path
                    .strip_prefix(output_root)
                    .unwrap_or(&html_path)
                    .display();
                missing.push(format!("{}: img src=\"{}\"", page, src));
            }
        }
    }

    if missing.is_empty() {
        Ok(())
    } else {
        Err(tinyfs::Error::Other(format!(
            "Generated site contains missing local images:\n  {}",
            missing.join("\n  ")
        )))
    }
}

fn collect_html_files(dir: &Path, files: &mut Vec<PathBuf>) -> Result<(), tinyfs::Error> {
    for entry in
        std::fs::read_dir(dir).map_other_context(format!("read output directory {:?}", dir))?
    {
        let entry = entry.map_other_context(format!("read output directory entry {:?}", dir))?;
        let path = entry.path();
        let file_type = entry
            .file_type()
            .map_other_context(format!("read output file type {:?}", path))?;
        if file_type.is_dir() {
            collect_html_files(&path, files)?;
        } else if file_type.is_file() && path.extension().is_some_and(|ext| ext == "html") {
            files.push(path);
        }
    }
    Ok(())
}

fn resolve_local_image_path(
    output_root: &Path,
    html_path: &Path,
    base_url: &str,
    src: &str,
) -> Option<PathBuf> {
    let src = src.trim();
    let path = src.split(['?', '#']).next().unwrap_or(src);
    if path.is_empty() {
        return None;
    }

    let relative = if path.starts_with('/') {
        let base = base_url.trim_end_matches('/');
        if !base.is_empty() && base != "/" {
            if path == base {
                ""
            } else {
                path.strip_prefix(base)
                    .filter(|suffix| suffix.starts_with('/'))
                    .unwrap_or(path)
                    .trim_start_matches('/')
            }
        } else {
            path.trim_start_matches('/')
        }
    } else {
        let parent = html_path
            .parent()
            .and_then(|parent| parent.strip_prefix(output_root).ok())
            .unwrap_or(Path::new(""));
        return normalize_output_path(output_root, parent.join(path));
    };

    normalize_output_path(output_root, PathBuf::from(relative))
}

fn normalize_output_path(output_root: &Path, relative: PathBuf) -> Option<PathBuf> {
    let mut normalized = PathBuf::new();
    for component in relative.components() {
        match component {
            Component::Normal(part) => normalized.push(part),
            Component::CurDir => {}
            Component::ParentDir => {
                normalized.pop().then_some(())?;
            }
            Component::RootDir | Component::Prefix(_) => return None,
        }
    }
    Some(output_root.join(normalized))
}

fn is_nonlocal_image_source(value: &str) -> bool {
    let value = value.trim();
    value.starts_with("//") || value.starts_with('#') || has_uri_scheme(value)
}

fn has_uri_scheme(value: &str) -> bool {
    let Some(colon) = value.find(':') else {
        return false;
    };
    let scheme = &value[..colon];
    !scheme.is_empty()
        && scheme.chars().enumerate().all(|(index, ch)| {
            ch.is_ascii_alphabetic() || (index > 0 && matches!(ch, '+' | '-' | '.'))
        })
}

/// Write shared build assets (base CSS, JS, vendor) to the output directory.
///
/// These are compiled into the binary via `include_str!` so sitegen always
/// produces a self-contained site without requiring files in the pond.
/// Written once at the top-level output directory; subsites reference them
/// via root-relative paths.
fn write_shared_assets(output_dir: &Path, lean: bool) -> Result<(), tinyfs::Error> {
    static STYLE_CSS: &str = include_str!("../../assets/style.css");
    static CHART_JS: &str = include_str!("../../assets/chart.js");
    static STACKED_AREA_JS: &str = include_str!("../../assets/stacked-area.js");
    static DUCKDB_SHARED_JS: &str = include_str!("../../assets/duckdb-shared.js");
    static EXPLORE_JS: &str = include_str!("../../assets/explore.js");
    static VEGA_SHARED_JS: &str = include_str!("../../assets/vega-shared.js");
    static OVERLAY_JS: &str = include_str!("../../assets/overlay.js");
    static LOG_VIEWER_JS: &str = include_str!("../../assets/log-viewer.js");
    static RELATIVE_TIME_JS: &str = include_str!("../../assets/relative-time.js");
    static MONITOR_JS: &str = include_str!("../../assets/monitor-status.js");
    static MONITOR_CSS: &str = include_str!("../../assets/monitor-status.css");

    let mut required = std::collections::BTreeSet::new();
    if lean {
        let mut files = Vec::new();
        collect_html_files(output_dir, &mut files)?;
        for file in files {
            let html = std::fs::read_to_string(&file).map_other()?;
            let dom = tl::parse(&html, tl::ParserOptions::default()).map_other()?;
            for tag in documentation::html_tags(&dom) {
                if tag.name().as_utf8_str() == "script"
                    && let Some(src) = tag.attributes().get("src").flatten()
                {
                    required.insert(
                        src.as_utf8_str()
                            .rsplit('/')
                            .next()
                            .unwrap_or("")
                            .to_string(),
                    );
                }
            }
        }
    }
    if required.contains("monitor-status.js") {
        required.insert("monitor-status.css".into());
    }
    let vega = !lean
        || ["chart.js", "overlay.js", "explore.js", "stacked-area.js"]
            .iter()
            .any(|name| required.contains(*name));
    let duckdb_shared = !lean
        || ["chart.js", "explore.js", "stacked-area.js"]
            .iter()
            .any(|name| required.contains(*name));
    let visualization = !lean
        || [
            "chart.js",
            "overlay.js",
            "log-viewer.js",
            "explore.js",
            "stacked-area.js",
        ]
        .iter()
        .any(|name| required.contains(*name));
    for (name, content) in [
        ("style.css", STYLE_CSS),
        ("chart.js", CHART_JS),
        ("stacked-area.js", STACKED_AREA_JS),
        ("duckdb-shared.js", DUCKDB_SHARED_JS),
        ("explore.js", EXPLORE_JS),
        ("vega-shared.js", VEGA_SHARED_JS),
        ("overlay.js", OVERLAY_JS),
        ("log-viewer.js", LOG_VIEWER_JS),
        ("relative-time.js", RELATIVE_TIME_JS),
        ("monitor-status.js", MONITOR_JS),
        ("monitor-status.css", MONITOR_CSS),
    ] {
        if lean
            && name != "style.css"
            && !required.contains(name)
            && !(duckdb_shared && name == "duckdb-shared.js")
            && !(vega && name == "vega-shared.js")
        {
            continue;
        }
        let path = output_dir.join(name);
        std::fs::write(&path, content.as_bytes()).map_other_context(format!("write {:?}", path))?;
        debug!("wrote shared asset: {}", name);
    }

    // Copy vendor files (DuckDB-WASM, Observable Plot, D3) for offline use.
    // These are downloaded by vendor/download.sh and are not embedded in the
    // binary due to their size (~35MB, dominated by the DuckDB WASM binary).
    if visualization {
        if lean && find_vendor_dir().is_none() {
            return Err(tinyfs::Error::Other(
                "Visualization assets required but vendor files are missing; run make vendor"
                    .into(),
            ));
        }
        copy_vendor_assets(output_dir, vega)?;
    }

    Ok(())
}

/// Write per-site theme.css with CSS custom property overrides.
///
/// Each site (top-level and each subsite) gets its own theme.css.
/// If no theme overrides are configured, writes an empty comment
/// so the `<link>` does not 404.
fn write_theme_css(
    output_dir: &Path,
    theme: &std::collections::BTreeMap<String, String>,
) -> Result<(), tinyfs::Error> {
    let css = if theme.is_empty() {
        "/* No theme overrides */\n".to_string()
    } else {
        let mut css = String::from("/* Site theme overrides */\n:root {\n");
        for (key, value) in theme {
            css.push_str(&format!("  --{}: {};\n", key, value));
        }
        css.push_str("}\n");
        css
    };

    let path = output_dir.join("theme.css");
    std::fs::write(&path, css.as_bytes()).map_other_context(format!("write {:?}", path))?;
    debug!("wrote theme.css ({} overrides)", theme.len());
    Ok(())
}

/// Vendor files required for the generated site to function offline.
/// These are downloaded by vendor/download.sh.
const VENDOR_FILES: &[&str] = &[
    "duckdb-browser.mjs",
    "duckdb-browser-eh.worker.js",
    "duckdb-eh.wasm",
    "vega-bundle.mjs",
];

/// Pre-compressed variants of vendor files (brotli + gzip).
/// These are optional — generated by download.sh when brotli/gzip are
/// available. Caddy or nginx can serve these via precompressed/gzip_static
/// directives for significant bandwidth savings.
const VENDOR_FILES_COMPRESSED: &[&str] = &[
    "duckdb-browser.mjs.br",
    "duckdb-browser.mjs.gz",
    "duckdb-browser-eh.worker.js.br",
    "duckdb-browser-eh.worker.js.gz",
    "duckdb-eh.wasm.br",
    "duckdb-eh.wasm.gz",
    "vega-bundle.mjs.br",
    "vega-bundle.mjs.gz",
];

/// Copy vendor files from the vendor/dist/ directory to the output site.
///
/// Searches for vendor files in these locations (first match wins):
///   1. WATERTOWN_VENDOR environment variable
///   2. vendor/dist/ relative to the sitegen crate (development)
///   3. /usr/local/share/watertown/vendor/ (Docker / installed)
///   4. ~/.cache/watertown/vendor/ (user cache)
///
/// If no vendor directory is found, warns but does not error -- the site
/// will not function without network access in that case.
fn copy_vendor_assets(output_dir: &Path, vega: bool) -> Result<(), tinyfs::Error> {
    let vendor_dir = find_vendor_dir();

    let vendor_dir = match vendor_dir {
        Some(d) => d,
        None => {
            log::warn!(
                "Vendor files not found. Generated site requires network access. \
                 Run: cd crates/sitegen/vendor && bash download.sh"
            );
            return Ok(());
        }
    };

    let out_vendor = output_dir.join("vendor");
    std::fs::create_dir_all(&out_vendor).map_other_context(format!("mkdir {:?}", out_vendor))?;

    // Copy required vendor files (must all exist)
    for name in VENDOR_FILES {
        if !vega && name.starts_with("vega-") {
            continue;
        }
        let src = vendor_dir.join(name);
        let dst = out_vendor.join(name);
        std::fs::copy(&src, &dst).map_err(|e| {
            tinyfs::Error::Other(format!("copy vendor {:?} -> {:?}: {}", src, dst, e))
        })?;
    }

    // Copy pre-compressed variants if they exist (optional)
    let mut compressed_count = 0;
    for name in VENDOR_FILES_COMPRESSED {
        if !vega && name.starts_with("vega-") {
            continue;
        }
        let src = vendor_dir.join(name);
        if src.exists() {
            let dst = out_vendor.join(name);
            std::fs::copy(&src, &dst).map_err(|e| {
                tinyfs::Error::Other(format!("copy vendor {:?} -> {:?}: {}", src, dst, e))
            })?;
            compressed_count += 1;
        }
    }

    info!(
        "Copied {} vendor files ({} compressed) to {}/vendor/",
        VENDOR_FILES.len(),
        compressed_count,
        output_dir.display()
    );
    Ok(())
}

fn find_vendor_dir() -> Option<std::path::PathBuf> {
    // 1. Explicit env var
    if let Ok(path) = std::env::var("WATERTOWN_VENDOR") {
        let p = std::path::PathBuf::from(path);
        if p.join("duckdb-eh.wasm").exists() {
            return Some(p);
        }
    }

    // 2. Development: vendor/dist/ relative to the crate source
    //    (works when running from the repo checkout)
    let crate_vendor = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("vendor/dist");
    if crate_vendor.join("duckdb-eh.wasm").exists() {
        return Some(crate_vendor);
    }

    // 3. Installed location (Docker image, system install)
    let system = std::path::Path::new("/usr/local/share/watertown/vendor");
    if system.join("duckdb-eh.wasm").exists() {
        return Some(system.to_path_buf());
    }

    // 3b. FHS install location (cargo-deb-built .deb installs here,
    //     since /usr/share/ is the standard path for arch-independent
    //     read-only data on Debian/Ubuntu).
    let fhs = std::path::Path::new("/usr/share/watertown/vendor");
    if fhs.join("duckdb-eh.wasm").exists() {
        return Some(fhs.to_path_buf());
    }

    // 4. User cache
    if let Ok(home) = std::env::var("HOME") {
        let cache = std::path::PathBuf::from(home).join(".cache/watertown/vendor");
        if cache.join("duckdb-eh.wasm").exists() {
            return Some(cache);
        }
    }

    None
}

/// Convert a pond series path to a relative directory path for export.
///
/// e.g. "/reduced/single_param/Temperature/res=1h.series"
///    -> "single_param/Temperature/res=1h"
///
/// The first path component (e.g. "reduced") is stripped, and the
/// `.series` extension is removed. The result is used as a subdirectory
/// under the `data/` output directory.
fn series_path_to_data_rel(pond_path: &str) -> String {
    let stripped = pond_path.trim_start_matches('/');
    let parts: Vec<&str> = stripped.splitn(2, '/').collect();
    let rel = if parts.len() > 1 { parts[1] } else { stripped };
    rel.strip_suffix(".series").unwrap_or(rel).to_string()
}

register_executable_factory!(
    name: "sitegen",
    description: "Static site generator -- Markdown + Maud templates powered by Maudit",
    validate: validate_config,
    initialize: initialize,
    execute: execute
);

// ---------------------------------------------------------------------------
// Site generation
// ---------------------------------------------------------------------------

/// Frontmatter parsed from the top of each markdown page.
#[derive(Debug, Deserialize)]
#[cfg_attr(feature = "documentation", derive(schemars::JsonSchema))]
pub(crate) struct Frontmatter {
    /// Set false to exclude this page from analytics, independently of navigation.
    /// True never enables analytics when the site or build has disabled it.
    #[serde(default)]
    analytics: Option<bool>,
    #[serde(default)]
    title: String,
    #[serde(default = "default_layout")]
    layout: String,
    /// Sort weight for content pages (lower = higher in nav). Default: 100
    #[serde(default = "default_weight")]
    weight: i32,
    /// URL slug override. If absent, derived from filename.
    #[serde(default)]
    slug: Option<String>,
    /// If true, page renders but does not appear in navigation.
    #[serde(default)]
    hidden: bool,
    /// Navigation section for grouping (e.g., "About", "Blog").
    #[serde(default)]
    section: Option<String>,
    /// Publication date (ISO 8601, e.g. "2024-06-15").
    #[serde(default)]
    date: Option<String>,
    /// Short summary for blog card display.
    #[serde(default)]
    summary: Option<String>,
    /// Image URL for blog card hero image.
    #[serde(default)]
    image: Option<String>,
}

fn default_layout() -> String {
    "default".to_string()
}

fn default_weight() -> i32 {
    100
}

fn read_page(
    source: &str,
    read: &dyn Fn(&str) -> Result<String, String>,
) -> Result<(Frontmatter, String), GenerateError> {
    let raw = read(source).map_err(|e| GenerateError(format!("Cannot read '{source}': {e}")))?;
    let (yaml, body) = split_frontmatter(&raw);
    let mut fm: Frontmatter = serde_yaml::from_str(if yaml.is_empty() { "{}" } else { &yaml })
        .map_err(|e| GenerateError(format!("Bad frontmatter in '{source}': {e}")))?;
    if yaml.is_empty() {
        fm.title = source.into();
    }
    Ok((fm, body))
}

/// Generate the complete static site.
#[allow(clippy::too_many_arguments)]
fn generate_site(
    config: &SiteConfig,
    exports: &BTreeMap<String, ExportContext>,
    content: &BTreeMap<String, ContentContext>,
    read_pond_file: &dyn Fn(&str) -> Result<String, String>,
    output_dir: &Path,
    root_base_url: &str,
    pond_statuses: Option<Vec<PondStatus>>,
    generated_at: &str,
    matrix: Arc<crate::matrix::Matrix>,
) -> Result<(), GenerateError> {
    // Compute feed URL if site_url is configured
    let feed_url = if config.site.site_url.is_some() {
        let base = config.site.base_url.trim_end_matches('/');
        Some(format!("{}/feed.xml", base))
    } else {
        None
    };

    // Expand the route tree into page jobs
    let expansion = routes::expand_routes(config, exports, content);
    let jobs = expansion.jobs;
    let content_urls = expansion.content_urls;
    let catalog = if analytics::enabled(config).is_some() {
        let mut entries = Vec::new();
        for job in &jobs {
            let (fm, _) = read_page(&job.page_source, read_pond_file)?;
            let (page_uri, aliases) = analytics::identity(&config.site.base_url, &job.output_path)
                .map_err(GenerateError)?;
            if fm.analytics != Some(false) && !analytics::excluded(config, &page_uri) {
                entries.push(CatalogEntry {
                    page_uri,
                    title: interpolate_captures(&fm.title, &job.captures, &config.labels),
                    aliases,
                    section: String::new(),
                });
            }
        }
        Some(Catalog::new(config, entries).map_err(GenerateError)?)
    } else {
        None
    };
    let page_index = if config.documentation.is_some() || config.strict {
        documentation::PageIndex::new(&jobs).map_err(GenerateError)?
    } else {
        documentation::PageIndex::default()
    };
    info!("Route expansion: {} pages to generate", jobs.len());

    // Build collections for navigation shortcodes
    let collections = routes::build_collections(exports, content);

    // Resolve data-explorer datasets once: map each configured explore dataset
    // to its export stage's flattened files + unioned columns. Shared across all
    // pages (the explore shortcode picks them up via ShortcodeContext).
    let explore_datasets = resolve_explore_datasets(config, exports);

    // Site-relative explorer page URL (base_url-prefixed) for the chart
    // cross-link. Emitted on chart pages as `data-explore-url`.
    let explore_url: Option<String> = config
        .explore
        .as_ref()
        .and_then(|e| e.url.as_deref())
        .filter(|u| !u.is_empty())
        .map(|u| {
            // Follow the asset-path convention: base_url ends with "/" and the
            // configured value is joined relative to it. Tolerate a leading
            // slash on the config value so "/explore/" and "explore/" both work.
            let rel = u.strip_prefix('/').unwrap_or(u);
            format!("{}{}", config.site.base_url, rel)
        });

    // Build content_pages map for content_nav shortcode.
    // Includes both explicit content pages and synthetic entries from
    // template routes so that export-based pages are navigable.
    // Stamp each page's `url_path` with the canonical URL discovered
    // during route expansion so shortcodes/feeds build correct links
    // regardless of where a content stage is mounted.
    let mut content_pages: BTreeMap<String, Vec<ContentPage>> = content
        .iter()
        .map(|(name, ctx)| {
            let urls = content_urls.get(name);
            let pages: Vec<ContentPage> = ctx
                .pages
                .iter()
                .map(|p| {
                    let mut p = p.clone();
                    p.url_path = urls
                        .and_then(|m| m.get(&p.source_path).cloned())
                        .unwrap_or_else(|| {
                            log::warn!(
                                "Content page '{}' in collection '{}' is not bound to any content route; falling back to '/{}' for links",
                                p.source_path,
                                name,
                                p.slug
                            );
                            format!("/{}", p.slug)
                        });
                    p
                })
                .collect();
            (name.clone(), pages)
        })
        .collect();
    for (name, pages) in routes::build_template_content_pages(config, exports) {
        content_pages.entry(name).or_default().extend(pages);
    }

    // Render each page
    for job in &jobs {
        // Render sidebar per-page so nav_list can highlight the active link
        let base = config.site.base_url.trim_end_matches('/');
        let current_path = if base.is_empty() || base == "/" {
            format!("/{}", job.output_path)
        } else {
            format!("{}/{}", base, job.output_path)
        };
        let sidebar_html = render_partial(
            config,
            "sidebar",
            read_pond_file,
            &collections,
            &content_pages,
            &current_path,
            &pond_statuses,
            generated_at,
            &page_index,
        )?;
        let (fm, body) = read_page(&job.page_source, read_pond_file)?;
        let page_analytics = if let Some(catalog) = &catalog {
            let (uri, _) = analytics::identity(&config.site.base_url, &job.output_path)
                .map_err(GenerateError)?;
            catalog.page(config, &uri)
        } else {
            None
        };

        // Interpolate capture groups into the title
        let title = interpolate_captures(&fm.title, &job.captures, &config.labels);

        // Build shortcode context for this page
        let sc_ctx = Arc::new(ShortcodeContext {
            captures: job.captures.clone(),
            datafiles: job.datafiles.clone(),
            collections: collections.clone(),
            content_pages: content_pages.clone(),
            site_title: config.site.title.clone(),
            current_path: current_path.clone(),
            breadcrumbs: job.breadcrumbs.clone(),
            base_url: config.site.base_url.clone(),
            sidebar_sections: documentation::sidebar_entries(config),
            metric_registry: config.metric_registry.clone(),
            metric_captions: config.metric_captions.clone(),
            pond_statuses: pond_statuses.clone(),
            generated_at: generated_at.to_string(),
            default_range: config.site.default_range.clone(),
            labels: config.labels.clone(),
            explore_datasets: explore_datasets.clone(),
            explore_url: explore_url.clone(),
            annotations: job.annotations.clone(),
        });

        // Rewrite {{ $0 }} -> {{ cap0 }}, nav-list -> nav_list, etc.
        let mut sc = shortcodes::register_shortcodes(sc_ctx);
        crate::matrix::register(&mut sc, matrix.clone());
        let content_html = if let Some(documentation) = &config.documentation {
            let mut sources = BTreeMap::new();
            for path in documentation::source_paths(&body, documentation).map_err(GenerateError)? {
                sources.insert(path.clone(), read_pond_file(&path).map_err(GenerateError)?);
            }
            documentation::register_source(&mut sc, documentation.clone(), sources);
            let expanded = documentation::preprocess(&body, &sc, &job.page_source)
                .map_err(|e| GenerateError(format!("{}: {e}", job.page_source)))?;
            documentation::render(
                &expanded,
                &job.page_source,
                &page_index,
                &config.site.base_url,
            )
            .map_err(GenerateError)?
        } else {
            let preprocessed = shortcodes::preprocess_variables(&body);
            let expanded = preprocess_shortcodes(&preprocessed, &sc, Some(&job.page_source))
                .map_err(|e| {
                    GenerateError(format!("Shortcode error in '{}': {}", job.page_source, e))
                })?;
            render_markdown(&expanded)
        };

        // Rewrite absolute URLs to include base_url prefix
        let content_html =
            crate::markdown::rewrite_absolute_urls(&content_html, &config.site.base_url);

        // Wrap in layout
        let layout = if config.documentation.is_some() && fm.layout == "default" {
            "documentation"
        } else {
            &fm.layout
        };
        if config.strict
            && !matches!(
                layout,
                "default" | "documentation" | "page" | "blog" | "data" | "logs" | "explore"
            )
        {
            return Err(GenerateError(format!(
                "{}: unknown layout '{layout}'",
                job.page_source
            )));
        }
        let full_html = layouts::apply_layout(
            layout,
            &LayoutContext {
                analytics: page_analytics.as_ref(),
                title: &title,
                site_title: &config.site.title,
                base_url: &config.site.base_url,
                home_url: config.site.home_url.as_deref(),
                root_base_url,
                content: &content_html,
                sidebar: sidebar_html.as_deref(),
                date: fm.date.as_deref(),
                feed_url: feed_url.as_deref(),
                github_url: config.site.github_url.as_deref(),
                footer: config.footer.as_deref(),
                header: config.header.as_deref(),
            },
        );

        // Write output file
        let out_path = output_dir.join(&job.output_path);
        if let Some(parent) = out_path.parent() {
            std::fs::create_dir_all(parent)
                .map_err(|e| GenerateError(format!("mkdir {:?}: {}", parent, e)))?;
        }
        std::fs::write(&out_path, full_html.as_bytes())
            .map_err(|e| GenerateError(format!("write {:?}: {}", out_path, e)))?;

        debug!("wrote {}", job.output_path);
    }

    if let Some(catalog) = catalog {
        catalog.write(output_dir).map_err(GenerateError)?;
    }

    // Generate RSS feed if site_url is configured
    if config.site.site_url.is_some() {
        generate_feed(config, &content_pages, output_dir)?;
    } else {
        info!("RSS feed skipped: site.site_url not configured");
    }

    info!(
        "Site generation complete: {} pages to {:?}",
        jobs.len(),
        output_dir
    );
    Ok(())
}

// ---------------------------------------------------------------------------
// RSS Feed Generation
// ---------------------------------------------------------------------------

/// Generate an RSS 2.0 feed from blog content pages.
///
/// Filters content pages by section (default "Blog"), sorts by date
/// descending, and writes `feed.xml` to the output directory.
fn generate_feed(
    config: &SiteConfig,
    content_pages: &BTreeMap<String, Vec<ContentPage>>,
    output_dir: &Path,
) -> Result<(), GenerateError> {
    let site_url = config
        .site
        .site_url
        .as_deref()
        .ok_or_else(|| GenerateError("RSS feed requires site.site_url".to_string()))?
        .trim_end_matches('/');

    let feed_config = config.feed.as_ref();
    let section = feed_config.map(|f| f.section.as_str()).unwrap_or("Blog");
    let description = feed_config
        .and_then(|f| f.description.as_deref())
        .unwrap_or(&config.site.title);

    // Find the content stage to use
    let content_name = feed_config
        .and_then(|f| f.content.as_deref())
        .or_else(|| content_pages.keys().next().map(|s| s.as_str()));

    let pages = match content_name {
        Some(name) => match content_pages.get(name) {
            Some(pages) => pages,
            None => {
                warn!("RSS feed: content stage '{}' not found, skipping", name);
                return Ok(());
            }
        },
        None => {
            warn!("RSS feed: no content stages configured, skipping");
            return Ok(());
        }
    };

    // Filter to the target section, exclude hidden pages, require dates
    let mut blog_posts: Vec<&ContentPage> = pages
        .iter()
        .filter(|p| !p.hidden)
        .filter(|p| p.section.as_deref() == Some(section))
        .filter(|p| p.date.is_some())
        .collect();

    // Sort by date descending (newest first)
    blog_posts.sort_by(|a, b| b.date.cmp(&a.date));

    let base = config.site.base_url.trim_end_matches('/');
    let feed_link = format!("{}{}/feed.xml", site_url, base);

    let items: Vec<rss::Item> = blog_posts
        .iter()
        .map(|page| {
            // Use the canonical URL recorded by route expansion so that
            // posts mounted under a nested route (e.g. /blog/<slug>)
            // get the correct link, falling back to the bare slug for
            // pages outside the route tree.
            let path = if page.url_path.is_empty() {
                format!("/{}", page.slug)
            } else {
                page.url_path.clone()
            };
            let link = format!("{}{}{}.html", site_url, base, path);
            let pub_date = page.date.as_deref().and_then(iso_date_to_rfc2822);

            let mut item = rss::Item::default();
            item.set_title(page.title.clone());
            item.set_link(link.clone());
            item.set_guid(rss::Guid {
                value: link,
                permalink: true,
            });
            if let Some(ref summary) = page.summary {
                item.set_description(summary.clone());
            }
            if let Some(date) = pub_date {
                item.set_pub_date(date);
            }
            item
        })
        .collect();

    let channel = rss::Channel {
        title: config.site.title.clone(),
        link: site_url.to_string(),
        description: description.to_string(),
        items,
        ..Default::default()
    };

    let feed_path = output_dir.join("feed.xml");
    let xml = channel.to_string();
    std::fs::write(&feed_path, xml.as_bytes())
        .map_err(|e| GenerateError(format!("write {:?}: {}", feed_path, e)))?;

    info!(
        "RSS feed: {} items written to feed.xml (section='{}')",
        blog_posts.len(),
        section
    );
    let _ = feed_link;
    Ok(())
}

/// Convert an ISO 8601 date (YYYY-MM-DD) to RFC 2822 format for RSS pubDate.
///
/// Uses noon UTC as the time component since blog posts only have date precision.
fn iso_date_to_rfc2822(iso: &str) -> Option<String> {
    let date = chrono::NaiveDate::parse_from_str(iso, "%Y-%m-%d").ok()?;
    let datetime = date.and_hms_opt(12, 0, 0)?;
    let utc = chrono::DateTime::<chrono::Utc>::from_naive_utc_and_offset(datetime, chrono::Utc);
    Some(utc.to_rfc2822())
}

// ---------------------------------------------------------------------------
// Helpers
// ---------------------------------------------------------------------------

#[allow(clippy::too_many_arguments)]
fn render_partial(
    config: &SiteConfig,
    name: &str,
    read_pond_file: &dyn Fn(&str) -> Result<String, String>,
    collections: &BTreeMap<String, Vec<String>>,
    content_pages: &BTreeMap<String, Vec<ContentPage>>,
    current_path: &str,
    pond_statuses: &Option<Vec<PondStatus>>,
    generated_at: &str,
    page_index: &documentation::PageIndex,
) -> Result<Option<String>, GenerateError> {
    let Some(path) = config.partials.get(name) else {
        return Ok(None);
    };
    match read_pond_file(path) {
        Ok(md) => {
            // Build a shortcode context for the partial -- includes current_path
            // so nav_list can highlight the active page link.
            let sc_ctx = Arc::new(ShortcodeContext {
                captures: vec![],
                datafiles: vec![],
                collections: collections.clone(),
                content_pages: content_pages.clone(),
                site_title: config.site.title.clone(),
                current_path: current_path.to_string(),
                breadcrumbs: vec![],
                base_url: config.site.base_url.clone(),
                sidebar_sections: documentation::sidebar_entries(config),
                metric_registry: config.metric_registry.clone(),
                metric_captions: config.metric_captions.clone(),
                pond_statuses: pond_statuses.clone(),
                generated_at: generated_at.to_string(),
                default_range: config.site.default_range.clone(),
                labels: config.labels.clone(),
                explore_datasets: vec![],
                explore_url: None,
                annotations: vec![],
            });
            let mut sc = shortcodes::register_shortcodes(sc_ctx);
            let expanded = if let Some(documentation) = &config.documentation {
                let mut sources = BTreeMap::new();
                for source in
                    documentation::source_paths(&md, documentation).map_err(GenerateError)?
                {
                    sources.insert(
                        source.clone(),
                        read_pond_file(&source).map_err(GenerateError)?,
                    );
                }
                documentation::register_source(&mut sc, documentation.clone(), sources);
                documentation::preprocess(&md, &sc, path)
            } else {
                let preprocessed = shortcodes::preprocess_variables(&md);
                preprocess_shortcodes(&preprocessed, &sc, Some(path))
            };
            match expanded {
                Ok(expanded) if config.documentation.is_some() => {
                    documentation::render(&expanded, path, page_index, &config.site.base_url)
                        .map(|html| {
                            Some(crate::markdown::rewrite_absolute_urls(
                                &html,
                                &config.site.base_url,
                            ))
                        })
                        .map_err(GenerateError)
                }
                Ok(expanded) => Ok(Some(render_markdown(&expanded))),
                Err(e) if config.strict => Err(GenerateError(format!("partial '{path}': {e}"))),
                Err(e) => {
                    documentation::tolerated();
                    warn!("Shortcode error in partial '{path}': {e}");
                    Ok(Some(render_markdown(&md)))
                }
            }
        }
        Err(e) => {
            if config.strict {
                return Err(GenerateError(format!(
                    "Cannot read partial '{name}' from '{path}': {e}"
                )));
            }
            warn!("Cannot read partial '{}' from '{}': {}", name, path, e);
            Ok(None)
        }
    }
}

fn interpolate_captures(
    text: &str,
    captures: &[String],
    labels: &std::collections::BTreeMap<String, String>,
) -> String {
    let mut result = text.to_string();
    for (i, val) in captures.iter().enumerate() {
        let display = labels.get(val).map(String::as_str).unwrap_or(val);
        result = result.replace(&format!("{{{{ ${} }}}}", i), display);
    }
    result
}

fn split_frontmatter(content: &str) -> (String, String) {
    let trimmed = content.trim_start();
    if !trimmed.starts_with("---") {
        return (String::new(), content.to_string());
    }
    let after = &trimmed[3..];
    if let Some(end) = after.find("\n---") {
        (
            after[..end].trim().to_string(),
            after[end + 4..].to_string(),
        )
    } else {
        (String::new(), content.to_string())
    }
}

#[derive(Debug)]
struct GenerateError(String);

impl std::fmt::Display for GenerateError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}", self.0)
    }
}

impl std::error::Error for GenerateError {}

#[cfg(test)]
mod tests {
    #[test]
    fn content_only_assets_do_not_load_visualization_dependencies() {
        let output = tempfile::tempdir().unwrap();
        std::fs::write(output.path().join("index.html"), "<pre>&lt;script src=\"chart.js\"&gt;</pre><script src=\"/watertown/relative-time.js\" type=\"module\"></script>").unwrap();
        super::write_shared_assets(output.path(), true).unwrap();
        assert!(output.path().join("style.css").is_file());
        assert!(output.path().join("relative-time.js").is_file());
        for unused in [
            "chart.js",
            "monitor-status.js",
            "monitor-status.css",
            "stacked-area.js",
            "duckdb-shared.js",
            "vega-shared.js",
            "explore.js",
            "overlay.js",
            "log-viewer.js",
            "vendor",
        ] {
            assert!(!output.path().join(unused).exists(), "{unused}");
        }
        std::fs::write(
            output.path().join("monitor.html"),
            r#"<script type="module" src="/watertown/monitor-status.js"></script>"#,
        )
        .unwrap();
        super::write_shared_assets(output.path(), true).unwrap();
        assert!(output.path().join("monitor-status.js").is_file());
        assert!(output.path().join("monitor-status.css").is_file());
        assert!(!output.path().join("vendor").exists());
    }

    use super::*;

    #[test]
    fn computes_per_scope_plan_metric_deltas() {
        let before = tinyfs::PlanVisibilityMetricsSnapshot {
            global_plans: 10,
            non_incremental_plans: 7,
            materialization_verifications: 0,
            dynamic_source_executions: 4,
            bounded_dynamic_source_executions: 3,
            minimum_dynamic_event_time_lo: Some(100),
            export_source_executions: 20,
            export_partitions_reused: 80,
            export_partitions_written: 40,
        };
        let after = tinyfs::PlanVisibilityMetricsSnapshot {
            global_plans: 12,
            non_incremental_plans: 8,
            materialization_verifications: 0,
            dynamic_source_executions: 7,
            bounded_dynamic_source_executions: 5,
            minimum_dynamic_event_time_lo: Some(50),
            export_source_executions: 21,
            export_partitions_reused: 95,
            export_partitions_written: 45,
        };

        assert_eq!(
            plan_metrics_delta(before, after),
            PlanMetricsDelta {
                global_plans: 2,
                non_incremental_plans: 1,
                dynamic_source_executions: 3,
                bounded_dynamic_source_executions: 2,
                export_source_executions: 1,
                export_partitions_reused: 15,
                export_partitions_written: 5,
            }
        );
    }

    #[test]
    fn validates_generated_local_images() {
        let output = tempfile::tempdir().unwrap();
        std::fs::create_dir_all(output.path().join("blog")).unwrap();
        std::fs::create_dir_all(output.path().join("img")).unwrap();
        std::fs::write(output.path().join("img/photo.png"), b"image").unwrap();
        std::fs::write(
            output.path().join("blog/index.html"),
            r#"
                <img src="/staging/img/photo.png?size=large#view">
                <img src="../img/photo.png">
                <img src="https://example.com/remote.png">
                <img src="data:image/png;base64,AAAA">
            "#,
        )
        .unwrap();

        check_generated_html(output.path(), "/staging/", false).unwrap();
    }

    #[test]
    fn rejects_missing_generated_local_images() {
        let output = tempfile::tempdir().unwrap();
        std::fs::write(
            output.path().join("index.html"),
            r#"<figure><img src="/img/ph-model.svg"></figure>"#,
        )
        .unwrap();

        let error = check_generated_html(output.path(), "/", false)
            .unwrap_err()
            .to_string();
        assert!(error.contains("Generated site contains missing local images"));
        assert!(error.contains(r#"index.html: img src="/img/ph-model.svg""#));
    }

    #[test]
    fn rejects_image_paths_that_escape_the_output_root() {
        let output = tempfile::tempdir().unwrap();
        std::fs::create_dir_all(output.path().join("blog")).unwrap();
        std::fs::write(
            output.path().join("blog/index.html"),
            r#"<img src="../../outside.png">"#,
        )
        .unwrap();

        let error = check_generated_html(output.path(), "/", false)
            .unwrap_err()
            .to_string();
        assert!(error.contains(r#"blog/index.html: img src="../../outside.png""#));
    }

    /// Register an in-memory journal table (`__REALTIME_TIMESTAMP` + `MESSAGE`,
    /// both Utf8, mirroring the jsonlogs schema) from `(ts_us, message)` rows.
    async fn register_journal_table(
        ctx: &datafusion::prelude::SessionContext,
        table: &str,
        rows: &[(i64, &str)],
    ) {
        use datafusion::arrow::array::StringArray;
        use datafusion::arrow::datatypes::{DataType, Field, Schema};
        use datafusion::arrow::record_batch::RecordBatch;
        use datafusion::datasource::MemTable;
        use std::sync::Arc;

        let schema = Arc::new(Schema::new(vec![
            Field::new("__REALTIME_TIMESTAMP", DataType::Utf8, true),
            Field::new("MESSAGE", DataType::Utf8, true),
        ]));
        let ts: StringArray = rows.iter().map(|(t, _)| Some(t.to_string())).collect();
        let msg: StringArray = rows.iter().map(|(_, m)| Some(m.to_string())).collect();
        let batch =
            RecordBatch::try_new(schema.clone(), vec![Arc::new(ts), Arc::new(msg)]).unwrap();
        let provider = MemTable::try_new(schema, vec![vec![batch]]).unwrap();
        ctx.register_table(
            datafusion::common::TableReference::bare(table),
            Arc::new(provider),
        )
        .unwrap();
    }

    fn perf_table(include_run_wall: bool) -> Arc<dyn datafusion::catalog::TableProvider> {
        use datafusion::arrow::array::{ArrayRef, Int64Array};
        use datafusion::arrow::datatypes::{DataType, Field, Schema};
        use datafusion::arrow::record_batch::RecordBatch;
        use datafusion::datasource::MemTable;

        let mut fields = vec![
            Field::new("timestamp", DataType::Int64, false),
            Field::new("timer.active", DataType::Int64, true),
            Field::new("last_run.seconds_ago", DataType::Int64, true),
            Field::new("timer.interval_s", DataType::Int64, true),
        ];
        let mut columns: Vec<ArrayRef> = vec![
            Arc::new(Int64Array::from(vec![100, 200])),
            Arc::new(Int64Array::from(vec![0, 1])),
            Arc::new(Int64Array::from(vec![90, 3])),
            Arc::new(Int64Array::from(vec![60, 3600])),
        ];
        if include_run_wall {
            fields.push(Field::new("run.wall_s", DataType::Int64, true));
            columns.push(Arc::new(Int64Array::from(vec![10, 20])));
        }
        let schema = Arc::new(Schema::new(fields));
        let batch = RecordBatch::try_new(schema.clone(), columns).unwrap();
        Arc::new(MemTable::try_new(schema, vec![vec![batch]]).unwrap())
    }

    #[derive(Debug)]
    struct ScanCountingTableProvider {
        inner: Arc<dyn datafusion::catalog::TableProvider>,
        scans: Arc<std::sync::atomic::AtomicUsize>,
    }

    #[async_trait::async_trait]
    impl datafusion::catalog::TableProvider for ScanCountingTableProvider {
        fn schema(&self) -> datafusion::arrow::datatypes::SchemaRef {
            self.inner.schema()
        }

        fn table_type(&self) -> datafusion::datasource::TableType {
            self.inner.table_type()
        }

        fn supports_filters_pushdown(
            &self,
            filters: &[&datafusion::logical_expr::Expr],
        ) -> datafusion::error::Result<Vec<datafusion::logical_expr::TableProviderFilterPushDown>>
        {
            self.inner.supports_filters_pushdown(filters)
        }

        async fn scan(
            &self,
            state: &dyn datafusion::catalog::Session,
            projection: Option<&Vec<usize>>,
            filters: &[datafusion::logical_expr::Expr],
            limit: Option<usize>,
        ) -> datafusion::error::Result<Arc<dyn datafusion::physical_plan::ExecutionPlan>> {
            _ = self
                .scans
                .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            self.inner.scan(state, projection, filters, limit).await
        }
    }

    fn scan_counting_table(
        inner: Arc<dyn datafusion::catalog::TableProvider>,
    ) -> (
        Arc<dyn datafusion::catalog::TableProvider>,
        Arc<std::sync::atomic::AtomicUsize>,
    ) {
        let scans = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        (
            Arc::new(ScanCountingTableProvider {
                inner,
                scans: scans.clone(),
            }),
            scans,
        )
    }

    #[tokio::test]
    async fn status_perf_fields_use_one_latest_row_scan() {
        let ctx = datafusion::prelude::SessionContext::new();
        let (table, scans) = scan_counting_table(perf_table(true));
        let mut status =
            summary_to_pond_status(&status_summary::UnitSummary::default(), "pond@x.service");

        populate_perf_fields_from_provider(&ctx, table, "status_perf", &mut status)
            .await
            .unwrap();

        assert_eq!(
            scans.load(std::sync::atomic::Ordering::Relaxed),
            1,
            "all status perf fields must come from one provider scan"
        );
        assert_eq!(status.timer_active, Some(true));
        assert_eq!(status.last_run_seconds_ago, Some(3));
        assert_eq!(status.timer_interval_s, Some(3600));
        assert_eq!(status.run_wall_s, Some(20));
    }

    #[tokio::test]
    async fn status_perf_fields_keep_old_schema_compatibility_in_one_scan() {
        let ctx = datafusion::prelude::SessionContext::new();
        let (table, scans) = scan_counting_table(perf_table(false));
        let mut status =
            summary_to_pond_status(&status_summary::UnitSummary::default(), "pond@x.service");

        populate_perf_fields_from_provider(&ctx, table, "status_perf_old", &mut status)
            .await
            .unwrap();

        assert_eq!(
            scans.load(std::sync::atomic::Ordering::Relaxed),
            1,
            "missing run.wall_s must not trigger a compatibility scan"
        );
        assert_eq!(status.timer_active, Some(true));
        assert_eq!(status.last_run_seconds_ago, Some(3));
        assert_eq!(status.timer_interval_s, Some(3600));
        assert_eq!(status.run_wall_s, None);
    }

    /// The `_msg` fields must be paired to the row holding the matching max
    /// timestamp, not the lexicographically-greatest message. Rows are seeded so
    /// the newest ok/err lines sort *before* older ones lexicographically, which
    /// would trip the old independent-`MAX(MESSAGE)` bug.
    #[tokio::test]
    async fn status_msg_paired_to_latest_timestamp() {
        let ctx = datafusion::prelude::SessionContext::new();
        register_journal_table(
            &ctx,
            "jt",
            &[
                // older ok, lexicographically GREATER (starts with 'Z')
                (100, "Run summary Z older outcome=ok"),
                // newest ok, lexicographically smaller (starts with 'A')
                (200, "Run summary A newest outcome=ok"),
                // older err, lexicographically greater
                (150, "Run summary Z older outcome=err"),
                // newest err, lexicographically smaller
                (250, "Run summary A newest outcome=err"),
                // two peak lines; newest should win
                (300, "Peak memory usage: 10.0 MB"),
                (120, "Peak memory usage: 99.0 MB"),
                // an unrelated newer line -> last_seen must reflect overall max
                (400, "some unrelated log line"),
            ],
        )
        .await;

        let s = query_pond_status(&ctx, "jt", "unit@x.service", 10)
            .await
            .expect("query_pond_status");

        assert_eq!(s.last_seen_us, Some(400));
        assert_eq!(s.last_ok_us, Some(200));
        assert_eq!(
            s.last_ok_msg.as_deref(),
            Some("Run summary A newest outcome=ok")
        );
        assert_eq!(s.last_err_us, Some(250));
        assert_eq!(
            s.last_err_msg.as_deref(),
            Some("Run summary A newest outcome=err")
        );
        // Newest peak line (ts=300) wins over the lexicographically/numerically
        // larger-valued older one (ts=120).
        assert_eq!(s.peak_rss_bytes, Some((10.0 * 1024.0 * 1024.0) as u64));
    }

    /// A unit with no ok/err/peak lines leaves those fields None (empty-set
    /// aggregates), while `last_seen` still reflects the max timestamp.
    #[tokio::test]
    async fn status_absent_fields_are_none() {
        let ctx = datafusion::prelude::SessionContext::new();
        register_journal_table(&ctx, "jt2", &[(500, "just a heartbeat line")]).await;

        let s = query_pond_status(&ctx, "jt2", "unit@y.service", 10)
            .await
            .expect("query_pond_status");

        assert_eq!(s.last_seen_us, Some(500));
        assert_eq!(s.last_ok_us, None);
        assert_eq!(s.last_ok_msg, None);
        assert_eq!(s.last_err_us, None);
        assert_eq!(s.last_err_msg, None);
        assert_eq!(s.peak_rss_bytes, None);
    }

    #[test]
    fn status_grid_discovery_narrows_before_loading_nodes() {
        let patterns = status_grid_discovery_patterns(
            "/logs/journal/*.jsonl",
            &["user-pond@*.service", "user-pond-selfmon@*.service"],
        )
        .unwrap();

        assert_eq!(
            patterns,
            vec![
                PathBuf::from("/logs/journal/user-pond@*.service.jsonl"),
                PathBuf::from("/logs/journal/user-pond-selfmon@*.service.jsonl"),
            ]
        );
        assert!(
            patterns
                .iter()
                .all(|pattern| pattern != Path::new("/logs/journal/*.jsonl")),
            "the broad 1,461-file journal glob must never be traversed"
        );
    }

    #[test]
    fn status_grid_discovery_preserves_generic_fallbacks() {
        assert!(
            status_grid_discovery_patterns("/logs/**/*.jsonl", &["user-pond@*.service"]).is_none()
        );
        assert!(
            status_grid_discovery_patterns("/logs/journal/*.log", &["user-pond@*.service"])
                .is_none()
        );
        assert!(status_grid_discovery_patterns("/logs/journal/*.jsonl", &[]).is_none());
    }

    #[test]
    fn extract_pond_name_user_pond() {
        assert_eq!(
            extract_pond_name("user-pond@water-staging.service"),
            Some("water-staging")
        );
    }

    #[test]
    fn extract_pond_name_user_pond_selfmon() {
        assert_eq!(
            extract_pond_name("user-pond-selfmon@watershop-selfmon.service"),
            Some("watershop-selfmon")
        );
    }

    #[test]
    fn extract_pond_name_pond_without_user_prefix() {
        // System-scope variants (no `user-` prefix) should also work
        // for forward compatibility with non-user systemd contexts.
        assert_eq!(
            extract_pond_name("pond@noyo-prod.service"),
            Some("noyo-prod")
        );
        assert_eq!(
            extract_pond_name("pond-selfmon@something.service"),
            Some("something")
        );
    }

    #[test]
    fn extract_pond_name_unknown_returns_none() {
        assert_eq!(extract_pond_name("caddy.service"), None);
        assert_eq!(extract_pond_name("init.scope"), None);
        assert_eq!(extract_pond_name(""), None);
    }

    #[test]
    fn extract_pond_name_handles_missing_service_suffix() {
        // Some emitters may strip the `.service` suffix already; the
        // helper should still return the bare pond name.
        assert_eq!(
            extract_pond_name("user-pond@water-staging"),
            Some("water-staging")
        );
    }

    /// End-to-end incremental fold across two "builds" (design §6 acceptance):
    /// a unit that erred in build #1 and then only emits unrelated heartbeat
    /// lines must keep its `last_err_msg` in build #2, even though the steady-
    /// state version window no longer contains the error line.
    #[tokio::test]
    async fn incremental_fold_keeps_silent_unit_error_card() {
        let tmp = tempfile::tempdir().unwrap();
        let cache_dir = tmp.path();
        let unit = "user-pond@water-staging.service";
        let tail_lines = 5;

        // ---- Build #1: backfill window contains the ok + err lines. ----
        let ctx = datafusion::prelude::SessionContext::new();
        register_journal_table(
            &ctx,
            "jt_b1",
            &[
                (100, "Run summary A outcome=ok"),
                (200, "Run summary B outcome=err"),
                (250, "Peak memory usage: 12.0 MB"),
            ],
        )
        .await;
        let fold1 = fold_unit_versions(&ctx, "jt_b1", tail_lines).await.unwrap();
        let prior = status_summary::load(cache_dir, unit)
            .unwrap()
            .unwrap_or_default();
        // First fold seeds from an empty prior; watermark advances to 1.
        let merged1 = status_summary::merge(prior, fold1, 1, tail_lines);
        status_summary::save(cache_dir, unit, &merged1).unwrap();
        assert_eq!(merged1.last_err_us, Some(200));
        assert_eq!(
            merged1.last_err_msg.as_deref(),
            Some("Run summary B outcome=err")
        );

        // ---- Build #2: steady-state version window has ONLY newer heartbeat
        // lines (the error scrolled out of the version_gt window). ----
        let ctx2 = datafusion::prelude::SessionContext::new();
        register_journal_table(
            &ctx2,
            "jt_b2",
            &[(400, "just a heartbeat"), (500, "another heartbeat")],
        )
        .await;
        let fold2 = fold_unit_versions(&ctx2, "jt_b2", tail_lines)
            .await
            .unwrap();
        let prior2 = status_summary::load(cache_dir, unit).unwrap().unwrap();
        assert_eq!(prior2.processed_version, 1);
        let merged2 = status_summary::merge(prior2, fold2, 2, tail_lines);
        status_summary::save(cache_dir, unit, &merged2).unwrap();

        // The durable summary still carries the error from build #1...
        assert_eq!(merged2.last_err_us, Some(200));
        assert_eq!(
            merged2.last_err_msg.as_deref(),
            Some("Run summary B outcome=err")
        );
        // ...and the ok/peak fields, while last_seen advanced to the newest line.
        assert_eq!(merged2.last_ok_us, Some(100));
        assert_eq!(merged2.last_peak_us, Some(250));
        assert_eq!(merged2.last_seen_us, Some(500));
        assert_eq!(merged2.processed_version, 2);

        // Rendered card reflects the preserved error.
        let status = summary_to_pond_status(&merged2, unit);
        assert_eq!(status.last_err_us, Some(200));
        assert_eq!(
            status.last_err_msg.as_deref(),
            Some("Run summary B outcome=err")
        );
        assert_eq!(status.peak_rss_bytes, Some((12.0 * 1024.0 * 1024.0) as u64));
        // Tail merged across builds, newest-first render is oldest->newest.
        assert_eq!(
            status.tail_messages.last().map(String::as_str),
            Some("another heartbeat")
        );
    }

    #[test]
    fn test_split_frontmatter() {
        let (fm, body) = split_frontmatter("---\ntitle: Hi\n---\n\n# Body");
        assert_eq!(fm, "title: Hi");
        assert!(body.contains("# Body"));
    }

    #[test]
    fn test_split_frontmatter_none() {
        let (fm, body) = split_frontmatter("# Just markdown");
        assert!(fm.is_empty());
        assert_eq!(body, "# Just markdown");
    }

    #[test]
    fn test_interpolate_captures() {
        let labels = std::collections::BTreeMap::new();
        assert_eq!(
            interpolate_captures("{{ $0 }} data", &["Temperature".to_string()], &labels),
            "Temperature data"
        );
    }

    #[test]
    fn test_interpolate_captures_with_label() {
        let mut labels = std::collections::BTreeMap::new();
        labels.insert("DO".to_string(), "Dissolved Oxygen".to_string());
        assert_eq!(
            interpolate_captures("{{ $0 }}", &["DO".to_string()], &labels),
            "Dissolved Oxygen"
        );
        // A capture with no label entry falls back to the raw value.
        assert_eq!(
            interpolate_captures("{{ $0 }}", &["Salinity".to_string()], &labels),
            "Salinity"
        );
    }

    #[test]
    fn test_interpolate_empty() {
        let labels = std::collections::BTreeMap::new();
        assert_eq!(interpolate_captures("Static", &[], &labels), "Static");
    }

    #[test]
    fn test_slug_from_path() {
        assert_eq!(slug_from_path("/pages/water-system.md"), "water-system");
        assert_eq!(slug_from_path("/content/history.md"), "history");
        assert_eq!(slug_from_path("readme.markdown"), "readme");
        assert_eq!(slug_from_path("/site/index.md"), "index");
    }

    #[test]
    fn test_frontmatter_with_weight() {
        let yaml = "title: Water\nweight: 10\nhidden: true";
        let fm: Frontmatter = serde_yaml::from_str(yaml).unwrap();
        assert_eq!(fm.title, "Water");
        assert_eq!(fm.weight, 10);
        assert!(fm.hidden);
        assert!(fm.slug.is_none());
        assert_eq!(fm.layout, "default");
    }

    #[test]
    fn analytics_build_covers_routes_layouts_opt_out_and_stable_catalogs() {
        use datafusion::arrow::{array::StringArray, compute::concat_batches};
        use datafusion::parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;

        let mut config: SiteConfig = serde_yaml::from_str(
            r#"
site:
  title: Test
  base_url: /noyo-harbor/
  home_url: /
analytics:
  enabled: true
  site_id: noyo
  default_section: Noyo
  exclude: [/noyo-harbor/private/]
routes:
  - {name: home, type: static, slug: "", page: /home.md}
  - {name: analytics, type: static, slug: analytics, page: /home.md}
  - {name: private, type: static, slug: private, page: /home.md}
  - {name: opted-out, type: static, slug: opted-out, page: /opt-out.md}
  - {name: docs, type: content, slug: "", content: docs}
  - {name: data, type: template, slug: "sites/$0", page: /data.md, export: data}
labels:
  BDock: 'Dock <"&>'
"#,
        )
        .unwrap();
        let pages = BTreeMap::from([
            (
                "/home.md",
                "---\ntitle: Home\nhidden: true\n---\n<div id=\"passthrough\">Raw HTML</div>",
            ),
            (
                "/opt-out.md",
                "---\ntitle: Private\nanalytics: false\n---\nNo views",
            ),
            ("/water.md", "---\ntitle: Water\nlayout: page\n---\nContent"),
            (
                "/data.md",
                "---\ntitle: '{{ $0 }}'\nlayout: data\n---\nTemplate",
            ),
        ]);
        let read = |path: &str| {
            pages
                .get(path)
                .map(|v| v.to_string())
                .ok_or_else(|| path.into())
        };
        let exports = BTreeMap::from([(
            "data".into(),
            ExportContext {
                by_key: BTreeMap::from([("BDock".into(), vec![])]),
                columns: vec![],
            },
        )]);
        let content = BTreeMap::from([(
            "docs".into(),
            ContentContext {
                pages: vec![ContentPage {
                    title: "Water".into(),
                    slug: "water".into(),
                    weight: 100,
                    hidden: false,
                    section: None,
                    source_path: "/water.md".into(),
                    date: None,
                    summary: None,
                    image: None,
                    url_path: String::new(),
                }],
            },
        )]);
        let output = tempfile::tempdir().unwrap();
        generate_site(
            &config,
            &exports,
            &content,
            &read,
            output.path(),
            "/",
            None,
            "first",
            Default::default(),
        )
        .unwrap();
        let catalog_path = output.path().join(analytics::CATALOG_PATH);
        let before = std::fs::read(&catalog_path).unwrap();
        let catalog: Value = serde_json::from_slice(&before).unwrap();
        let uris: Vec<_> = catalog["entries"]
            .as_array()
            .unwrap()
            .iter()
            .map(|entry| entry["page_uri"].as_str().unwrap())
            .collect();
        assert_eq!(
            uris,
            [
                "/noyo-harbor/",
                "/noyo-harbor/sites/BDock",
                "/noyo-harbor/water"
            ]
        );
        assert_eq!(catalog["entries"][1]["title"], "Dock <\"&>");
        let reader = ParquetRecordBatchReaderBuilder::try_new(
            std::fs::File::open(output.path().join(analytics::PAGES_PATH)).unwrap(),
        )
        .unwrap();
        let schema = reader.schema().clone();
        let batches = reader
            .build()
            .unwrap()
            .collect::<Result<Vec<_>, _>>()
            .unwrap();
        let inventory = concat_batches(&schema, &batches).unwrap();
        assert_eq!(inventory.num_rows(), uris.len());
        assert_eq!(inventory.num_columns(), 3);
        let column = |index| {
            inventory
                .column(index)
                .as_any()
                .downcast_ref::<StringArray>()
                .unwrap()
        };
        for (row, uri) in uris.iter().enumerate() {
            assert_eq!(column(0).value(row), "noyo");
            assert_eq!(column(1).value(row), *uri);
            assert_eq!(column(2).value(row), "Noyo");
        }
        for path in ["index.html", "water.html", "sites/BDock.html"] {
            let html = std::fs::read_to_string(output.path().join(path)).unwrap();
            assert_eq!(html.matches("data-watertown-analytics=").count(), 1);
            assert!(html.contains("data-endpoint=\"/_analytics/view\""));
            assert!(html.contains("src=\"/noyo-harbor/_analytics/view-"));
        }
        for path in ["water.html", "sites/BDock.html"] {
            let html = std::fs::read_to_string(output.path().join(path)).unwrap();
            assert!(html.contains(r#"class="top-bar-back" href="/""#));
            assert!(html.contains(r#"href="/noyo-harbor/theme.css""#));
        }
        let home = std::fs::read_to_string(output.path().join("index.html")).unwrap();
        assert!(home.contains("<div id=\"passthrough\">Raw HTML</div>"));
        for path in [
            "analytics/index.html",
            "private/index.html",
            "opted-out/index.html",
        ] {
            assert!(
                !std::fs::read_to_string(output.path().join(path))
                    .unwrap()
                    .contains("data-watertown-analytics=")
            );
        }
        generate_site(
            &config,
            &exports,
            &content,
            &read,
            output.path(),
            "/",
            None,
            "later",
            Default::default(),
        )
        .unwrap();
        assert_eq!(before, std::fs::read(&catalog_path).unwrap());

        // Disabled configuration must not change even the generated HTML bytes.
        config.analytics.as_mut().unwrap().enabled = false;
        let disabled = tempfile::tempdir().unwrap();
        generate_site(
            &config,
            &exports,
            &content,
            &read,
            disabled.path(),
            "/",
            None,
            "",
            Default::default(),
        )
        .unwrap();
        config.analytics = None;
        let baseline = tempfile::tempdir().unwrap();
        generate_site(
            &config,
            &exports,
            &content,
            &read,
            baseline.path(),
            "/",
            None,
            "",
            Default::default(),
        )
        .unwrap();
        for path in ["index.html", "water.html", "sites/BDock.html"] {
            assert_eq!(
                std::fs::read(disabled.path().join(path)).unwrap(),
                std::fs::read(baseline.path().join(path)).unwrap()
            );
        }
        assert!(!disabled.path().join("_analytics").exists());
    }

    #[test]
    fn analytics_metadata_is_escaped_in_every_layout() {
        for layout in [
            "default",
            "page",
            "blog",
            "data",
            "logs",
            "explore",
            "documentation",
        ] {
            let mut config: SiteConfig = serde_yaml::from_str(
                r#"
site: {title: Test}
analytics: {enabled: true, site_id: test}
routes:
  - {name: home, type: static, slug: 'a"&<', page: /page.md}
"#,
            )
            .unwrap();
            if layout == "documentation" {
                config.documentation = Some(crate::config::DocumentationConfig {
                    version: 1,
                    source_root: "/".into(),
                    include_roots: vec![],
                });
            }
            let read = |_: &str| Ok(format!("---\ntitle: Test\nlayout: {layout}\n---\nPage"));
            let output = tempfile::tempdir().unwrap();
            generate_site(
                &config,
                &BTreeMap::new(),
                &BTreeMap::new(),
                &read,
                output.path(),
                "/",
                None,
                "",
                Default::default(),
            )
            .unwrap();
            let html = std::fs::read_to_string(output.path().join("a\"&</index.html")).unwrap();
            assert_eq!(
                html.matches("data-watertown-analytics=").count(),
                1,
                "{layout}"
            );
            assert!(
                html.contains("data-page-uri=\"/a&quot;&amp;&lt;/\""),
                "{html}"
            );
        }
    }

    #[tokio::test]
    async fn recursive_analytics_catalogs_remain_independent_and_preview_disables_all() {
        let persistence: Arc<dyn tinyfs::PersistenceLayer> =
            Arc::new(tinyfs::MemoryPersistence::default());
        let fs = tinyfs::FS::from_arc(persistence.clone());
        let root = fs.root().await.unwrap();
        let _ = root.create_dir_all("/noyo/child").await.unwrap();
        let cache = tempfile::tempdir().unwrap();
        let ctx = tinyfs::ProviderContext::new(
            Arc::new(datafusion::prelude::SessionContext::new()),
            persistence,
        )
        .with_cache_dir(cache.path().into());
        let base_config = |id: &str| -> SiteConfig {
            serde_yaml::from_str(&format!(
                "site: {{title: Test}}\nanalytics: {{enabled: true, site_id: {id}, endpoint: /_analytics/{id}/view}}\nroutes:\n  - {{name: home, type: static, slug: '', page: /index.md}}\n"
            )).unwrap()
        };
        let mut parent = base_config("caspar-water");
        parent.subsites.push(crate::config::SubsiteConfig {
            name: "noyo".into(),
            path: "/noyo".into(),
            config: "/config.yaml".into(),
            base_url: Some("/noyo-harbor/".into()),
        });
        let mut noyo = base_config("noyo");
        noyo.subsites.push(crate::config::SubsiteConfig {
            name: "child".into(),
            path: "/child".into(),
            config: "/config.yaml".into(),
            base_url: Some("/noyo-harbor/child/".into()),
        });
        let mut child = base_config("child");
        child.analytics = None;
        for (path, config) in [
            ("/noyo/config.yaml", &noyo),
            ("/noyo/child/config.yaml", &child),
        ] {
            root.write_file_path_from_slice(
                path,
                serde_yaml::to_string(config).unwrap().as_bytes(),
            )
            .await
            .unwrap();
        }
        for path in ["/index.md", "/noyo/index.md", "/noyo/child/index.md"] {
            root.write_file_path_from_slice(path, b"---\ntitle: Home\n---\nPage")
                .await
                .unwrap();
        }
        for preview in [false, true] {
            let output = tempfile::tempdir().unwrap();
            let mut registry = BuildRegistry::default();
            build_site_tree(
                &parent,
                &root,
                &ctx,
                output.path(),
                "/",
                preview,
                &mut registry,
            )
            .await
            .unwrap();
            registry.finish().unwrap();
            for (mount, id, uri) in [
                ("", "caspar-water", "/"),
                ("noyo-harbor/", "noyo", "/noyo-harbor/"),
            ] {
                let catalog_path = output.path().join(mount).join(analytics::CATALOG_PATH);
                if preview {
                    assert!(!catalog_path.exists());
                    assert!(
                        !std::fs::read_to_string(output.path().join(mount).join("index.html"))
                            .unwrap()
                            .contains("data-watertown-analytics")
                    );
                } else {
                    let catalog: Value =
                        serde_json::from_slice(&std::fs::read(catalog_path).unwrap()).unwrap();
                    assert_eq!(catalog["site_id"], id);
                    assert_eq!(catalog["entries"].as_array().unwrap().len(), 1);
                    assert_eq!(catalog["entries"][0]["page_uri"], uri);
                }
            }
            assert!(output.path().join("noyo-harbor/child/index.html").exists());
            assert!(!output.path().join("noyo-harbor/child/_analytics").exists());
        }
    }

    #[test]
    fn test_iso_date_to_rfc2822() {
        let result = iso_date_to_rfc2822("2025-03-10").unwrap();
        assert!(
            result.contains("10 Mar 2025"),
            "Expected RFC 2822: {}",
            result
        );
        assert!(result.contains("12:00:00"), "Expected noon: {}", result);
    }

    #[test]
    fn test_iso_date_to_rfc2822_invalid() {
        assert!(iso_date_to_rfc2822("not-a-date").is_none());
        assert!(iso_date_to_rfc2822("").is_none());
    }

    #[test]
    fn test_generate_feed() {
        use crate::config::{FeedConfig, SiteMeta};
        use tempfile::TempDir;

        let output_dir = TempDir::new().unwrap();
        let config = SiteConfig {
            analytics: None,
            documentation: None,
            strict: false,
            site: SiteMeta {
                title: "Test Blog".to_string(),
                base_url: "/".to_string(),
                home_url: None,
                site_url: Some("https://example.com".to_string()),
                github_url: None,
                default_range: None,
            },
            content: vec![],
            exports: vec![],
            reports: BTreeMap::new(),
            matrix: None,
            routes: vec![],
            partials: BTreeMap::new(),
            static_assets: vec![],
            sidebar: vec![],
            feed: Some(FeedConfig {
                section: "Blog".to_string(),
                content: Some("pages".to_string()),
                description: Some("A test blog".to_string()),
            }),
            theme: std::collections::BTreeMap::new(),
            subsites: vec![],
            footer: None,
            header: None,
            metric_registry: std::collections::BTreeMap::new(),
            metric_captions: std::collections::BTreeMap::new(),
            labels: std::collections::BTreeMap::new(),
            explore: None,
            status_grid: None,
        };

        let mut content_pages: BTreeMap<String, Vec<ContentPage>> = BTreeMap::new();
        content_pages.insert(
            "pages".to_string(),
            vec![
                ContentPage {
                    title: "First Post".to_string(),
                    slug: "first-post".to_string(),
                    weight: 100,
                    hidden: false,
                    section: Some("Blog".to_string()),
                    source_path: "/content/first-post.md".to_string(),
                    date: Some("2025-01-15".to_string()),
                    summary: Some("My first post".to_string()),
                    image: None,
                    url_path: "/blog/first-post".to_string(),
                },
                ContentPage {
                    title: "Second Post".to_string(),
                    slug: "second-post".to_string(),
                    weight: 100,
                    hidden: false,
                    section: Some("Blog".to_string()),
                    source_path: "/content/second-post.md".to_string(),
                    date: Some("2025-02-20".to_string()),
                    summary: None,
                    image: None,
                    url_path: "/blog/second-post".to_string(),
                },
                ContentPage {
                    title: "Hidden Post".to_string(),
                    slug: "hidden".to_string(),
                    weight: 100,
                    hidden: true,
                    section: Some("Blog".to_string()),
                    source_path: "/content/hidden.md".to_string(),
                    date: Some("2025-03-01".to_string()),
                    summary: None,
                    image: None,
                    url_path: "/blog/hidden".to_string(),
                },
                ContentPage {
                    title: "Not Blog".to_string(),
                    slug: "about".to_string(),
                    weight: 100,
                    hidden: false,
                    section: Some("Main".to_string()),
                    source_path: "/content/about.md".to_string(),
                    date: None,
                    summary: None,
                    image: None,
                    url_path: "/about".to_string(),
                },
            ],
        );

        generate_feed(&config, &content_pages, output_dir.path()).unwrap();

        let feed_path = output_dir.path().join("feed.xml");
        assert!(feed_path.exists(), "feed.xml should be created");

        let xml = std::fs::read_to_string(&feed_path).unwrap();
        assert!(
            xml.contains("<title>Test Blog</title>"),
            "Channel title: {}",
            xml
        );
        assert!(xml.contains("https://example.com"), "Channel link: {}", xml);
        assert!(xml.contains("A test blog"), "Channel description: {}", xml);
        assert!(xml.contains("First Post"), "First post title: {}", xml);
        assert!(xml.contains("Second Post"), "Second post title: {}", xml);
        assert!(
            !xml.contains("Hidden Post"),
            "Hidden post excluded: {}",
            xml
        );
        assert!(!xml.contains("Not Blog"), "Non-blog excluded: {}", xml);
        assert!(
            xml.contains("https://example.com/blog/first-post.html"),
            "First post link uses url_path: {}",
            xml
        );
        assert!(
            xml.contains("https://example.com/blog/second-post.html"),
            "Second post link uses url_path: {}",
            xml
        );
        assert!(xml.contains("My first post"), "First post summary: {}", xml);
        // Second Post should appear before First Post (date desc)
        let second_pos = xml.find("Second Post").unwrap();
        let first_pos = xml.find("First Post").unwrap();
        assert!(second_pos < first_pos, "Newest post should be first");
    }

    #[test]
    fn test_generate_feed_no_site_url() {
        use crate::config::SiteMeta;
        use tempfile::TempDir;

        let output_dir = TempDir::new().unwrap();
        let config = SiteConfig {
            analytics: None,
            documentation: None,
            strict: false,
            site: SiteMeta {
                title: "Test".to_string(),
                base_url: "/".to_string(),
                home_url: None,
                site_url: None,
                github_url: None,
                default_range: None,
            },
            content: vec![],
            exports: vec![],
            reports: BTreeMap::new(),
            matrix: None,
            routes: vec![],
            partials: BTreeMap::new(),
            static_assets: vec![],
            sidebar: vec![],
            feed: None,
            theme: std::collections::BTreeMap::new(),
            subsites: vec![],
            footer: None,
            header: None,
            metric_registry: std::collections::BTreeMap::new(),
            metric_captions: std::collections::BTreeMap::new(),
            labels: std::collections::BTreeMap::new(),
            explore: None,
            status_grid: None,
        };
        let content: BTreeMap<String, Vec<ContentPage>> = BTreeMap::new();

        // Should error because site_url is missing
        let result = generate_feed(&config, &content, output_dir.path());
        assert!(result.is_err());
    }

    #[tokio::test]
    async fn format_export_distinguishes_an_empty_glob_from_a_missing_exact_source() {
        let persistence: Arc<dyn tinyfs::PersistenceLayer> =
            Arc::new(tinyfs::MemoryPersistence::default());
        let fs = tinyfs::FS::from_arc(persistence.clone());
        let root = fs.root().await.unwrap();
        let ctx = tinyfs::ProviderContext::new_for_testing(persistence);
        let output = tempfile::tempdir().unwrap();
        let mut config: SiteConfig = serde_yaml::from_str(
            "site:\n  title: Readings\n  base_url: /\nexports:\n  - name: readings\n    pattern: 'csv:///*.csv'\n",
        ).unwrap();
        let (files, _) =
            run_format_provider_export(&config.exports[0], &root, &ctx, output.path(), &config)
                .await
                .unwrap();
        assert!(files.is_empty());
        config.exports[0].pattern = "csv:///required.csv".into();
        config.exports[0].allow_empty = true;
        let error =
            run_format_provider_export(&config.exports[0], &root, &ctx, output.path(), &config)
                .await
                .unwrap_err();
        assert!(error.to_string().contains("/required.csv"), "{error}");
    }

    #[test]
    fn required_empty_export_retains_the_source_as_a_diagnostic() {
        let mut config: SiteConfig = serde_yaml::from_str(
            "site:\n  title: Readings\n  base_url: /\nexports:\n  - name: readings\n    pattern: /expired\n",
        ).unwrap();
        let error = check_export_result(&config.exports[0], "/expired", &[]).unwrap_err();
        let cause = error.downcast::<sprintr::Reason>().unwrap();
        assert_eq!(
            cause.to_string(),
            "Other: No files were exported for: /expired"
        );
        config.exports[0].allow_empty = true;
        check_export_result(&config.exports[0], "/expired", &[]).unwrap();
    }

    #[tokio::test]
    async fn test_hledger_financial_export_preserves_exact_amounts() {
        use datafusion::arrow::array::{Date32Array, Decimal128Array, StringArray};
        use datafusion::prelude::{ParquetReadOptions, SessionContext};

        let journal = b"2026-01-01 Example ; party: party-0042, cycle: 2026-01\n    Expenses:Office  $10.10\n    Assets:Bank\n";
        let persistence: Arc<dyn tinyfs::PersistenceLayer> =
            Arc::new(tinyfs::MemoryPersistence::default());
        let fs = tinyfs::FS::from_arc(persistence.clone());
        let root = fs.root().await.expect("root");
        root.write_file_path_from_slice("/demo.journal", journal)
            .await
            .expect("journal");
        let output = tempfile::tempdir().expect("output");
        let cache = tempfile::tempdir().expect("cache");
        let session = Arc::new(SessionContext::new());
        let provider_ctx = tinyfs::ProviderContext::new(session.clone(), persistence)
            .with_cache_dir(cache.path().to_path_buf());
        let config: SiteConfig = serde_yaml::from_str(
            "site:\n  title: Finance\n  base_url: /\nexports:\n  - name: ledger\n    pattern: 'hledger:///*.journal'\n    timestamp_column: date\n",
        ).expect("config");
        let data_dir = output.path().join("data");
        let (files, columns) = run_format_provider_export(
            &config.exports[0],
            &root,
            &provider_ctx,
            &data_dir,
            &config,
        )
        .await
        .expect("financial export");
        assert!(columns.contains(&"amount".to_string()));
        assert!(columns.contains(&"transaction_sequence".to_string()));
        assert!(columns.contains(&"tag_party".to_string()));
        assert!(columns.contains(&"tag_cycle".to_string()));
        let files: Vec<_> = files.values().flatten().collect();
        assert_eq!(files.len(), 1);
        let file = output.path().join(files[0].file.trim_start_matches('/'));
        session
            .register_parquet(
                "exported",
                file.to_str().expect("path"),
                ParquetReadOptions::default(),
            )
            .await
            .expect("read exported parquet");
        let result = session
            .sql("SELECT date, amount, tag_party, tag_cycle FROM exported WHERE account = 'Assets:Bank'")
            .await
            .expect("query")
            .collect()
            .await
            .expect("result");
        let amount = result[0]
            .column(1)
            .as_any()
            .downcast_ref::<Decimal128Array>()
            .expect("decimal");
        assert_eq!(amount.scale(), 18);
        assert_eq!(amount.value(0), -10_100_000_000_000_000_000);
        assert!(result[0].column(0).as_any().is::<Date32Array>());
        let party = datafusion::arrow::compute::cast(
            result[0].column(2),
            &datafusion::arrow::datatypes::DataType::Utf8,
        )
        .expect("party as Utf8");
        let cycle = datafusion::arrow::compute::cast(
            result[0].column(3),
            &datafusion::arrow::datatypes::DataType::Utf8,
        )
        .expect("cycle as Utf8");
        assert_eq!(
            party
                .as_any()
                .downcast_ref::<StringArray>()
                .expect("party")
                .value(0),
            "party-0042"
        );
        assert_eq!(
            cycle
                .as_any()
                .downcast_ref::<StringArray>()
                .expect("cycle")
                .value(0),
            "2026-01"
        );
    }

    #[tokio::test]
    async fn test_hledger_sitegen_rejects_unsupported_includes() {
        let persistence: Arc<dyn tinyfs::PersistenceLayer> =
            Arc::new(tinyfs::MemoryPersistence::default());
        let fs = tinyfs::FS::from_arc(persistence.clone());
        let root = fs.root().await.expect("root");
        root.write_file_path_from_slice("/books.journal", b"include cycles/*.journal\n")
            .await
            .expect("journal");
        let output = tempfile::tempdir().expect("output");
        let provider_ctx = tinyfs::ProviderContext::new_for_testing(persistence);
        let config: SiteConfig = serde_yaml::from_str(
            "site:\n  title: Finance\n  base_url: /\nexports:\n  - name: ledger\n    pattern: 'hledger:///*.journal'\n    timestamp_column: date\n",
        ).expect("config");
        let error = run_format_provider_export(
            &config.exports[0],
            &root,
            &provider_ctx,
            output.path(),
            &config,
        )
        .await
        .expect_err("includes must fail")
        .to_string();
        assert!(error.contains("unsupported include"), "{error}");
    }

    #[tokio::test]
    async fn test_hledger_sitegen_annotation_schema_drift_and_conflicts() {
        use datafusion::arrow::array::{Array, StringArray};
        use datafusion::prelude::{ParquetReadOptions, SessionContext};

        for collision in [false, true] {
            let persistence: Arc<dyn tinyfs::PersistenceLayer> =
                Arc::new(tinyfs::MemoryPersistence::default());
            let fs = tinyfs::FS::from_arc(persistence.clone());
            let root = fs.root().await.expect("root");
            let first_tag = if collision {
                "party-id: first"
            } else {
                "party: first"
            };
            let second_tag = if collision {
                "party_id: second"
            } else {
                "cycle: 2026-02"
            };
            for (name, annotation) in [("first", first_tag), ("second", second_tag)] {
                let journal = format!("2026-01-01 Example ; {annotation}\n    A  $1\n    B\n");
                root.write_file_path_from_slice(&format!("/{name}.journal"), journal.as_bytes())
                    .await
                    .expect("journal");
            }
            let output = tempfile::tempdir().expect("output");
            let session = Arc::new(SessionContext::new());
            let provider_ctx = tinyfs::ProviderContext::new(session.clone(), persistence);
            let config: SiteConfig = serde_yaml::from_str(
                "site:\n  title: Finance\n  base_url: /\nexports:\n  - name: ledger\n    pattern: 'hledger:///*.journal'\n    timestamp_column: date\n",
            ).expect("config");
            let result = run_format_provider_export(
                &config.exports[0],
                &root,
                &provider_ctx,
                &output.path().join("data"),
                &config,
            )
            .await;
            if collision {
                let error = result.expect_err("annotation name collision").to_string();
                assert!(error.contains("annotation schemas"), "{error}");
            } else {
                let (files, columns) = result.expect("export");
                assert!(columns.contains(&"tag_party".to_string()));
                assert!(columns.contains(&"tag_cycle".to_string()));
                let paths: Vec<_> = files
                    .values()
                    .flatten()
                    .map(|file| {
                        output
                            .path()
                            .join(file.file.trim_start_matches('/'))
                            .to_str()
                            .expect("path")
                            .to_string()
                    })
                    .collect();
                let mut schemas = Vec::new();
                for path in &paths {
                    let frame = session
                        .read_parquet(path.as_str(), ParquetReadOptions::default())
                        .await
                        .expect("read file schema");
                    schemas.push(frame.schema().as_arrow().clone());
                }
                let merged = datafusion::arrow::datatypes::Schema::try_merge(schemas)
                    .expect("merge exported annotation schemas");
                let frame = session
                    .read_parquet(paths, ParquetReadOptions::default().schema(&merged))
                    .await
                    .expect("read schemas with different annotation columns");
                _ = session
                    .register_table("journals", frame.into_view())
                    .expect("register");
                let batches = session.sql("SELECT tag_party, tag_cycle FROM journals WHERE account = 'A' ORDER BY source")
                    .await.expect("query").collect().await.expect("rows");
                let batch =
                    datafusion::arrow::compute::concat_batches(&batches[0].schema(), &batches)
                        .expect("concatenate");
                let party_values = datafusion::arrow::compute::cast(
                    batch.column(0),
                    &datafusion::arrow::datatypes::DataType::Utf8,
                )
                .expect("parties as Utf8");
                let cycle_values = datafusion::arrow::compute::cast(
                    batch.column(1),
                    &datafusion::arrow::datatypes::DataType::Utf8,
                )
                .expect("cycles as Utf8");
                let parties = party_values
                    .as_any()
                    .downcast_ref::<StringArray>()
                    .expect("parties");
                let cycles = cycle_values
                    .as_any()
                    .downcast_ref::<StringArray>()
                    .expect("cycles");
                assert_eq!(batch.num_rows(), 2);
                assert_eq!(parties.value(0), "first");
                assert!(parties.is_null(1));
                assert!(cycles.is_null(0));
                assert_eq!(cycles.value(1), "2026-02");
            }
        }
    }

    #[tokio::test]
    async fn test_hledger_sitegen_rejects_conflicting_annotation_values() {
        let persistence: Arc<dyn tinyfs::PersistenceLayer> =
            Arc::new(tinyfs::MemoryPersistence::default());
        let fs = tinyfs::FS::from_arc(persistence.clone());
        let root = fs.root().await.expect("root");
        root.write_file_path_from_slice(
            "/conflicting.journal",
            b"2026-01-01 Example ; party: first\n    A  $1 ; party: second\n    B\n",
        )
        .await
        .expect("journal");
        let output = tempfile::tempdir().expect("output");
        let provider_ctx = tinyfs::ProviderContext::new_for_testing(persistence);
        let config: SiteConfig = serde_yaml::from_str(
            "site:\n  title: Finance\n  base_url: /\nexports:\n  - name: ledger\n    pattern: 'hledger:///*.journal'\n    timestamp_column: date\n",
        ).expect("config");
        let error = run_format_provider_export(
            &config.exports[0],
            &root,
            &provider_ctx,
            output.path(),
            &config,
        )
        .await
        .expect_err("conflicting values must fail")
        .to_string();
        assert!(
            error.contains("conflicting values for annotation 'party'"),
            "{error}"
        );
    }
}
