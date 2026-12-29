// SPDX-FileCopyrightText: 2025 Caspar Water Company
//
// SPDX-License-Identifier: Apache-2.0

use super::TemporalReduceSqlFile;
use super::config::{parse_nesting_resolutions, partial_aggregate_cfg_canonical};
use super::membership::{
    DiscoveredSources, bounded_source_set, builtin_source_provider, require_complete_coverage,
};
use super::sql::AggSqlPieces;
use crate::cache_identity::Recipe;
use datafusion::common::Column;
use datafusion::logical_expr::{col, lit};
use futures::StreamExt;
use std::sync::Arc;
use std::time::Duration;
use tinyfs::{Result as TinyFSResult, ResultExt};

/// Layout policy: lateness decides which buckets may freeze, the byte target
/// and fixed span backstop decide when to seal, and compaction bounds fan-out.
#[derive(Debug, Clone, Copy)]
pub(crate) struct SealPolicy {
    /// Maximum allowed lateness in seconds; recorded in the manifest because a
    /// change to it invalidates the cache.
    pub lateness_secs: i64,
    /// Seal threshold in bytes; deliberately NOT recorded, because a change to
    /// it invalidates nothing.
    pub target_bytes: u64,
    /// Compaction backstop: how many segments may stay live before adjacent
    /// segments are merged regardless of size class. Also not recorded, for the same
    /// reason.
    pub max_segments: usize,
}

/// Result of building one resolution level of the segment cache. The
/// `provider` is the `ListingTable` over that level's segments + hot (in
/// mergeable-partials form), which the next-coarser level folds and which the
/// final level wraps in a read-time reconstruction view. `digest` identifies
/// the level's output artifacts (the coarser level records it as its
/// `source_digest`);
/// `changed` feeds the export hint and the coarser level's unsealing;
/// `rebuilt` is true when this level was
/// wiped and rebuilt from scratch (a non-append change), which forces the next
/// coarser level to rebuild too.
struct LevelBuild {
    provider: Arc<dyn datafusion::catalog::TableProvider>,
    digest: String,
    changed: LevelChange,
    rebuilt: bool,
}

/// Which output buckets a level changed this build.
///
/// This used to be a bare `Option<i64>` carrying three different meanings on
/// the same `None`: "nothing changed" (reuse), "everything changed" (rebuild),
/// and "the dirty range is unbounded" (a source version with no recorded event
/// range). That conflation is harmless for the export hint, which treats every
/// `None` as "rewrite all", but it is not harmless for the coarser level, which
/// must unseal EVERYTHING in the last two cases and NOTHING in the first.
/// Spelling the three out keeps a reader of one from silently behaving like a
/// reader of another.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum LevelChange {
    /// Nothing changed; the level was served from cache untouched.
    Nothing,
    /// Every bucket at or after this one (epoch seconds, bucket-aligned).
    Since(i64),
    /// The whole axis: a rebuild, or a dirty range with no lower bound.
    Everything,
}

impl LevelChange {
    /// The dirty point to hand `unseal_from`, whose `None` means "the whole
    /// axis". Returns `None` for [`LevelChange::Nothing`] too, so callers must
    /// check that case before calling.
    fn dirty_lo(self) -> Option<i64> {
        match self {
            LevelChange::Since(s) => Some(s),
            LevelChange::Nothing | LevelChange::Everything => None,
        }
    }

    fn export_change(self) -> tinyfs::ExportChange {
        match self {
            LevelChange::Nothing => tinyfs::ExportChange::Unchanged,
            LevelChange::Since(s) => tinyfs::ExportChange::Since(s),
            LevelChange::Everything => tinyfs::ExportChange::Everything,
        }
    }

    /// The lower -- i.e. more inclusive -- of two dirty ranges.
    ///
    /// [`LevelChange::Everything`] absorbs anything, [`LevelChange::Nothing`] is
    /// the identity, and two bounded ranges keep the earlier point. Used where a
    /// level has more than one independent reason to believe its sealed history
    /// is stale and must honour all of them at once.
    fn min(self, other: LevelChange) -> LevelChange {
        match (self, other) {
            (LevelChange::Everything, _) | (_, LevelChange::Everything) => LevelChange::Everything,
            (LevelChange::Nothing, o) => o,
            (s, LevelChange::Nothing) => s,
            (LevelChange::Since(a), LevelChange::Since(b)) => LevelChange::Since(a.min(b)),
        }
    }
}

impl TemporalReduceSqlFile {
    /// Attempt to serve this resolution from the incremental partial-aggregate
    /// cache, returning `Ok(None)` to fall back to the single-pass delegate
    /// when the rollup preconditions are not met.
    ///
    /// The rollup computes decomposable partials once per immutable source
    /// version, caches them on disk, and merges them by time bucket. A new
    /// ingest version therefore costs O(new rows) instead of O(history).
    ///
    /// Preconditions for the rollup path:
    /// - a pond cache directory is configured;
    /// - the input has no transforms, so partials can be computed directly from
    ///   the parsed source rows;
    /// - the input's parsed rows are reachable per version -- either the scheme
    ///   is a format provider whose leaves the format cache memoizes, or the
    ///   source is already pond-native Parquet (`series:///`, `table:///`),
    ///   which needs no parse and therefore no cache.
    pub(super) async fn try_partial_aggregate_provider(
        &self,
        id: tinyfs::FileID,
        context: &tinyfs::ProviderContext,
    ) -> TinyFSResult<Option<Arc<dyn datafusion::catalog::TableProvider>>> {
        let Some(cache_dir) = context.cache_dir().map(std::path::Path::to_path_buf) else {
            return Ok(None);
        };

        if self
            .config
            .transforms
            .as_ref()
            .is_some_and(|t| !t.is_empty())
        {
            return Ok(None);
        }

        let scheme = self.config.in_pattern.scheme();

        // A format provider memoizes its parse in the format cache, and the
        // partials are computed from those cached leaves. A pond-native Parquet
        // source has no parse to memoize: it is already columnar, so its own
        // version files ARE the leaves. Both reach the same place; only the
        // route differs.
        let format_provider = crate::FormatRegistry::get_provider(scheme);
        let builtin_scheme = crate::SchemeRegistry::is_builtin(scheme);
        if format_provider.is_none() && !builtin_scheme {
            return Ok(None);
        }

        // Format-backed sources can prove an unchanged complete source map
        // from the persistence snapshot without resolving the input glob.
        // Builtin sources still need their entry types before eligibility and
        // lineage can be classified.
        let mut source_files = if format_provider.is_some() {
            None
        } else {
            let source_files = self.resolve_source_files().await?;
            if source_files.is_empty() {
                return Ok(None);
            }
            Some(source_files)
        };

        let fs = self.context.context.filesystem();
        let mut provider_api =
            crate::Provider::with_context(Arc::new(fs), Arc::new(self.context.context.clone()));
        if let Ok(root) = self.context.root().await {
            provider_api = provider_api.with_root(root);
        }

        // A builtin source must actually be Parquet to be read without a format
        // provider. A dynamic query is eligible only when it declares recursive
        // immutable lineage and bounded execution; otherwise there is no stable
        // freshness key and the conservative single-pass delegate remains the
        // only correct option.
        let builtin_sources = source_files.as_ref().is_some_and(|source_files| {
            format_provider.is_none()
                && source_files.iter().all(|np| {
                    let et = np.id().entry_type();
                    et.is_parquet_file() && !et.is_dynamic()
                })
        });
        let derived_lineage = if format_provider.is_none() && !builtin_sources {
            self.source_lineage(&provider_api).await?
        } else {
            None
        };
        if format_provider.is_none() && !builtin_sources && derived_lineage.is_none() {
            return Ok(None);
        }

        // Non-`None` selects the pond-native route: these nodes' own version
        // files are the leaves the partials are computed from.
        let builtin_source_ids: Option<Vec<tinyfs::FileID>> = if builtin_sources {
            Some(
                source_files
                    .as_ref()
                    .expect("builtin source classification requires resolved files")
                    .iter()
                    .map(tinyfs::NodePath::id)
                    .collect(),
            )
        } else {
            None
        };

        // The finest resolution aggregates the sources directly; every coarser
        // resolution folds the next-finer resolution's segments, so no level
        // rescans raw history more than once. The cache namespace is therefore
        // shared across all resolutions of the same site.
        let resolution_durations = parse_nesting_resolutions(&self.config.resolutions)?;
        let Some(finest_interval) = resolution_durations.first().copied() else {
            return Ok(None);
        };

        let lineage_schema_path = derived_lineage
            .as_ref()
            .map(|lineage| self.lineage_schema_cache_path(&cache_dir, lineage));
        let lineage_schema_hit = match (&lineage_schema_path, &derived_lineage) {
            (Some(path), Some(lineage)) => self.load_lineage_schema_cache(path, lineage).await?,
            _ => false,
        };
        let filled = self.filled_config().await?;
        if !lineage_schema_hit
            && let (Some(path), Some(lineage)) = (&lineage_schema_path, &derived_lineage)
        {
            self.write_lineage_schema_cache(path, lineage).await?;
        }
        let pieces = AggSqlPieces::build(&filled)?;
        let cfg_hash = crate::partial_aggregate_cache::cfg_hash(&partial_aggregate_cfg_canonical(
            &filled,
            finest_interval,
            self.source_key(),
        ));

        // Key the cache by the parent site partition, which is shared by every
        // resolution file of this site, so all resolutions share one namespace.
        let site_node_id = id.part_id().to_node_id();
        let policy = SealPolicy {
            lateness_secs: filled.allowed_lateness_secs()?,
            target_bytes: filled.seal_target_bytes(),
            max_segments: filled.max_live_segments(),
        };
        let merged_dir =
            crate::partial_aggregate_cache::merged_dir(&cache_dir, &cfg_hash, &site_node_id);

        // A series contributes once per append, even when two chunks are byte-identical.
        let mut source_nodes: Vec<(tinyfs::NodeID, Vec<tinyfs::FileVersionInfo>)> =
            Vec::with_capacity(source_files.as_ref().map_or(0, Vec::len));
        let mut now: std::collections::BTreeMap<
            String,
            crate::partial_aggregate_cache::SourceRange,
        > = std::collections::BTreeMap::new();
        let finest_res_dir =
            crate::partial_aggregate_cache::segment_res_dir(&merged_dir, finest_interval.as_secs());
        let finest_manifest =
            crate::partial_aggregate_cache::read_verified_segment_manifest(&finest_res_dir)
                .map_other()?;
        // A snapshot recorded under another reduction identity never matches.
        let source_snapshot = context
            .persistence
            .snapshot_identity()
            .await?
            .map(|snapshot| format!("{}:{snapshot}", Recipe::TemporalReduce.identity()));

        // A stable persistence-snapshot identity covers both source membership
        // and every retained version. If it still matches the finest compatible
        // manifest, reuse that complete source-content map instead of issuing
        // one history query per matched file. Backends without this contract,
        // old manifests, and changed snapshots fall through to full discovery.
        let source_identity_cache = if derived_lineage.is_none() {
            source_snapshot.as_ref().map(|snapshot| {
                (
                    self.source_identity_cache_path(&cache_dir),
                    snapshot.clone(),
                )
            })
        } else {
            None
        };
        let mut cached_sources = if derived_lineage.is_none()
            && let Some(snapshot) = source_snapshot.as_ref()
        {
            finest_manifest
                .clone()
                .filter(|manifest| {
                    crate::partial_aggregate_cache::segment_manifest_is_compatible(
                        manifest,
                        policy.lateness_secs,
                    )
                })
                .filter(|manifest| manifest.source_snapshot.as_ref() == Some(snapshot))
                .map(|manifest| manifest.sources)
        } else {
            None
        };
        if cached_sources.is_none()
            && let Some((path, snapshot)) = &source_identity_cache
            && let Some(shared_sources) = self.load_source_identity_cache(path, snapshot).await?
        {
            let manifest = finest_manifest.clone().filter(|manifest| {
                crate::partial_aggregate_cache::segment_manifest_is_compatible(
                    manifest,
                    policy.lateness_secs,
                )
            });
            if manifest.is_some_and(|manifest| manifest.sources == shared_sources) {
                cached_sources = Some(shared_sources);
            }
        }
        let source_snapshot_hit = cached_sources.is_some();

        if let Some(cached_sources) = cached_sources {
            log::debug!(
                "temporal-reduce source snapshot hit: node={id} sources={}",
                cached_sources.len()
            );
            now = cached_sources;
        } else if let Some(lineage) = &derived_lineage {
            let _ = now.insert(
                format!("recipe:{}", lineage.recipe_identity),
                crate::partial_aggregate_cache::SourceRange::UNKNOWN,
            );
            for leaf in &lineage.leaves {
                let range = match (leaf.min_event_time, leaf.max_event_time) {
                    (Some(min_us), Some(max_us)) => {
                        crate::partial_aggregate_cache::SourceRange { min_us, max_us }
                    }
                    _ => crate::partial_aggregate_cache::SourceRange::UNKNOWN,
                };
                let _ = now.insert(leaf.identity.clone(), range);
            }
        } else {
            // Every reduce sharing this source pattern discovers the same
            // sources, so one transaction discovers them once.
            let memo_key = format!(
                "temporal-reduce:discover:{}:{}:{}",
                self.root_identity().await?,
                cache_dir.display(),
                self.source_key()
            );
            let discovered = match context.get_transaction_memo::<DiscoveredSources>(&memo_key) {
                Some(discovered) => discovered,
                None => {
                    if source_files.is_none() {
                        let resolved = self.resolve_source_files().await?;
                        if resolved.is_empty() {
                            return Ok(None);
                        }
                        source_files = Some(resolved);
                    }
                    let discovered = Arc::new(
                        self.discover_sources(
                            &provider_api,
                            source_files
                                .as_ref()
                                .expect("source files resolved for exact discovery"),
                            format_provider.as_deref(),
                            &cache_dir,
                        )
                        .await?,
                    );
                    context.set_transaction_memo(memo_key, discovered.clone())?;
                    discovered
                }
            };
            if discovered.source_nodes.is_empty() {
                return Ok(None);
            }
            source_nodes.clone_from(&discovered.source_nodes);
            now.clone_from(&discovered.identities);
        }
        if !source_snapshot_hit && let Some((path, snapshot)) = &source_identity_cache {
            self.write_source_identity_cache(path, snapshot, &now)
                .await?;
        }

        let ctx = &context.datafusion_session;

        // Let a consumer's full-history `ORDER BY {ts}` over the reduced series
        // stream via a k-way `SortPreservingMergeExec` of the segments + hot
        // file (each declared pre-sorted in `listing_table_for_res_dir`) instead
        // of a `SortExec` that buffers the whole series in memory. DataFusion only
        // splits a ListingTable's files into per-partition, statistics-ordered
        // groups (a prerequisite for that merge) when this execution option is
        // set; it is off by default. The rollup provider is built and later
        // queried on this same shared session, so enabling it here reaches the
        // export/sitegen read path (design §3 O(1)-memory read).
        ctx.state_ref()
            .write()
            .config_mut()
            .options_mut()
            .execution
            .split_file_groups_by_statistics = true;

        let sanitized_id: String = site_node_id
            .to_string()
            .chars()
            .map(|c| if c.is_ascii_alphanumeric() { c } else { '_' })
            .collect();
        let source_table = format!("__rollup_source_{}_{}", cfg_hash, sanitized_id);

        let ts = filled.time_column.clone();

        // Segment cache (Phase 2) + hierarchical rollup (Phase 3
        // step 2). Each output resolution freezes buckets below a watermark into
        // immutable append-only segments and recomputes only the open hot window, so
        // per-build cost is bounded to ~allowed_lateness instead of all history.
        //
        // Resolutions form a nesting chain (finest .. coarsest). The finest
        // resolution aggregates the SOURCE directly; every coarser resolution is
        // built by folding the *next-finer resolution's* segments + hot
        // (exponentially less input than rescanning the source), which is exact
        // because the stored partials are associative and the intervals nest. We build the chain finest-first up to this file's
        // resolution, so a consumer of any resolution transparently materializes
        // the finer levels it depends on. Each level reuses its cache when
        // unchanged, so this is cheap after the first cold build.
        // Levels to build: finest .. this file's resolution (inclusive).
        let levels: Vec<Duration> = resolution_durations
            .iter()
            .copied()
            .filter(|d| *d <= self.duration)
            .collect();

        let mut finer: Option<(String, Arc<dyn datafusion::catalog::TableProvider>)> = None;
        let mut finer_rebuilt = false;
        // The finer level's dirty point, so a backfill propagates up the chain
        // instead of stopping at the finest resolution.
        let mut finer_changed: LevelChange = LevelChange::Nothing;
        let mut final_level: Option<LevelBuild> = None;

        for (idx, level) in levels.iter().copied().enumerate() {
            let res_dir =
                crate::partial_aggregate_cache::segment_res_dir(&merged_dir, level.as_secs());
            let built = if idx == 0 {
                // Finest resolution: aggregate the sources directly.
                utilities::pond_trace_await!(
                    self.build_level_from_source(
                        ctx,
                        &pieces,
                        &ts,
                        level,
                        &res_dir,
                        finest_manifest.clone(),
                        &cache_dir,
                        scheme,
                        &source_nodes,
                        builtin_source_ids.as_deref(),
                        derived_lineage.is_some(),
                        context,
                        &now,
                        source_snapshot.as_deref(),
                        source_snapshot_hit,
                        &source_table,
                        policy,
                    ),
                    "roll up source at {} seconds",
                    utilities::recording::resolution = level.as_secs()
                )?
            } else {
                // Coarser resolution: fold the next-finer resolution's segments+hot.
                let (finer_digest, finer_provider) =
                    finer.take().expect("non-finest level has a finer level");
                let finer_table = format!(
                    "__rollup_finer_{}_{}_{}",
                    cfg_hash,
                    sanitized_id,
                    level.as_secs()
                );
                let registration =
                    crate::TemporaryTable::register(ctx, &finer_table, finer_provider)
                        .map_other()?;
                let finer_interval = levels[idx - 1];
                let out = utilities::pond_trace_await!(
                    self.build_level_from_finer(
                        ctx,
                        &pieces,
                        &ts,
                        level,
                        finer_interval,
                        &res_dir,
                        &finer_table,
                        &finer_digest,
                        finer_rebuilt,
                        finer_changed,
                        &now,
                        source_snapshot.as_deref(),
                        policy,
                    ),
                    "roll up at {} seconds from {} seconds",
                    utilities::recording::resolution = level.as_secs(),
                    utilities::recording::finer_resolution = finer_interval.as_secs()
                );
                registration.finish_with(out, tinyfs::Error::Other)?
            };
            finer_rebuilt = built.rebuilt;
            finer_changed = built.changed;
            finer = Some((built.digest.clone(), built.provider.clone()));
            final_level = Some(built);
        }

        let final_level = final_level.expect("at least the finest level is always built");
        let (table_provider, digest, export_change) = (
            final_level.provider,
            final_level.digest,
            final_level.changed.export_change(),
        );

        // The segments + hot file store mergeable partials
        // (see partial_aggregate_cache::SEALED_FORMAT); reconstruct the output columns at read
        // time so consumers see identical output (same names, order, values,
        // including Avg = Sum / Count) while the on-disk segments stay associatively
        // foldable for the coarser-from-finer rollup (design §3 / Phase 3). The
        // reconstruction is a passthrough typed projection over the partials
        // listing table: the timestamp column flows through unchanged so the
        // scan's declared ordering (the streaming, O(1)-memory read path) is
        // preserved. Embedding the provider directly also avoids transient
        // session table names and generated built-in SQL.
        let partials = ctx.read_table(table_provider).map_other()?;
        let recon_plan = pieces
            .reconstruct_frame(partials, &ts)
            .map_other_context("rollup reconstruction planning failed")?
            .logical_plan()
            .clone();
        let table_provider: Arc<dyn datafusion::catalog::TableProvider> =
            Arc::new(datafusion::catalog::view::ViewTable::new(
                recon_plan,
                Some("typed temporal-reduce partial reconstruction".to_owned()),
            ));

        let cache_key = crate::TableProviderKey::new(id, crate::VersionSelection::LatestVersion)
            .to_cache_string();
        context.set_table_provider_cache(cache_key, table_provider.clone())?;

        // Publish an export hint so the sitegen export layer can skip rewriting
        // output partitions whose buckets did not change this build. The digest
        // is the manifest digest (stable when content is unchanged); the export
        // reuses partitions strictly before a bounded dirty watermark, skips a
        // recipe-only change, or rewrites all after a full rebuild.
        log::debug!(
            "temporal-reduce export hint: node={id} digest={digest} change={export_change:?}"
        );
        context.set_export_hint(
            &id,
            tinyfs::ExportHint {
                digest,
                change: export_change,
            },
        )?;

        Ok(Some(table_provider))
    }

    /// Oldest and newest output-bucket starts (epoch seconds) over `table`.
    ///
    /// The newest drives the watermark; the oldest bounds how much history is
    /// still active before the first seal. A single aggregate scan computes
    /// both without a per-bucket accumulator.
    async fn output_bucket_bounds_secs(
        &self,
        ctx: &datafusion::prelude::SessionContext,
        table: &str,
        bucket_col: &str,
        output_interval: Duration,
    ) -> TinyFSResult<Option<(i64, i64)>> {
        let frame = query_foundation::plans::reduce::timestamp_bucket_bounds(
            ctx.table(table).await.map_other()?,
            bucket_col,
            output_interval,
        )
        .map_other_context("max-output-bucket planning failed")?;
        let batches = frame
            .collect()
            .await
            .map_other_context("max-output-bucket execution failed")?;
        for batch in &batches {
            if batch.num_rows() == 0 {
                continue;
            }
            let lo = timestamp_scalar_secs(
                datafusion::common::ScalarValue::try_from_array(batch.column(0), 0).map_other()?,
            )?;
            let hi = timestamp_scalar_secs(
                datafusion::common::ScalarValue::try_from_array(batch.column(1), 0).map_other()?,
            )?;
            return Ok(lo.zip(hi));
        }
        Ok(None)
    }

    /// Advance the sealed layout in `res_dir` by folding `input_table` (its
    /// bucket-timestamp column is `in_bucket_col`) into `output_interval`: seal
    /// buckets that have crossed the watermark into a new immutable segment, then
    /// recompute the open hot window. Mutates and persists nothing but the segment /
    /// hot files; updates `m.sealed_hi_secs`, `m.segments`, `m.next_seq`,
    /// `m.hot_digest`. Bounded to the newly-frozen span + the hot window. Shared
    /// by the finest fold (input = shared partials, `time_bucket`) and every
    /// coarser fold (input = the next-finer segments+hot, `ts`).
    async fn seal_and_recompute(
        &self,
        ctx: &datafusion::prelude::SessionContext,
        pieces: &AggSqlPieces,
        ts: &str,
        output_interval: Duration,
        res_dir: &std::path::Path,
        input_table: &str,
        in_bucket_col: &str,
        m: &mut crate::partial_aggregate_cache::SegmentManifest,
        policy: SealPolicy,
    ) -> TinyFSResult<Vec<std::path::PathBuf>> {
        // Event-time frontier: newest output bucket over the input (epoch
        // seconds). Bounded MAX scan, no per-bucket state.
        let data_bounds = utilities::pond_trace_await!(
            self.output_bucket_bounds_secs(ctx, input_table, in_bucket_col, output_interval),
            "Find bucket bounds"
        )?;
        let interval_secs = output_interval.as_secs() as i64;
        let watermark = data_bounds
            .map(|(_, hi)| hi)
            .map(|hi| (hi - m.allowed_lateness_secs).div_euclid(interval_secs) * interval_secs);

        // Seal buckets [sealed_hi, watermark) into a new immutable segment once
        // enough has accumulated to be worth freezing. Bounded to the
        // newly-frozen span.
        //
        // The size gate keeps the segment count proportional to data rather
        // than build frequency. `hot` currently spans [sealed_hi, inf), which
        // contains the frozen span [sealed_hi, wm) a seal would write, so
        // `hot_bytes` from the previous build is an upper bound on the seal's
        // size. Sparse derived output can remain below that target while its
        // upstream graph grows expensive to recreate, so event-time span is a
        // second trigger. Only the sealable backlog counts toward this limit;
        // the allowed-lateness tail remains in hot independently.
        let unsealed_lo_secs = match (m.sealed_hi_secs, data_bounds) {
            (Some(sealed_hi), _) => Some(sealed_hi),
            (None, Some((data_lo, _))) => Some(data_lo),
            (None, None) => None,
        };
        let sealable_backlog_large = match (unsealed_lo_secs, watermark) {
            (Some(unsealed_lo), Some(wm)) => {
                wm.saturating_sub(unsealed_lo)
                    >= crate::partial_aggregate_cache::MAX_ACTIVE_SPAN_SECS
            }
            _ => false,
        };
        if let Some(wm) = watermark
            && m.sealed_hi_secs.is_none_or(|sh| wm > sh)
            && (m.hot_bytes >= policy.target_bytes || sealable_backlog_large)
        {
            let seal = pieces
                .merge_partials_frame(
                    ctx.table(input_table).await.map_other()?,
                    output_interval,
                    ts,
                    in_bucket_col,
                    m.sealed_hi_secs,
                    Some(wm),
                )
                .map_other_context("rollup sealed segment planning failed")?;
            let name = format!("seg-{:08}.parquet", m.next_seq);
            let seg_file = crate::partial_aggregate_cache::segment_path(res_dir, &name);
            let (seg_digest, rows) = utilities::pond_trace_await!(
                self.write_merge_to(seal, &seg_file),
                "Write sealed segment"
            )?;
            if rows > 0 {
                let bytes = tokio::fs::metadata(&seg_file).await.map_other()?.len();
                m.segments.push(crate::partial_aggregate_cache::Segment {
                    name,
                    lo_secs: m.sealed_hi_secs,
                    hi_secs: wm,
                    digest: seg_digest,
                    bytes,
                });
                m.next_seq += 1;
            } else {
                // Empty span (a gap with no data): advance the watermark without
                // recording an empty segment file.
                tokio::fs::remove_file(&seg_file).await.map_other()?;
            }
            m.sealed_hi_secs = Some(wm);
        }

        // Recompute the open hot window [sealed_hi, inf) from the current input --
        // where new appends and within-window late data land. It includes the
        // allowed-lateness tail plus any backlog remaining below the seal gates.
        let hot = pieces
            .merge_partials_frame(
                ctx.table(input_table).await.map_other()?,
                output_interval,
                ts,
                in_bucket_col,
                m.sealed_hi_secs,
                None,
            )
            .map_other_context("rollup hot-window planning failed")?;
        let hot_file = crate::partial_aggregate_cache::hot_path(res_dir);
        let (hot_digest, _rows) = utilities::pond_trace_await!(
            self.write_merge_to(hot, &hot_file),
            "Recompute hot window"
        )?;
        m.hot_digest = Some(hot_digest);
        // Fatal, like the identical stat on a just-sealed segment above.
        // `write_merge_to` has just written this path atomically and a zero-row
        // result still produces a file, so there is no benign way for this to
        // fail -- and the value is not a passing hint: it is PERSISTED, and the
        // seal gate reads it. Defaulting to 0 would record "nothing worth
        // freezing" in the manifest, which disables sealing on the next build
        // and lets the hot window grow unbounded, silently undoing the bound
        // that sealing exists to provide.
        m.hot_bytes = tokio::fs::metadata(&hot_file).await.map_other()?.len();

        self.compact_segments(ctx, pieces, ts, output_interval, res_dir, m, policy)
            .await
    }

    /// Merge adjacent segments until the size-tiered policy is satisfied,
    /// returning the segment files the merges superseded.
    ///
    /// Sealing alone only stops the count growing per build; without compaction
    /// it still grows without bound as data accumulates, and every query opens
    /// every live segment. This is what actually bounds read fan-out.
    ///
    /// The window is chosen by [`crate::size_tier::choose_merge_window`] -- the
    /// same function tlogfs uses to collapse series versions, not a second
    /// implementation of the same idea. Its two properties are what make this
    /// affordable: only same-size-class neighbours merge, so a large accumulated
    /// segment is not rewritten to absorb a few kilobytes; and the ragged-input
    /// backstop merges the CHEAPEST window rather than the oldest, because after
    /// any previous merge the oldest segment IS the large one.
    ///
    /// Superseded files are NOT deleted here. They are returned so the caller can
    /// delete them only after the manifest naming their replacement is durable;
    /// see [`crate::partial_aggregate_cache::remove_superseded`].
    #[allow(clippy::too_many_arguments)]
    async fn compact_segments(
        &self,
        ctx: &datafusion::prelude::SessionContext,
        pieces: &AggSqlPieces,
        ts: &str,
        output_interval: Duration,
        res_dir: &std::path::Path,
        m: &mut crate::partial_aggregate_cache::SegmentManifest,
        policy: SealPolicy,
    ) -> TinyFSResult<Vec<std::path::PathBuf>> {
        let mut superseded: Vec<std::path::PathBuf> = Vec::new();
        loop {
            let sizes: Vec<u64> = m.segments.iter().map(|r| r.bytes).collect();
            let Some(window) = crate::size_tier::choose_merge_window(&sizes, policy.max_segments)
            else {
                break;
            };

            let inputs: Vec<std::path::PathBuf> = m.segments[window.clone()]
                .iter()
                .map(|r| crate::partial_aggregate_cache::segment_path(res_dir, &r.name))
                .collect();
            let table =
                crate::partial_aggregate_cache::listing_table_for_files(&inputs, res_dir, ts)
                    .await
                    .map_other()?;

            // Re-merge the partials of just these segments. Merging partials is
            // associative, so folding a window of segments into one gives exactly
            // what folding the original inputs would have; this is the same
            // property that lets a coarser resolution be built from a finer one.
            let merged_frame = pieces
                .merge_partials_frame(
                    ctx.read_table(table).map_other()?,
                    output_interval,
                    ts,
                    ts,
                    None,
                    None,
                )
                .map_other_context("rollup compaction planning failed")?;
            let name = format!("seg-{:08}.parquet", m.next_seq);
            let out = crate::partial_aggregate_cache::segment_path(res_dir, &name);
            let (digest, rows) = self.write_merge_to(merged_frame, &out).await?;

            if rows == 0 {
                // Cannot happen for non-empty segments (an empty segment is never
                // recorded), but if it did, dropping the inputs would delete
                // data. Leave the layout untouched and stop.
                //
                // The invariant that makes this unreachable is enforced in the
                // seal path, not here, so assert it: a build that starts
                // recording empty segments should fail loudly under test rather
                // than quietly stop compacting and grow its segment count.
                debug_assert!(
                    rows > 0,
                    "compaction of {} non-empty segments produced no rows; \
                     an empty segment must never be recorded",
                    inputs.len()
                );
                tokio::fs::remove_file(&out).await.map_other()?;
                log::warn!(
                    "rollup compaction: merge of {} segments produced no rows; leaving them alone",
                    inputs.len()
                );
                break;
            }

            let bytes = tokio::fs::metadata(&out).await.map_other()?.len();
            let replacement = crate::partial_aggregate_cache::Segment {
                name,
                lo_secs: m.segments[window.start].lo_secs,
                hi_secs: m.segments[window.end - 1].hi_secs,
                digest,
                bytes,
            };
            _ = m.segments.splice(window, [replacement]);
            m.next_seq += 1;
            superseded.extend(inputs);
        }
        Ok(superseded)
    }

    /// Build the finest resolution level by aggregating the SOURCE directly.
    ///
    /// Freshness is keyed on source CONTENT: `sources` maps the blake3 of each
    /// live source version to the event-time range it covers. Unchanged means
    /// Reuse; any difference means Incremental over the dirty range; no
    /// compatible manifest means Rebuild.
    ///
    /// There is no per-version partial cache. The cached source Parquets are
    /// aggregated through a view, pruned to the versions whose recorded
    /// `max_event_time` reaches the range being rebuilt. That prune is what the
    /// partials were really buying -- "do not rescan old versions" -- and it
    /// comes from data tlogfs already records, without a second file population
    /// and without a cache keyed by a version number.
    #[allow(clippy::too_many_arguments)]
    async fn build_level_from_source(
        &self,
        ctx: &datafusion::prelude::SessionContext,
        pieces: &AggSqlPieces,
        ts: &str,
        output_interval: Duration,
        res_dir: &std::path::Path,
        manifest: Option<crate::partial_aggregate_cache::SegmentManifest>,
        cache_dir: &std::path::Path,
        scheme: &str,
        source_nodes: &[(tinyfs::NodeID, Vec<tinyfs::FileVersionInfo>)],
        builtin_sources: Option<&[tinyfs::FileID]>,
        derived_source: bool,
        provider_context: &tinyfs::ProviderContext,
        now: &std::collections::BTreeMap<String, crate::partial_aggregate_cache::SourceRange>,
        source_snapshot: Option<&str>,
        source_snapshot_hit: bool,
        source_table: &str,
        policy: SealPolicy,
    ) -> TinyFSResult<LevelBuild> {
        let manifest = match manifest {
            Some(m)
                if crate::partial_aggregate_cache::segment_manifest_is_compatible(
                    &m,
                    policy.lateness_secs,
                ) =>
            {
                Some(m)
            }
            Some(_) => {
                crate::partial_aggregate_cache::wipe_segment_res_dir(res_dir).map_other()?;
                None
            }
            None => None,
        };
        let previous_output_digest = manifest
            .as_ref()
            .map(crate::partial_aggregate_cache::segment_manifest_digest)
            .transpose()
            .map_other()?;

        enum Plan {
            Reuse,
            /// Rebuild every output bucket at or after this event time (epoch
            /// microseconds). `None` means the whole axis.
            Incremental {
                dirty_lo_us: Option<i64>,
            },
            Rebuild,
        }

        let plan = match &manifest {
            Some(m) if m.sources == *now => Plan::Reuse,
            Some(m) => Plan::Incremental {
                // The dirty range is driven by the SYMMETRIC difference, not
                // just by additions. A digest that vanished matters as much as
                // one that appeared: it means a version was collapsed away or
                // deleted, and the buckets it contributed to must be recomputed
                // from whatever now covers them.
                dirty_lo_us: dirty_lo_us(&m.sources, now),
            },
            None => Plan::Rebuild,
        };

        let (decision, reason) = match &plan {
            Plan::Reuse => ("reuse", "sources_unchanged"),
            Plan::Incremental { .. } => ("incremental", "sources_changed"),
            Plan::Rebuild => ("rebuild", "no_compatible_manifest"),
        };
        utilities::pond_trace_event!(
            "rollup decision {} at {} seconds; current sources {}, previous {}",
            utilities::recording::decision = decision,
            utilities::recording::resolution = output_interval.as_secs(),
            utilities::recording::current_sources = now.len() as u64,
            utilities::recording::previous_sources =
                manifest.as_ref().map_or(0, |m| m.sources.len()) as u64;
            utilities::recording::rollup_input = "source",
            utilities::recording::decision_reason = reason
        );

        if source_snapshot_hit && !matches!(plan, Plan::Reuse) {
            return Err(tinyfs::Error::Other(format!(
                "temporal-reduce source cache changed while planning '{}'; retry the export",
                self.pattern_url
            )));
        }

        if let Plan::Reuse = plan {
            let mut m = manifest.expect("reuse implies a manifest");
            if let Some(source_snapshot) = source_snapshot
                && m.source_snapshot.as_deref() != Some(source_snapshot)
            {
                m.source_snapshot = Some(source_snapshot.to_owned());
                _ = crate::partial_aggregate_cache::write_segment_manifest(res_dir, &m)
                    .await
                    .map_other()?;
            }
            let provider =
                crate::partial_aggregate_cache::listing_table_for_res_dir(res_dir, &m, ts)
                    .await
                    .map_other()?;
            let digest = crate::partial_aggregate_cache::segment_manifest_digest(&m).map_other()?;
            return Ok(LevelBuild {
                provider,
                digest,
                changed: LevelChange::Nothing,
                rebuilt: false,
            });
        }

        let rebuilt = matches!(plan, Plan::Rebuild);
        let (mut m, mut unsealed, mut changed) = match plan {
            Plan::Incremental { dirty_lo_us } => {
                let mut m = manifest.expect("incremental implies a manifest");
                // Floor to the BUCKET, not just to the second. `sealed_hi_secs`
                // is a bucket boundary everywhere else, and every consumer
                // compares it against a bucket START (`merge_partials_frame`
                // filters `date_bin(...) >= lo`). An unaligned watermark would
                // leave the bucket containing the dirty point in neither a
                // segment (they stop at the aligned edge below it) nor the hot
                // window (it starts strictly above it), silently dropping that
                // bucket -- including the very rows that made it dirty. It
                // would also prune source versions at the unaligned point,
                // dropping rows in [bucket_start, dirty_lo) that the bucket
                // still needs.
                let dirty_lo_secs = dirty_lo_us
                    .map(floor_us_to_secs)
                    .map(|s| floor_secs_to_bucket(s, output_interval));
                // Late data is ordinary work now, not a --rebuild error. Buckets
                // at or after the dirty point must be recomputed; those below
                // sealed_hi live in immutable segments, so the segments covering
                // them are UNSEALED -- dropped from the manifest and folded back
                // into the hot window, which the seal path below recomputes from
                // source and re-seals.
                //
                // This works only because segments are keyed by the bucket range
                // they cover, so "which segments hold this instant" is a lookup.
                // Under the old version-keyed layout there was no way to find
                // them again, which is exactly why it had to error instead.
                let mut unsealed = self
                    .preserve_segment_prefix(ctx, &mut m, dirty_lo_secs, res_dir, ts)
                    .await?;
                unsealed.extend(unseal_from(&mut m, dirty_lo_secs, res_dir)?);
                let changed = match dirty_lo_secs {
                    Some(lo) => LevelChange::Since(lo),
                    // An unbounded dirty range is the whole axis, not "nothing".
                    None => LevelChange::Everything,
                };
                (m, unsealed, changed)
            }
            _ => {
                crate::partial_aggregate_cache::wipe_segment_res_dir(res_dir).map_other()?;
                (
                    crate::partial_aggregate_cache::SegmentManifest {
                        format: crate::partial_aggregate_cache::SEALED_FORMAT.to_string(),
                        allowed_lateness_secs: policy.lateness_secs,
                        ..Default::default()
                    },
                    Vec::new(),
                    LevelChange::Everything,
                )
            }
        };

        // Everything the build must be able to see: the hot window
        // [sealed_hi, inf) plus the dirty range. Pruning below this is what
        // keeps an incremental build off the whole history; pruning ABOVE it
        // would silently drop contributing rows, so take the lower of the two.
        let read_lo_us = match (m.sealed_hi_secs, changed.dirty_lo()) {
            (Some(sealed_hi), Some(dirty_lo)) => Some(secs_to_us(sealed_hi.min(dirty_lo))),
            // No watermark means every bucket is hot: read everything.
            (None, _) => None,
            (Some(sealed_hi), None) => Some(secs_to_us(sealed_hi)),
        };

        // Aggregate the sources into partial columns on the fly. This view is
        // what `seal_and_recompute` folds, so it plays exactly the role the
        // partials directory used to -- as a query, not as a file population.
        let provider = if derived_source {
            provider_context.record_dynamic_source_execution(read_lo_us);
            let bounds = read_lo_us.map_or(tinyfs::SeriesReadBounds::NONE, |lo| {
                tinyfs::SeriesReadBounds::from_event_time_lo(lo)
            });
            self.read_source(provider_context, ctx, bounds).await?
        } else {
            match builtin_sources {
                None => {
                    let source_set =
                        bounded_source_set(cache_dir, scheme, source_nodes, read_lo_us);
                    require_complete_coverage(&source_set)?;
                    source_set.table_provider(ctx).await.map_other()?
                }
                // Pond-native Parquet has no sidecars to be missing, so there is no
                // coverage race to defend against here.
                Some(ids) => builtin_source_provider(provider_context, ids, read_lo_us).await?,
            }
        };
        let available: std::collections::HashSet<String> = provider
            .schema()
            .fields()
            .iter()
            .map(|f| f.name().clone())
            .collect();
        let partials_view = format!("{}_partials", source_table);
        let missing = pieces
            .partials
            .iter()
            .filter(|partial| partial.column != "*" && !available.contains(&partial.column))
            .map(|partial| partial.column.clone())
            .collect::<std::collections::BTreeSet<_>>()
            .into_iter()
            .map(|column| (column, arrow::datatypes::DataType::Float64))
            .collect();
        let source = query_foundation::plans::transform::null_pad(
            ctx.read_table(provider).map_other()?,
            missing,
        )
        .map_other_context("rollup source partial padding")?;
        let partials = query_foundation::plans::reduce::reduce_timestamp_windows(
            source,
            &pieces
                .timestamp_recipe(output_interval, ts)
                .map_other_context("rollup source partial recipe")?,
        )
        .map_other_context("rollup source partial planning")?;
        let partials_provider: Arc<dyn datafusion::catalog::TableProvider> =
            Arc::new(datafusion::catalog::view::ViewTable::new(
                partials.logical_plan().clone(),
                Some("typed temporal-reduce source partials".to_owned()),
            ));
        let registration = crate::TemporaryTable::register(ctx, &partials_view, partials_provider)
            .map_other_context("rollup source partial view")?;
        let build = utilities::pond_trace_await!(
            self.seal_and_recompute(
                ctx,
                pieces,
                ts,
                output_interval,
                res_dir,
                &partials_view,
                "time_bucket",
                &mut m,
                policy,
            ),
            "seal and recompute rollup"
        );
        let superseded = registration.finish_with(build, tinyfs::Error::Other)?;

        m.sources = now.clone();
        m.source_snapshot = source_snapshot.map(str::to_owned);
        m.source_digest = None;

        let digest = crate::partial_aggregate_cache::write_segment_manifest(res_dir, &m)
            .await
            .map_other()?;
        if !rebuilt && previous_output_digest.as_ref() == Some(&digest) {
            changed = LevelChange::Nothing;
        }
        // Only now that the manifest naming the merged segments is durable.
        unsealed.extend(superseded);
        crate::partial_aggregate_cache::remove_superseded(&unsealed).await;
        let provider = crate::partial_aggregate_cache::listing_table_for_res_dir(res_dir, &m, ts)
            .await
            .map_other()?;
        Ok(LevelBuild {
            provider,
            digest,
            changed,
            rebuilt,
        })
    }

    /// Build a coarser resolution level by folding the next-finer level's segments +
    /// hot (`finer_table`, bucket column `ts`) into `output_interval` (Phase 3
    /// step 2). Freshness is keyed on the finer level's manifest digest
    /// (`finer_digest`) plus whether it was rebuilt:
    ///  - finer reused and its digest unchanged → Reuse;
    ///  - finer appended (not rebuilt) → advance this level (bounded seal + hot);
    ///  - finer rebuilt, or no compatible manifest → rebuild this level.
    ///
    /// This level's eligible watermark aligns no later than the finer level's,
    /// but seal gates can advance their actual frontiers on different builds.
    /// Dirty-range propagation below keeps earlier coarse segments correct.
    ///
    /// `finer_changed` is what the finer level changed. Late data is NOT a
    /// rebuild -- it takes the finer level's incremental path -- so
    /// `finer_rebuilt` alone would leave this level's segments below its own
    /// watermark holding pre-backfill values forever. This level therefore
    /// unseals from the same point, or unseals entirely when the finer level's
    /// dirty range was unbounded.
    ///
    /// `finer_changed` alone is not sufficient, however: it reports only what
    /// moved in THIS call, and a sibling output file's earlier build may already
    /// have consumed the finer level's change. This level therefore ALSO
    /// compares `now` against the source set it last folded and unseals from
    /// whichever of the two points is lower.
    #[allow(clippy::too_many_arguments)]
    async fn build_level_from_finer(
        &self,
        ctx: &datafusion::prelude::SessionContext,
        pieces: &AggSqlPieces,
        ts: &str,
        output_interval: Duration,
        finer_interval: Duration,
        res_dir: &std::path::Path,
        finer_table: &str,
        finer_digest: &str,
        finer_rebuilt: bool,
        finer_changed: LevelChange,
        now: &std::collections::BTreeMap<String, crate::partial_aggregate_cache::SourceRange>,
        source_snapshot: Option<&str>,
        policy: SealPolicy,
    ) -> TinyFSResult<LevelBuild> {
        let manifest = match crate::partial_aggregate_cache::read_verified_segment_manifest(res_dir)
            .map_other()?
        {
            Some(m)
                if crate::partial_aggregate_cache::segment_manifest_is_compatible(
                    &m,
                    policy.lateness_secs,
                ) =>
            {
                Some(m)
            }
            Some(_) => {
                crate::partial_aggregate_cache::wipe_segment_res_dir(res_dir).map_other()?;
                None
            }
            None => None,
        };

        let record = |decision: &str, reason: &str| {
            utilities::pond_trace_event!(
                "rollup decision {} at {} seconds from {} seconds",
                utilities::recording::decision = decision,
                utilities::recording::resolution = output_interval.as_secs(),
                utilities::recording::finer_resolution = finer_interval.as_secs();
                utilities::recording::rollup_input = "finer",
                utilities::recording::decision_reason = reason
            );
        };

        // Reuse: the finer output artifacts are unchanged. Adopt newer source
        // bookkeeping so an irrelevant wildcard member does not keep widening
        // a later, genuinely dirty range.
        if !finer_rebuilt
            && let Some(mut m) = manifest.clone()
            && m.source_digest.as_deref() == Some(finer_digest)
        {
            record("reuse", "finer_unchanged");
            let snapshot_current =
                source_snapshot.is_none() || m.source_snapshot.as_deref() == source_snapshot;
            let digest = if m.sources == *now && snapshot_current {
                crate::partial_aggregate_cache::segment_manifest_digest(&m).map_other()?
            } else {
                m.sources = now.clone();
                if let Some(source_snapshot) = source_snapshot {
                    m.source_snapshot = Some(source_snapshot.to_owned());
                }
                crate::partial_aggregate_cache::write_segment_manifest(res_dir, &m)
                    .await
                    .map_other()?
            };
            let provider =
                crate::partial_aggregate_cache::listing_table_for_res_dir(res_dir, &m, ts)
                    .await
                    .map_other()?;
            return Ok(LevelBuild {
                provider,
                digest,
                changed: LevelChange::Nothing,
                rebuilt: false,
            });
        }

        // Advance in place when the finer level only appended (its sealed history
        // below our watermark is immutable, so our segments stay valid);
        // otherwise rebuild from empty.
        let can_advance = !finer_rebuilt && manifest.is_some();
        let (mut m, mut unsealed, changed, rebuilt) = if can_advance {
            record("advance", "finer_changed");
            let mut m = manifest.expect("can_advance implies a manifest");
            // This level has TWO independent reasons to distrust its sealed
            // history, and must honour the lower of them.
            //
            // (1) `finer_changed`: what the finer level moved in THIS call.
            //
            // (2) The source content this level last folded versus what is live
            //     now. This is not implied by (1). Each output file
            //     (`res=1h.series`, `res=1d.series`) is a separate build over
            //     the same cache, and the finer level's change is consumed by
            //     whichever build runs first: by the time the coarse file is
            //     built, the finest level legitimately reports `Nothing` -- it
            //     is unchanged since a moment ago -- while THIS level has never
            //     folded the backfill. The same gap opens whenever a previous
            //     build failed between the finer level's manifest write and
            //     this one's.
            //
            //     Keying only on (1) would advance in place, recompute only the
            //     hot window `[sealed_hi, inf)`, and then record the new finer
            //     digest -- marking itself fresh forever while every sealed
            //     bucket below the watermark keeps its pre-backfill value.
            //
            // Computing (2) from the same symmetric difference the finest level
            // uses is what makes each level's freshness self-sufficient: it does
            // not depend on which files are built, in what order, or on how many
            // finer-level changes have been consumed since this level last ran.
            let source_changed = if m.sources == *now {
                LevelChange::Nothing
            } else {
                match dirty_lo_us(&m.sources, now) {
                    Some(us) => LevelChange::Since(floor_secs_to_bucket(
                        floor_us_to_secs(us),
                        output_interval,
                    )),
                    // An unbounded dirty range is the whole axis, not "nothing".
                    None => LevelChange::Everything,
                }
            };
            // Align to OUR (coarser) bucket: a watermark must be a bucket
            // boundary or the bucket straddling it belongs to neither the
            // sealed nor the hot side. See `floor_secs_to_bucket`.
            let dirty = match finer_changed {
                LevelChange::Since(lo) => {
                    LevelChange::Since(floor_secs_to_bucket(lo, output_interval))
                }
                other => other,
            }
            .min(source_changed);
            // Late data at the finest level lowered ITS watermark; ours must
            // follow, or our segments keep their pre-backfill values forever.
            let unsealed = match dirty {
                // Nothing below our watermark moved, so our segments stand.
                LevelChange::Nothing => Vec::new(),
                LevelChange::Since(lo) => {
                    let mut stale = self
                        .preserve_segment_prefix(ctx, &mut m, Some(lo), res_dir, ts)
                        .await?;
                    stale.extend(unseal_from(&mut m, Some(lo), res_dir)?);
                    stale
                }
                // Unbounded: unseal everything.
                LevelChange::Everything => unseal_from(&mut m, None, res_dir)?,
            };
            // `sealed_hi_secs` bounds the physical cache scan, not the logical
            // output change. An unsealed level may recompute its whole hot file,
            // but buckets before `dirty` remain byte-for-byte equivalent and
            // downstream exports can still reuse their historical partitions.
            let changed = dirty;
            (m, unsealed, changed, false)
        } else {
            record(
                "rebuild",
                if finer_rebuilt {
                    "finer_rebuilt"
                } else {
                    "no_compatible_manifest"
                },
            );
            crate::partial_aggregate_cache::wipe_segment_res_dir(res_dir).map_other()?;
            (
                crate::partial_aggregate_cache::SegmentManifest {
                    format: crate::partial_aggregate_cache::SEALED_FORMAT.to_string(),
                    allowed_lateness_secs: policy.lateness_secs,
                    ..Default::default()
                },
                Vec::new(),
                LevelChange::Everything,
                true,
            )
        };

        let superseded = self
            .seal_and_recompute(
                ctx,
                pieces,
                ts,
                output_interval,
                res_dir,
                finer_table,
                ts,
                &mut m,
                policy,
            )
            .await?;
        m.sources = now.clone();
        m.source_snapshot = source_snapshot.map(str::to_owned);
        m.source_digest = Some(finer_digest.to_string());

        let digest = crate::partial_aggregate_cache::write_segment_manifest(res_dir, &m)
            .await
            .map_other()?;
        // Only now that the manifest naming the merged segments is durable.
        unsealed.extend(superseded);
        crate::partial_aggregate_cache::remove_superseded(&unsealed).await;
        let provider = crate::partial_aggregate_cache::listing_table_for_res_dir(res_dir, &m, ts)
            .await
            .map_other()?;
        Ok(LevelBuild {
            provider,
            digest,
            changed,
            rebuilt,
        })
    }

    /// Execute `frame`, streaming the result to `path` atomically. Returns
    /// the written file's blake3 digest and its row count. The row count lets the
    /// caller drop empty segments (gaps with no data) rather than record an
    /// empty segment file, while still advancing the watermark.
    async fn write_merge_to(
        &self,
        frame: datafusion::dataframe::DataFrame,
        path: &std::path::Path,
    ) -> TinyFSResult<(String, u64)> {
        let stream = frame
            .execute_stream()
            .await
            .map_other_context("rollup sealed-cache plan execution failed")?;
        let schema = stream.schema();
        let rows = Arc::new(std::sync::atomic::AtomicU64::new(0));
        let rows_w = rows.clone();
        let mapped = stream.map(move |r| {
            r.inspect(|batch| {
                let _ = rows_w.fetch_add(
                    batch.num_rows() as u64,
                    std::sync::atomic::Ordering::Relaxed,
                );
            })
            .map_err(|e| crate::error::Error::Arrow(e.to_string()))
        });
        let digest = crate::version_cache::write_parquet_atomic(path, schema, Box::pin(mapped))
            .await
            .map_other()?;
        Ok((digest, rows.load(std::sync::atomic::Ordering::Relaxed)))
    }

    /// Preserve the clean prefix of the one sealed segment straddling a bounded
    /// dirty point. The suffix is rebuilt from source; the prefix is copied from
    /// already-aggregated partials, so retroactive repair never has to rescan raw
    /// history merely because a cold build created one large segment.
    async fn preserve_segment_prefix(
        &self,
        ctx: &datafusion::prelude::SessionContext,
        manifest: &mut crate::partial_aggregate_cache::SegmentManifest,
        dirty_lo_secs: Option<i64>,
        res_dir: &std::path::Path,
        ts: &str,
    ) -> TinyFSResult<Vec<std::path::PathBuf>> {
        let Some(dirty_lo_secs) = dirty_lo_secs else {
            return Ok(Vec::new());
        };
        let Some(index) = manifest.segments.iter().position(|segment| {
            segment.lo_secs.is_none_or(|lo| lo < dirty_lo_secs) && segment.hi_secs > dirty_lo_secs
        }) else {
            return Ok(Vec::new());
        };

        let old = manifest.segments[index].clone();
        let old_path = crate::partial_aggregate_cache::segment_path(res_dir, &old.name);
        let table = crate::partial_aggregate_cache::listing_table_for_files(
            std::slice::from_ref(&old_path),
            res_dir,
            ts,
        )
        .await
        .map_other()?;
        let prefix = ctx
            .read_table(table)
            .map_other()?
            .filter(col(Column::from_name(ts)).lt(lit(
                datafusion::common::ScalarValue::TimestampMicrosecond(
                    Some(secs_to_us(dirty_lo_secs)),
                    None,
                ),
            )))
            .map_other_context("rollup segment-prefix planning failed")?;
        let name = format!("seg-{:08}.parquet", manifest.next_seq);
        let path = crate::partial_aggregate_cache::segment_path(res_dir, &name);
        let (digest, rows) = self.write_merge_to(prefix, &path).await?;
        if rows == 0 {
            tokio::fs::remove_file(&path).await.map_other()?;
            return Ok(Vec::new());
        }

        let bytes = tokio::fs::metadata(&path).await.map_other()?.len();
        manifest.segments[index] = crate::partial_aggregate_cache::Segment {
            name,
            lo_secs: old.lo_secs,
            hi_secs: dirty_lo_secs,
            digest,
            bytes,
        };
        manifest.next_seq += 1;
        // Conservative: the discarded suffix cannot be larger than the old
        // segment, and overestimating only makes the next seal happen sooner.
        manifest.hot_bytes = manifest.hot_bytes.saturating_add(old.bytes);
        Ok(vec![old_path])
    }
}

/// Oldest event time (epoch µs) touched by the difference between the cached
/// source set and the current one, or `None` if the difference reaches the
/// beginning of time (or a version with no recorded range).
///
/// The SYMMETRIC difference matters: a digest that disappeared invalidates the
/// buckets it fed just as much as a new one does.
pub(super) fn dirty_lo_us(
    before: &std::collections::BTreeMap<String, crate::partial_aggregate_cache::SourceRange>,
    after: &std::collections::BTreeMap<String, crate::partial_aggregate_cache::SourceRange>,
) -> Option<i64> {
    let mut lo: Option<i64> = None;
    let mut note = |r: &crate::partial_aggregate_cache::SourceRange| {
        lo = Some(match lo {
            Some(cur) => cur.min(r.min_us),
            None => r.min_us,
        });
    };
    for (k, r) in after {
        if before.get(k) != Some(r) {
            note(r);
        }
    }
    for (k, r) in before {
        if !after.contains_key(k) {
            note(r);
        }
    }
    match lo {
        Some(v) if v == i64::MIN => None,
        other => other,
    }
}

/// Fold every sealed segment that covers a bucket at or after `dirty_lo_secs`
/// back into the hot window, returning their files (to delete once the manifest
/// that no longer names them is durable).
///
/// This is how late data is handled. A backfill below the watermark used to be a
/// hard error demanding `--rebuild`, because segments were keyed by which source
/// versions produced them and there was no way to ask "which segments hold this
/// instant". Segments are keyed by bucket range now, so that question is a
/// lookup: drop the ones that answer it, lower `sealed_hi` to the oldest drop,
/// and the ordinary seal path recomputes those buckets from source and re-seals
/// them. No merge-in-place, no separate late-data path.
///
/// `dirty_lo_secs = None` means the dirty range reaches the beginning of time, so
/// everything unseals -- which is a rebuild, expressed in the same terms.
pub(super) fn unseal_from(
    m: &mut crate::partial_aggregate_cache::SegmentManifest,
    dirty_lo_secs: Option<i64>,
    res_dir: &std::path::Path,
) -> TinyFSResult<Vec<std::path::PathBuf>> {
    // Nothing sealed reaches the dirty range: no unsealing to do.
    let Some(sealed_hi) = m.sealed_hi_secs else {
        return Ok(Vec::new());
    };
    if dirty_lo_secs.is_some_and(|lo| sealed_hi <= lo) {
        return Ok(Vec::new());
    }

    // A segment covers [lo, hi); it is dirty iff it holds any bucket >= dirty_lo.
    let dirty = |r: &crate::partial_aggregate_cache::Segment| match dirty_lo_secs {
        Some(lo) => r.hi_secs > lo,
        None => true,
    };
    let (dropped, kept): (Vec<_>, Vec<_>) = std::mem::take(&mut m.segments)
        .into_iter()
        .partition(|r| dirty(r));
    m.segments = kept;

    // The new watermark is the dirty point, lowered further to the bottom edge
    // of any segment straddling it -- a segment is dropped whole, so everything
    // it covered is hot again. A `None` bottom edge reached the beginning of
    // time, so nothing stays sealed.
    //
    // This is computed from the dirty point rather than from the dropped
    // segments alone, because the watermark can legitimately have advanced over
    // a span that produced no segment file: sealing an empty range (a gap in the
    // data) records the watermark and writes nothing. Deriving the new watermark
    // only from dropped files would leave it above the dirty point with no
    // segment covering the difference, silently losing those buckets.
    let mut new_hi: Option<i64> = dirty_lo_secs;
    let mut open_ended = dirty_lo_secs.is_none();
    for r in &dropped {
        match r.lo_secs {
            Some(lo) => new_hi = Some(new_hi.map_or(lo, |cur: i64| cur.min(lo))),
            None => open_ended = true,
        }
    }
    m.sealed_hi_secs = if open_ended { None } else { new_hi };

    // Those bytes are hot again, so account for them: the seal gate reads
    // `hot_bytes` to decide whether freezing is worthwhile, and the next build
    // rewrites exactly this much.
    m.hot_bytes = m
        .hot_bytes
        .saturating_add(dropped.iter().map(|r| r.bytes).sum());

    Ok(dropped
        .iter()
        .map(|r| crate::partial_aggregate_cache::segment_path(res_dir, &r.name))
        .collect())
}

fn timestamp_scalar_secs(value: datafusion::common::ScalarValue) -> TinyFSResult<Option<i64>> {
    match value {
        datafusion::common::ScalarValue::TimestampSecond(value, _) => Ok(value),
        datafusion::common::ScalarValue::TimestampMillisecond(value, _) => {
            Ok(value.map(|value| value.div_euclid(1_000)))
        }
        datafusion::common::ScalarValue::TimestampMicrosecond(value, _) => {
            Ok(value.map(|value| value.div_euclid(1_000_000)))
        }
        datafusion::common::ScalarValue::TimestampNanosecond(value, _) => {
            Ok(value.map(|value| value.div_euclid(1_000_000_000)))
        }
        other => Err(tinyfs::Error::Other(format!(
            "output-bucket bounds produced non-timestamp value {other:?}"
        ))),
    }
}

/// Epoch microseconds -> epoch seconds, rounding DOWN (toward -inf, so it holds
/// for pre-epoch times too). Every µs->s conversion here widens the range it
/// bounds, so a rounding error can only cause extra work, never dropped data.
fn floor_us_to_secs(us: i64) -> i64 {
    us.div_euclid(1_000_000)
}

/// Epoch seconds -> the start of the output bucket containing them, rounding
/// DOWN. `sealed_hi_secs` and every segment edge are bucket boundaries, and the
/// read path filters on a bucket START, so any value used as a watermark must
/// be aligned or the bucket straddling it belongs to neither the sealed nor the
/// hot side.
pub(super) fn floor_secs_to_bucket(secs: i64, interval: Duration) -> i64 {
    let i = interval.as_secs() as i64;
    if i <= 0 { secs } else { secs.div_euclid(i) * i }
}

fn secs_to_us(secs: i64) -> i64 {
    secs.saturating_mul(1_000_000)
}
