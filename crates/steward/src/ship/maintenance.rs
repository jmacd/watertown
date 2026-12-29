// SPDX-FileCopyrightText: 2025 Caspar Water Company
//
// SPDX-License-Identifier: Apache-2.0

//! Coordinate recorded data compaction and local table, pack, and index maintenance.

use super::Ship;
use crate::{
    StewardError, TransactionType,
    maintenance::{self, MaintenanceReport, PhaseTimer},
};
use log::{debug, info};
use tlogfs::{PondTxnMetadata, PondUserMetadata};

#[cfg(test)]
mod tests;

/// Outcome of a producer-side compaction transaction ([`Ship::compact`]).
#[derive(Debug, Clone, Copy)]
pub struct CompactOutcome {
    /// The transaction sequence allocated for this compaction.
    pub txn_seq: i64,
    /// Whether any files were actually merged.  `false` is a clean no-op:
    /// only a `Completed` record was written, the committed sequence is
    /// unchanged, and there is nothing to push.
    pub had_data: bool,
    /// Number of new merged parquet files Delta wrote (real compaction only).
    pub files_added: u64,
    /// Number of small parquet files Delta marked Removed (real compaction only).
    pub files_removed: u64,
    /// Data Delta version after the optimize commit (real compaction only).
    pub data_delta_version: i64,
}

/// Outcome of a pack-only physical maintenance sweep
/// ([`Ship::collapse_versions`]).
///
/// User logical content is untouched: no user Oplog row,
/// `watertown.series.v3` manifest, tree/commit root, or txn sequence changes.
/// The trailing reserved-index reclaim may advance the data Delta maintenance
/// version while deleting obsolete `.pond-node-index` pointers.
#[derive(Debug, Clone, Copy, Default)]
pub struct CollapseReport {
    /// Number of native v2 series (`FilePhysicalSeries`/`TablePhysicalSeries`)
    /// discovered as coarse candidates (more live versions than the
    /// requested threshold), before per-series bounded-layout candidacy is
    /// evaluated.
    pub candidates: usize,
    /// Number of series actually repacked into a new, more-bounded
    /// physical pack this run.
    pub series_repacked: usize,
    /// Number of DataFusion executions that read inline content for all
    /// repacks. This is zero when no series needs work and one otherwise,
    /// independent of the number of candidate series or leaves.
    pub content_delta_scans: usize,
    /// Discovery and payload work, including reads that produced no new objects.
    pub pack_work: crate::PackWork,
    /// Number of series already at their achievable bounded floor (or
    /// never exceeding the threshold once evaluated) -- an idempotent
    /// no-op, proof that repeated maintenance settles.
    pub already_bounded: usize,
    /// Number of series that carry no persisted v2 leaf identity at all
    /// (pre-v2/legacy): pack-only maintenance does not cover these; not an
    /// error, just out of scope.
    pub unsupported_legacy: usize,
    /// New physical pack objects durably written this run (content-addressed;
    /// an object already present from a previous run does not count again).
    pub pack_objects_written: usize,
    /// Bytes of new physical pack objects durably written this run.
    pub pack_bytes_written: u64,
    /// Orphaned physical pack objects removed by this run's GC sweep (no
    /// longer referenced by any retained local pack advertisement).
    pub pack_objects_removed: usize,
    /// Bytes reclaimed by this run's pack-object GC sweep.
    pub pack_bytes_freed: u64,
    /// Superseded rows removed from the reserved `.pond-node-index`.
    pub reclaimed: crate::reclaim::ReclaimStats,
}

impl std::fmt::Display for CollapseReport {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "pack maintenance: {} candidate(s), {} repacked, {} already bounded, \
             {} unsupported legacy series",
            self.candidates, self.series_repacked, self.already_bounded, self.unsupported_legacy
        )?;
        write!(
            f,
            "\n  packs: {} object(s) written ({} byte(s)), {} object(s) removed ({} byte(s) freed)",
            self.pack_objects_written,
            self.pack_bytes_written,
            self.pack_objects_removed,
            self.pack_bytes_freed
        )?;
        write!(
            f,
            "\n  source reads: {} shared inline-content Delta scan(s)",
            self.content_delta_scans
        )?;
        if !self.reclaimed.is_empty() {
            write!(f, "\n  {}", self.reclaimed)?;
        }
        Ok(())
    }
}

impl Ship {
    /// Delete old control lifecycle rows under freeze-aware write exclusion.
    pub async fn prune_control_history(
        &mut self,
        horizon: i64,
        meta: &PondUserMetadata,
    ) -> Result<usize, StewardError> {
        let txn_meta = PondTxnMetadata::new(self.last_write_seq, meta.clone());
        let _write_lock = self.acquire_write_lock(&txn_meta)?;
        self.control_table.prune_below(horizon).await
    }

    /// Run maintenance (checkpoint + vacuum) on both data and control tables.
    ///
    /// When `force` is true, checkpoint is always created (for explicit commands).
    /// When `compact` is true, the data table's own-pond partitions are
    /// compacted as a RECORDED, pushable transaction via [`Self::compact`]
    /// (so the merge replicates to remotes), and the control table is
    /// optimized best-effort (it is never pushed).
    pub async fn maintain(
        &mut self,
        force: bool,
        compact: bool,
    ) -> Result<MaintenanceReport, StewardError> {
        let mut report = MaintenanceReport::default();

        let retention =
            |key| maintenance::retention_setting(key, self.control_table.get_setting(key));
        let data_retention = retention(maintenance::KEY_DATA_LOG_RETENTION_MINUTES)?;
        let control_retention = retention(maintenance::KEY_CONTROL_LOG_RETENTION_MINUTES)?
            .unwrap_or_else(|| {
                chrono::Duration::minutes(maintenance::CONTROL_LOG_RETENTION_MINUTES)
            });

        // Data table compaction goes through the recorded transaction path
        // so it is replicated (Begin/DataCommitted(Compact)).  The
        // checkpoint/vacuum that follow are best-effort and unrecorded.
        let compact_outcome = if compact {
            let result = self.compact().await;
            maintenance::record_compaction(
                "data",
                result
                    .as_ref()
                    .ok()
                    .map(|outcome| (outcome.files_added, outcome.files_removed)),
            );
            Some(result?)
        } else {
            None
        };

        // Checkpoint, log cleanup, vacuum, and control optimization mutate
        // local storage too. Hold freeze-aware exclusion across all of them.
        let txn_meta = PondTxnMetadata::new(
            self.last_write_seq,
            PondUserMetadata::new(vec!["pond".to_string(), "maintain-storage".to_string()]),
        );
        let _write_lock = self.acquire_write_lock(&txn_meta)?;

        // Maintain data table (checkpoint + vacuum only; compaction handled
        // above).  Default retention is None (the table's 30-day default),
        // safe for replicated ponds whose commit log feeds remote diffing.
        // High-churn, fully-pushed instances (selfmon) can bound the data
        // _delta_log by setting maintenance.data_log_retention_minutes.
        let data_table = self.data_persistence.table().clone();
        let (new_data_table, mut data_result) =
            maintenance::maintain_table(data_table, "data", force, false, data_retention).await?;
        self.data_persistence.set_table(new_data_table);
        if let Some(oc) = compact_outcome {
            data_result.compacted = oc.had_data;
            data_result.compact_files_added = oc.files_added;
            data_result.compact_files_removed = oc.files_removed;
        }
        report.data = Some(data_result);

        // Maintain control table (best-effort optimize allowed; never pushed).
        // It is never replicated, so its delta log is cleaned aggressively to a
        // short retention rather than the 30-day table default.
        let control_table = self.control_table.table().clone();
        let (new_control_table, control_result) = maintenance::maintain_table(
            control_table,
            "control",
            force,
            compact,
            Some(control_retention),
        )
        .await?;
        self.control_table.set_table(new_control_table).await;
        report.control = Some(control_result);

        Ok(report)
    }

    /// Legacy-named coarse survey of series whose live version count exceeds
    /// `threshold`.
    ///
    /// This does not imply that user rows are collapsible; native-v2 uses the
    /// result only as the coarse input to pack-only physical maintenance.
    /// Runs under a read transaction that takes no control-table records and
    /// consumes no sequence number.
    ///
    /// # Errors
    /// Returns an error if the read transaction or the discovery query fails.
    pub async fn survey_collapsible_series(
        &mut self,
        threshold: usize,
    ) -> Result<Vec<tlogfs::CollapsibleSeries>, StewardError> {
        let meta = PondUserMetadata::new(vec![
            "pond".to_string(),
            "maintain".to_string(),
            "--dry-run".to_string(),
        ]);
        let tx = self.begin_read(&meta).await?;
        let found = {
            let state = tx.state()?;
            state.survey_collapsible_series(threshold).await?
        };
        _ = tx.commit().await?;
        Ok(found)
    }

    /// Map every node in the pond to its path, from stored directory rows.
    ///
    /// Reporting-only: it instantiates no node, so it cannot fail because some
    /// unrelated dynamic node's config does not expand.
    ///
    /// # Errors
    /// Returns an error if the read transaction or the directory scan fails.
    pub async fn node_paths(
        &mut self,
    ) -> Result<std::collections::HashMap<tinyfs::FileID, String>, StewardError> {
        let meta = PondUserMetadata::new(vec!["pond".to_string(), "node-paths".to_string()]);
        let tx = self.begin_read(&meta).await?;
        let result = async {
            let state = tx.state()?;
            Ok::<_, StewardError>(state.node_paths().await?)
        }
        .await;
        // Close the read transaction on both paths: a preview that leaves an
        // incomplete transaction behind has modified the pond it promised not
        // to touch.
        _ = tx.commit().await?;
        result
    }

    /// Report which native v2 series pack maintenance would repack at
    /// `threshold`, and the bounded physical layout it would publish,
    /// without writing anything.
    ///
    /// Shares its discovery (through `pack_maintenance`, a private module)
    /// with [`Ship::collapse_versions`], so a preview can never disagree
    /// with what a real run would do. Mutates nothing: only reads a coarse
    /// candidate list under a read transaction (no control-table records,
    /// no sequence number consumed) and this pond's own local `_packs`
    /// state.
    ///
    /// # Errors
    /// Returns an error if the discovery read transaction, a series'
    /// manifest fold, or this pond's local pack-index enumeration fails.
    pub async fn survey_pack_maintenance(
        &mut self,
        threshold: usize,
    ) -> Result<Vec<crate::PackMaintenanceCandidate>, StewardError> {
        crate::pack_maintenance::survey_pack_maintenance(self, threshold).await
    }

    /// Run pack-only physical maintenance: repack every native v2 series
    /// whose current physical representation exceeds `threshold` physical
    /// objects into a smaller, bounded set of content-addressed physical
    /// pack objects, published to this pond's own `data/_packs` namespace
    /// (`docs/planning/0097-logical-series/logical-series-identity-design.md`).
    ///
    /// **This never rewrites or deletes a user Oplog append row, never changes
    /// a `watertown.series.v3` manifest/tree/commit root or txn sequence, and
    /// never changes logical metadata.** Reserved-index reclamation may append
    /// a Delta maintenance commit. Every physical
    /// object this publishes is durably written and content-addressed
    /// *before* the [`sync_store::content::PackIndex`] naming it is
    /// published, so a crash mid-repack can never expose an advertisement
    /// naming a missing object, and re-running is deterministic: a series
    /// already repacked to its achievable bounded floor is reported as
    /// already-bounded rather than repacked again (see
    /// [`CollapseReport::already_bounded`]).
    ///
    /// Reserved-index reclamation ([`Ship::reclaim`]) runs afterward so the
    /// internal fixed-size manifest-root pointer does not accumulate obsolete
    /// collapsed rows. User series and `_large_files` are not rewritten or
    /// swept.
    ///
    /// # Errors
    /// Returns an error if discovery fails, if a series' recomputed leaf
    /// hash disagrees with its persisted value (corrupt row), if the
    /// assembled pack fails its own self-verification against the series'
    /// untouched manifest, if this pond's local pack-index state is
    /// malformed or names a cross-series pack (pack maintenance refuses to
    /// proceed rather than risk deleting data GC could not safely reason
    /// about), or if reclamation fails.
    pub async fn collapse_versions(
        &mut self,
        threshold: usize,
    ) -> Result<CollapseReport, StewardError> {
        self.collapse_versions_with_mode(threshold, crate::PackMode::Full)
            .await
    }

    /// As [`Self::collapse_versions`], optionally retaining complete file
    /// prefixes. Run full `pond fsck` independently to audit retained bytes.
    ///
    /// # Errors
    /// Propagates discovery, verification, publication and reclamation errors.
    pub async fn collapse_versions_with_mode(
        &mut self,
        threshold: usize,
        mode: crate::PackMode,
    ) -> Result<CollapseReport, StewardError> {
        let meta = PondUserMetadata::new(vec![
            "pond".to_string(),
            "maintain".to_string(),
            "--collapse-versions".to_string(),
        ]);

        let maintenance =
            crate::pack_maintenance::run_pack_maintenance(self, threshold, mode, &meta).await?;

        let mut report = CollapseReport {
            candidates: maintenance.candidates.len(),
            series_repacked: maintenance.series_repacked,
            content_delta_scans: maintenance.content_delta_scans,
            pack_work: maintenance.work,
            already_bounded: maintenance.already_bounded,
            unsupported_legacy: maintenance.unsupported_legacy,
            pack_objects_written: maintenance.work.objects_written(),
            pack_bytes_written: maintenance.work.bytes_written(),
            pack_objects_removed: maintenance.pack_objects_removed,
            pack_bytes_freed: maintenance.pack_bytes_freed,
            reclaimed: crate::reclaim::ReclaimStats::default(),
        };

        // The reserved manifest index collapses its prior pointer on every
        // content commit. Delete those excluded, obsolete rows regardless of
        // whether a user series needed repacking.
        let phase = PhaseTimer::start("data", "reclaim_index");
        report.reclaimed = self.reclaim(&meta).await?;
        phase.finish(format_args!(
            "rows_deleted={}",
            report.reclaimed.rows_deleted
        ));

        Ok(report)
    }

    /// Delete superseded rows of the reserved `.pond-node-index`.
    ///
    /// Native-v2 user series are append-only and are never considered here.
    /// The index node is excluded from every content fold, so deleting its old
    /// pointers is invisible to replication and requires no `_large_files`
    /// inventory or sweep.
    ///
    /// Consuming no sequence of its own is what makes reclamation a tail of the
    /// collapse rather than a transaction: it introduces no new logical
    /// content, so there is nothing for a mirror to receive.  Its delete
    /// commits are therefore stamped as MAINTENANCE (`pond_maintenance`), not
    /// as `pond_txn`.  Stamping them with the collapse's `txn_seq` would make
    /// `reconstruct_txn_history` -- which yields one transaction per `pond_txn`
    /// commit -- emit N+1 entries for that one sequence, so `pond rebuild`
    /// would replay N+1 duplicate lifecycle records into the control table.
    /// Seq recovery on open is unaffected: it takes the per-pond MAX over
    /// `pond_txn` commits, and the collapse's own commit still carries it.
    async fn reclaim(
        &mut self,
        meta: &PondUserMetadata,
    ) -> Result<crate::reclaim::ReclaimStats, StewardError> {
        let pond_id = self.control_table.pond_id_uuid();
        let mut txn_meta = PondTxnMetadata::new(self.last_write_seq, meta.clone());
        txn_meta.pond_id = pond_id.to_string();

        let _write_lock = self.acquire_write_lock(&txn_meta)?;

        let (new_table, stats) = crate::reclaim::reclaim_internal_index_rows(
            self.data_persistence.table().clone(),
            txn_meta.to_delta_maintenance_metadata(),
        )
        .await?;
        self.data_persistence.set_table(new_table);
        Ok(stats)
    }

    /// Compact this pond's own data partitions as a RECORDED, pushable
    /// transaction.
    ///
    /// Unlike `maintain(force, /*compact=*/true)`'s historical behavior --
    /// a best-effort Delta optimize that was NOT recorded in the control
    /// table and therefore never replicated -- this writes a
    /// `Begin` / `DataCommitted(commit_kind=Compact)` transaction so that
    /// `Remote::push` emits a Compact bundle.  Downstream consumers can
    /// then use that bundle as a restart baseline (`pond restart-from-compact`),
    /// and `Remote::maintain` retention can prune the superseded Write
    /// bundles.  This closes the mirror retention-recovery loop end to end.
    ///
    /// The content root before and after the Delta optimize must match. A no-op
    /// ends with `Completed` and consumes no sequence. Once the optimize commits
    /// data, its sequence is consumed even if verification or control recording fails.
    ///
    /// Like `Remote::restart_pond_from_compact`, the bundle built from this
    /// transaction is treated as a full snapshot of the pond at the compacted
    /// version; the optimize target size (128 MB) merges each partition's
    /// small files into one, so a producer that accumulates many small writes
    /// per partition yields a complete baseline.
    pub async fn compact(&mut self) -> Result<CompactOutcome, StewardError> {
        use chrono::Utc;

        let pond_id = self.control_table.pond_id_uuid();

        let txn_seq = self.last_write_seq + 1;
        let meta = PondUserMetadata::new(vec![
            "pond".to_string(),
            "maintain".to_string(),
            "--compact".to_string(),
        ]);
        let txn_meta = PondTxnMetadata::new(txn_seq, meta);
        let started = Utc::now().timestamp_micros();

        let _write_lock = self.acquire_write_lock(&txn_meta)?;
        self.control_table
            .record_begin(&txn_meta, None, TransactionType::Write)
            .await
            .map_err(|e| StewardError::ControlTable(format!("compact: record begin: {}", e)))?;

        let outcome = match self.compact_data(pond_id, &txn_meta).await {
            Ok(outcome) => outcome,
            Err(error) => {
                self.record_compact_failed(&txn_meta, started, error.to_string())
                    .await;
                return Err(error);
            }
        };
        let duration_ms = ((Utc::now().timestamp_micros() - started) / 1000).max(0);
        if !outcome.had_data {
            self.control_table
                .record_completed(&txn_meta, TransactionType::Write, duration_ms)
                .await
                .map_err(|e| {
                    StewardError::ControlTable(format!("compact: record completed: {e}"))
                })?;
            debug!("Compaction no-op at seq={txn_seq} (nothing to merge)");
            return Ok(outcome);
        }

        // A content-preserving optimize adds no commit-log leaf. Reconcile
        // the tile export in case an earlier content-changing commit left it behind.
        self.control_table
            .record_compact_committed(&txn_meta, outcome.data_delta_version, duration_ms, None)
            .await
            .map_err(|e| StewardError::ControlTable(format!("compact: record committed: {e}")))?;
        crate::content_tree::materialize_tlog(
            &self.pond_path,
            self.data_persistence.table().clone(),
            pond_id,
            crate::content_tree::LogUpdate::Reconcile,
        )
        .await;
        info!(
            "Compaction committed (seq={}, version={}, +{}/-{} files)",
            txn_seq, outcome.data_delta_version, outcome.files_added, outcome.files_removed
        );
        Ok(outcome)
    }

    async fn compact_data(
        &mut self,
        pond_id: uuid::Uuid,
        txn_meta: &PondTxnMetadata,
    ) -> Result<CompactOutcome, StewardError> {
        let txn_seq = txn_meta.txn_seq;
        let phase = PhaseTimer::start("data", "root_before");
        let pre = crate::content_tree::compute_content_tree_for_table(
            self.data_persistence.table().clone(),
            &pond_id.to_string(),
        )
        .await
        .map_err(|e| StewardError::ControlTable(format!("compact: pre snapshot: {}", e)))?;
        phase.finish(format_args!("nodes_hashed={}", pre.nodes_hashed));

        let mut commit_meta = txn_meta.clone();
        commit_meta.pond_id = pond_id.to_string();
        let app_metadata = commit_meta.to_delta_metadata();
        let phase = PhaseTimer::start("data", "compact");
        let (new_table, stats) = maintenance::compact_pond_partitions(
            self.data_persistence.table().clone(),
            pond_id,
            app_metadata,
        )
        .await
        .map_err(|e| StewardError::ControlTable(format!("compact: optimize failed: {e}")))?;
        self.data_persistence.set_table(new_table);

        phase.finish(format_args!(
            "files_added={} files_removed={}",
            stats.files_added, stats.files_removed
        ));
        if stats.is_noop() {
            return Ok(CompactOutcome {
                txn_seq,
                had_data: false,
                files_added: 0,
                files_removed: 0,
                data_delta_version: 0,
            });
        }

        // The data commit now carries this sequence. Both allocators must
        // agree with a reopen before any further fallible bookkeeping.
        self.last_write_seq = txn_seq;
        self.data_persistence
            .sync_last_txn_seq(&pond_id.to_string(), txn_seq);
        let phase = PhaseTimer::start("data", "root_after");
        let post = crate::content_tree::compute_content_tree_for_table(
            self.data_persistence.table().clone(),
            &pond_id.to_string(),
        )
        .await
        .map_err(|e| StewardError::ControlTable(format!("compact: post snapshot: {}", e)))?;
        assert_compaction_invariant(pre.root_tree_hash, post.root_tree_hash)?;
        phase.finish(format_args!("nodes_hashed={}", post.nodes_hashed));

        Ok(CompactOutcome {
            txn_seq,
            had_data: true,
            files_added: stats.files_added,
            files_removed: stats.files_removed,
            data_delta_version: self.data_delta_version()?,
        })
    }

    /// Best-effort `Failed` record for an aborted compaction transaction,
    /// so the `Begin` does not linger as an incomplete transaction.
    async fn record_compact_failed(
        &mut self,
        txn_meta: &PondTxnMetadata,
        started_micros: i64,
        reason: String,
    ) {
        let duration_ms = ((chrono::Utc::now().timestamp_micros() - started_micros) / 1000).max(0);
        if let Err(e) = self
            .control_table
            .record_failed(txn_meta, TransactionType::Write, reason, duration_ms)
            .await
        {
            log::error!("compact: failed to record Failed terminal: {}", e);
        }
    }
}

/// Verify that `pre` and `post` describe the same logical content: the pond's
/// `root_tree_hash` must be byte-identical.  Producer-side compaction
/// ([`Ship::compact`]) merges parquet files without changing any logical
/// entry, so this MUST hold; a violation indicates a bug (e.g. optimize
/// touched foreign rows or dropped data) and aborts the compaction
/// transaction.  Because the content root is lineage-independent, this is the
/// same guarantee replication relies on (Decision D9, step 5b).
fn assert_compaction_invariant(
    pre: sync_store::ObjectHash,
    post: sync_store::ObjectHash,
) -> Result<(), StewardError> {
    if pre != post {
        return Err(StewardError::ControlTable(format!(
            "compaction altered content root: pre={} post={}",
            pre.to_hex(),
            post.to_hex(),
        )));
    }
    Ok(())
}
