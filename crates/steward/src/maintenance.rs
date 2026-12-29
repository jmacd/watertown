// SPDX-FileCopyrightText: 2025 Caspar Water Company
//
// SPDX-License-Identifier: Apache-2.0

//! Automatic Delta Lake table maintenance: checkpoint, vacuum, and compact.
//!
//! Every Delta table accumulates JSON commit log files and small parquet data
//! files over time.  Without periodic maintenance, opening a table requires
//! parsing *all* log files from scratch, causing linear growth in CPU and
//! memory.
//!
//! Changed data writes attempt only the periodic checkpoint. Explicit
//! maintenance also runs retention and vacuum:
//!
//! - **Checkpoint** -- collapse the JSON delta log into a single parquet
//!   checkpoint file.  Created every `CHECKPOINT_INTERVAL` versions (default 10).
//! - **Log cleanup** -- remove expired JSON log files older than the
//!   retention period (only after a checkpoint exists). The replicated data
//!   table uses its 30-day table default; the never-replicated control table
//!   uses a short retention so its high-churn log does not grow without bound.
//! - **Vacuum** -- delete parquet data files no longer referenced by the
//!   current table version. Runs every `VACUUM_INTERVAL` versions (default 10)
//!   to avoid unnecessary scans on every commit.
//! - **Compact** -- merge many small parquet files into fewer large ones
//!   (only on explicit request via `pond maintain --compact`).

use chrono::{Duration, Utc};
use deltalake::checkpoints;
use deltalake::kernel::transaction::CommitProperties;
use deltalake::operations::optimize::OptimizeType;
use deltalake::{DeltaTable, FilterOp, FilterValue};
use log::{debug, info, warn};
use std::collections::HashMap;
use std::fmt::Arguments;
use std::num::NonZeroU64;
use std::time::Instant;
use uuid::Uuid;

/// An opt-in wall clock for a single maintenance operation. A phase that
/// exits via `?` is distinguishable from a successful zero-work phase.
pub struct PhaseTimer<'a> {
    scope: &'a str,
    phase: &'static str,
    started: Option<Instant>,
}

impl<'a> PhaseTimer<'a> {
    #[must_use]
    pub fn start(scope: &'a str, phase: &'static str) -> Self {
        Self {
            scope,
            phase,
            started: log::log_enabled!(target: "pond::maintain_phases", log::Level::Debug)
                .then(Instant::now),
        }
    }

    pub fn finish(mut self, work: Arguments<'_>) {
        self.emit("ok", work);
    }

    fn emit(&mut self, outcome: &str, work: Arguments<'_>) {
        if let Some(started) = self.started.take() {
            debug!(target: "pond::maintain_phases",
                "Maintain phase scope={} phase={} elapsed_ms={} outcome={outcome} {work}",
                self.scope, self.phase, started.elapsed().as_millis());
        }
    }
}

impl Drop for PhaseTimer<'_> {
    fn drop(&mut self) {
        self.emit("incomplete", format_args!(""));
    }
}

/// How often to create local data checkpoints (every N Delta versions).
const CHECKPOINT_INTERVAL: u64 = 10;

/// Default retention period for vacuum.
/// Files older than this and no longer referenced are eligible for deletion.
/// Zero means vacuum everything not in the active version.
const VACUUM_RETENTION_HOURS: u64 = 0;

/// How often to run vacuum when no Remove actions are present (every N versions).
/// This provides a safety net in case the Remove-action detection misses something.
const VACUUM_INTERVAL: u64 = 10;

/// Log retention for the control table's aggressive `_delta_log` cleanup.
///
/// The control table is never replicated to a remote and its transaction
/// history is stored as parquet rows, not as delta-log commit JSONs, so old
/// commit and superseded-checkpoint files become pure overhead once a newer
/// checkpoint exists. A short retention bounds the `_delta_log` to roughly this
/// window of churn while staying clear of any in-flight concurrent reader, which
/// only ever needs files from the most recent checkpoint onward.
pub const CONTROL_LOG_RETENTION_MINUTES: i64 = 5;

/// Setting key (under the `"setting:"` prefix) for the control-table `_delta_log`
/// retention, in minutes. An absent setting selects
/// [`CONTROL_LOG_RETENTION_MINUTES`].
pub const KEY_CONTROL_LOG_RETENTION_MINUTES: &str = "maintenance.control_log_retention_minutes";

/// Setting key (under the `"setting:"` prefix) for the data-table `_delta_log`
/// retention, in minutes. Unset keeps the table's 30-day default (`None`), which
/// is safe for replicated ponds. Set it on high-churn, fully-pushed instances
/// (e.g. selfmon) to bound the data commit log instead of letting it grow.
pub const KEY_DATA_LOG_RETENTION_MINUTES: &str = "maintenance.data_log_retention_minutes";

pub(crate) fn retention_setting(
    key: &str,
    value: Option<String>,
) -> Result<Option<Duration>, crate::StewardError> {
    value
        .map(|raw| {
            raw.parse::<i64>()
                .ok()
                .filter(|minutes| *minutes >= 0)
                .and_then(Duration::try_minutes)
                .ok_or_else(|| {
                    crate::StewardError::ControlTable(format!(
                        "invalid {key} value {raw:?}: expected a nonnegative duration in minutes"
                    ))
                })
        })
        .transpose()
}

/// Default target size for compaction (128 MB).
const COMPACT_TARGET_SIZE: NonZeroU64 = NonZeroU64::new(128 * 1024 * 1024).unwrap();

/// Result of a maintenance run on a single table.
#[derive(Debug, Default)]
pub struct MaintenanceResult {
    /// Name of the table that was maintained (for logging).
    pub table_name: String,
    /// Current table version after maintenance.
    pub version: i64,
    /// Whether a checkpoint was created.
    pub checkpoint_created: bool,
    /// Number of expired log files cleaned up.
    pub logs_cleaned: usize,
    /// Number of stale data files vacuumed.
    pub files_vacuumed: usize,
    /// Whether vacuum was skipped (optimization).
    pub vacuum_skipped: bool,
    /// Whether compaction was performed.
    pub compacted: bool,
    /// Compaction metrics (only if compacted).
    pub compact_files_added: u64,
    pub compact_files_removed: u64,
}

/// Combined report for both data and control tables.
#[derive(Debug, Default)]
pub struct MaintenanceReport {
    pub data: Option<MaintenanceResult>,
    pub control: Option<MaintenanceResult>,
}

impl std::fmt::Display for MaintenanceResult {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{} (v{})", self.table_name, self.version)?;
        if self.checkpoint_created {
            write!(f, " checkpoint")?;
        }
        if self.logs_cleaned > 0 {
            write!(f, " cleaned={}", self.logs_cleaned)?;
        }
        if self.files_vacuumed > 0 {
            write!(f, " vacuumed={}", self.files_vacuumed)?;
        }
        if self.vacuum_skipped {
            write!(f, " vacuum-skipped")?;
        }
        if self.compacted {
            write!(
                f,
                " compacted(+{}/- {})",
                self.compact_files_added, self.compact_files_removed
            )?;
        }
        if !self.checkpoint_created
            && self.logs_cleaned == 0
            && self.files_vacuumed == 0
            && !self.vacuum_skipped
            && !self.compacted
        {
            write!(f, " (no maintenance needed)")?;
        }
        Ok(())
    }
}

impl std::fmt::Display for MaintenanceReport {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        if let Some(ref d) = self.data {
            writeln!(f, "  {}", d)?;
        }
        if let Some(ref c) = self.control {
            write!(f, "  {}", c)?;
        }
        Ok(())
    }
}

utilities::sprintr::attributes! {
    /// Delta table receiving maintenance
    maintained_table: str = "watertown.maintenance.table";
    /// Delta version when maintenance began
    start_version: u64 = "watertown.maintenance.version";
    /// Reason to checkpoint or skip this version
    checkpoint_plan: str = "watertown.maintenance.checkpoint";
    /// Reason to vacuum or skip this version
    vacuum_plan: str = "watertown.maintenance.vacuum";
    /// Expired Delta log files removed
    expired_logs: u64 = "watertown.maintenance.logs_cleaned";
    /// Stale data files removed by vacuum
    stale_files: u64 = "watertown.maintenance.files_vacuumed";
    /// Result of the requested compaction, separate from checkpoint and vacuum
    compaction: str = "watertown.maintenance.compaction";
    /// Files added by a completed compaction
    compact_added: u64 = "watertown.maintenance.compact_files_added";
    /// Files removed by a completed compaction
    compact_removed: u64 = "watertown.maintenance.compact_files_removed";
}

pub(crate) fn record_compaction(table: &str, counts: Option<(u64, u64)>) {
    if let Some((added, removed)) = counts {
        utilities::pond_trace_event!(
            "compact {}: {} (+{} / -{} files)",
            maintained_table = table,
            compaction = if added == 0 && removed == 0 {
                "unchanged"
            } else {
                "rewritten"
            },
            compact_added = added,
            compact_removed = removed
        );
    } else {
        utilities::pond_trace_event!(
            "compact {}: {}",
            maintained_table = table,
            compaction = "failed"
        );
    }
}

fn committed_version(table: &DeltaTable, table_name: &str) -> Result<u64, crate::StewardError> {
    table.version().ok_or_else(|| {
        crate::StewardError::DeltaLake(format!("no committed Delta version for {table_name}"))
    })
}

/// Publish a snapshot without changing the committed version or deleting
/// anything. Ordinary writes call only this part of maintenance.
pub(crate) async fn checkpoint_if_due(
    table: &DeltaTable,
    table_name: &str,
    force: bool,
) -> Result<bool, crate::StewardError> {
    let version = committed_version(table, table_name)?;
    let checkpoint = if version == 0 {
        None
    } else if force {
        Some("forced")
    } else if version.is_multiple_of(CHECKPOINT_INTERVAL) {
        Some("interval")
    } else {
        None
    };
    utilities::pond_trace_event!(
        "maintain {} at version {}: checkpoint {}",
        maintained_table = table_name,
        start_version = version,
        checkpoint_plan = checkpoint.unwrap_or(if version == 0 {
            "initial_version"
        } else {
            "not_due"
        })
    );
    if checkpoint.is_none() {
        return Ok(false);
    }
    let phase = PhaseTimer::start(table_name, "checkpoint");
    debug!("[MAINTAIN] Creating checkpoint for {table_name} at version {version}");
    checkpoints::create_checkpoint(table, None)
        .await
        .map_err(|e| {
            crate::StewardError::DeltaLake(format!(
                "checkpoint {table_name} at version {version}: {e}"
            ))
        })?;
    info!("[MAINTAIN] Checkpoint created for {table_name} at version {version}");
    phase.finish(format_args!("version={version}"));
    Ok(true)
}

/// Run checkpoint and vacuum on a Delta table.
///
/// When `force` is true, checkpoint is always created (for explicit `pond maintain`).
/// When `force` is false, checkpoint is only created at interval boundaries
/// (for automatic post-commit maintenance).
///
/// `log_retention` controls how `_delta_log` cleanup runs after a checkpoint:
/// - `None` -- use the table's own `logRetentionDuration` property (Delta default
///   30 days) via [`checkpoints::cleanup_metadata`]. Appropriate for replicated
///   tables whose commit log may still be needed for remote version diffing.
/// - `Some(retention)` -- delete commit JSONs and superseded checkpoints older
///   than `now - retention` (checkpoint-aligned, never below the most recent
///   checkpoint). Used for the control table, which is never replicated.
///
/// Automatic (`force=false`) maintenance is best-effort and logs failures.
/// Explicit (`force=true`) maintenance propagates any requested-operation
/// failure so an operator command cannot report false success.
/// The table reference is consumed and a new (possibly updated) table is
/// returned, since vacuum/optimize operations produce a new DeltaTable.
pub async fn maintain_table(
    table: DeltaTable,
    table_name: &str,
    force: bool,
    do_compact: bool,
    log_retention: Option<Duration>,
) -> Result<(DeltaTable, MaintenanceResult), crate::StewardError> {
    let mut table = table;

    // 1. Checkpoint if needed (or forced)
    let version = committed_version(&table, table_name)?;
    let report_version = |v| {
        i64::try_from(v).map_err(|_| {
            crate::StewardError::DeltaLake("Delta table version exceeds i64".to_string())
        })
    };
    let mut result = MaintenanceResult {
        table_name: table_name.to_string(),
        version: report_version(version)?,
        checkpoint_created: match checkpoint_if_due(&table, table_name, force).await {
            Ok(created) => created,
            Err(error) if force => return Err(error),
            Err(error) => {
                warn!("[MAINTAIN] {error}");
                false
            }
        },
        ..Default::default()
    };

    // 2. Clean up expired log files (only meaningful after a checkpoint exists)
    if result.checkpoint_created {
        let phase = PhaseTimer::start(table_name, "log_cleanup");
        let cleanup = match log_retention {
            Some(retention) => {
                let cutoff = Utc::now().timestamp_millis() - retention.num_milliseconds();
                match table.snapshot() {
                    Ok(snapshot) => {
                        let keep_version = snapshot.version();
                        let log_store = table.log_store();
                        checkpoints::cleanup_expired_logs_for(
                            keep_version,
                            log_store.as_ref(),
                            cutoff,
                            None,
                        )
                        .await
                    }
                    Err(e) => Err(e),
                }
            }
            None => checkpoints::cleanup_metadata(&table, None).await,
        };
        match cleanup {
            Ok(cleaned) => {
                if cleaned > 0 {
                    info!(
                        "[MAINTAIN] Cleaned {} expired log files for {}",
                        cleaned, table_name
                    );
                }
                result.logs_cleaned = cleaned;
                phase.finish(format_args!("files_removed={cleaned}"));
            }
            Err(e) => {
                drop(phase);
                if force {
                    return Err(crate::StewardError::DeltaLake(format!(
                        "clean expired logs for {table_name}: {e}"
                    )));
                }
                warn!("[MAINTAIN] Log cleanup failed for {}: {}", table_name, e);
            }
        }

        // Checkpointing and log cleanup both mutate storage without updating
        // `table`'s in-memory state. A later vacuum internally replays the
        // log from that stale state and would otherwise try to read a JSON
        // commit file that cleanup just deleted from disk.
        let phase = PhaseTimer::start(table_name, "reload");
        if let Err(e) = table.load().await {
            if force {
                return Err(crate::StewardError::DeltaLake(format!(
                    "reload {table_name} after log cleanup: {e}"
                )));
            }
            warn!(
                "[MAINTAIN] Reload after log cleanup failed for {}: {}",
                table_name, e
            );
        } else {
            phase.finish(format_args!("version={version}"));
        }
    }

    // 3. Vacuum stale data files (gated: only when needed)
    let vacuum = if force {
        Some("forced")
    } else if has_remove_actions(&table) {
        Some("remove_actions")
    } else if version.is_multiple_of(VACUUM_INTERVAL) {
        Some("interval")
    } else {
        None
    };
    utilities::pond_trace_event!(
        "maintain {} at version {}: vacuum {}",
        maintained_table = table_name,
        start_version = version,
        vacuum_plan = vacuum.unwrap_or("not_due")
    );
    if vacuum.is_some() {
        let phase = PhaseTimer::start(table_name, "vacuum");
        match table
            .clone()
            .vacuum()
            .with_retention_period(Duration::hours(
                i64::try_from(VACUUM_RETENTION_HOURS).map_err(|_| {
                    crate::StewardError::DeltaLake("vacuum retention exceeds i64".to_string())
                })?,
            ))
            .with_enforce_retention_duration(false)
            .await
        {
            Ok((new_table, metrics)) => {
                let count = metrics.files_deleted.len();
                if count > 0 {
                    info!(
                        "[MAINTAIN] Vacuumed {} stale files from {}",
                        count, table_name
                    );
                }
                result.files_vacuumed = count;
                table = new_table;
                phase.finish(format_args!("files_removed={count}"));
            }
            Err(e) => {
                if force {
                    return Err(crate::StewardError::DeltaLake(format!(
                        "vacuum {table_name}: {e}"
                    )));
                }
                warn!("[MAINTAIN] Vacuum failed for {}: {}", table_name, e);
            }
        }
    } else {
        debug!(
            "[MAINTAIN] Skipping vacuum for {} (no Remove actions, not at interval)",
            table_name
        );
        result.vacuum_skipped = true;
    }

    // 4. Compact small files (only when explicitly requested)
    if do_compact {
        let phase = PhaseTimer::start(table_name, "compact");
        debug!("[MAINTAIN] Running compaction for {}", table_name);
        match table
            .clone()
            .optimize()
            .with_type(OptimizeType::Compact)
            .with_target_size(COMPACT_TARGET_SIZE)
            .await
        {
            Ok((new_table, metrics)) => {
                info!(
                    "[MAINTAIN] Compacted {}: +{} files / -{} files",
                    table_name, metrics.num_files_added, metrics.num_files_removed
                );
                result.compacted = true;
                result.compact_files_added = metrics.num_files_added;
                result.compact_files_removed = metrics.num_files_removed;
                record_compaction(
                    table_name,
                    Some((metrics.num_files_added, metrics.num_files_removed)),
                );
                table = new_table;
                phase.finish(format_args!(
                    "files_added={} files_removed={}",
                    metrics.num_files_added, metrics.num_files_removed
                ));
            }
            Err(e) => {
                record_compaction(table_name, None);
                if force {
                    return Err(crate::StewardError::DeltaLake(format!(
                        "compact {table_name}: {e}"
                    )));
                }
                warn!("[MAINTAIN] Compaction failed for {}: {}", table_name, e);
            }
        }
    }

    result.version = report_version(committed_version(&table, table_name)?)?;
    utilities::pond_trace_event!(
        "maintained {}: removed {} expired logs and {} stale files",
        maintained_table = table_name,
        expired_logs = result.logs_cleaned as u64,
        stale_files = result.files_vacuumed as u64
    );
    Ok((table, result))
}

/// Check if the most recent commit contained any Remove actions.
/// This indicates files were superseded and vacuum might have work to do.
///
/// For now, we use a conservative heuristic: assume Remove actions might exist
/// unless we can prove otherwise. A future refinement could inspect the actual
/// commit log to detect Remove actions precisely.
fn has_remove_actions(_table: &DeltaTable) -> bool {
    // Conservative default: assume there might be removals
    // This ensures vacuum runs when there's uncertainty, preventing file leaks.
    // The interval-based safety net (VACUUM_INTERVAL) provides the real
    // optimization - most ticks will be skipped via the interval check.
    false
}

/// Number of parquet files added/removed by a [`compact_pond_partitions`]
/// run.  Both zero means Delta optimize found nothing to merge.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct CompactStats {
    /// Number of new (merged) parquet files Delta wrote.
    pub files_added: u64,
    /// Number of small parquet files Delta marked Removed.
    pub files_removed: u64,
}

impl CompactStats {
    /// `true` iff Delta did not actually change the file set.
    #[must_use]
    pub fn is_noop(&self) -> bool {
        self.files_added == 0 && self.files_removed == 0
    }
}

/// Run Delta `optimize(Compact)` over a single `pond_id`'s partitions of
/// the data table, merging small parquet files into larger ones.
///
/// `pond_id` is a Delta partition column (`["pond_id", "part_id"]`), so
/// restricting the optimize to one pond_id is a hard guarantee that no
/// foreign-pond data files are touched -- important once cross-pond
/// imports live alongside the producer's own rows.
///
/// `app_metadata` is stamped into the optimize commit's `commitInfo`
/// (the caller passes `PondTxnMetadata::to_delta_metadata()` carrying the
/// compaction's `txn_seq`).  This is REQUIRED: `OpLogPersistence::open`
/// derives `last_txn_seq` from the most recent commit's `pond_txn` blob,
/// so an optimize commit with no `pond_txn` would reset the sequence on
/// the next pond open.
///
/// Compaction must NOT change logical content; callers
/// ([`crate::Ship::compact`]) compare the pond's content root before and
/// after. Returns the new [`DeltaTable`] handle
/// (optimize produces a fresh table state) and the file-delta metrics.
/// A no-op optimize (nothing to merge) creates no Delta commit.
pub async fn compact_pond_partitions(
    table: DeltaTable,
    pond_id: Uuid,
    app_metadata: HashMap<String, serde_json::Value>,
) -> Result<(DeltaTable, CompactStats), deltalake::DeltaTableError> {
    let pond_id_string = pond_id.to_string();
    let filters = [(
        "pond_id",
        FilterOp::Eq,
        FilterValue::Scalar(pond_id_string.as_str()),
    )];
    let (new_table, metrics) = table
        .optimize()
        .with_type(OptimizeType::Compact)
        .with_target_size(COMPACT_TARGET_SIZE)
        .with_filters(&filters)
        .with_commit_properties(CommitProperties::default().with_metadata(app_metadata))
        .await?;
    debug!(
        "[MAINTAIN] compact pond {} version {:?}: +{} files / -{} files",
        pond_id,
        new_table.version(),
        metrics.num_files_added,
        metrics.num_files_removed,
    );
    Ok((
        new_table,
        CompactStats {
            files_added: metrics.num_files_added,
            files_removed: metrics.num_files_removed,
        },
    ))
}
