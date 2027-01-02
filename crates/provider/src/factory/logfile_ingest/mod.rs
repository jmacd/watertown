// SPDX-FileCopyrightText: 2025 Caspar Water Company
//
// SPDX-License-Identifier: Apache-2.0

//! Logfile Ingestion Factory (Persistence-Agnostic)
//!
//! This factory ingests rotating log files from a host directory into the pond.
//! It tracks files with bao-tree blake3 digests for efficient change detection
//! and supports both archived (immutable) and active (append-only) files.
//!
//! This implementation is persistence-agnostic - it works with both:
//! - `MemoryPersistence` for fast testing
//! - `OpLogPersistence` (tlogfs) for production

mod verification;

use crate::registry::FactoryError;
use crate::series_append::PondSeriesState;
use crate::{ExecutionContext, ExecutionMode, FactoryContext, register_executable_factory};
use clap::{Parser, Subcommand};
use log::{debug, info, warn};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::collections::{BTreeSet, HashMap};
use std::path::PathBuf;
use tinyfs::{EntryType, FileID, Result as TinyFSResult};
use tinyfs::{ResultExt, unique_json};
use utilities::sprintr::{attributes, reason};
use verification::Check;

attributes! {
    /// Host log being ingested
    source_path: str = "watertown.ingest.source";
    /// Destination series in the pond
    destination: str = "watertown.ingest.destination";
    /// File decision before writing or skipping a range
    decision: str = "watertown.ingest.decision";
    /// Size observed when the host files were enumerated
    observed_size: u64 = "watertown.ingest.observed_bytes";
    /// Bytes withheld from the end of an active log until the line is complete
    deferred: u64 = "watertown.ingest.deferred_bytes";
    /// Versions closed successfully in this transaction, before commit
    staged: u64 = "watertown.ingest.versions_staged";
    /// Host archive matched to the previous active log by its tracked prefix
    archive: str = "watertown.ingest.archive";
    /// Absolute byte offset of the rejected record in the host log
    record_offset: u64 = "watertown.ingest.record_offset";
    /// One-based line within the proposed append
    record_line: u64 = "watertown.ingest.record_line";
    /// First byte of the proposed append
    start_offset: u64 = "watertown.ingest.start_offset";
    /// Exclusive end of the proposed append
    end_offset: u64 = "watertown.ingest.end_offset";
    /// Configured event-time field
    time_field: str = "watertown.ingest.timestamp_field";
    /// Interpretation of the configured event-time field
    time_unit: str = "watertown.ingest.timestamp_unit";
    /// Prefix recorded by the previous ingest
    expected_prefix: str = "watertown.ingest.expected_prefix";
    /// Prefix observed before the append
    actual_prefix: str = "watertown.ingest.actual_prefix";
}

fn record_selection(
    source: &std::path::Path,
    action: &str,
    start: u64,
    available: usize,
    selected: usize,
) {
    utilities::pond_trace_event!(
        "ingest {}: {} [{}, {}), {} bytes deferred",
        source_path = source.to_string_lossy().as_ref(),
        decision = match (available, selected) {
            (0, _) => "empty",
            (_, 0) => "defer_partial_line",
            _ => action,
        },
        start_offset = start,
        end_offset = start + selected as u64,
        deferred = (available - selected) as u64
    );
}

fn record_comparison(host: &HostFileState, prior: &PondFileState, action: &str) {
    utilities::pond_trace_event!(
        "ingest {}: {}, {} bytes at offset {}",
        source_path = host.path.to_string_lossy().as_ref(),
        decision = action,
        observed_size = host.size,
        start_offset = prior.cumulative_size;
        utilities::recording::file = prior.node_id.to_string(),
        utilities::recording::file_version = prior.version
    );
}

/// Logfile ingest factory subcommands
#[derive(Debug, Parser)]
struct LogfileCommand {
    #[command(subcommand)]
    command: Option<LogfileSubcommand>,
}

#[derive(Debug, Subcommand)]
enum LogfileSubcommand {
    /// Print blake3 checksums in b3sum format
    ///
    /// Outputs checksums compatible with `b3sum --check`.
    /// Use: pond run /config b3sum > checksums.txt
    /// Then: cd /host_dir && b3sum --check checksums.txt
    B3sum,

    /// Sync files from host to pond (automatic mode trigger)
    ///
    /// This is invoked automatically when the factory mode is 'push'.
    /// Same as running with no subcommand.
    Push,

    /// Pull mode (no-op for logfile-ingest)
    ///
    /// Logfile-ingest only ingests files from host to pond.
    /// Pull mode is accepted for compatibility but does nothing.
    Pull,
}

/// Parse command-line arguments into LogfileCommand
fn parse_command(ctx: ExecutionContext) -> Result<LogfileCommand, tinyfs::Error> {
    // Build args list with fake program name for clap
    let args_with_prog_name: Vec<String> = std::iter::once("factory".to_string())
        .chain(ctx.args().iter().cloned())
        .collect();

    LogfileCommand::try_parse_from(args_with_prog_name).map_err(|e| {
        // Print Clap's helpful error message
        // Error will be propagated up
        tinyfs::Error::Other(format!("Command parse error: {}", e))
    })
}

/// Configuration for the logfile ingestion factory
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
#[cfg_attr(feature = "documentation", derive(schemars::JsonSchema))]
pub struct LogfileIngestConfig {
    /// Glob pattern for archived (immutable) log files
    /// Example: "/var/log/casparwater-*.json"
    pub archived_pattern: String,

    /// Glob pattern for the active (append-only) log file
    /// Example: "/var/log/casparwater.json"
    pub active_pattern: String,

    /// Destination path within the pond (relative to pond root)
    /// Example: "logs/casparwater"
    pub pond_path: String,

    /// JSON key holding the event time of a record, looked up at any depth in
    /// each line. Example: "timeUnixNano" for OTLP metrics JSON.
    /// When configured, records must carry usable timestamps, except for
    /// OTLP metric envelopes verified to contain no data points.
    ///
    /// Absent by default, which leaves versions without event-time bounds.
    /// That is not free: `temporal-reduce` reads these bounds to decide which
    /// cached segments a new source version can have touched, and a version
    /// without them is taken to span all of time (`SourceRange::UNKNOWN`), so
    /// every build unseals every segment and recomputes the whole history from
    /// source. Setting this is what keeps an incremental build incremental.
    #[serde(default)]
    pub timestamp_field: Option<String>,

    /// Numeric unit or explicit string format for `timestamp_field`.
    /// OTLP's `timeUnixNano` is nanoseconds; journald uses microseconds.
    /// Use `rfc3339` for complete date-time strings with a UTC offset.
    #[serde(default)]
    pub timestamp_unit: TimestampUnit,
}

/// Interpretation of the values found under `timestamp_field`.
///
/// tlogfs records event times in microseconds, so everything is converted to
/// that. Microseconds is the default because it is what tlogfs itself uses.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, Default)]
#[serde(rename_all = "lowercase")]
#[cfg_attr(feature = "documentation", derive(schemars::JsonSchema))]
pub enum TimestampUnit {
    Seconds,
    Milliseconds,
    #[default]
    Microseconds,
    Nanoseconds,
    /// RFC3339 date-time strings, including an explicit UTC offset.
    Rfc3339,
}

impl TimestampUnit {
    fn as_str(self) -> &'static str {
        match self {
            Self::Seconds => "seconds",
            Self::Milliseconds => "milliseconds",
            Self::Microseconds => "microseconds",
            Self::Nanoseconds => "nanoseconds",
            Self::Rfc3339 => "rfc3339",
        }
    }

    /// Microseconds per unit.
    fn per_micro(self) -> (i64, bool) {
        // (factor, divide) -- divide when the unit is finer than a microsecond.
        match self {
            TimestampUnit::Seconds => (1_000_000, false),
            TimestampUnit::Milliseconds => (1_000, false),
            TimestampUnit::Microseconds => (1, false),
            TimestampUnit::Nanoseconds => (1_000, true),
            // RFC3339 values are parsed directly into microsecond bounds.
            TimestampUnit::Rfc3339 => (1, false),
        }
    }

    /// Convert to microseconds, rounding DOWN.
    ///
    /// Rounding direction matters: these bounds gate which cached buckets get
    /// recomputed, so each end must round outward. A lower bound that rounded
    /// up could place a record after the range that claims to contain it, and
    /// the buckets it feeds would never be invalidated.
    fn to_micros_floor(self, raw: i64) -> Option<i64> {
        let (factor, divide) = self.per_micro();
        if divide {
            Some(raw.div_euclid(factor))
        } else {
            raw.checked_mul(factor)
        }
    }

    /// Convert to microseconds, rounding UP. See `to_micros_floor`.
    fn to_micros_ceil(self, raw: i64) -> Option<i64> {
        let (factor, divide) = self.per_micro();
        if divide {
            let q = raw.div_euclid(factor);
            if raw.rem_euclid(factor) == 0 {
                Some(q)
            } else {
                q.checked_add(1)
            }
        } else {
            raw.checked_mul(factor)
        }
    }
}

impl LogfileIngestConfig {
    /// Validate the configuration
    pub fn validate(&self) -> TinyFSResult<()> {
        if self.archived_pattern.is_empty() {
            return Err(tinyfs::Error::Other(
                "archived_pattern cannot be empty".to_string(),
            ));
        }

        if self.active_pattern.is_empty() {
            return Err(tinyfs::Error::Other(
                "active_pattern cannot be empty".to_string(),
            ));
        }

        if self.pond_path.is_empty() {
            return Err(tinyfs::Error::Other(
                "pond_path cannot be empty".to_string(),
            ));
        }

        if self.timestamp_field.as_deref() == Some("") {
            return Err(tinyfs::Error::Other(
                "timestamp_field cannot be empty".to_string(),
            ));
        }

        Ok(())
    }
}

/// Event-time bounds of one version's content, in microseconds, `max`
/// inclusive -- the shape `set_temporal_metadata` wants.
///
/// Returns only numeric bounds for the scanner tests below. The writer also
/// distinguishes a proven zero-point metrics append from an unbounded one.
///
/// The correctness condition is that the bounds cover every record the reader
/// will actually produce from this content -- not every byte. Bounds that are
/// too narrow would let the rollup skip buckets this content belongs to and
/// silently keep stale aggregates. In particular, jsonlogs retains valid JSON
/// objects even if their timestamp is missing or malformed; those records must
/// invalidate the entire range, not just disappear from the accumulator.
///
/// Line cleanup matches `format::batch::read_clean_lines`: strip NULs, trim,
/// and ignore blanks. Syntactically corrupt JSON that readers discard is still
/// skipped, so a torn record does not invalidate the other records' bounds.
///
/// Cost is proportional to the bytes being written, not to the file: the
/// append path passes only the new tail.
#[cfg(test)]
fn scan_temporal_bounds(content: &[u8], field: &str, unit: TimestampUnit) -> Option<(i64, i64)> {
    match scan_temporal_runs(content, field, unit).ok()?.as_slice() {
        [
            IngestRun {
                coverage: TemporalCoverage::Bounded(lo, hi),
                ..
            },
        ] => Some((*lo, *hi)),
        _ => None,
    }
}

#[derive(Debug, PartialEq, Eq)]
enum TemporalCoverage {
    Opaque,
    Bounded(i64, i64),
    EmptyOtelMetrics,
}

/// One version of the original bytes, from `start` up to the next run or EOF.
#[derive(Debug, PartialEq, Eq)]
struct IngestRun {
    start: usize,
    coverage: TemporalCoverage,
    gauge_columns: BTreeSet<String>,
}

/// Why [`scan_temporal_runs`] could not safely partition a slice.
#[derive(Debug, PartialEq, Eq)]
enum TemporalScanFailure {
    AmbiguousJson {
        line: usize,
        offset: usize,
        reason: String,
    },
    InvalidUtf8 {
        line: usize,
        offset: usize,
    },
    /// A retained JSON record whose timestamp is missing or unusable.
    /// `line` is 1-based and `offset` is the record's byte offset, both
    /// relative to the scanned slice.
    UnusableRecord {
        line: usize,
        offset: usize,
    },
    /// No record carries a timestamp, or a bound is out of range.
    NoBounds,
}

fn scans_point_times(field: &str, unit: TimestampUnit) -> bool {
    field == "timeUnixNano" && unit == TimestampUnit::Nanoseconds
}

fn scan_temporal_runs(
    content: &[u8],
    field: &str,
    unit: TimestampUnit,
) -> Result<Vec<IngestRun>, TemporalScanFailure> {
    let mut runs: Vec<IngestRun> = Vec::new();
    let mut skipped: u64 = 0;
    let mut offset = 0usize;
    let otlp_time = scans_point_times(field, unit);

    // Split on bytes so error offsets refer to the original source.
    for (line_number, raw_line) in content.split_inclusive(|b| *b == b'\n').enumerate() {
        let line_offset = offset;
        offset += raw_line.len();
        // A verified OTLP run must be readable by the format's UTF-8 reader.
        let line = if otlp_time {
            std::borrow::Cow::Borrowed(std::str::from_utf8(raw_line).map_err(|error| {
                TemporalScanFailure::InvalidUtf8 {
                    line: line_number + 1,
                    offset: line_offset + error.valid_up_to(),
                }
            })?)
        } else {
            String::from_utf8_lossy(raw_line)
        };
        let cleaned: String = line.chars().filter(|c| *c != '\0').collect();
        let trimmed = cleaned.trim();
        if trimmed.is_empty() {
            continue;
        }

        let parsed = if otlp_time {
            serde_json::from_str::<unique_json::UniqueValue>(trimmed).map(|v| v.0)
        } else {
            serde_json::from_str::<Value>(trimmed)
        };
        let value = match parsed {
            Ok(value) => value,
            Err(error)
                if otlp_time
                    && error.is_data()
                    && serde_json::from_str::<serde::de::IgnoredAny>(trimmed).is_ok() =>
            {
                return Err(TemporalScanFailure::AmbiguousJson {
                    line: line_number + 1,
                    offset: line_offset,
                    reason: error.to_string(),
                });
            }
            Err(_) => {
                // The OTLP decoder can ignore extension values that `Value`
                // cannot represent. Never classify such a line as discarded.
                if otlp_time && crate::format::oteljson::decode_request(trimmed).is_ok() {
                    return Err(TemporalScanFailure::UnusableRecord {
                        line: line_number + 1,
                        offset: line_offset,
                    });
                }
                skipped += 1;
                continue;
            }
        };
        let mut line_acc: Option<(i64, i64)> = None;
        let complete = (!otlp_time || crate::format::oteljson::valid_metric_point_times(&value))
            && fold_timestamps(&value, field, unit, &mut line_acc);
        let coverage = if otlp_time
            && complete
            && line_acc.is_none()
            && crate::format::oteljson::is_empty_metrics_request(&value)
        {
            TemporalCoverage::EmptyOtelMetrics
        } else if let Some((lo, hi)) = line_acc.filter(|_| complete) {
            TemporalCoverage::Bounded(
                unit.to_micros_floor(lo)
                    .ok_or(TemporalScanFailure::NoBounds)?,
                unit.to_micros_ceil(hi)
                    .ok_or(TemporalScanFailure::NoBounds)?,
            )
        } else {
            log::warn!(
                "logfile-ingest: JSON record on line {} has missing or unusable '{}' timestamps; refusing partial event-time bounds",
                line_number + 1,
                field
            );
            return Err(TemporalScanFailure::UnusableRecord {
                line: line_number + 1,
                offset: line_offset,
            });
        };
        // A zero-point envelope is still a jsonlogs row. Only coalesce
        // adjacent records whose coverage can describe the same byte version.
        match (runs.last_mut().map(|run| &mut run.coverage), coverage) {
            (Some(TemporalCoverage::Bounded(lo, hi)), TemporalCoverage::Bounded(l, h)) => {
                *lo = (*lo).min(l);
                *hi = (*hi).max(h);
            }
            (Some(TemporalCoverage::EmptyOtelMetrics), TemporalCoverage::EmptyOtelMetrics) => {}
            (_, coverage) => runs.push(IngestRun {
                start: if runs.is_empty() { 0 } else { line_offset },
                coverage,
                gauge_columns: BTreeSet::new(),
            }),
        }
        if otlp_time && line_acc.is_some() {
            let run = runs
                .last_mut()
                .expect("classified record starts or extends a run");
            crate::format::oteljson::collect_gauge_columns(trimmed, &mut run.gauge_columns);
        }
    }

    if skipped > 0 {
        log::warn!(
            "logfile-ingest: skipped {skipped} unparseable JSON line(s) while scanning event-time bounds for '{field}'"
        );
    }

    if runs.is_empty() {
        return Err(TemporalScanFailure::NoBounds);
    }
    Ok(runs)
}

/// Fold every value stored under `field`, at any depth of `value`, into `acc`
/// as a running (min, max).
///
/// Returns false if a value under that key is not usable in the configured
/// representation, invalidating the version's bounds rather than guessing.
fn fold_timestamps(
    value: &Value,
    field: &str,
    unit: TimestampUnit,
    acc: &mut Option<(i64, i64)>,
) -> bool {
    match value {
        Value::Object(map) => {
            for (key, child) in map {
                if key == field {
                    let Some((lower, upper)) = timestamp_bounds(child, unit) else {
                        return false;
                    };
                    *acc = Some(match *acc {
                        Some((lo, hi)) => (lo.min(lower), hi.max(upper)),
                        None => (lower, upper),
                    });
                } else if !fold_timestamps(child, field, unit, acc) {
                    return false;
                }
            }
            true
        }
        Value::Array(items) => items.iter().all(|v| fold_timestamps(v, field, unit, acc)),
        _ => true,
    }
}

fn timestamp_bounds(value: &Value, unit: TimestampUnit) -> Option<(i64, i64)> {
    if unit == TimestampUnit::Rfc3339 {
        let timestamp = chrono::DateTime::parse_from_rfc3339(value.as_str()?).ok()?;
        let lower = timestamp.timestamp_micros();
        let upper = if timestamp.timestamp_subsec_nanos().is_multiple_of(1_000) {
            lower
        } else {
            lower.checked_add(1)?
        };
        return Some((lower, upper));
    }

    let integer = match value {
        Value::String(s) => s.parse::<i64>().ok(),
        Value::Number(n) => n.as_i64(),
        _ => None,
    };
    if let Some(integer) = integer {
        return Some((integer, integer));
    }

    let fractional = match value {
        Value::String(s) => s.parse::<f64>().ok()?,
        Value::Number(n) => n.as_f64()?,
        _ => return None,
    };
    // Allow for floating-point rounding before bounding in whole input units.
    // Integer timestamps above bypass floating point entirely.
    let lower = fractional.next_down().floor();
    let upper = fractional.next_up().ceil();
    // i64::MAX rounds to 2^63 as f64, so that endpoint must be excluded.
    if !fractional.is_finite() || lower < i64::MIN as f64 || upper >= i64::MAX as f64 {
        return None;
    }
    Some((lower as i64, upper as i64))
}

/// The portion of `slice` that should be stored now.
///
/// An actively-written log is tailed by byte offset, so a slice taken from it
/// routinely ends mid-line -- the station is still writing that record. Storing
/// such a slice verbatim splits one record across two versions, and neither
/// version can then read its own timestamps: the first cannot parse its
/// trailing fragment, the second cannot parse its leading one.
///
/// Holding the fragment back instead keeps every stored version a whole number
/// of records, so bounds are always computable and the next version always
/// starts at a record boundary. Nothing is lost: appends are detected by
/// comparing the host size against the pond's cumulative size, so the withheld
/// bytes simply appear as growth on the next tick, once the writer has finished
/// the line.
///
/// Two cases are deliberately exempt and are stored byte-for-byte:
///
/// - No `timestamp_field`. The operator has not said these are records, so the
///   file is an opaque byte stream -- possibly with no newlines at all, in
///   which case aligning would withhold it forever.
/// - A final file. Once rotated or archived it is no longer being appended to,
///   so its last line is complete whether or not it ends in a newline.
fn ingestible_slice<'a>(
    config: &LogfileIngestConfig,
    slice: &'a [u8],
    final_file: bool,
) -> &'a [u8] {
    if final_file || config.timestamp_field.is_none() {
        return slice;
    }
    complete_lines(slice)
}

/// The prefix of `slice` up to and including the last newline.
fn complete_lines(slice: &[u8]) -> &[u8] {
    match slice.iter().rposition(|&b| b == b'\n') {
        Some(idx) => &slice[..=idx],
        None => &[],
    }
}

/// Compute event-time bounds for a slice about to be ingested, when the config
/// asks for them. Called before any writer is opened.
///
/// Naming a `timestamp_field` is the operator saying "this node carries logs or
/// metrics". A slice whose bounds cannot then be determined fails the ingest
/// rather than storing an unbounded version: with line-aligned slices the
/// torn trailing line has already been withheld. A proven zero-point metrics
/// append instead declares exactly that, with no numerical range. The error
/// for an unusable record names its host file and absolute byte offset; the
/// offset does not advance.
///
/// `source_offset` is the host-file byte offset at which `content` begins.
fn plan_ingest_runs(
    config: &LogfileIngestConfig,
    content: &[u8],
    pond_dest: &str,
    source: &std::path::Path,
    source_offset: u64,
) -> Result<Vec<IngestRun>, FactoryError> {
    let Some(field) = config.timestamp_field.as_deref() else {
        debug!(
            "No timestamp_field configured for {}; storing {} bytes with null event-time bounds. \
             A downstream temporal-reduce reads a null range as spanning all time and recomputes \
             its cache in full, so set timestamp_field if these records carry logs or metrics.",
            pond_dest,
            content.len()
        );
        return Ok(vec![IngestRun {
            start: 0,
            coverage: TemporalCoverage::Opaque,
            gauge_columns: BTreeSet::new(),
        }]);
    };
    let unit = config.timestamp_unit.as_str();
    let end = source_offset + content.len() as u64;
    match scan_temporal_runs(content, field, config.timestamp_unit) {
        Ok(runs) => Ok(runs),
        Err(TemporalScanFailure::AmbiguousJson {
            line,
            offset,
            reason,
        }) => Err(tinyfs::Error::Other(format!(
            "logfile-ingest: ambiguous JSON in {} at byte offset {} (line {line}): {reason}; \
                 nothing was written to {pond_dest} and the ingest offset did not advance",
            source.display(),
            source_offset + offset as u64,
        ))
        .into()),
        Err(TemporalScanFailure::InvalidUtf8 { line, offset }) => Err(reason!(
            "Other: logfile-ingest: invalid UTF-8 in {} at byte offset {} (line {} of the new \
                 bytes [{}, {})); nothing was written to {} and the \
                 ingest offset did not advance",
            source_path = source.to_string_lossy().as_ref(),
            record_offset = source_offset + offset as u64,
            record_line = line as u64,
            start_offset = source_offset,
            end_offset = end,
            destination = pond_dest
        )
        .into()),
        Err(TemporalScanFailure::UnusableRecord { line, offset }) => Err(reason!(
            "Other: logfile-ingest: refusing to ingest {} into {}: the JSON record at byte \
                 offset {} (line {} of the new bytes [{}, {})) has a missing \
                 or unusable '{}' timestamp for timestamp_unit '{}'. Nothing was written \
                 and the ingest offset did not advance, so this file stays blocked: fix the \
                 producer, then repair that record in the source log",
            source_path = source.to_string_lossy().as_ref(),
            destination = pond_dest,
            record_offset = source_offset + offset as u64,
            record_line = line as u64,
            start_offset = source_offset,
            end_offset = end,
            time_field = field,
            time_unit = unit
        )
        .into()),
        Err(TemporalScanFailure::NoBounds) => Err(reason!(
            "Other: logfile-ingest: refusing to ingest {} into {}: no record in bytes \
             [{}, {}) has an in-range '{}' timestamp for timestamp_unit \
             '{}'. Nothing was written and the ingest offset did not advance; check \
             timestamp_field and timestamp_unit",
            source_path = source.to_string_lossy().as_ref(),
            destination = pond_dest,
            start_offset = source_offset,
            end_offset = end,
            time_field = field,
            time_unit = unit
        )
        .into()),
    }
}

/// Validate the whole append before writing any version. Keep line delimiters
/// and skipped bytes intact so byte offsets and prefix checksums remain exact.
async fn write_ingest_runs(
    root: &tinyfs::WD,
    config: &LogfileIngestConfig,
    content: &[u8],
    pond_dest: &str,
    source: &std::path::Path,
    source_offset: u64,
) -> Result<(), FactoryError> {
    use tokio::io::AsyncWriteExt;
    let mut runs = plan_ingest_runs(config, content, pond_dest, source, source_offset)?
        .into_iter()
        .peekable();
    if runs.peek().is_none() {
        return Ok(());
    }
    let versions = runs.len();
    let file = root
        .open_file_for_write_with_type(pond_dest, EntryType::FilePhysicalSeries)
        .await?;
    while let Some(run) = runs.next() {
        let end = runs.peek().map_or(content.len(), |next| next.start);
        let mut writer = file.async_writer().await?;
        writer
            .write_all(&content[run.start..end])
            .await
            .map_other()?;
        match run.coverage {
            TemporalCoverage::Opaque => {}
            TemporalCoverage::EmptyOtelMetrics => {
                writer.set_logical_attributes(tinyfs::LogicalAttributes::otlp_empty())?
            }
            TemporalCoverage::Bounded(min_us, max_us) => {
                let field = config
                    .timestamp_field
                    .as_deref()
                    .expect("bounded run requires a timestamp field");
                writer.require_temporal_metadata(field.to_string());
                debug!("Temporal bounds for {pond_dest}: [{min_us}, {max_us}] us from '{field}'");
                writer.set_temporal_metadata(min_us, max_us, field.to_string());
                writer.set_logical_attributes(
                    if scans_point_times(field, config.timestamp_unit) {
                        tinyfs::LogicalAttributes::otlp_points(
                            content[run.start..end]
                                .ends_with(b"\n")
                                .then_some(&run.gauge_columns),
                        )
                    } else {
                        tinyfs::LogicalAttributes::for_timestamp(
                            field,
                            Some(config.timestamp_unit.as_str()),
                        )
                    },
                )?;
            }
        }
        writer.shutdown().await.map_other()?;
    }
    utilities::pond_trace_event!(
        "staged {} [{}, {}) into {} as {} versions",
        source_path = source.to_string_lossy().as_ref(),
        start_offset = source_offset,
        end_offset = source_offset + content.len() as u64,
        destination = pond_dest,
        staged = versions as u64
    );
    Ok(())
}

/// State of a host file for tracking changes
#[derive(Debug, Clone)]
struct HostFileState {
    /// Full path to the host file
    path: PathBuf,
    /// File size in bytes
    size: u64,
    /// Whether this is the active (append-only) file
    is_active: bool,
}

/// State of a pond file for comparison
#[allow(dead_code)] // Fields will be used when persistence layer is wired up
#[derive(Debug, Clone)]
struct PondFileState {
    /// Node ID in the pond
    node_id: FileID,
    /// Latest version number
    version: u64,
    /// File size in bytes
    size: u64,
    /// Blake3 hash of the content (bao-tree root, computed by tinyfs)
    blake3: String,
    /// Cumulative size (for FilePhysicalSeries)
    cumulative_size: u64,
    /// Stored bao-tree frontier (rightmost path of complete subtrees) for the
    /// tracked prefix. `Some` for FilePhysicalSeries with a parseable
    /// bao_outboard; `None` for legacy entries without one. When present it lets
    /// prefix verification resume from the committed hashes and read only the
    /// trailing partial block instead of the whole prefix.
    frontier: Option<Vec<(u32, [u8; 32], u64)>>,
}

/// Summary of ingestion activity for logging
#[derive(Debug, Default)]
struct IngestionStats {
    /// New files ingested (count, total bytes)
    new_files: (usize, u64),
    /// Files with appends (count, bytes appended)
    appended: (usize, u64),
    /// Files unchanged (count, total bytes)
    unchanged: (usize, u64),
}

/// Initialize factory (called once per dynamic node creation)
async fn initialize(_config: Value, _context: FactoryContext) -> Result<(), tinyfs::Error> {
    // No initialization needed for executable factory
    Ok(())
}

/// Execute the log ingestion process
#[cfg_attr(test, allow(dead_code))] // Allow in tests even if not directly called
pub async fn execute(
    config: Value,
    context: FactoryContext,
    ctx: ExecutionContext,
) -> Result<(), tinyfs::Error> {
    execute_registered(config, context, ctx)
        .await
        .map_err(|error| match error.downcast::<tinyfs::Error>() {
            Ok(error) => *error,
            Err(error) => {
                // The registered diagnostic already includes TinyFS's display prefix.
                let message = error.to_string();
                tinyfs::Error::Other(
                    message
                        .strip_prefix("Other: ")
                        .unwrap_or(&message)
                        .to_owned(),
                )
            }
        })
}

async fn execute_registered(
    config: Value,
    context: FactoryContext,
    ctx: ExecutionContext,
) -> Result<(), FactoryError> {
    let config: LogfileIngestConfig =
        serde_json::from_value(config.clone()).map_other_context("Invalid config")?;

    // Parse command (default to sync if no subcommand)
    let cmd = parse_command(ctx)?;

    match cmd.command {
        Some(LogfileSubcommand::B3sum) => {
            return execute_b3sum(&context, &config).await.map_err(Into::into);
        }
        Some(LogfileSubcommand::Pull) => {
            utilities::pond_trace_event!(
                "ingest {}: {}",
                destination = config.pond_path.as_str(),
                decision = "skip_pull"
            );
            // Pull mode doesn't make sense for logfile-ingest - we only push from host to pond
            info!("logfile-ingest: 'pull' mode is a no-op (files only flow from host to pond)");
            return Ok(());
        }
        Some(LogfileSubcommand::Push) | None => {
            // Push mode or default: sync operation
        }
    }

    info!(
        "Starting logfile ingestion for (mode: {:?})",
        ExecutionMode::PondReadWriter
    );

    // Step 1: Enumerate host files
    let host_files = enumerate_host_files(&config).await?;
    if host_files.is_empty() {
        utilities::pond_trace_event!(
            "ingest {}: {}",
            destination = config.pond_path.as_str(),
            decision = "no_files_selected"
        );
    }
    info!(
        "Found {} host files ({} archived, {} active)",
        host_files.len(),
        host_files.iter().filter(|f| !f.is_active).count(),
        host_files.iter().filter(|f| f.is_active).count()
    );

    // Step 2: Read pond state (persistence-agnostic)
    let pond_files = read_pond_state(&context, &config.pond_path).await?;
    info!("Found {} files in pond", pond_files.len());

    let mut stats = IngestionStats::default();
    // An archive whose missed tail was appended during rotation handling is
    // already counted as appended; step 4 only verifies it.
    let mut appended_archive: Option<String> = None;

    // Step 3: Detect rotation - must happen BEFORE processing individual files
    // Rotation is detected when:
    // - Active file shrunk (size < pond's cumulative_size)
    // - Active file content doesn't match pond's prefix (rotation to same/larger size file)
    // - A new archived file exists that matches pond's tracked content
    let active_host_file = host_files.iter().find(|f| f.is_active);
    if let Some(host_active) = active_host_file {
        let active_filename = match host_active.path.file_name().and_then(|n| n.to_str()) {
            Some(name) => name,
            None => {
                log::warn!(
                    "Skipping active file with non-UTF8 name: {:?}",
                    host_active.path
                );
                return Ok(());
            }
        };

        if let Some(pond_active) = pond_files.get(active_filename) {
            // Check if rotation might have occurred:
            // 1. File shrunk (classic case) -> definitely rotated
            // 2. File same size but content differs -> rotated to same-size file (rare)
            // 3. File grew -> check for rotation now and recheck before appending.
            let might_be_rotated = if host_active.size < pond_active.cumulative_size {
                info!(
                    "Active file {} shrunk from {} to {} bytes - checking for rotation",
                    active_filename, pond_active.cumulative_size, host_active.size
                );
                true
            } else if host_active.size == pond_active.cumulative_size
                && pond_active.cumulative_size > 0
            {
                // Same size: could be unchanged OR rotated to a same-size file
                // Must check content to distinguish
                let (matches, host_blake3) =
                    Check::SameSize.verify(&host_active.path, pond_active)?;
                if matches {
                    debug!(
                        "Active file {} unchanged ({} bytes)",
                        active_filename, host_active.size
                    );
                    false
                } else {
                    debug!(
                        "Active file {} same size ({} bytes) but hash differs: host={}, pond={}",
                        active_filename,
                        host_active.size,
                        &host_blake3[..16],
                        &pond_active.blake3[..16]
                    );
                    info!(
                        "Active file {} same size ({} bytes) but content differs - checking for rotation",
                        active_filename, host_active.size
                    );
                    true
                }
            } else {
                // host_active.size > pond_active.cumulative_size
                // Usually a normal append, but could also be a rotation where
                // the new file already grew past the old tracked size.
                // Verify the tracked prefix via the stored frontier (reads only
                // the trailing partial block, not the whole prefix).
                if pond_active.cumulative_size > 0 {
                    let (prefix_matches, host_blake3) =
                        Check::Growth.verify(&host_active.path, pond_active)?;

                    if prefix_matches {
                        debug!(
                            "Active file {} grew from {} to {} bytes - prefix matches, normal append",
                            active_filename, pond_active.cumulative_size, host_active.size
                        );
                        false
                    } else {
                        info!(
                            "Active file {} grew from {} to {} bytes but prefix changed (host root {}) - checking for rotation",
                            active_filename,
                            pond_active.cumulative_size,
                            host_active.size,
                            &host_blake3[..host_blake3.len().min(16)]
                        );
                        true
                    }
                } else {
                    debug!(
                        "Active file {} grew from 0 to {} bytes - first content",
                        active_filename, host_active.size
                    );
                    false
                }
            };

            if might_be_rotated {
                let reason = if host_active.size < pond_active.cumulative_size {
                    "rotation_shrunk"
                } else {
                    "rotation_prefix_changed"
                };
                record_comparison(host_active, pond_active, reason);
                // Find new archived files (not in pond) that might match
                let new_archived: Vec<_> = host_files
                    .iter()
                    .filter(|f| !f.is_active)
                    .filter(|f| {
                        let filename = f.path.file_name().and_then(|n| n.to_str()).unwrap_or("");
                        !pond_files.contains_key(filename)
                    })
                    .collect();

                if !new_archived.is_empty() {
                    // Try to find a match using prefix verification
                    if let Some(matched_archived) =
                        find_rotated_file(&new_archived, pond_active).await?
                    {
                        let archived_filename = matched_archived
                            .path
                            .file_name()
                            .and_then(|n| n.to_str())
                            .ok_or_else(|| {
                                tinyfs::Error::Other("Invalid archived filename".to_string())
                            })?;

                        info!(
                            "Rotation detected: {} -> {} (matched content)",
                            active_filename, archived_filename
                        );

                        // FIRST: Append any missed bytes to the ACTIVE pond file
                        // (before renaming, so TinyFS computes correct cumulative checksums)
                        if matched_archived.size > pond_active.cumulative_size {
                            let missed_bytes = matched_archived.size - pond_active.cumulative_size;
                            info!(
                                "Appending {} missed bytes to active file {} before rename (grew from {} to {} bytes)",
                                missed_bytes,
                                active_filename,
                                pond_active.cumulative_size,
                                matched_archived.size
                            );

                            let new_data = read_append_bytes(
                                &config,
                                matched_archived,
                                pond_active.cumulative_size,
                            )?;

                            // Append to the ACTIVE pond file (TinyFS handles checksums)
                            append_to_active_pond_file(
                                &context,
                                &config,
                                active_filename,
                                &new_data,
                                &matched_archived.path,
                                pond_active.cumulative_size,
                            )
                            .await?;
                            stats.appended.0 += 1;
                            stats.appended.1 += missed_bytes;
                            appended_archive = Some(archived_filename.to_string());
                        }

                        // THEN: Rename the (now complete) active pond file to archived name
                        rename_pond_file(&context, &config, active_filename, archived_filename)
                            .await?;
                        utilities::pond_trace_event!(
                            "rotated {} to {} at tracked offset {}",
                            source_path = host_active.path.to_string_lossy().as_ref(),
                            archive = matched_archived.path.to_string_lossy().as_ref(),
                            start_offset = pond_active.cumulative_size;
                            utilities::recording::file = pond_active.node_id.to_string()
                        );

                        info!(
                            "Renamed pond file: {} -> {}",
                            active_filename, archived_filename
                        );
                    } else {
                        record_comparison(host_active, pond_active, "no_matching_archive");
                        warn!(
                            "Active file {} changed but no matching archived file found",
                            active_filename
                        );
                    }
                } else {
                    record_comparison(host_active, pond_active, "no_new_archives");
                }
            }
        }
    }

    // Re-read pond state after rotation handling to get fresh metadata from TinyFS
    // (TinyFS has computed new blake3 after any appends)
    let pond_files = read_pond_state(&context, &config.pond_path).await?;

    // Step 4: Process all files (with updated pond state after any rotation handling)
    for host_file in &host_files {
        let filename = host_file
            .path
            .file_name()
            .and_then(|n| n.to_str())
            .ok_or_else(|| tinyfs::Error::Other("Invalid filename".to_string()))?;

        let pond_file = pond_files.get(filename);

        if host_file.is_active {
            // Active file: detect appends or ingest new after rotation
            process_active_file(&context, &config, host_file, pond_file, &mut stats).await?;
        } else if appended_archive.as_deref() == Some(filename) {
            let mut verify_only = IngestionStats::default();
            process_archived_file(&context, &config, host_file, pond_file, &mut verify_only)
                .await?;
        } else {
            // Archived file: detect new or changed
            process_archived_file(&context, &config, host_file, pond_file, &mut stats).await?;
        }
    }

    // Log summary at INFO level
    if stats.new_files.0 > 0 || stats.appended.0 > 0 {
        info!(
            "Logfile ingestion complete: {} new ({} bytes), {} appended (+{} bytes), {} unchanged",
            stats.new_files.0,
            stats.new_files.1,
            stats.appended.0,
            stats.appended.1,
            stats.unchanged.0
        );
    } else if stats.unchanged.0 > 0 {
        info!(
            "Logfile ingestion complete: no changes ({} files, {} bytes total)",
            stats.unchanged.0, stats.unchanged.1
        );
    } else {
        info!("Logfile ingestion complete: no files to process");
    }
    Ok(())
}

/// Execute the b3sum command - print checksums in b3sum format
///
/// Outputs blake3 checksums for all files in the pond ingest directory
/// in a format compatible with `b3sum --check`:
///
/// ```text
/// <64-char-hex-hash>  <filename>
/// ```
///
/// This allows verification on the host:
/// ```bash
/// pond run /config b3sum > checksums.txt
/// cd /host_dir && b3sum --check checksums.txt
/// ```
async fn execute_b3sum(
    context: &FactoryContext,
    config: &LogfileIngestConfig,
) -> Result<(), tinyfs::Error> {
    debug!("Executing b3sum for pond path: {}", config.pond_path);

    // Read all files from the pond directory
    let pond_files = read_pond_state(context, &config.pond_path).await?;

    if pond_files.is_empty() {
        // No files to checksum - silent success
        return Ok(());
    }

    // Sort filenames for deterministic output
    let mut filenames: Vec<_> = pond_files.keys().collect();
    filenames.sort();

    // Print in b3sum format: "<hash>  <filename>"
    // Note: b3sum uses two spaces between hash and filename
    #[allow(clippy::print_stdout)]
    for filename in filenames {
        if let Some(pond_state) = pond_files.get(filename) {
            // The blake3 hash is stored as a 64-character hex string
            println!("{}  {}", pond_state.blake3, filename);
        }
    }

    Ok(())
}

/// Enumerate files matching the configured patterns
async fn enumerate_host_files(
    config: &LogfileIngestConfig,
) -> Result<Vec<HostFileState>, tinyfs::Error> {
    let mut files = Vec::new();

    // Match archived files - absolute patterns handled automatically
    let matches = utilities::glob::collect_host_matches(&config.archived_pattern, ".")
        .await
        .map_other()?;

    for (path, _captures) in matches {
        if let Ok(metadata) = std::fs::metadata(&path)
            && metadata.is_file()
        {
            files.push(HostFileState {
                path,
                size: metadata.len(),
                is_active: false,
            });
        }
    }

    // Match active file - absolute patterns handled automatically
    let matches = utilities::glob::collect_host_matches(&config.active_pattern, ".")
        .await
        .map_other()?;

    for (path, _captures) in matches {
        if let Ok(metadata) = std::fs::metadata(&path)
            && metadata.is_file()
        {
            files.push(HostFileState {
                path,
                size: metadata.len(),
                is_active: true,
            });
        }
    }

    Ok(files)
}

/// Read pond state for existing mirrored files
///
/// Uses the persistence-agnostic `metadata()` method to read file state.
/// Works with both MemoryPersistence and OpLogPersistence.
async fn read_pond_state(
    context: &FactoryContext,
    pond_path: &str,
) -> Result<HashMap<String, PondFileState>, tinyfs::Error> {
    let mut pond_files = HashMap::new();

    debug!("Reading pond state from: {}", pond_path);

    // Get filesystem from ProviderContext (persistence-agnostic)
    let fs = context.context.filesystem();
    let root = fs.root().await?;

    // Navigate to the pond directory
    let pond_dir = match root.open_dir_path(pond_path).await {
        Ok(wd) => wd,
        Err(tinyfs::Error::NotFound(_)) => {
            // Directory doesn't exist yet - return empty state
            debug!("Pond directory '{}' doesn't exist yet", pond_path);
            return Ok(pond_files);
        }
        Err(e) => {
            return Err(e);
        }
    };

    // Get directory node_id which becomes part_id for children
    let dir_file_id = pond_dir.node_path().id();
    let part_id = tinyfs::PartID::from_node_id(dir_file_id.node_id());

    // List directory entries and get metadata for each file
    use futures::StreamExt;
    let mut entries_stream = pond_dir.entries().await?;

    let persistence = context.context.persistence.clone();

    while let Some(entry_result) = entries_stream.next().await {
        let entry = entry_result?;

        // Only include file entries (not directories)
        if !entry.entry_type.is_file() {
            continue;
        }

        // Construct FileID from parent's part_id and child's node_id
        let file_id = FileID::new_from_ids(part_id, entry.child_node_id, dir_file_id.pond_id());
        let filename = entry.name.clone();

        // Get metadata from persistence layer (works with any backend)
        let metadata = persistence.metadata(file_id).await?;
        let size = metadata.size.unwrap_or(0);
        // Shared with exec-factory's series_outputs: extracts blake3,
        // cumulative_size, and the bao-tree frontier from node metadata.
        let series_state = PondSeriesState::from_metadata(&metadata, &filename)?;

        let _ = pond_files.insert(
            filename,
            PondFileState {
                node_id: file_id,
                version: metadata.version,
                size,
                blake3: series_state.blake3,
                cumulative_size: series_state.cumulative_size,
                frontier: series_state.frontier,
            },
        );
    }

    debug!("Found {} files in pond", pond_files.len());
    Ok(pond_files)
}

/// Process an active (append-only) file
async fn process_active_file(
    context: &FactoryContext,
    config: &LogfileIngestConfig,
    host_file: &HostFileState,
    pond_file: Option<&PondFileState>,
    stats: &mut IngestionStats,
) -> Result<(), FactoryError> {
    let filename = host_file
        .path
        .file_name()
        .and_then(|n| n.to_str())
        .ok_or_else(|| tinyfs::Error::Other("Invalid filename".to_string()))?;

    match pond_file {
        None => {
            // New file: ingest completely
            info!(
                "Ingesting new file: {} ({} bytes)",
                filename, host_file.size
            );
            let written = ingest_new_file(context, config, host_file, false).await?;
            stats.new_files.0 += 1;
            stats.new_files.1 += written;
        }
        Some(pond_state) => {
            // Existing file: detect append
            if host_file.size > pond_state.cumulative_size {
                let new_bytes = host_file.size - pond_state.cumulative_size;
                info!(
                    "Appending to {}: +{} bytes ({} -> {} bytes)",
                    filename, new_bytes, pond_state.cumulative_size, host_file.size
                );

                let written = ingest_append(context, config, host_file, pond_state).await?;
                stats.appended.0 += 1;
                stats.appended.1 += written;
            } else if host_file.size < pond_state.cumulative_size {
                record_comparison(host_file, pond_state, "skip_shrunk");
                warn!(
                    "Active file {} SHRUNK from {} to {} bytes - unexpected!",
                    filename, pond_state.cumulative_size, host_file.size
                );
            } else {
                record_comparison(host_file, pond_state, "skip_same_size");
                debug!(
                    "Active file {} unchanged ({} bytes)",
                    filename, host_file.size
                );
                stats.unchanged.0 += 1;
                stats.unchanged.1 += host_file.size;
            }
        }
    }

    Ok(())
}

/// Process an archived (immutable) file
async fn process_archived_file(
    context: &FactoryContext,
    config: &LogfileIngestConfig,
    host_file: &HostFileState,
    pond_file: Option<&PondFileState>,
    stats: &mut IngestionStats,
) -> Result<(), FactoryError> {
    let filename = host_file
        .path
        .file_name()
        .and_then(|n| n.to_str())
        .ok_or_else(|| tinyfs::Error::Other("Invalid filename".to_string()))?;

    match pond_file {
        None => {
            // New archived file
            info!(
                "Ingesting new archived file: {} ({} bytes)",
                filename, host_file.size
            );
            let written = ingest_new_file(context, config, host_file, true).await?;
            stats.new_files.0 += 1;
            stats.new_files.1 += written;
        }
        Some(pond_state) => {
            let (matches, host_hash_str) = Check::Archive.verify(&host_file.path, pond_state)?;
            if !matches {
                record_comparison(host_file, pond_state, "reject_changed_archive");
                return Err(tinyfs::Error::Other(format!(
                    "Archived file {} CHANGED - violates immutability assumption! \
                     Expected blake3={}, got blake3={}, size={} bytes",
                    filename, pond_state.blake3, host_hash_str, host_file.size
                ))
                .into());
            } else {
                record_comparison(host_file, pond_state, "archive_verified");
                debug!("Archived file {} unchanged", filename);
                stats.unchanged.0 += 1;
                stats.unchanged.1 += host_file.size;
            }
        }
    }

    Ok(())
}

/// Ingest a new file (first version)
async fn ingest_new_file(
    context: &FactoryContext,
    config: &LogfileIngestConfig,
    host_file: &HostFileState,
    final_file: bool,
) -> Result<u64, FactoryError> {
    let raw = std::fs::read(&host_file.path).map_other()?;
    let filename = host_file
        .path
        .file_name()
        .and_then(|n| n.to_str())
        .ok_or_else(|| tinyfs::Error::Other("Invalid filename".to_string()))?;

    let content = ingestible_slice(config, &raw, final_file);
    record_selection(
        &host_file.path,
        if final_file {
            "new_archive"
        } else {
            "new_active"
        },
        0,
        raw.len(),
        content.len(),
    );

    if content.is_empty() {
        debug!(
            "New file {} has no complete line yet ({} bytes buffered); deferring",
            host_file.path.display(),
            raw.len()
        );
        return Ok(0);
    }

    let blake3_hash = blake3::hash(content);

    let pond_dest = format!("{}/{}", config.pond_path, filename);

    info!(
        "Ingesting new file: {} -> {} ({} of {} bytes, blake3={})",
        host_file.path.display(),
        pond_dest,
        content.len(),
        raw.len(),
        &blake3_hash.to_hex()[..16]
    );

    // Get filesystem from ProviderContext (persistence-agnostic)
    let fs = context.context.filesystem();
    let root = fs.root().await?;

    // Ensure the pond directory exists (create all parent directories as needed)
    let _ = root.create_dir_all(&config.pond_path).await?;

    write_ingest_runs(&root, config, content, &pond_dest, &host_file.path, 0).await?;

    info!("Wrote file to pond: {}", pond_dest);

    Ok(content.len() as u64)
}

/// Read through the observed snapshot size. A pre-indexing ingest may have
/// committed part of a line; its suffix cannot establish temporal coverage.
fn read_append_bytes(
    config: &LogfileIngestConfig,
    host: &HostFileState,
    offset: u64,
) -> TinyFSResult<Vec<u8>> {
    use std::io::{Read, Seek, SeekFrom};

    let mut file = std::fs::File::open(&host.path).map_other()?;
    let check_boundary = config.timestamp_field.is_some() && offset > 0;
    _ = file
        .seek(SeekFrom::Start(offset - u64::from(check_boundary)))
        .map_other()?;
    if check_boundary {
        let mut previous = [0];
        file.read_exact(&mut previous).map_other()?;
        if previous[0] != b'\n' {
            return Err(tinyfs::Error::Other(format!(
                "logfile-ingest: saved byte offset {offset} in {} is not a record boundary; \
                 ingest through the next newline without timestamp indexing before enabling it. \
                 The ingest offset did not advance",
                host.path.display()
            )));
        }
    }
    let mut bytes = vec![0; usize::try_from(host.size - offset).map_other()?];
    file.read_exact(&mut bytes).map_other()?;
    Ok(bytes)
}

/// Ingest an append to an existing active file
async fn ingest_append(
    context: &FactoryContext,
    config: &LogfileIngestConfig,
    host_file: &HostFileState,
    pond_state: &PondFileState,
) -> Result<u64, FactoryError> {
    let filename = host_file
        .path
        .file_name()
        .and_then(|n| n.to_str())
        .ok_or_else(|| tinyfs::Error::Other("Invalid filename".to_string()))?;

    let pond_dest = format!("{}/{}", config.pond_path, filename);

    // Get filesystem from ProviderContext (persistence-agnostic)
    let fs = context.context.filesystem();
    let root = fs.root().await?;

    // IMPORTANT: Use the snapshot size from host_file.size (captured at start of run)
    // Do NOT re-read file size - the file may have grown since we started.
    // We'll catch any new bytes on the next run.
    let snapshot_size = host_file.size;
    let new_content = read_append_bytes(config, host_file, pond_state.cumulative_size)?;
    let bytes_to_read = new_content.len();

    info!(
        "Ingesting append to {}: {} new bytes (total will be {})",
        filename,
        new_content.len(),
        snapshot_size
    );

    // Verify prefix hasn't changed before appending.
    // This guards against the file being rotated between when we checked size
    // and now (TOCTOU). Uses the stored frontier so it reads only the trailing
    // partial block, not the whole prefix.
    {
        let (prefix_matches, host_blake3) = Check::Append.verify(&host_file.path, pond_state)?;
        if !prefix_matches {
            return Err(reason!(
                "Other: Prefix verification failed for {}: expected blake3={}, got blake3={}. \
                 File may have been rotated during ingestion.",
                source_path = filename,
                expected_prefix = &pond_state.blake3,
                actual_prefix = &host_blake3
            )
            .into());
        }

        info!("Prefix verification passed for {}", filename);
    }

    // The active file is still being written, so the slice may end mid-record.
    // Withhold that fragment: the next tick sees it as growth and picks it up
    // once the line is complete.
    let new_content = ingestible_slice(config, &new_content, false);
    record_selection(
        &host_file.path,
        "append",
        pond_state.cumulative_size,
        bytes_to_read,
        new_content.len(),
    );
    if new_content.is_empty() {
        debug!(
            "Append to {} contains no complete line yet ({} bytes buffered); deferring",
            filename, bytes_to_read
        );
        return Ok(0);
    }

    write_ingest_runs(
        &root,
        config,
        new_content,
        &pond_dest,
        &host_file.path,
        pond_state.cumulative_size,
    )
    .await?;

    info!(
        "Wrote append to pond: {} starting at version {} ({} of {} new bytes)",
        pond_dest,
        pond_state.version + 1,
        new_content.len(),
        bytes_to_read
    );

    Ok(new_content.len() as u64)
}

/// Match each eligible archive's tracked prefix against the prior active log.
async fn find_rotated_file<'a>(
    archived_files: &[&'a HostFileState],
    pond_state: &PondFileState,
) -> Result<Option<&'a HostFileState>, tinyfs::Error> {
    for host_file in archived_files {
        // File must be at least as large as what we tracked
        if host_file.size < pond_state.cumulative_size {
            continue;
        }

        if Check::Rotation.verify(&host_file.path, pond_state)?.0 {
            info!(
                "Found rotated file {} matching pond blake3 {}...",
                host_file.path.display(),
                &pond_state.blake3[..16]
            );
            return Ok(Some(host_file));
        }
    }

    Ok(None)
}

/// Rename a file in the pond (preserving version history)
async fn rename_pond_file(
    context: &FactoryContext,
    config: &LogfileIngestConfig,
    old_name: &str,
    new_name: &str,
) -> Result<(), tinyfs::Error> {
    let fs = context.context.filesystem();
    let root = fs.root().await?;

    let old_path = format!("{}/{}", config.pond_path, old_name);
    let new_path = format!("{}/{}", config.pond_path, new_name);

    // Get the directory and rename the entry
    let dir = root.open_dir_path(&config.pond_path).await?;
    dir.rename_entry(old_name, new_name).await?;

    info!("Renamed pond file: {} -> {}", old_path, new_path);

    Ok(())
}

/// Append missed bytes to an active pond file before rename
/// (TinyFS handles cumulative checksum computation via FilePhysicalSeries)
async fn append_to_active_pond_file(
    context: &FactoryContext,
    config: &LogfileIngestConfig,
    filename: &str,
    new_data: &[u8],
    source: &std::path::Path,
    source_offset: u64,
) -> Result<(), FactoryError> {
    let pond_dest = format!("{}/{}", config.pond_path, filename);

    // Get filesystem from ProviderContext
    let fs = context.context.filesystem();
    let root = fs.root().await?;

    info!(
        "Appending {} missed bytes to {} before rename",
        new_data.len(),
        filename
    );

    record_selection(
        source,
        "rotation_tail",
        source_offset,
        new_data.len(),
        new_data.len(),
    );
    write_ingest_runs(&root, config, new_data, &pond_dest, source, source_offset).await?;

    info!("Appended missed bytes to pond file: {}", pond_dest);

    Ok(())
}

/// Validate configuration
fn validate_config(config: &[u8]) -> TinyFSResult<Value> {
    let config: LogfileIngestConfig =
        serde_yaml::from_slice(config).map_other_context("Invalid config YAML")?;

    config.validate()?;

    serde_json::to_value(&config).map_other_context("Failed to serialize config")
}

// Register the factory
register_executable_factory!(
    name: "logfile-ingest",
    description: "Ingest rotating log files from host directory with bao-tree verification",
    validate: validate_config,
    initialize: initialize,
    execute: execute_registered
);

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn timestamp_rejection_keeps_the_absolute_offset_and_omits_record_contents() {
        use utilities::sprintr::{Argument, Logger, Message, Renderer, span};

        let config = LogfileIngestConfig {
            archived_pattern: "active.*".into(),
            active_pattern: "active".into(),
            pond_path: "/logs".into(),
            timestamp_field: Some("ts".into()),
            timestamp_unit: TimestampUnit::Seconds,
        };
        let mut logger = Logger::new(Vec::new());
        logger.start().unwrap();
        logger.with_default(|| {
            let owner = span!("ingest");
            let result = owner.in_scope(|| {
                plan_ingest_runs(
                    &config,
                    b"{\"ts\":1}\n{\"private\":\"not-for-capture\"}\n",
                    "/logs/active",
                    std::path::Path::new("active"),
                    100,
                )
            });
            let error = owner.finish(result).unwrap_err();
            assert!(error.to_string().contains("byte offset 109 (line 2"));
        });
        let bytes = logger.into_inner();
        assert!(!String::from_utf8_lossy(&bytes).contains("not-for-capture"));
        let mut reader = Renderer::default();
        let mut offsets = Vec::new();
        for event in serde_json::Deserializer::from_slice(&bytes).into_iter::<Message>() {
            let event = event.unwrap();
            _ = reader.render(&event).unwrap();
            let statement = reader.statement(event.attrs["log.statement"]).unwrap();
            for (name, binding) in statement.refs.iter().flatten() {
                if name == "watertown.ingest.record_offset" {
                    offsets.push(event.args[binding.argument].clone());
                }
            }
        }
        assert_eq!(offsets, [Argument::Unsigned(109)]);
    }

    #[test]
    fn test_validate_config() {
        let config = LogfileIngestConfig {
            archived_pattern: "/var/log/test-*.json".to_string(),
            active_pattern: "/var/log/test.json".to_string(),
            pond_path: "logs/test".to_string(),
            timestamp_field: None,
            timestamp_unit: TimestampUnit::default(),
        };

        assert!(config.validate().is_ok());
    }

    #[test]
    fn test_validate_config_empty_pond_path() {
        let config = LogfileIngestConfig {
            archived_pattern: "/var/log/test-*.json".to_string(),
            active_pattern: "/var/log/test.json".to_string(),
            pond_path: "".to_string(),
            timestamp_field: None,
            timestamp_unit: TimestampUnit::default(),
        };

        assert!(config.validate().is_err());
    }

    use std::io::Write;
    use utilities::bao_outboard::{BLOCK_SIZE, IncrementalHashState};

    /// Build a `PondFileState` whose blake3/frontier commit to `content`,
    /// mirroring how a FilePhysicalSeries stores its cumulative bao-tree state.
    fn pond_state_for(content: &[u8], with_frontier: bool) -> PondFileState {
        let mut hasher = IncrementalHashState::new();
        hasher.ingest(content);
        PondFileState {
            node_id: FileID::root(),
            version: 1,
            size: content.len() as u64,
            blake3: hasher.root_hash().to_hex().to_string(),
            cumulative_size: content.len() as u64,
            frontier: with_frontier.then(|| hasher.to_frontier()),
        }
    }

    fn write_host(bytes: &[u8]) -> tempfile::NamedTempFile {
        let mut f = tempfile::NamedTempFile::new().unwrap();
        f.write_all(bytes).unwrap();
        f.flush().unwrap();
        f
    }

    #[test]
    fn verification_spans_count_host_work_not_the_observed_file_size() {
        use std::collections::BTreeMap;
        use utilities::sprintr::{Argument, Logger, Message, Renderer, span};

        let bytes = vec![b'x'; BLOCK_SIZE + 7];
        let host = write_host(&bytes);
        let short = write_host(b"short");
        let prior = pond_state_for(&bytes, true);
        let aligned = pond_state_for(&bytes[..BLOCK_SIZE], true);
        let legacy = pond_state_for(&bytes, false);
        let mut logger = Logger::new(Vec::new());
        logger.start().unwrap();
        logger.with_default(|| {
            let _factory = span!("execute factory").enter();
            assert!(Check::SameSize.verify(host.path(), &prior).unwrap().0);
            assert!(Check::Growth.verify(host.path(), &prior).unwrap().0);
            assert!(Check::Append.verify(host.path(), &aligned).unwrap().0);
            assert!(Check::Append.verify(host.path(), &legacy).unwrap().0);
            assert!(Check::Rotation.verify(host.path(), &aligned).unwrap().0);
            assert!(!Check::Archive.verify(short.path(), &prior).unwrap().0);
            assert!(Check::SameSize.verify(short.path(), &prior).is_err());
            assert!(Check::Rotation.verify(short.path(), &prior).is_err());
        });

        let mut reader = Renderer::default();
        let mut starts = BTreeMap::new();
        let mut reports = Vec::new();
        for event in
            serde_json::Deserializer::from_slice(&logger.into_inner()).into_iter::<Message>()
        {
            let event = event.unwrap();
            _ = reader.render(&event).unwrap();
            let statement = reader.statement(event.attrs["log.statement"]).unwrap();
            let field = |key: &str| {
                statement.refs.iter().find_map(|r| {
                    r.get(key)
                        .map(|binding| event.args[binding.argument].clone())
                })
            };
            if let Some(why) = field("watertown.ingest.verify.purpose") {
                assert_eq!(statement.attrs["log.kind"], "SPAN_START");
                assert!(
                    starts
                        .insert(event.address().unwrap().unwrap(), why)
                        .is_none()
                );
            }
            if let Some(how) = field("watertown.ingest.verify.method") {
                assert_eq!(statement.attrs["log.kind"], "SPAN_END");
                let start = event.span_links().unwrap().unwrap().current.address;
                reports.push([
                    starts.remove(&start).unwrap(),
                    how,
                    field("watertown.ingest.verify.outcome").unwrap(),
                    field("watertown.ingest.verify.bytes_read").unwrap(),
                    field("watertown.ingest.verify.bytes_hashed").unwrap(),
                ]);
            }
        }
        assert!(starts.is_empty());
        let report = |why: &str, how: &str, status: &str, read: usize, hashed: usize| {
            [
                Argument::String(why.into()),
                Argument::String(how.into()),
                Argument::String(status.into()),
                Argument::Unsigned(read as u64),
                Argument::Unsigned(hashed as u64),
            ]
        };
        let n = bytes.len();
        assert_eq!(
            reports,
            [
                report("active", "full", "match", n, n),
                report("active", "frontier", "match", 7, 7),
                report("append", "frontier", "match", 0, 0),
                report("append", "legacy_prefix", "match", n, n),
                report("rotation", "rotation_prefix", "match", n, BLOCK_SIZE),
                report("archive", "full", "mismatch", 5, 5),
                report("active", "full", "error", 5, 0),
                report("rotation", "rotation_prefix", "error", 5, 0),
            ]
        );
    }

    #[test]
    fn recorded_ranges_distinguish_a_deferred_line_from_a_staged_append() {
        use crate::factory::test_support::{create_test_environment, test_context};
        use utilities::sprintr::{Argument, Logger, Message, Renderer, span};

        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        let mut logger = Logger::new(Vec::new());
        logger.start().unwrap();
        logger.with_default(|| {
            let _root = span!("ingest").enter();
            runtime.block_on(async {
                let (fs, provider) = create_test_environment().await;
                let context = test_context(&provider, FileID::root());
                let config = LogfileIngestConfig {
                    archived_pattern: "active.*".into(),
                    active_pattern: "active".into(),
                    pond_path: "/logs".into(),
                    timestamp_field: Some("ts".into()),
                    timestamp_unit: TimestampUnit::Seconds,
                };
                let dir = tempfile::tempdir().unwrap();
                let first = b"{\"ts\":1}\n";
                let mut host = HostFileState {
                    path: dir.path().join("active"),
                    size: 16,
                    is_active: true,
                };
                std::fs::write(&host.path, b"{\"ts\":1}\n{\"ts\":2").unwrap();
                assert_eq!(
                    ingest_new_file(&context, &config, &host, false)
                        .await
                        .unwrap(),
                    9
                );
                let prior = pond_state_for(first, true);
                // The terminator arrives after enumeration. Only the next snapshot sees it.
                std::fs::write(&host.path, b"{\"ts\":1}\n{\"ts\":2}\n").unwrap();
                assert_eq!(
                    ingest_append(&context, &config, &host, &prior)
                        .await
                        .unwrap(),
                    0
                );
                host.size = 18;
                assert_eq!(
                    ingest_append(&context, &config, &host, &prior)
                        .await
                        .unwrap(),
                    9
                );
                let root = fs.root().await.unwrap();
                assert_eq!(
                    root.list_file_versions("/logs/active").await.unwrap().len(),
                    2
                );
            });
        });

        let mut reader = Renderer::default();
        let mut ranges = Vec::new();
        for event in
            serde_json::Deserializer::from_slice(&logger.into_inner()).into_iter::<Message>()
        {
            let event = event.unwrap();
            _ = reader.render(&event).unwrap();
            let statement = reader.statement(event.attrs["log.statement"]).unwrap();
            let field = |key: &str| {
                statement.refs.iter().find_map(|refs| {
                    refs.get(key)
                        .map(|binding| event.args[binding.argument].clone())
                })
            };
            if let Some(start) = field("watertown.ingest.start_offset") {
                ranges.push((
                    start,
                    field("watertown.ingest.end_offset").unwrap(),
                    field("watertown.ingest.decision"),
                    field("watertown.ingest.deferred_bytes"),
                    field("watertown.ingest.versions_staged"),
                ));
            }
        }
        let action = |s: &str| Some(Argument::String(s.to_owned()));
        let n = Argument::Unsigned;
        assert_eq!(
            ranges,
            [
                (n(0), n(9), action("new_active"), Some(n(7)), None),
                (n(0), n(9), None, None, Some(n(1))),
                (n(9), n(9), action("defer_partial_line"), Some(n(7)), None),
                (n(9), n(18), action("append"), Some(n(0)), None),
                (n(9), n(18), None, None, Some(n(1))),
            ]
        );
    }

    #[test]
    fn verify_prefix_matches_multiblock_parity_and_rotation() {
        // > 1 block so the stored frontier is non-empty (the hot path).
        let prefix: Vec<u8> = (0..(BLOCK_SIZE * 3 + 123))
            .map(|i| (i % 251) as u8)
            .collect();
        let state = pond_state_for(&prefix, true);
        assert!(!state.frontier.as_ref().unwrap().is_empty());

        // Intact prefix -> matches, host root equals the committed root.
        let host = write_host(&prefix);
        let (matches, host_root) = Check::Growth.verify(host.path(), &state).unwrap();
        assert!(matches);
        assert_eq!(host_root, state.blake3);

        // Same-size prefix with a mutated trailing block -> rotation detected.
        let mut mutated = prefix.clone();
        *mutated.last_mut().unwrap() ^= 0xFF;
        let host = write_host(&mutated);
        let (matches, _) = Check::Growth.verify(host.path(), &state).unwrap();
        assert!(!matches);
    }

    #[test]
    fn verify_prefix_matches_ignores_appended_tail() {
        // A grown file: same tracked prefix plus new bytes. Only the prefix is
        // verified, so this is a normal append.
        let prefix: Vec<u8> = (0..(BLOCK_SIZE * 2)).map(|i| (i % 97) as u8).collect();
        let state = pond_state_for(&prefix, true);

        let mut grown = prefix.clone();
        grown.extend_from_slice(b"newly appended log line\n");
        let host = write_host(&grown);

        let (matches, host_root) = Check::Growth.verify(host.path(), &state).unwrap();
        assert!(matches);
        assert_eq!(host_root, state.blake3);
    }

    #[test]
    fn verify_prefix_matches_sub_block_empty_frontier() {
        // < 1 block: frontier is empty, resume covers the whole (tiny) prefix.
        let prefix = b"a few log lines\nnot even one block\n".to_vec();
        let state = pond_state_for(&prefix, true);
        assert!(state.frontier.as_ref().unwrap().is_empty());

        let host = write_host(&prefix);
        assert!(Check::Growth.verify(host.path(), &state).unwrap().0);

        let mut mutated = prefix.clone();
        mutated[0] ^= 0xFF;
        let host = write_host(&mutated);
        assert!(!Check::Growth.verify(host.path(), &state).unwrap().0);
    }

    #[test]
    fn verify_prefix_matches_no_frontier_full_read_fallback() {
        // Legacy entry without a stored frontier -> full-prefix read fallback,
        // which must still verify correctly.
        let prefix: Vec<u8> = (0..(BLOCK_SIZE + 500)).map(|i| (i % 211) as u8).collect();
        let state = pond_state_for(&prefix, false);
        assert!(state.frontier.is_none());

        let host = write_host(&prefix);
        assert!(Check::Growth.verify(host.path(), &state).unwrap().0);

        let mut mutated = prefix.clone();
        mutated[BLOCK_SIZE / 2] ^= 0x01;
        let host = write_host(&mutated);
        assert!(!Check::Growth.verify(host.path(), &state).unwrap().0);
    }

    // ---- event-time bounds -------------------------------------------------
    //
    // These bounds are what keeps `temporal-reduce` from unsealing its whole
    // cache on every build, so the cases that matter most are the ones where a
    // bound must NOT be produced: a wrong-but-plausible bound is worse than no
    // bound, because it silently suppresses a recompute.

    /// One OTLP metrics line, shaped like the real ingest input.
    fn otlp_line(times_ns: &[&str]) -> String {
        let points: Vec<String> = times_ns
            .iter()
            .map(|t| format!(r#"{{"timeUnixNano":"{}","asDouble":1.5}}"#, t))
            .collect();
        format!(
            r#"{{"resourceMetrics":[{{"resource":{{}},"scopeMetrics":[{{"scope":{{"name":"modbus"}},"metrics":[{{"name":"m","gauge":{{"dataPoints":[{}]}}}}]}}]}}]}}"#,
            points.join(",")
        )
    }

    #[test]
    fn nanosecond_bounds_round_outward() {
        // 1779907425563251857ns = 1779907425563251.857us: the low end must
        // floor and the high end must ceil, so neither can land inside the
        // data it is supposed to enclose.
        let line = otlp_line(&["1779907425563251857"]);
        let (min_us, max_us) =
            scan_temporal_bounds(line.as_bytes(), "timeUnixNano", TimestampUnit::Nanoseconds)
                .expect("bounds");
        assert_eq!(min_us, 1779907425563251);
        assert_eq!(max_us, 1779907425563252);
    }

    #[tokio::test]
    async fn uncached_watermarks_keep_historical_columns_without_opening_indexed_payloads() {
        use std::sync::Arc;
        let persistence = tinyfs::MemoryPersistence::default();
        let fs = Arc::new(tinyfs::FS::new(persistence.clone()).await.unwrap());
        let root = fs.root().await.unwrap();
        let config = LogfileIngestConfig {
            active_pattern: "active".into(),
            archived_pattern: "*.log".into(),
            pond_path: "/".into(),
            timestamp_field: Some("timeUnixNano".into()),
            timestamp_unit: TimestampUnit::Nanoseconds,
        };
        let mut offset = 0;
        for name in ["historical", "current"] {
            let line = otlp_line(&["2000"]).replace("\"m\"", &format!("\"{name}\"")) + "\n";
            write_ingest_runs(
                &root,
                &config,
                line.as_bytes(),
                "/metrics",
                std::path::Path::new("active"),
                offset,
            )
            .await
            .unwrap();
            offset += line.len() as u64;
        }
        let versions = root.list_file_versions("/metrics").await.unwrap();
        let reader = crate::Provider::new(fs);
        let session = datafusion::prelude::SessionContext::new();
        for (version, rows) in [(versions[0].version, 1), (versions[1].version, 0)] {
            persistence.reset_metrics();
            let table = reader
                .create_table_provider_bounded(
                    "oteljson:///metrics",
                    &session,
                    tinyfs::SeriesReadBounds::from_version_gt(version as i64),
                )
                .await
                .unwrap();
            let df = session
                .read_table(table)
                .unwrap()
                .select_columns(&["historical", "current"])
                .unwrap();
            let batches = df.collect().await.unwrap();
            assert_eq!(batches.iter().map(|b| b.num_rows()).sum::<usize>(), rows);
            for b in batches {
                assert_eq!(b.column(0).null_count(), b.num_rows());
                assert_eq!(b.column(1).null_count(), 0);
            }
            assert_eq!(persistence.metrics().version_reads, rows as u64);
        }
    }

    #[tokio::test]
    async fn only_point_validated_ingests_supply_otel_lineage_bounds() {
        use std::sync::Arc;
        use tokio::io::AsyncWriteExt;

        let (fs, context) = crate::factory::test_support::create_test_environment().await;
        let root = fs.root().await.unwrap();
        let field = "timeUnixNano";
        let timed = otlp_line(&["2000"]);
        let legacy = timed.replace("\"asDouble\":1.5}", "\"asDouble\":1.5},{\"asDouble\":7}");
        let mut writer = root
            .async_writer_path_with_type("/legacy", EntryType::FilePhysicalSeries)
            .await
            .unwrap();
        writer
            .write_all(format!("{legacy}\n").as_bytes())
            .await
            .unwrap();
        writer.set_temporal_metadata(2, 2, field.into());
        writer
            .set_logical_attributes(tinyfs::LogicalAttributes::for_timestamp(
                field,
                Some("nanoseconds"),
            ))
            .unwrap();
        writer.shutdown().await.unwrap();
        let config = LogfileIngestConfig {
            active_pattern: "active".into(),
            archived_pattern: "*.log".into(),
            pond_path: "/".into(),
            timestamp_field: Some(field.into()),
            timestamp_unit: TimestampUnit::Nanoseconds,
        };
        write_ingest_runs(
            &root,
            &config,
            timed.as_bytes(),
            "/verified",
            std::path::Path::new("active"),
            0,
        )
        .await
        .unwrap();

        let cache = tempfile::tempdir().unwrap();
        let context = Arc::new(context.with_cache_dir(cache.path().into()));
        let provider = crate::Provider::with_context(Arc::new(fs), context.clone());
        for (url, expected) in [
            ("oteljson:///legacy", None),
            ("oteljson:///verified", Some(2)),
        ] {
            let lineage = provider.query_lineage_for_url(url).await.unwrap().unwrap();
            let [leaf] = lineage.leaves.as_slice() else {
                panic!("expected one version")
            };
            assert_eq!(
                (leaf.min_event_time, leaf.max_event_time),
                (expected, expected)
            );
            assert_eq!(
                provider
                    .event_time_column_for_url(url)
                    .await
                    .unwrap()
                    .as_deref(),
                expected.map(|_| "timestamp")
            );
        }

        // The legacy chunk also emits a row at zero, outside its declared [2, 2].
        // A later point corrects that row instead of adding a second one.
        write_ingest_runs(
            &root,
            &config,
            otlp_line(&["0"]).as_bytes(),
            "/legacy",
            std::path::Path::new("active"),
            legacy.len() as u64 + 1,
        )
        .await
        .unwrap();
        let session = &context.datafusion_session;
        let table = provider
            .create_table_provider("oteljson:///legacy", session)
            .await
            .unwrap();
        let df = session
            .read_table(table)
            .unwrap()
            .filter(
                datafusion::prelude::col("timestamp").eq(datafusion::prelude::lit(
                    datafusion::common::ScalarValue::TimestampNanosecond(Some(0), None),
                )),
            )
            .unwrap();
        let batches = df.collect().await.unwrap();
        let values: Vec<_> = batches
            .iter()
            .flat_map(|batch| {
                batch
                    .column_by_name("m")
                    .unwrap()
                    .as_any()
                    .downcast_ref::<arrow::array::Float64Array>()
                    .unwrap()
                    .iter()
            })
            .collect();
        assert_eq!(values, [Some(1.5)]);
    }

    #[test]
    fn rfc3339_bounds_normalize_offsets_and_round_outward() {
        let unit: TimestampUnit = serde_json::from_str("\"rfc3339\"").unwrap();
        for (timestamp, expected) in [
            ("1970-01-01T00:00:01Z", (1_000_000, 1_000_000)),
            ("1970-01-01T01:00:00.0000005+01:00", (0, 1)),
            ("1969-12-31T23:59:59.9999995Z", (-1, 0)),
            ("1969-12-31T19:00:00-05:00", (0, 0)),
        ] {
            let content = format!(r#"{{"ts":"{timestamp}","committed.txn_ids":7}}"#);
            assert_eq!(
                scan_temporal_bounds(content.as_bytes(), "ts", unit),
                Some(expected)
            );
        }
        let nested = b"{\"samples\":[{\"timestamp\":\"1970-01-01T00:00:02.123456789Z\"}]}\n\
                       {\"timestamp\":\"1970-01-01T01:00:00+01:00\",\"charged\":42}\n";
        assert_eq!(
            scan_temporal_bounds(nested, "timestamp", unit),
            Some((0, 2_123_457))
        );
    }

    #[test]
    fn rfc3339_mode_is_explicit_and_requires_a_complete_zoned_timestamp() {
        let unit: TimestampUnit = serde_json::from_str("\"rfc3339\"").unwrap();
        for value in [
            r#""1970-01-01""#,
            r#""1970-01-01T00:00:00""#,
            r#""2026-02-30T00:00:00Z""#,
            r#""not a date""#,
            r#""1000000""#,
            "1000000",
            "null",
        ] {
            let content = format!(r#"{{"ts":{value}}}"#);
            assert_eq!(
                scan_temporal_bounds(content.as_bytes(), "ts", unit),
                None,
                "{value}"
            );
        }
        assert_eq!(
            scan_temporal_bounds(
                br#"{"ts":"1970-01-01T00:00:01Z"}"#,
                "ts",
                TimestampUnit::Seconds
            ),
            None,
            "numeric modes must not silently reinterpret date strings"
        );
    }

    #[tokio::test]
    async fn retained_json_records_must_not_be_excluded_from_bounds() {
        use crate::format::{FormatProvider, jsonlogs::JsonLogsProvider};
        use futures::StreamExt;
        use std::io::Cursor;

        for (unit, early, late) in [
            (
                TimestampUnit::Rfc3339,
                "1970-01-01T00:00:01Z",
                "1970-01-01T00:00:10Z",
            ),
            (TimestampUnit::Microseconds, "1000000", "10000000"),
        ] {
            let good = serde_json::json!({"ts": early});
            for suspect in [
                serde_json::json!({"ts": "not a timestamp"}),
                serde_json::json!({"ts": null}),
                serde_json::json!({"value": 7}),
                serde_json::json!({"ts": late, "nested": {"ts": "not a timestamp"}}),
                serde_json::json!({"ts": late, "nested": [{"ts": early}, {"ts": null}]}),
            ] {
                for records in [[&good, &suspect], [&suspect, &good]] {
                    let content = format!("{}\n{}\n", records[0], records[1]);
                    let (_, mut stream) = JsonLogsProvider::new()
                        .open_stream(
                            Box::pin(Cursor::new(content.as_bytes().to_vec())),
                            &crate::Url::parse("jsonlogs:///mixed.jsonl").unwrap(),
                        )
                        .await
                        .unwrap();
                    let batch = stream.next().await.unwrap().unwrap();
                    assert_eq!(batch.num_rows(), 2, "the reader retains both records");
                    assert_eq!(
                        scan_temporal_bounds(content.as_bytes(), "ts", unit),
                        None,
                        "partial bounds would omit a retained record: {content}"
                    );
                }
            }
        }
    }

    #[test]
    fn fractional_timestamps_bound_whole_input_units() {
        for value in ["1700000000.789", "\"1700000000.789\"", "1.700000000789e9"] {
            let content = format!(r#"{{"ts":{value}}}"#);
            assert_eq!(
                scan_temporal_bounds(content.as_bytes(), "ts", TimestampUnit::Seconds),
                Some((1_700_000_000_000_000, 1_700_000_001_000_000))
            );
        }
        for (unit, expected) in [
            (TimestampUnit::Seconds, (-1_000_000, 0)),
            (TimestampUnit::Milliseconds, (-1_000, 0)),
            (TimestampUnit::Microseconds, (-1, 0)),
            (TimestampUnit::Nanoseconds, (-1, 0)),
        ] {
            assert_eq!(
                scan_temporal_bounds(br#"{"ts":-0.25}"#, "ts", unit),
                Some(expected)
            );
        }
    }

    #[test]
    fn mixed_integer_and_fractional_timestamps_span_day_boundary() {
        let content = b"{\"ts\":86399.75}\n{\"ts\":86400}\n{\"ts\":\"86400.25\"}\n";
        assert_eq!(
            scan_temporal_bounds(content, "ts", TimestampUnit::Seconds),
            Some((86_399_000_000, 86_401_000_000))
        );
        assert_eq!(
            scan_temporal_bounds(
                br#"{"ts":"86399.999999999999"}"#,
                "ts",
                TimestampUnit::Seconds
            ),
            Some((86_399_000_000, 86_401_000_000))
        );
    }

    #[test]
    fn fractional_timestamp_bounds_reject_nonfinite_and_overflow() {
        for value in [
            "\"NaN\"",
            "\"inf\"",
            "\"-inf\"",
            "\"1e400\"",
            "9.223372036854776e18",
            "-9.223372036854778e18",
        ] {
            let content = format!(r#"{{"ts":{value}}}"#);
            assert_eq!(
                scan_temporal_bounds(content.as_bytes(), "ts", TimestampUnit::Microseconds),
                None
            );
        }
        assert_eq!(
            scan_temporal_bounds(br#"{"ts":1e13}"#, "ts", TimestampUnit::Seconds),
            None
        );
        for integer in [i64::MIN, i64::MAX] {
            for value in [integer.to_string(), format!("\"{integer}\"")] {
                let content = format!(r#"{{"ts":{value}}}"#);
                assert_eq!(
                    scan_temporal_bounds(content.as_bytes(), "ts", TimestampUnit::Microseconds),
                    Some((integer, integer))
                );
            }
        }
    }

    #[test]
    fn bounds_span_every_line_and_every_point() {
        let content = format!(
            "{}\n{}\n",
            otlp_line(&["2000000000", "5000000000"]),
            otlp_line(&["1000000000", "3000000000"])
        );
        let (min_us, max_us) = scan_temporal_bounds(
            content.as_bytes(),
            "timeUnixNano",
            TimestampUnit::Nanoseconds,
        )
        .expect("bounds");
        assert_eq!(min_us, 1_000_000);
        assert_eq!(max_us, 5_000_000);
    }

    #[test]
    fn blank_lines_are_skipped_not_fatal() {
        // A trailing newline is normal for an appended slice.
        let content = format!("{}\n\n", otlp_line(&["1000000000"]));
        assert!(
            scan_temporal_bounds(
                content.as_bytes(),
                "timeUnixNano",
                TimestampUnit::Nanoseconds
            )
            .is_some()
        );
    }

    #[test]
    fn an_unparseable_line_is_skipped_not_fatal() {
        // The reader (format::batch::read_clean_lines) skips corrupt lines and
        // warns, so a corrupt line contributes to no bucket and dropping it
        // here cannot narrow the bounds below the data that exists. Abandoning
        // the whole scan instead would discard the event times of every good
        // record in the slice -- on a 100 MB rotation, tens of thousands of
        // them -- and, for a node that declared itself temporal, turn routine
        // corruption into a failed write.
        let content = format!("{}\n{{\"resourceMetrics\":\n", otlp_line(&["1000000000"]));
        assert_eq!(
            scan_temporal_bounds(
                content.as_bytes(),
                "timeUnixNano",
                TimestampUnit::Nanoseconds
            ),
            Some((1_000_000, 1_000_000))
        );
    }

    #[test]
    fn nul_padding_is_stripped_as_the_reader_does() {
        // Observed in production: a crashed write left a run of NUL bytes in
        // front of an otherwise-complete record in a 2022 rotation. The reader
        // strips NULs and recovers that record, so the scan must see it too.
        let mut content = "\0".repeat(2048);
        content.push_str(&otlp_line(&["1661233155151580973"]));
        content.push('\n');
        assert_eq!(
            scan_temporal_bounds(
                content.as_bytes(),
                "timeUnixNano",
                TimestampUnit::Nanoseconds
            ),
            Some((1_661_233_155_151_580, 1_661_233_155_151_581))
        );
    }

    #[test]
    fn unusable_record_location_is_exact_in_bytes() {
        // Invalid UTF-8 and CRLF before the bad record must not shift its
        // offset: lossy decoding changes byte lengths.
        let content = b"{\"ts\":1}\r\n\xff\xfe torn\n\n{\"ts\":\"x\"}\n{\"ts\":2}\n";
        let bad = content
            .windows(10)
            .position(|w| w == b"{\"ts\":\"x\"}")
            .unwrap();
        assert_eq!(
            scan_temporal_runs(content, "ts", TimestampUnit::Seconds),
            Err(TemporalScanFailure::UnusableRecord {
                line: 4,
                offset: bad
            })
        );
        assert_eq!(
            scan_temporal_runs(b"{\"value\":1}\n", "other", TimestampUnit::Seconds),
            Err(TemporalScanFailure::UnusableRecord { line: 1, offset: 0 })
        );
        assert_eq!(
            scan_temporal_runs(b"not json\n", "ts", TimestampUnit::Seconds),
            Err(TemporalScanFailure::NoBounds)
        );
    }

    #[test]
    fn a_nonnumeric_timestamp_invalidates_bounds() {
        let content =
            r#"{"resourceMetrics":[{"gauge":{"dataPoints":[{"timeUnixNano":"not-a-number"}]}}]}"#;
        assert_eq!(
            scan_temporal_bounds(
                content.as_bytes(),
                "timeUnixNano",
                TimestampUnit::Nanoseconds
            ),
            None
        );

        let nested = r#"{"timeUnixNano":{"oops":1}}"#;
        assert_eq!(
            scan_temporal_bounds(
                nested.as_bytes(),
                "timeUnixNano",
                TimestampUnit::Nanoseconds
            ),
            None
        );
    }

    #[test]
    fn empty_otlp_envelopes_are_a_positive_result_not_missing_bounds() {
        let empty_scope =
            r#"{"resourceMetrics":[{"resource":{},"scopeMetrics":[{"scope":{"name":"modbus"}}]}]}"#;
        let empty = format!("{empty_scope}\n{}\n", otlp_line(&[]));
        let scan =
            |s: &str| scan_temporal_runs(s.as_bytes(), "timeUnixNano", TimestampUnit::Nanoseconds);
        assert_eq!(
            scan(&empty),
            Ok(vec![IngestRun {
                start: 0,
                coverage: TemporalCoverage::EmptyOtelMetrics,
                gauge_columns: BTreeSet::new(),
            }])
        );
        let before = format!("{}\n{}\n", otlp_line(&["2001"]), otlp_line(&["999"]));
        let mixed = format!("{before}{empty}{}\n", otlp_line(&["4000"]));
        assert_eq!(
            scan(&mixed),
            Ok(vec![
                IngestRun {
                    start: 0,
                    coverage: TemporalCoverage::Bounded(0, 3),
                    gauge_columns: BTreeSet::from(["m".to_owned()]),
                },
                IngestRun {
                    start: before.len(),
                    coverage: TemporalCoverage::EmptyOtelMetrics,
                    gauge_columns: BTreeSet::new(),
                },
                IngestRun {
                    start: before.len() + empty.len(),
                    coverage: TemporalCoverage::Bounded(4, 4),
                    gauge_columns: BTreeSet::from(["m".to_owned()]),
                },
            ])
        );
        for content in [format!("{empty}not-json\n"), format!("not-json\n{empty}")] {
            assert_eq!(scan(&content), scan(&empty));
        }
        assert_eq!(scan("not-json\n"), Err(TemporalScanFailure::NoBounds));
        assert_eq!(
            scan_temporal_runs(empty.as_bytes(), "ts", TimestampUnit::Seconds),
            Err(TemporalScanFailure::UnusableRecord { line: 1, offset: 0 })
        );
    }

    #[test]
    fn invalid_utf8_in_an_empty_otlp_scope_rejects_the_whole_append() {
        let mut content = format!(
            "{}\n{}",
            otlp_line(&["1234"]),
            r#"{"resourceMetrics":[{"scopeMetrics":[{"scope":{"name":""#
        )
        .into_bytes();
        let offset = content.len();
        content.push(0xff);
        content.extend_from_slice(b"\"}}]}]}\n");
        assert_eq!(
            scan_temporal_runs(&content, "timeUnixNano", TimestampUnit::Nanoseconds),
            Err(TemporalScanFailure::InvalidUtf8 { line: 2, offset })
        );
    }

    #[tokio::test]
    async fn duplicate_payload_cannot_hide_a_point_or_supply_its_bounds() {
        let (fs, _) = crate::factory::test_support::create_test_environment().await;
        let root = fs.root().await.unwrap();
        let config = LogfileIngestConfig {
            active_pattern: "active".into(),
            archived_pattern: "*.log".into(),
            pond_path: "/".into(),
            timestamp_field: Some("timeUnixNano".into()),
            timestamp_unit: TimestampUnit::Nanoseconds,
        };
        let host = std::path::Path::new("active");
        let stored = b"{\"resourceMetrics\":[]}\n";
        write_ingest_runs(&root, &config, stored, "/active", host, 0)
            .await
            .unwrap();
        let prefix = format!("{}\n", otlp_line(&["2000"]));
        let point = r#"{"dataPoints":[{"timeUnixNano":"1000","asDouble":7}]}"#;
        for last in [
            "{}",
            r#"{"dataPoints":[{"timeUnixNano":"9000","asDouble":9}]}"#,
        ] {
            let record = format!(
                r#"{{"resourceMetrics":[{{"scopeMetrics":[{{"metrics":[{{"gauge":{point},"g\u0061uge":{last}}}]}}]}}]}}"#
            );
            let err = write_ingest_runs(
                &root,
                &config,
                format!("{prefix}{record}\n").as_bytes(),
                "/active",
                host,
                stored.len() as u64,
            )
            .await
            .unwrap_err()
            .to_string();
            assert!(err.contains("duplicate JSON key 'gauge'"), "{err}");
            assert!(
                err.contains(&format!(
                    "byte offset {} (line 2)",
                    stored.len() + prefix.len()
                )),
                "{err}"
            );
            assert_eq!(root.read_file_path_to_vec("/active").await.unwrap(), stored);
            assert_eq!(root.list_file_versions("/active").await.unwrap().len(), 1);
        }
    }

    #[test]
    fn invalid_envelopes_and_untimed_points_still_block_the_append() {
        let prefix = format!("{}\n", otlp_line(&["1234"]));
        for bad in [
            r#"{"resourceMetrics":[{"scopeMetrics":"broken"}]}"#,
            r#"{"resourceMetrics":[{"scopeMetrics":[{"metrcs":[]}]}]}"#,
            r#"{"resourceMetrics":[{"scopeMetrics":[{"metrics":[{"gauge":{"dataPoints":[{"timeUnixNano":"1234"},{}]}}]}]}]}"#,
            r#"{"resourceMetrics":[{"scopeMetrics":[{"metrics":[{"sum":{"dataPoints":[{"asInt":"1"}]}}]}]}]}"#,
            r#"{"resourceMetrics":[{"scopeMetrics":[{"metrics":[{"gauge":{"dataPoints":[{"timeUnixNano":"1.5","asInt":"1"}]}}]}]}]}"#,
            r#"{"extension":1e9999,"resourceMetrics":[{"scopeMetrics":[{"metrics":[{"gauge":{"dataPoints":[{"asDouble":7}]}}]}]}]}"#,
            r#"{"value":7}"#,
        ] {
            assert_eq!(
                scan_temporal_runs(
                    format!("{prefix}{bad}\n").as_bytes(),
                    "timeUnixNano",
                    TimestampUnit::Nanoseconds,
                ),
                Err(TemporalScanFailure::UnusableRecord {
                    line: 2,
                    offset: prefix.len()
                }),
                "{bad}",
            );
        }
    }

    #[test]
    fn positional_otlp_structs_cannot_hide_defaulted_point_times() {
        let points = serde_json::json!([{"timeUnixNano":"1000","asDouble":1}, {"asDouble":2}]);
        let metrics = serde_json::json!([{"name":"m","gauge":{"dataPoints":points}}]);
        let resources = serde_json::json!([{"scopeMetrics":[{"metrics":metrics}]}]);
        let positional = serde_json::json!([resources]);
        assert!(crate::format::oteljson::decode_request(&positional.to_string()).is_ok());
        for record in [
            positional,
            serde_json::json!({"resourceMetrics":[{"scopeMetrics":[{"metrics":[{
                "name":"m","gauge":[points]
            }]}]}]}),
        ] {
            assert_eq!(
                scan_temporal_runs(
                    record.to_string().as_bytes(),
                    "timeUnixNano",
                    TimestampUnit::Nanoseconds
                ),
                Err(TemporalScanFailure::UnusableRecord { line: 1, offset: 0 })
            );
        }
    }

    #[test]
    fn otlp_extensions_do_not_hide_an_untimed_point() {
        for kind in [
            "gauge",
            "sum",
            "histogram",
            "exponentialHistogram",
            "summary",
        ] {
            let record = serde_json::json!({
                "producer": "station",
                "resourceMetrics": [{"scopeMetrics": [{"metrics": [{
                    (kind): {"dataPoints": [
                        {"timeUnixNano": "1000"},
                        {"exemplars": [{"timeUnixNano": "2000"}]}
                    ]}
                }]}]}]
            });
            assert_eq!(
                scan_temporal_runs(
                    record.to_string().as_bytes(),
                    "timeUnixNano",
                    TimestampUnit::Nanoseconds
                ),
                Err(TemporalScanFailure::UnusableRecord { line: 1, offset: 0 }),
                "{kind}"
            );
        }
    }

    #[test]
    fn unrelated_data_points_keys_do_not_require_point_timestamps() {
        for record in [
            serde_json::json!({"resourceMetrics": {"timeUnixNano": "1001", "dataPoints": [7]}}),
            serde_json::json!({"resourceMetrics": [{"scopeMetrics": [{
                "scope": {"name": "modbus", "extra": {"dataPoints": [7]}},
                "metrics": [{"gauge": {"dataPoints": [{"timeUnixNano": "1001", "asDouble": 7}]}}]
            }]}]}),
        ] {
            assert_eq!(
                scan_temporal_bounds(
                    record.to_string().as_bytes(),
                    "timeUnixNano",
                    TimestampUnit::Nanoseconds
                ),
                Some((1, 2))
            );
        }
    }

    #[test]
    fn numeric_and_string_timestamps_are_both_accepted() {
        // journald writes microseconds as a string; other logs use a number.
        let as_number = r#"{"ts":1700000000000000}"#;
        let as_string = r#"{"ts":"1700000000000000"}"#;
        let expected = Some((1700000000000000, 1700000000000000));
        assert_eq!(
            scan_temporal_bounds(as_number.as_bytes(), "ts", TimestampUnit::Microseconds),
            expected
        );
        assert_eq!(
            scan_temporal_bounds(as_string.as_bytes(), "ts", TimestampUnit::Microseconds),
            expected
        );
    }

    #[test]
    fn coarser_units_scale_up() {
        assert_eq!(
            scan_temporal_bounds(br#"{"ts":1700000000}"#, "ts", TimestampUnit::Seconds),
            Some((1_700_000_000_000_000, 1_700_000_000_000_000))
        );
        assert_eq!(
            scan_temporal_bounds(
                br#"{"ts":1700000000000}"#,
                "ts",
                TimestampUnit::Milliseconds
            ),
            Some((1_700_000_000_000_000, 1_700_000_000_000_000))
        );
    }

    #[test]
    fn an_overflowing_conversion_yields_no_bounds() {
        let content = format!(r#"{{"ts":{}}}"#, i64::MAX);
        assert_eq!(
            scan_temporal_bounds(content.as_bytes(), "ts", TimestampUnit::Seconds),
            None
        );
    }

    #[test]
    fn config_without_timestamp_fields_still_parses() {
        // Every deployed config predates these fields; none may start failing
        // validation, and all must keep today's no-bounds behaviour.
        let yaml = "archived_pattern: /data/x-*.json\n\
                    active_pattern: /data/x.json\n\
                    pond_path: /ingest\n";
        let parsed = validate_config(yaml.as_bytes()).expect("valid");
        let config: LogfileIngestConfig = serde_json::from_value(parsed).expect("round-trip");
        assert_eq!(config.timestamp_field, None);
        assert_eq!(config.timestamp_unit, TimestampUnit::Microseconds);
    }

    #[test]
    fn config_with_timestamp_fields_parses() {
        let yaml = "archived_pattern: /data/x-*.json\n\
                    active_pattern: /data/x.json\n\
                    pond_path: /ingest\n\
                    timestamp_field: timeUnixNano\n\
                    timestamp_unit: nanoseconds\n";
        let parsed = validate_config(yaml.as_bytes()).expect("valid");
        let config: LogfileIngestConfig = serde_json::from_value(parsed).expect("round-trip");
        assert_eq!(config.timestamp_field.as_deref(), Some("timeUnixNano"));
        assert_eq!(config.timestamp_unit, TimestampUnit::Nanoseconds);
    }

    #[test]
    fn an_empty_timestamp_field_is_rejected() {
        let config = LogfileIngestConfig {
            archived_pattern: "/var/log/test-*.json".to_string(),
            active_pattern: "/var/log/test.json".to_string(),
            pond_path: "logs/test".to_string(),
            timestamp_field: Some("".to_string()),
            timestamp_unit: TimestampUnit::default(),
        };
        assert!(config.validate().is_err());
    }
}

#[cfg(test)]
mod line_alignment_tests {
    use super::*;

    fn timestamped() -> LogfileIngestConfig {
        LogfileIngestConfig {
            active_pattern: String::new(),
            archived_pattern: String::new(),
            pond_path: "/ingest".to_string(),
            timestamp_field: Some("timeUnixNano".to_string()),
            timestamp_unit: Default::default(),
        }
    }

    fn opaque() -> LogfileIngestConfig {
        LogfileIngestConfig {
            timestamp_field: None,
            ..timestamped()
        }
    }

    #[test]
    fn an_opaque_stream_is_never_withheld() {
        // Without a timestamp_field the operator has not said these are
        // records, and the file may contain no newline at all -- aligning
        // would withhold it forever rather than merely until the next tick.
        let no_newline = &b"\x00\x01binary"[..];
        assert_eq!(ingestible_slice(&opaque(), no_newline, false), no_newline);

        let partial = &b"{\"a\":1}\n{\"b\":"[..];
        assert_eq!(ingestible_slice(&opaque(), partial, false), partial);
    }

    #[test]
    fn a_final_file_is_never_withheld() {
        // A rotated or archived file is no longer appended to, so its last
        // line is complete with or without a trailing newline.
        let unterminated = &b"{\"a\":1}\n{\"b\":2}"[..];
        assert_eq!(
            ingestible_slice(&timestamped(), unterminated, true),
            unterminated
        );
        assert_eq!(
            ingestible_slice(&timestamped(), unterminated, false),
            b"{\"a\":1}\n"
        );
    }

    #[test]
    fn a_trailing_partial_line_is_withheld() {
        let slice = b"{\"a\":1}\n{\"b\":2}\n{\"c\":";
        assert_eq!(complete_lines(slice), b"{\"a\":1}\n{\"b\":2}\n");
    }

    #[test]
    fn a_slice_ending_on_a_newline_is_kept_whole() {
        let slice = b"{\"a\":1}\n{\"b\":2}\n";
        assert_eq!(complete_lines(slice), slice);
    }

    #[test]
    fn a_slice_with_no_newline_yet_yields_nothing() {
        // One record still being written. Deferring keeps the pond's cumulative
        // size behind the host's, so the next tick sees it as growth.
        assert_eq!(complete_lines(b"{\"a\":"), b"");
        assert_eq!(complete_lines(b""), b"");
    }

    #[test]
    fn successive_aligned_slices_reconstruct_the_source() {
        // The property the pond depends on: withholding a fragment must lose no
        // bytes and must leave every slice starting at a record boundary.
        let source = b"{\"a\":1}\n{\"b\":2}\n{\"c\":3}\n";
        let mut consumed = 0usize;
        let mut versions: Vec<&[u8]> = Vec::new();

        // Feed the source in awkward chunks that mostly split mid-record.
        for end in [3usize, 9, 12, 17, 20, source.len()] {
            let slice = complete_lines(&source[consumed..end]);
            if slice.is_empty() {
                continue;
            }
            versions.push(slice);
            consumed += slice.len();
        }

        assert_eq!(consumed, source.len());
        assert_eq!(versions.concat(), source);
        for version in &versions {
            assert!(version.ends_with(b"\n"));
            // Every version is independently parseable, which is what makes
            // its temporal bounds computable.
            for line in std::str::from_utf8(version).unwrap().lines() {
                assert!(serde_json::from_str::<Value>(line).is_ok(), "line: {line}");
            }
        }
    }
}
