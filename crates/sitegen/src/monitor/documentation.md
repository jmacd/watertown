---
title: Monitor report
doc_id: factory:monitor-report
---

# Monitor report

## Overview

`monitor-report` evaluates configured checks against a selected pond and writes static report artifacts. Supported checks cover observed values, staleness, ranges, graded scores, and conditional rates.

## Example configuration

{{ source path="default.yaml" language="yaml" /}}

This is a full configuration for the `stale-after` check variant, not a
collection of mutually incompatible check options. The reference below
lists every other supported check shape and its required fields.

## Use and behavior

Install with `pond mknod monitor-report /etc/monitor --config-path monitor.yaml`,
then run `pond run --read-only /etc/monitor push`. This reevaluates the time
windows against the latest committed snapshot and publishes its transaction
sequence without opening a pond write transaction. The same check can run
post-commit under `/system/run/`. Publishers take an exclusive lock on
`.status.json.lock` in the output directory. A run whose transaction sequence
is older than the published `status.json` keeps that report and logs a
warning; equal sequences republish with a new `generated_at`. Replace the
example paths and check with sources and criteria meaningful for your pond.

Nonempty checks require real sources and semantic validation. Missing or stale data follows each check's contract and must not be interpreted as a healthy zero. Rendered reports are snapshots, not proof of collector health or alert delivery.

### Reading `status.json`

Each check in a version 4 report includes a plain-language `reason` and
structured `evidence`. Use `state` for the decision, not the wording of
`reason`. `generated_at` dates the evaluation, not the last sensor reading.
The check's `window_seconds` ends at evaluation time, excluding that instant.

`evidence.series` has one entry per measurement column. Each entry gives
the column name, sample count, and the latest, minimum and maximum readings
as `{timestamp, value}` pairs. An empty series has null readings and an
empty `points` array. For low-value checks, `below_threshold_count` counts
all low readings, even if the latest value has recovered.

`points` contains up to 120 actual readings in time order. When `downsampled`
is true it retains the endpoints and the lows and highs of time buckets.
Use these for display only. The decision and summaries use every eligible
reading. Reports expose these measurements to anyone with access to the file.

- `average-range` compares the **mean** with the inclusive range. For
  windows shorter than an hour, `evidence.freshness` also reports the
  latest reading and up to 120 display `points` from the past hour when
  available. If the five-minute window is empty, a 20-minute-old value is
  context only: the state is `unknown` and there is no mean.
- `stale-or-all-below` reports its separate `stale_window` in `freshness`.
  Compare the check-window maximum with the threshold to see whether the
  sensor recovered at least once.
- `stale-or-below-any-column` uses `freshness` for the primary signal.
  Read individual `series` entries to identify the failing device; the
  top-level minimum and latest value may come from different devices.
- `graded-score` gives the inclusive upper limits in `evidence.score_bands`.
  A missing score and a score above the concern band both alarm.
- `rate-while` includes the condition predicate, alignment tolerance,
  accumulation method, last condition time and active interval count in
  `evidence.condition`. The series contains the original measurements;
  the alarm threshold and unit apply to the computed rate.

For a `rate-while` check, the monitor associates each measurement interval
with the last condition at or before its start. An old condition or a gap
longer than the alignment tolerance excludes that interval. Only intervals
matching the predicate contribute positive counter deltas and active time.
The reported rate is change per active hour. Before `minimum_active_time`
is reached the state is `unknown`, not a measured rate of zero.

An exact source such as `series:///well-depth` is required. If it is missing, the run fails and keeps the last published report. Use a wildcard for an optional input: when it matches no files, the check evaluates with no observations.

<!-- docs:reference factory:monitor-report -->
<!-- docs:end-reference -->
