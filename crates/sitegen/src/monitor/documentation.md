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

For a `rate-while` check, the monitor associates each measurement interval
with the last condition at or before its start. An old condition or a gap
longer than the alignment tolerance excludes that interval. Only intervals
matching the predicate contribute positive counter deltas and active time.
The reported rate is change per active hour. Before `minimum_active_time`
is reached the state is `unknown`, not a measured rate of zero.

An exact source such as `series:///well-depth` is required. If it is missing, the run fails and keeps the last published report. Use a wildcard for an optional input: when it matches no files, the check evaluates with no observations.

<!-- docs:reference factory:monitor-report -->
<!-- docs:end-reference -->
