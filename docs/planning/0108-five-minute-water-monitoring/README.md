# 0108 - Five-minute water monitoring

**Partial** · First record: 2026-12-15 (UTC)

An operator responding to an alarm needs a notification and a short view of recent readings. The timeseries supplies the history for later investigation.

**2026-12-27 UTC — [email first](#email-alerts-and-recovery).** All eight cards can raise alarms and report recovery. The first delivery target is the Azure email service already used for weekly reports. [0111](../0111-pre-commit-hooks/README.md) proposes the Steward capability to record transitions alongside new observations. SMS remains a later transport.

**2026-12-26 UTC — [revised plan](five-minute-water-monitoring-plan.md#current-direction-local-monitoring-and-sms).** Evaluate locally on Watershop. Publish a small status report when an alarm fires and link to it from the SMS. Recovery updates the same report. Keep the three-hour [site build](../0083-site-export-memory/README.md) for public history and leave direct, on-demand display from the local pond as a separate use case. This replaces the earlier proposal to archive a report per alarm.

**Deployed:** The [Watershop trial](#watershop-staging-trial) runs [log ingestion](../0053-logfile-ingest/README.md) every five minutes on staging. Production still ingests hourly. Both sites refresh the [post-commit monitoring](../0102-post-commit-monitoring/README.md) tiles independently of site builds. Production still transfers reports over SSH every five minutes.

**Experiment:** [The SMS handoff](#status-report-to-simulated-sms) uses real Watertown reports and a simulated recipient. It leaves the deployed pressure rule and delivery path unchanged.

**At handoff:** [`d00c1aff`][d00c1aff] added the plan. The next merge, [`ad2a76ae`][ad2a76ae], changed dependencies and chart assets. [Watershop still scheduled water ingestion hourly](https://github.com/jmacd/caspar.water/blob/5b9bedd/terraform/station/watershop/watershop.tf#L51-L68). Neither the new cadence nor the evidence view was implemented. The [December cleanup](../0107-cleanup-dec-2026/README.md) tracked the separate problem of delivering the latest reports to the public site.

**2026-12-22 — [Pressure alert delivery](pressure-alert-delivery-plan.md).** For the first release, assume Watershop can remain the single point of failure for fresh readings. During an outage, show the last observation time and the gap, preserve existing alert evidence and catch up on restart. Defer an independent gateway feed unless live pressure detection during outages becomes a requirement.

## First implementation

**2026-12-22 UTC, development branch.** [Status evidence](https://github.com/jmacd/watertown/commit/1a4d59817e64b905f76fdf3de2ed09f2dc591337) explains each decision. [One-hour pressure history](https://github.com/jmacd/watertown/commit/c4482799fc178e0fb01e014b7af7045d42e724f1) supplies display points without changing the five-minute mean. The [Sitegen shortcode](https://github.com/jmacd/watertown/commit/24167b79601aa9775414b9e420451989a795ccb9) renders these reports and older version 4 summaries.

[Experiment 216](../../../testsuite/tests/216-monitor-status-site.sh) builds the page once and generates the reports from synthetic observations. Its [browser companion](../../../testsuite/browser/tests/216-browser-monitor-status.mjs) checks all eight tiles and replaces the pressure report without reloading the page.

**2026-12-22 UTC.** [jmacd/watertown#248](https://github.com/jmacd/watertown/pull/248) merged the report and renderer in [0.325.248](https://github.com/jmacd/watertown/releases/tag/v0.325.248). The [browser job](https://github.com/jmacd/watertown/actions/runs/50989604389/job/157434472323) passed.

**2026-12-23 UTC — [Caspar page migration](https://github.com/jmacd/caspar.water/commit/2f96e73441fd011a702b911d55280b2783f7fa30).** Both pages use `monitor_status` on the Caspar development branch. [Caspar CI](https://github.com/jmacd/caspar.water/actions/runs/51207975182/job/158167175105) rendered both pages and verified that only the operator page requests the four `run.json` outcomes. Staging served Sitegen's assets and evidence for all eight checks, but still served the earlier pages. At 00:23:55 the pressure report contained 36 points in the past hour and none in the five-minute window. Its state was correctly `unknown`.

**2026-12-23 UTC — publication.** After staging verification and [promotion](https://github.com/jmacd/watertown/actions/runs/51270699018), [jmacd/caspar.water#90](https://github.com/jmacd/caspar.water/pull/90) kept Monitoring as the single sensor page. Watershop Selfmon shows job failures. The cloud Caddy route now serves the three live producer reports and four run outcomes delivered over SSH. Their contents matched the cloud copies, while the site build report still matched the published pages.

**2026-12-23 UTC — hourly baseline.** All 313 recent pressure samples examined shared records with well depth, tank level and chlorine. They arrived about 30 seconds apart. At 16:41:33 the public report still evaluated the 15:42:47 readings. Only pressure had aged out of its five-minute window. The next production ingest published healthy pressure at 16:43:53, just after the 16:43:38 transfer. The 16:48:39 transfer delivered the 16:46:46 evaluation of the 16:42:47 readings. All four checks were healthy at evaluation, but the latest sample was already nearly six minutes old at delivery.

## Watershop staging trial

**2026-12-24 UTC.** Watershop enabled [five-minute ingestion](https://github.com/jmacd/caspar.water/commit/b16140025a5ab139dab4bd19bcae0d355bfdfdac) on `water-staging` at 18:05:54. [jmacd/caspar.water#92](https://github.com/jmacd/caspar.water/pull/92) merged at 20:10:57. The [trial setting](https://github.com/jmacd/caspar.water/blob/f9a8b24af4dcda91ebc2b9c8bb5c9a321ba2e001/README.operations.md#five-minute-water-staging-trial) defaults to off.

The writer ingests the whole water feed and publishes `status.json` after commit. The separate read-only job reevaluates the last commit during idle periods. Image refresh and maintenance run hourly. The writer and maintenance take the same exclusive lock; monitor and Selfmon readers share it so vacuum waits for them.

Through 20:12:37 UTC, the service journal recorded 26 successful ingests, 26 monitor publications and 26 MinIO pushes. All 24 read-only refreshes and three hourly maintenance runs succeeded. The ingest command averaged 47.2 seconds and took at most 54.5 seconds. The 26 pushes used 5,507 operations and 7,955,901 bytes. At 288 pushes per day that rate projects to about 61,000 operations against the staging limit of 100,000. The full-day comparison is still pending.

At the same check, the two water reports showed why the ingestion interval matters:

| December 24 (UTC) | Last pressure reading | Evaluated | Samples in five-minute window | Decision |
|---|---|---|---:|---|
| Staging | 20:10:55 | 20:11:28 | 9 | Healthy |
| Production | 19:26:55 | 20:07:48 | 0 | Unknown |

## Status report to simulated SMS

**2026-12-26 UTC, development branch.** [Experiment 216](../../../testsuite/tests/216-monitor-status-site.sh) builds the viewer once and runs `monitor-report` over synthetic readings. The [handoff](../../../testsuite/browser/tests/216-pressure-handoff.mjs) follows the pressure check's decision, not the overall pond state. A tank alarm alone must cause neither an upload nor a pressure message.

On a pressure alarm, the experiment uploads the generated bytes to a loopback HTTP receiver. A successful upload alone is insufficient: the operator's page must load and its `/status.json` must serve exactly those bytes. The fixture tries both a failed upload and a successful upload that leaves the old report visible before retrying. Only then does the simulated recipient get the mean, limits, observation time and link.

The [phone-sized browser](../../../testsuite/browser/tests/216-browser-monitor-status.mjs) follows the URL in that message. Repeated low readings do not send another message. Missing readings leave the alarm open. Recovery replaces `status.json` without rebuilding the page. Both the open tab and a new visit through the original link should show recovery and the recent dip. An older report must not overwrite recovery.

The receiver stands in for the upload transport and the SMS stays in memory. Azure Communication Services could deliver the message later without deciding whether the pressure warrants an alarm. This experiment uses the existing five-minute mean and shifts sample times relative to the evaluator clock. It does not establish restart safety or detect a resolved excursion delivered in a late batch.

## Email alerts and recovery

**2026-12-27 UTC · Proposal.** Pressure is the short-window example. Apply
the same transition rules to well depth, tank level, pressure, chlorine,
leak score, pH, septic and Noyo. Use each check's `state`, independently
of its display color or the overall report. A second check can alarm while
the pond is already in alarm.

Keep two independent facts per pond and check ID:

| Evaluation result | Condition alarm | Monitor failure |
|---|---|---|
| `alarm` | Open if closed | Clear if open |
| `healthy` | Clear if open | Clear if open |
| `unknown` from a successful evaluation | Leave unchanged | Clear if open |
| Evaluation failed | Leave unchanged | Open if closed |

A rule can classify missing data as an alarm. That is a successful
evaluation. A query error means the monitor could not decide. Record the
failure, identify the affected check and continue evaluating the others.
Show the failure separately from the last known condition. A working
monitor can still report an unsafe condition.

Use a pond timeseries of transitions as the ledger. Each row identifies
the report and check, what opened or cleared, the reason, evaluation time,
observation time if available, and transaction sequence. After restart,
the latest transition of each kind in commit order tells us what is open.
Append only changes. The proposed [pre-commit hook](../0111-pre-commit-hooks/pre-commit-hooks-plan.md)
stages them with the readings. Repeated failures remain visible in status
and diagnostics without appending another failure or sending another email.

After commit, publish and verify the replaceable status report. Send
**one email per changed report** listing all openings and recoveries,
their reasons, times and the Monitoring link. Reuse the [Azure email sender](../../../crates/sitegen/src/email/mod.rs)
independently of the weekly report schedule. For each pond and report,
persist the last successfully sent group separately from condition state.
Process pending groups in commit order even on quiet ticks. A delayed
email describes the original changes and links to the latest status;
never republish an old report over a newer one. An uncertain send after
a crash needs reconciliation before retry; a watermark alone cannot
guarantee exactly-once delivery.

**Acceptance example.** With pressure and chlorine already in alarm, the
next ingest shows normal pressure but the chlorine query fails. Commit
the readings and both transitions. One email says "Pressure recovered"
and "Chlorine monitor failed." The chlorine condition stays open. A later
successful query that still reports low feed clears only the monitor
failure. With email unavailable across those two reports, both messages
must remain due after restart. Actual feed recovery produces a third
notification.

### Transition experiment

The development branch has a [transition ledger](../../../crates/sitegen/src/monitor/alerts.rs)
used by the [0111 test producer](../0111-pre-commit-hooks/README.md).
[061](../../../testsuite/tests/061-monitor-transitions.sh) starts with two
alarms. A non-finite chlorine measurement fails evaluation before pressure
recovers. The experiment checks the mixed commit, automatic backup, a
repeated failure, and recovery of monitor health independently of the
condition. It uses a synthetic chlorine range check to exercise these
transitions, rather than the deployed pump-alignment rule.

Each report has its own series. The experiment reads the state columns of
all prior transitions in transaction order, including when the evaluation
clock repeats. Only changes produce rows. Detailed errors stay in the local
log. The cost of reading a long ledger remains open.

### Simulated email delivery

[063](../../../testsuite/tests/063-monitor-email.sh) uses the same two
checks. After a commit or a quiet tick, the test producer compares the
latest transition sequence with a separate acknowledgment for this pond
and report. With work due, it reads the [pending groups](../../../crates/sitegen/src/monitor/alerts/delivery.rs)
from committed data, closes the reader and replaces one local status file.
It verifies the published bytes before sending. Each email retains the
original reasons and times and links to the current snapshot. The snapshot
is a fixture format that shows monitor failure alongside the condition.

The [simulated mailbox](../../../crates/steward/tests/read_after_write/monitor/mailbox.rs)
rejects mail during an outage. A later process retries the oldest pending
group first. If a reply was lost after acceptance, the simulator can
confirm the exact message against its receipt before advancing progress.
A stale status blocks delivery. The simulator uses local files only;
Azure reconciliation and integration with the public viewer remain open.

### Eight-card experiment

[064](../../../testsuite/tests/064-monitor-eight-cards.sh) shares the
[eight card definitions](../../../testsuite/testdata/monitor-cards/) with
[216](../../../testsuite/tests/216-monitor-status-site.sh). Three disposable
ponds have separate ledgers and simulated mailboxes. The expected result is
sixteen transitions in seven messages:

- Water opens well, tank, chlorine, leak and pH alarms together. Pressure
  opens later and gets a message of its own while all six appear in the
  snapshot. An empty pressure window leaves the alarm open. One message
  reports all six recoveries. Chlorine uses thirty aligned pumping intervals;
  the leak check moves from concern to watch.
- Septic opens an alarm when the clock advances beyond the last pump reading
  by 24 hours, then clears it on fresh telemetry.
- The field station opens an alarm on the second battery. The station going
  stale keeps that alarm open. Fresh telemetry with charged batteries clears it.

The fixture uses synthetic Parquet inputs and a fixed clock. The alert
delivery path remains confined to the test producer.

### Quiet tick cost

[065](../../../testsuite/tests/065-monitor-cost.sh) compares ordinary
Steward writes with writes that run the six water checks. Both paths
poll an empty active log. The fixture samples every 30 seconds and
compares three cases:

| Sensor history | Readings per channel | Prior transitions |
|---|---:|---:|
| One hour | 120 | 0 |
| Three days | 8,640 | 0 |
| Same three days | 8,640 | 24 |

The last pond replays twelve pressure alarm and recovery pairs through
the hook before measurement. Each transition has its own commit. The
alternating five-minute pressure blocks exercise ledger growth; they
do not estimate the site's incident rate. Both three-day runs must
produce the same decisions and evidence at the final instant.

The container job reports medians of three pairs after a warm-up pair,
with a fresh process per write. The paired difference is the median of
hooked minus plain transaction time within each pair. The transaction
timer starts before opening the write and stops when commit returns.
The hook timer includes ledger reconstruction and check evaluation,
reported separately. Timing excludes pond open, fixture setup, delivery
and backup. The checks assert window sizes and no new commits, not a
wall-clock threshold.

[December 27 container run](https://github.com/jmacd/watertown/actions/runs/52144084169/job/161239534795)
at `226ea2c1` on [jmacd/watertown#255](https://github.com/jmacd/watertown/pull/255).
Medians in milliseconds:

| History | Changes | Plain write | Hooked write | Paired difference | Hook | Ledger | Six checks |
|---|---:|---:|---:|---:|---:|---:|---:|
| One hour | 0 | 384.6 | 883.7 | 499.1 | 392.2 | 0.015 | 391.9 |
| Three days | 0 | 384.8 | 929.8 | 545.0 | 439.6 | 0.015 | 439.3 |
| Three days | 24 | 748.2 | 3,597.7 | 2,849.3 | 2,643.3 | 1,779.4 | 863.0 |

Each pressure transition added a row, a version and a commit. Even the
plain write slowed down. [0112](../0112-ordered-appends/README.md) separates
these costs before choosing how to retrieve current state.

**2026-12-28 UTC.** The [quiet-tick experiment](../0112-ordered-appends/README.md#reuse-on-a-quiet-tick)
now distinguishes 24 prior transitions from the rows replayed on a
warm read. The [append comparison](../0112-ordered-appends/README.md#extending-a-saved-result)
includes the final new transition in the warm-up and reports the time
to identify the ledger separately within the ledger total. The table
above records the earlier full-replay baseline.

These are debug-image measurements over synthetic Parquet inputs. The
sensor files have one version each. Production OTLP decoding, derived
queries, storage latency and the cost of longer histories need separate
measurements.

## Next steps

1. Compare the first 24 hours of staging with the [hourly baseline](five-minute-water-monitoring-plan.md#1-measure-one-five-minute-writer-on-staging). Measure local evaluation, backup and delivery costs separately. Decide whether timely detection needs a replicated transaction every five minutes.
2. Compare the current ledger and its summary with [one ordered series per check](../0112-ordered-appends/ordered-appends-plan.md#start-with-six-files) before changing storage layout.
3. [Replay late arrivals](five-minute-water-monitoring-plan.md#next-experiment) with a fixed clock. Distinguish time outside the pressure range from telemetry age. Agree on the pressure rule, initial state and delivery failure policy before enabling real messages.

## Original documents

| Document | Earliest revision | Merged into main |
|---|---|---|
| [five-minute-water-monitoring-plan.md](five-minute-water-monitoring-plan.md) | [2026-12-15 · `d00c1aff`](https://github.com/jmacd/watertown/blob/d00c1aff1a6b695f5ba6a6d4a4a6478ab4d5ec95/docs/five-minute-water-monitoring-plan.md) | [jmacd/watertown#240][pr240] on 2026-12-16 |
| [pressure-alert-delivery-plan.md](pressure-alert-delivery-plan.md) | [2026-12-22 · `8aab217a`](https://github.com/jmacd/watertown/commit/8aab217a655245e7fe5b645f746ea0f1d6be7e90) | [jmacd/watertown#248](https://github.com/jmacd/watertown/pull/248) on 2026-12-22 |

Related: [0085 Incremental log prefix verification](../0085-logfile-prefix/README.md) · [0100 Low-cost publication and recovery](../0100-low-cost-publication/README.md)

Previous: [0107 December 2026 cleanup](../0107-cleanup-dec-2026/README.md) · [Planning history](../README.md#december-cleanup-and-a-new-proposal) · Next: [0109 Incremental pack maintenance](../0109-selfmon-incremental-packing/README.md)

[d00c1aff]: https://github.com/jmacd/watertown/commit/d00c1aff1a6b695f5ba6a6d4a4a6478ab4d5ec95 "2026-12-15"
[ad2a76ae]: https://github.com/jmacd/watertown/commit/ad2a76ae3e032f8101d17d4219d797cfebba20d8 "2026-12-16"
[pr240]: https://github.com/jmacd/watertown/pull/240
