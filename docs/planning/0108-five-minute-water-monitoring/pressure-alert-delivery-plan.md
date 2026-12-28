# Pressure alerts: what can the recipient see?

> **2026-12-26 UTC — revised direction.** [Local monitoring and SMS](five-minute-water-monitoring-plan.md#current-direction-local-monitoring-and-sms)
> uses a replaceable status report for immediate response and the timeseries
> for later investigation. The December 22 proposal below records the earlier
> requirements for immutable reports, permanent links and a cloud evaluation trial.

## Handoff: resume after the Watertown monitoring PR merges

**2026-12-22 UTC.** Stop this PR at the [status evidence and Sitegen
renderer](README.md#first-implementation). The eight checks now have a
shared display path. The fixture's saved JSON files simulate successive
publications; they are not an alert archive or an SMS delivery mechanism.

After merge, wait for the Sitegen release to reach each site builder before
switching its pages to `{{ monitor_status src="/pond-status/water/status.json" /}}`
and the equivalent septic and Noyo reports. Start with Caspar staging.
Keep the deployment-specific `run.json` display in Caspar. Verify all eight
tiles against the served reports, including pressure aging out between
ingests. Retire the duplicate browser code only when both pages have moved.

Keep SSH delivery, hourly ingestion and three-hour site builds unchanged
for that migration. Resume the 10:05 example below with durable evidence
and a simulated notification as a separate step. The choice of transport,
five-minute writer trial and real SMS remain open.

## Original proposal

**2026-12-22 UTC — extension to [0108](five-minute-water-monitoring-plan.md).**
Start with one pressure tile on
[Monitoring](https://casparwater.us/monitoring.html). When an SMS arrives,
its link should already explain the alarm, even if pressure has recovered
and the historical site hasn't been rebuilt. Prove this with a simulated
notifier before choosing where to run the monitor.

## Start with the failure we observed

At 00:01 UTC on December 22 the gateway archive contained ten pressure
samples from the previous five minutes, averaging 1.87 psi. The production
ingest had finished at 23:44. Watershop's 23:57 evaluation found **zero**
samples in its window. The cloud had that report (transaction 4587), but
the public URL served the 21:52 site snapshot (4583).

These are three separate delays:

- [Water ingestion][schedule] runs hourly. A five-minute read-only refresh
  can age out old observations but cannot ingest new ones.
- [Post-commit monitoring](../0102-post-commit-monitoring/README.md)
  publishes before backup. An independent [SSH transfer][sync] copies
  the latest files about every five minutes. A recovery can replace an
  alarm between transfers. The observed transfer succeeded.
- [Cloud routing](../0107-cleanup-dec-2026/debt-ledger.md#7-casparwater-deployment)
  still needs to serve the live files instead of the build copies.
  Fixing that alone would have served a newer `unknown`.

During the roughly 24-hour Watershop outage, the independent NFS archive
had a 25-minute pressure gap and then resumed its usual 30-second samples.

**First-release assumption:** Watershop may remain a single point of
failure for fresh pressure data. While it is down, the site must show
the last observation it received and keep published alert links readable.
New pressure events may go undetected until catch-up. Revisit a direct
[gateway feed][gateway] only if real-time detection during a Watershop
outage becomes necessary.

## First deliverable: a tile and a link with the site builder stopped

Use synthetic observations, a fixed clock, the existing [pressure rule][rule]
and the [monitor's sample selection and classification][monitor]. At time
`T` use the mean of the non-null samples in `[T - 5 minutes, T)`. Below
0.5 or above 2.2 psi is an alarm. No samples means `unknown`. A short dip
can appear in the sparkline without tripping the mean. Keep brief-loss and
missing-telemetry notification policy separate from this experiment.

| Time | What must happen |
|---|---|
| 10:05 | Ten samples average 0.30 psi. Save the decision and samples. Publish the alarm tile and verify its stable link through Caddy before the fake SMS is released. |
| 10:10 | New samples average 1.80 psi. The live tile shows recovery. The original link still names the 10:05 event. |
| 10:12 | Open that link on a phone-sized screen. Show the original window, readings, mean and threshold alongside the newer readings. No site build or historical chart download is needed. |
| Alternate 10:10 | Stop the feed instead. Show a gap, last observation time and unknown current pressure. Keep the alarm open; silence is not recovery. |

At the trigger, produce two views from the **same committed snapshot**.
Only the live view advances. The SMS link selects the original event on
the monitoring page; load it independently of the current report so a
failure of either request leaves the other view usable.

- **Now.** Extend the latest JSON with an optional display series for the
  [existing tile renderer][tiles]. Show the latest value and units, its
  observation time, the five-minute mean, state and evaluation time. Draw
  an inline SVG with threshold lines and the evaluated interval highlighted.
  Choose the display window per check, separately from the alarm window.
  Start with one hour of pressure, about 120 timestamped points at source
  resolution. Break the line at gaps. For longer windows use fixed buckets
  with count, min, max and mean; keep empty buckets visible. Never classify
  from display buckets. Keep the seven-day chart as a separate link.
- **At the alarm.** Retain an immutable record with a stable ID, source
  pond and snapshot, check and rule revision, window endpoints, decision
  time, thresholds, units, exact sample times and values, count and mean.
  Pin enough context to draw the event after it leaves the rolling hour.
  A later correction or recovery references the original record. A
  transaction sequence alone cannot identify two evaluations of one commit.

Keep the existing summary readable by older clients. Refresh an open page
without reloading it; on fetch failure age the last observation visibly.
The [current page][tiles] fetches once and marks an entire report stale
after six hours. A recent `generated_at` is no substitute for a recent
pressure sample. Test an old report, a stalled publisher and a fresh report
with old samples separately.

## Compare where the decision is made

Start with two isolated replays: the existing SSH path as a control and
an Azure import on the Caddy host as the first alternative. Give both the
same observations, arrival delays and evaluation times. Changing the writer
cadence in only one arm would confound transport with ingestion. Both
paths rely on Watershop for new observations. Moving evaluation beside
Caddy would remove the SSH status transfer, not that dependency.

| Path | What to prove | Watershop unavailable |
|---|---|---|
| Watershop evaluates, transfers results over SSH | Compare the current latest-file sync with immediate publication plus retry of retained events. Measure delay and missed transitions, not just transfer success. | Cloud can age the last report. |
| Water pond publishes to Azure; a consumer beside Caddy pulls and evaluates | Measure an initial full water import, then incremental pulls. Publish JSON locally outside the site build tree. No status copy over SSH. | Cloud can report replication lag; new readings wait for Watershop. |

If the full import costs too much, try the same protocol with a smaller
monitoring pond published by Watershop. Include the cost and failure modes
of producing that subset.

For the cloud trial, use a dedicated consumer with read-only access to
the producer's publication. Prefer a [read-only import][import] and
locally configured monitor over running producer jobs on the public host.
Check that its source paths, rule version and sample identities agree with
the producer. Keep the [NFS archive and its acknowledgement contract][archive]
authoritative. A cloud stall must not block archive writes. Do not silently
mix feeds or let two evaluators send notifications.

Evaluate after a successful pull and on a clock even when no new data
arrives. Record the source observation time, last successful pull and
evaluation time separately. Exercise a failed pull, a successful pull of
an unchanged snapshot and an evaluation failure. Keep the last good
report with its original timestamps and surface errors separately.

Keep sensor decisions distinct from producer `run.json` and the site build
outcome. A successful pull cannot prove that a scheduled ingest ran.
Account separately for how those outcomes reach the operator page.

## Prove recovery before sending messages

In the outage replay, pause the Watershop writer while the simulated
archive keeps receiving readings. Even without a new report, the page
must mark pressure unknown once the last sample leaves the five-minute
window. Keep any open alarm and its evidence visible.
On restart, ingest the backlog and distinguish delayed observations from
gaps in the archive itself. Only fresh readings can establish current health.

1. **Catch up across both transitions.** Delay the consumer until 10:12.
   [Incremental pull][pull] can combine changes. Evaluating only the newest
   five minutes would miss the alarm. Compare replay of every due window
   from retained observations against the uninterrupted decision sequence.
   Persist the last processed window separately from the pull acknowledgement.
   If the original inputs or their availability times cannot be reconstructed,
   require a durable decision stream or report the gap. Label retrospective
   findings as delayed; never page a recovered event as a current emergency.
2. **Make delivery restartable.** Give each transition one durable identity.
   Save evidence before publishing its link, atomically replace the current
   view, verify the intended reader can fetch the evidence, then release the
   pending notification. Restart between each step. Retry without losing an
   event or sending a second alert for a repeated evaluation. Test late data,
   out-of-order completions on the same snapshot and a failed Caddy fetch.
   Surface a blocked notification independently of the failed website.
3. **Agree on policy.** Decide how late readings affect a closed window,
   when a gap warrants an outage SMS, what to do if the link stays unavailable,
   and how to reconcile an uncertain SMS delivery. Specify evidence retention,
   access and restore procedures. [Host reports][postcommit] are outside pond
   backup. Publish only approved fields; keep raw logs private.

## Evidence for the decision

Trace observation, archive arrival, ingest commit, remote publication, pull,
evaluation, first successful HTTP read and simulated SMS handoff separately.
Report median, p95 and worst delays, missed or duplicate alarms and time spent
showing stale data. Measure from both the first abnormal reading and the first
qualifying window. Five-minute ingestion plus five-minute polling can consume
nearly ten minutes before processing. Agree on an end-to-end target before
selecting a cadence.

Use the [monitor fixture][fixture] and [publication cost tests][cost] as
starting points. Include idle periods, delayed delivery, throttling, restart
and the outage above. Compare steady-state and catch-up CPU, peak memory,
disk growth, JSON size, Azure requests and bytes against [configured budgets][limits]
and the cloud host's available capacity alongside Caddy and analytics.

Reject any path that loses the 10:05 event, announces recovery from a gap
or releases a link before its evidence is readable. Among the paths that
meet the agreed latency, outage and cost limits, prefer the simplest one.
Bring back a synthetic tile, a trace of the 10:05 example, and the measured
tradeoffs, including any unmet requirements. Only then propose an
isolated `water-staging` trial with one writer, maintenance and image refresh
on their own schedules, and a rollback to hourly ingest. Keep the three-hour
site build, other ponds, production routing and real SMS unchanged until
separately approved.

[schedule]: https://github.com/jmacd/caspar.water/blob/f1bb9dfd/terraform/station/watershop/watershop.tf#L51-L68
[sync]: https://github.com/jmacd/caspar.water/blob/f1bb9dfd/config/scripts/sync-prod-status.sh
[rule]: https://github.com/jmacd/caspar.water/blob/f1bb9dfd/config/water.yaml#L78-L90
[tiles]: https://github.com/jmacd/caspar.water/blob/f1bb9dfd/site/assets/monitor-status.js
[gateway]: https://github.com/jmacd/caspar.water/blob/f1bb9dfd/terraform/station/gateway/config.yaml
[archive]: https://github.com/jmacd/caspar.water/blob/f1bb9dfd/README.operations.md#collector-queues-and-acknowledgments
[monitor]: ../../../crates/sitegen/src/monitor/mod.rs
[import]: ../../manual/guides/operations.md#backup-versus-import
[pull]: ../../../crates/steward/src/content_pull/fetch.rs#L229-L242
[postcommit]: ../0102-post-commit-monitoring/live-monitoring-projection-design.md#1-decisions
[fixture]: ../../../crates/cmd/tests/monitor_post_commit.rs
[cost]: ../../../crates/steward/tests/publication_cost_test.rs
[limits]: ../0095-rate-limits/README.md
