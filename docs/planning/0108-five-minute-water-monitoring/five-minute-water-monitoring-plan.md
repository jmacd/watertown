# Five-minute water monitoring

> **2026-12-27 UTC — delivery update.** [Email alerts and recovery](README.md#email-alerts-and-recovery)
> is the first delivery milestone for all eight checks. A failed monitor
> evaluation is itself alertable. [0111](../0111-pre-commit-hooks/README.md)
> covers the transaction mechanism. The SMS experiment below remains a
> model for publishing the report before notifying the operator.

## Current direction: local monitoring and SMS

**2026-12-26 UTC · Proposal.** When pressure drops, the operator needs a
message and enough recent readings to act. Later, the operator can look
up the incident in the timeseries. This revises the December 15 proposal
below and the [December 22 delivery proposal](pressure-alert-delivery-plan.md).
See [what is deployed](README.md#watershop-staging-trial) separately.

| Need | Where the data comes from | When |
|---|---|---|
| Detect a pressure problem | Watershop evaluates timestamped observations locally | As readings arrive, including late batches |
| Respond to an SMS | A small status report with the decision and recent readings | On alarm and recovery |
| Review history | The ordinary Sitegen charts | Every three hours |
| Investigate on site | A local display reading the local pond directly | On demand, if needed |

### What five minutes means

The question is **how long was pressure outside the operating range?**
Measure duration using observation times. The deployed check compares a
five-minute **mean** with 0.5–2.2 psi. That is different from five
continuous minutes outside the range. Compare the rules on the same
readings before changing the deployed check.

Pressure is sampled about every 30 seconds. Five minutes outside the range
does not mean an in-range reading must reach the operator every five minutes.
Try accepting readings up to 15 minutes late. Reevaluate the intervals they
cover, even if they predate the last evaluation. Send an alarm as soon as
the readings establish it. Choose the telemetry staleness threshold
separately. A gap proves neither sustained low pressure nor recovery.

### What the operator opens

1. On an alarm, Watershop produces the existing [monitor report](../../../crates/sitegen/src/monitor/documentation.md#reading-statusjson)
   and the SMS summary from the same decision. Include the condition,
   observation time and pressure in the message so it is useful on its own.
2. Publish `status.json` and verify it is readable before sending the SMS.
   Link to a phone-sized view of the file using the existing `monitor_status`
   renderer. Show the reason, limits, latest reading, observation time and an
   hour of context without running Sitegen or downloading historical charts.
3. On recovery, replace the report at the same URL and optionally send a
   recovery message. Someone opening the original link later sees the latest
   published state. The timeseries supplies the history.

Keep just enough local transition and delivery state to retry a failed
publication and avoid duplicate messages after restart. A status file is
replaceable. There is no requirement to archive one per alert or reproduce
the exact screen seen when an SMS was sent.

### Ordinary operation

Keep collecting and evaluating locally during quiet periods. Publish
routine snapshots with the scheduled website, clearly dated. The current
five-minute `rsync` is a temporary way to keep the website fresh while it
stands in for SMS. The proposed alert path sends changes on alarm and
recovery. A scheduled snapshot must never overwrite a newer alert. Treat
monitor liveness separately from the absence of alarms.

Keep the [source archive](https://github.com/jmacd/caspar.water/blob/f9a8b24af4dcda91ebc2b9c8bb5c9a321ba2e001/README.operations.md#collector-queues-and-acknowledgments)
as the recovery source. For deeper investigation, a future local viewer
could query the pond even without Internet access. This is the on-site
display use case in [Announcing Watertown](https://casparwater.us/blog/announcing-watertown.html).
The post's 15-minute resolution for disinfectant history is independent
of the proposed pressure lateness allowance.

### Next experiment

Use a simulated notifier, a fixed clock and the [existing fixture](../../../testsuite/tests/216-monitor-status-site.sh).
Build the viewer once, then leave Sitegen stopped.

- **Quiet:** In-range readings continue to arrive. Local evaluation continues
  without a remote status transfer or SMS on each evaluation.
- **On time:** Pressure drops at 10:00. At 10:05 verify the SMS link serves
  the alarm and recent readings before releasing the simulated message.
  At 10:10 publish recovery. At 10:12 the same link shows recovery and the
  recent dip. If readings stop instead, keep the alarm open and show the gap.
- **Late:** Readings arriving together at 10:15 show low pressure from
  10:01 to 10:07 and recovery at 10:08. Detect the excursion even though
  the latest five minutes look normal. Label it as a delayed, resolved
  incident rather than sending a current emergency alert.
- **Delivery failure:** Interrupt publication and restart the notifier.
  Surface failed delivery, reject stale updates and check for duplicate
  messages. Decide how to alert if the link remains unavailable before
  enabling real SMS.

Use the [staging trial](README.md#watershop-staging-trial) as a cost
baseline. Measure time from a qualifying condition to a readable report
and SMS handoff. Compare local evaluation with the cost of a full ingest
and remote backup every five minutes. Reuse one set of monitoring rules.
Choose the production cadence from detection delay and cost, not from
how often we want the public page to change.

## Original proposal: 2026-12-15 UTC

The following sections record the original design and acceptance criteria.
The [current direction](#current-direction-local-monitoring-and-sms) replaces
the requirement for an immutable report and a permanent link per incident.

**Proposal. Start with `water-staging`.** Ingest new readings every five
minutes and publish the monitor result from that commit. Keep the full site
and historical charts on their three-hour schedule. An operator opening a
pressure alert should be able to answer both **why did it fire?** and **what
has happened since?**

**Acceptance example:** At 10:05 the pressure check alarms. At 10:10 new
readings show recovery. At 10:12 the operator opens the original alert and
sees the samples and average that triggered it, plus the newer readings and
their observation times. No site build ran between those events. If readings
stopped instead, the page shows the gap, never a recovery.

### What runs today

| Operation | Water staging | What changes |
|---|---|---|
| `pond run /etc/ingest` | Hourly | Appends complete raw records from the gateway archive. A changed commit runs `/system/run/00-monitor` before remote backup. |
| `pond run --read-only /system/run/00-monitor push` | About every five minutes | Reevaluates time windows on the latest commit. `generated_at` can advance without a new observation. |
| Status publication | After evaluation | `status.json` replaces the previous report. `run.json` separately records the scheduled job's outcome. Neither retains the readings behind an earlier alarm. |
| Site publication | Every three hours | Exports the historical charts. The pressure card currently links to the seven-day chart, which can predate an alert. |

The [post-commit design](../0102-post-commit-monitoring/live-monitoring-projection-design.md#3-post-commit-dispatch)
already separates monitoring from site generation. The [live-status rollout](../0107-cleanup-dec-2026/debt-ledger.md#7-casparwater-deployment)
delivers the latest reports to the cloud. That transfer alone cannot preserve
an alarm that clears before the next sync.

### 1. Measure one five-minute writer on staging

Start by tracing one `system_pressure_value` sample from the gateway's NFS
archive through ingest, commit and the published water report. Record the
observation time, when the record became available, and when each step
finished. Check how often pressure samples actually arrive.

In `caspar.water`, change the schedule for `water-staging` only. Use one
scheduled ingest writer and the existing per-instance lock. Separate image
refresh and maintenance from the five-minute work; keep the scheduled-run
outcome attached to ingest. Review `terraform/station/watershop/watershop.tf`,
`config/scripts/run.sh` and `config/systemd/pond@.service` together: the
scripts and service template are shared with production.

Reuse [logfile-ingest](../../../crates/provider/src/factory/logfile_ingest/documentation.md)
and the existing post-commit check. Keep the read-only timer for idle periods:
a no-change ingest skips the factory queue. Verify that a concurrent refresh
cannot replace newer evidence. One staging refresh previously failed to open
`/pump-state/well-pump-state` during ingest; reproduce the overlap before
assuming a cause. A failed check must surface the error, keep the last good
report, and leave committed raw bytes and the backup attempt intact.

Compare a day of staging with hourly ingest: time from observation to status,
missed or overlapping runs, CPU, bytes read and written, and remote requests
and bytes per day. Include backup and no-change retries. If work accumulates
or readings routinely miss the check window, restore the hourly schedule and
investigate before expanding. Leave other ponds and site timers alone.

### 2. Preserve the evidence the monitor used

The [water configuration](https://github.com/jmacd/caspar.water/blob/59fa8a6/config/water.yaml#L78-L90)
alarms when the **five-minute mean** falls outside 0.5 through 2.2 psi.
No samples means `unknown`. A short drop can average away, and a late sample
can arrive after its window closes. Keep this rule for the trial. Decide
separately whether a brief loss or missing telemetry warrants its own alert.

In the [monitor](../../../crates/sitegen/src/monitor/mod.rs), start with
`evaluate_average_range_check` and `classify_average_range`. Use the same
timestamped samples and computed result for both views. A second query against
a newer snapshot could tell a different story.

- **At the alert:** save an immutable record with the pond, check ID, commit
  sequence, evaluation time, window, thresholds, units, exact samples, count
  and mean. Give it a stable ID. Sequence alone is insufficient: read-only
  evaluations of one commit can have different windows.
- **Now:** publish a small rolling pressure series and current check result.
  Show the last observation time separately from the evaluation time. Keep
  enough recent history to show the lead-up and recovery, and show gaps.
  Keep the existing status summary usable by older pages.

Publish the evidence before exposing a link to it. Use the monitor's existing
publication lock and atomic replacement for the latest view; test out-of-order
completion even at equal sequences. Keep pending alarm records across retries
and restarts so a later healthy result cannot erase an undelivered alarm.
Host artifacts live outside pond backup. Decide retention, access and recovery
requirements before choosing storage or exposing any samples publicly.

### 3. Make the alert link useful without a site build

Build one static detail page that loads the selected alarm record and the
latest pressure series independently. Keep the seven-day chart as context.
Extend the explicit file list in `config/scripts/sync-prod-status.sh` and the
routes in `config/caddy/pond-status.caddy` only for approved artifacts. Keep
raw logs private. Verify the destination receives referenced records before
the links. If a transfer stalls, show the age of the last observation and
report the transfer failure.

A future notifier should consume the monitor's decision, send the triggering
value, threshold, observation time and stable link, and distinguish recovery
from missing data. Decide how to deliver and deduplicate notifications before
enabling them. Five-minute ingestion is a cadence, not a delivery guarantee:
a separate five-minute cloud sync can add another interval. Measure time to
notification and to readable evidence separately.

### Proof before production

Extend [the post-commit fixture](../../../crates/cmd/tests/monitor_post_commit.rs)
and the deployment fixtures with the 10:05 example. Also cover no new bytes,
late readings, a failed evaluation, and a delayed sync spanning alarm and
recovery. Prove the original link still shows the exact triggering samples
after recovery, even with site generation stopped. Use synthetic inputs for
these cases. Review staging cost and latency and agree on the alert policy
before any production rollout.
