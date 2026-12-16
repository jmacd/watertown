# Five-minute water ingestion and pressure alert evidence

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

## What runs today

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

## 1. Measure one five-minute writer on staging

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

## 2. Preserve the evidence the monitor used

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

## 3. Make the alert link useful without a site build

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

## Proof before production

Extend [the post-commit fixture](../../../crates/cmd/tests/monitor_post_commit.rs)
and the deployment fixtures with the 10:05 example. Also cover no new bytes,
late readings, a failed evaluation, and a delayed sync spanning alarm and
recovery. Prove the original link still shows the exact triggering samples
after recovery, even with site generation stopped. Use synthetic inputs for
these cases. Review staging cost and latency and agree on the alert policy
before any production rollout.
