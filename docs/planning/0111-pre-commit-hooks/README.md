# 0111 - Steward pre-commit hooks

**Partial** · First record: 2026-12-27 (UTC)

Can a factory read observations just written by another factory and append
derived records in the same commit? The first use is [monitoring](../0108-five-minute-water-monitoring/README.md#email-alerts-and-recovery).
If one monitor cannot evaluate, commit the observations, the other checks'
transitions and a record of the failed evaluation together.

## Starting point and outcome

**2026-12-29 UTC · [Saved decisions after commit and rollback](#committed-answers-across-a-rejected-write).**
After a late pressure alarm committed, the hook read one new decision
file on reopen. When a second hook rejected the alarm, all six original
decisions remained reusable without replay.

[0042](../0042-executable-factories/README.md) introduced executable factories
and post-commit work. [0102](../0102-post-commit-monitoring/README.md) uses
a fresh committed snapshot for read-only monitoring. The existing
[read-after-write fixture](../../../crates/steward/tests/read_after_write_test.rs)
demonstrates the underlying transaction behavior for a native series.

[jmacd/watertown#255](https://github.com/jmacd/watertown/pull/255) merged
the first increment of [the proposal](https://github.com/jmacd/watertown/commit/88830e8a)
on 2026-12-28. A local producer calls
[`Ship::begin_write_with_hooks`](../../../crates/steward/src/ship.rs) with
names under `/system/precommit/` and one evaluation time. Steward captures
the committed configuration at begin and [runs the selected hooks](../../../crates/steward/src/guard/pre_commit.rs)
in name order before deciding whether the write changed anything. Ordinary
writes and replay keep their existing paths.

Only test fixtures are eligible. The [Steward tests](../../../crates/steward/tests/read_after_write/pre_commit.rs)
and a [test-image producer](../../../crates/steward/tests/read_after_write/driver.rs)
share the [native series fixture](../../../crates/steward/tests/read_after_write/fixture.rs).
Each producer invocation opens the pond for one transaction.
[058](../../../testsuite/tests/058-pre-commit-freshness.sh) checks the
committed series and log across fresh, quiet and overdue ticks using the
ordinary `pond` CLI. [059](../../../testsuite/tests/059-pre-commit-rollback.sh)
fails a second hook after it reads a pending recovery, then checks the
content root, commit log and retry from a fresh process.

[060](../../../testsuite/tests/060-pre-commit-monitor.sh) uses synthetic
OTLP readings with `logfile-ingest`. A [test hook](../../../crates/steward/tests/read_after_write/monitor.rs)
calls the [monitor evaluator](../../../crates/sitegen/src/monitor/mod.rs)
on the OTLP stream and a SQL-derived pressure ratio. A fresh process repeats
the evaluation at the same instant. The comparison covers the full report,
except for the proposed transaction sequence when an idle tick commits
nothing. The fixture returns the pending report only after a successful
commit or no-op. It stores no reports in the pond.

The container job reports evaluation time inside the writer lock and after
reopening, including a quiet tick. These are single observations on a tiny
fixture, excluding hook discovery, ingestion and commit. The [065 comparison](../0108-five-minute-water-monitoring/README.md#quiet-tick-cost)
pairs plain and hooked writes while varying sensor and transition history.
Watershop costs remain open.

[061](../../../testsuite/tests/061-monitor-transitions.sh) exercises the
[0108 transition ledger](../0108-five-minute-water-monitoring/README.md#transition-experiment)
with an evaluation failure and a recovery in one write, then verifies the
file backup against that commit. [062](../../../testsuite/tests/062-monitor-ledger-error.sh)
starts with an incompatible ledger and checks that ingest rolls back.
The test producer alone selects this hook. [063](../../../testsuite/tests/063-monitor-email.sh)
exercises [simulated email delivery](../0108-five-minute-water-monitoring/README.md#simulated-email-delivery)
after commit and on quiet ticks. Publication, email and delivery acknowledgments
stay outside the hook.

### A late pressure reading

**2026-12-28 UTC · [Test producer](https://github.com/jmacd/watertown/commit/06981e97bc7771de1ff95b9b41f204dd3359d4c1).**
The [pressure hook](../../../crates/steward/src/guard/series_identity/tests/pre_commit.rs)
uses the last append, one sample per write. A quiet tick saves the
committed reading of 40. The next write supplies 10 with an earlier
timestamp. Reusing 40 would miss the alarm. The sample and the pressure
decision must share a transaction sequence, and another tick after reopen
must save 10 without repeating the decision.

[CI at `7c653d0e`](https://github.com/jmacd/watertown/actions/runs/52391355182/job/162056447652)
confirmed that only the pressure decision changed. All six results
matched [full replay](../0112-ordered-appends/README.md#six-decisions-and-their-observation-times)
after reopen, including the old well alarm. The test threshold and the
choice to act on every arrival belong to this fixture. The monitor
experiment still uses one ledger per report.

### Committed answers across a rejected write

**2026-12-28 UTC · Test extension.** [The hook](https://github.com/jmacd/watertown/commit/d652a9e3fa4fa3b84ecbad3618bbe09ef4aae496)
now obtains the prior pressure decision from the [provider's saved summary](../../../crates/provider/src/version_cache/summary.rs).
The fixture saves all six decisions on disk and keeps the in-memory
answers for comparison. The hook resolves each pressure file from its
directory entry so that looking up the name need not open the series.

[Both cases passed at `23748682`](https://github.com/jmacd/watertown/actions/runs/52409619095/job/162118127620)
on 2026-12-29 UTC. They started with the same reading of 40 and the same late 10.

| Outcome | Observed after reopen |
|---|---|
| Commit | The first tick read one pressure decision file. The next checked the commit tip without opening the sample or any decision file. |
| [Reject](https://github.com/jmacd/watertown/commit/487a75cba4f1e866d3e8351de8849372316f9ca8) | A second hook read the pending alarm before failing. Both pressure histories still had one row. The saved 40 and all six original decisions remained usable without replay. |

The [raw-read follow-up](../0112-ordered-appends/README.md#reading-a-native-table-by-path)
also measured one sample file on the first tick after reopen.
These checks use one prior decision per series. The [10 to 1,000 version
comparison](../0112-ordered-appends/README.md#six-decisions-and-their-observation-times)
measures the storage operations separately.

## Original documents

| Document | First record (UTC) | Merged into main |
|---|---|---|
| [Steward pre-commit hooks](pre-commit-hooks-plan.md) | 2026-12-27 | [jmacd/watertown#255](https://github.com/jmacd/watertown/pull/255) on 2026-12-28 |

Related: [0025 Transaction guard](../0025-transaction-guard/README.md) · [0049 Pending state](../0049-directory-snapshots/README.md) · [0108 Water monitoring](../0108-five-minute-water-monitoring/README.md)

Previous: [0110 Semantic instrumentation and agent-assisted observability](../0110-semantic-instrumentation/README.md) · [Planning history](../README.md#pre-commit-hooks) · Next: [0112 Ordered appends and latest-row reads](../0112-ordered-appends/README.md)
