# 0111 - Steward pre-commit hooks

**Partial** · First record: 2026-12-27 (UTC)

Can a factory read observations just written by another factory and append
derived records in the same commit? The first use is [monitoring](../0108-five-minute-water-monitoring/README.md#email-alerts-and-recovery).
If one monitor cannot evaluate, commit the observations, the other checks'
transitions and a record of the failed evaluation together.

## Starting point and outcome

[0042](../0042-executable-factories/README.md) introduced executable factories
and post-commit work. [0102](../0102-post-commit-monitoring/README.md) uses
a fresh committed snapshot for read-only monitoring. The existing
[read-after-write fixture](../../../crates/steward/tests/read_after_write_test.rs)
demonstrates the underlying transaction behavior for a native series.

The first increment of [the proposal](https://github.com/jmacd/watertown/commit/88830e8a)
is on the development branch. A local producer calls
[`Ship::begin_write_with_hooks`](../../../crates/steward/src/ship.rs) with
names under `/system/precommit/` and one evaluation time. Steward captures
the committed configuration at begin and [runs the selected hooks](../../../crates/steward/src/guard/pre_commit.rs)
in name order before deciding whether the write changed anything. Ordinary
writes and replay keep their existing paths.

The [fixture](../../../crates/steward/tests/read_after_write/fixture.rs)
is the only eligible factory. The [Steward tests](../../../crates/steward/tests/read_after_write/pre_commit.rs)
and a [test-image producer](../../../crates/steward/tests/read_after_write/driver.rs)
share it. Each producer invocation opens the pond for one transaction.
[058](../../../testsuite/tests/058-pre-commit-freshness.sh) checks the
committed series and log across fresh, quiet and overdue ticks using the
ordinary `pond` CLI. [059](../../../testsuite/tests/059-pre-commit-rollback.sh)
fails a second hook after it reads a pending recovery, then checks the
content root, commit log and retry from a fresh process.

Measuring the extra time under the writer lock, comparing real monitor
inputs and implementing the [0108 alert ledger](../0108-five-minute-water-monitoring/README.md#email-alerts-and-recovery)
remain open. Publication, email and delivery acknowledgments stay outside
the hook.

## Original documents

| Document | First record (UTC) | Merged into main |
|---|---|---|
| [Steward pre-commit hooks](pre-commit-hooks-plan.md) | 2026-12-27 | Pending |

Related: [0025 Transaction guard](../0025-transaction-guard/README.md) · [0049 Pending state](../0049-directory-snapshots/README.md) · [0108 Water monitoring](../0108-five-minute-water-monitoring/README.md)

Previous: [0110 Semantic instrumentation and agent-assisted observability](../0110-semantic-instrumentation/README.md) · [Planning history](../README.md#pre-commit-hooks) · Next: none yet
