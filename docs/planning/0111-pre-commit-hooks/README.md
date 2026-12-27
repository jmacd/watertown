# 0111 - Steward pre-commit hooks

**Proposed** · First record: 2026-12-27 (UTC)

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
Automatic pre-commit dispatch and the monitor transition ledger are proposed.
Publication, email and delivery acknowledgments remain outside the hook.

## Original documents

| Document | First record (UTC) | Merged into main |
|---|---|---|
| [Steward pre-commit hooks](pre-commit-hooks-plan.md) | 2026-12-27 | Pending |

Related: [0025 Transaction guard](../0025-transaction-guard/README.md) · [0049 Pending state](../0049-directory-snapshots/README.md) · [0108 Water monitoring](../0108-five-minute-water-monitoring/README.md)

Previous: [0110 Semantic instrumentation and agent-assisted observability](../0110-semantic-instrumentation/README.md) · [Planning history](../README.md#pre-commit-hooks) · Next: none yet
