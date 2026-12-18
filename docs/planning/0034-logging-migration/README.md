# 0034 - Logging migration

**Implemented** · First record: 2025-09-19 (UTC)

[`00d217b8`][00d217b8] replaced the earlier logging framework across the workspace. [`f13fcab0`][f13fcab0] and [`1e40b72a`][1e40b72a] followed with call-site cleanup. The audit is a migration record, not a current logging specification.

## Original documents

| Document | Earliest revision | Merged into main |
|---|---|---|
| [log-migration-audit.md](log-migration-audit.md) | [2025-09-19 · `00d217b8`](https://github.com/jmacd/watertown/blob/00d217b83f066b09a5441a0bd5f86b0a3aecd95a/crates/docs/log-migration-audit.md) | [jmacd/watertown#12][pr12] on 2025-09-27 |

Related: [0031 September development and debugging notes](../0031-development-notes-sep-2025/README.md) · [0038 Measuring derived-query cost](../0038-query-cost/README.md)

Previous: [0033 Time-bucketed reductions](../0033-temporal-reduce/README.md) · [Planning history](../README.md#queries-and-transactions) · Next: [0035 Parallel test isolation](../0035-test-isolation/README.md)

[00d217b8]: https://github.com/jmacd/watertown/commit/00d217b83f066b09a5441a0bd5f86b0a3aecd95a "2025-09-19"
[f13fcab0]: https://github.com/jmacd/watertown/commit/f13fcab01698d47ae968a5dce37a7c473bdb2f2c "2025-10-14"
[1e40b72a]: https://github.com/jmacd/watertown/commit/1e40b72a9f94f3314a24be644cd931b60a0f62da "2025-10-18"
[pr12]: https://github.com/jmacd/watertown/pull/12
