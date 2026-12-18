# 0035 - Parallel test isolation

**Record** · First record: 2025-09-19 (UTC)

The test-practices note records failures caused by hardcoded paths and recommends per-test directories. Its audit is historical; no claim that every test was converted. Compare the isolated directories in [the post-commit fixture](../../../crates/cmd/tests/monitor_post_commit.rs).

## Original documents

| Document | Earliest revision | Merged into main |
|---|---|---|
| [testing-best-practices.md](testing-best-practices.md) | [2025-09-19 · `e57c1271`](https://github.com/jmacd/watertown/blob/e57c1271d2036c7a50b473381c0b3c3afb545836/crates/docs/testing-best-practices.md) | [jmacd/watertown#12][pr12] on 2025-09-27 |

Related: [0055 CLI usability experiments](../0055-cli-usability/README.md)

Previous: [0034 Logging migration](../0034-logging-migration/README.md) · [Planning history](../README.md#queries-and-transactions) · Next: [0036 A single file identity](../0036-file-identity/README.md)

[pr12]: https://github.com/jmacd/watertown/pull/12
