# 0032 - Partition-aware metadata lookup

**Implemented, later revised** · First record: 2025-09-14 (UTC)

[`885880fe`][885880fe] addressed full scans in the period of temporal overrides. The specific override mechanism was later [removed](../0030-temporal-overrides/README.md); [`7fbf1c29`][7fbf1c29] revisited how much metadata a latest-record lookup needs.

## Original documents

| Document | Earliest revision | Merged into main |
|---|---|---|
| [deltalake-partition-pruning-fix.md](deltalake-partition-pruning-fix.md) | [2025-09-14 · `7dea51bc`](https://github.com/jmacd/watertown/blob/7dea51bc3c234fb01606b3e5c3838d427f12b4be/crates/docs/deltalake-partition-pruning-fix.md) | [jmacd/watertown#11][pr11] on 2025-09-15 |

Related: [0048 Repeated record queries](../0048-repeated-record-queries/README.md)

Previous: [0031 September development and debugging notes](../0031-development-notes-sep-2025/README.md) · [Planning history](../README.md#queries-and-transactions) · Next: [0033 Time-bucketed reductions](../0033-temporal-reduce/README.md)

[885880fe]: https://github.com/jmacd/watertown/commit/885880fe2b3d4b5edb28a068a1bf15ae9d63256a "2025-09-14"
[7fbf1c29]: https://github.com/jmacd/watertown/commit/7fbf1c290363d94363d82047816f6386365922c8 "2026-11-13"
[pr11]: https://github.com/jmacd/watertown/pull/11
