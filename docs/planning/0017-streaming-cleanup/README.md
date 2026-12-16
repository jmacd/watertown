# 0017 - July streaming cleanup

**Implemented** · First record: 2025-07-22 (UTC)

[`674cfd5d`][674cfd5d] and [`8710c49a`][8710c49a] moved write callers toward streaming interfaces. The document's sweeping memory-safety claim is broader than those changes: [copy and writer work](../0022-streaming-copy/README.md) and later export memory work were still necessary.

## Original documents

| Document | Earliest revision | Merged into main |
|---|---|---|
| [cleanup-plan.md](cleanup-plan.md) | [2025-07-22 · `ae1bba08`](https://github.com/jmacd/watertown/blob/ae1bba08d6f9a64eb7a70a8bcbdc2a9c3b1837dc/memory-bank/cleanup-plan.md) | [jmacd/watertown#10][pr10] on 2025-07-27 |

Related: [0015 July readiness snapshot](../0015-readiness-jul-2025/README.md)

Previous: [0016 Series tables and the first DataFusion readers](../0016-series-and-tables/README.md) · [Planning history](../README.md#the-delta-rewrite) · Next: [0018 Consolidating table providers](../0018-table-providers/README.md)

[674cfd5d]: https://github.com/jmacd/watertown/commit/674cfd5d875a1e47d1d3983d33fc47a6a243d0fe "2025-07-22"
[8710c49a]: https://github.com/jmacd/watertown/commit/8710c49a52154ea36110c2fc5e005dbfa85d22d0 "2025-07-22"
[pr10]: https://github.com/jmacd/watertown/pull/10
