# 0018 - Consolidating table providers

**Implemented** · First record: 2025-07-25 (UTC)

The plan began in July, moved between documentation trees, and was still being revised in September. [`a141ce05`][a141ce05] removed `TableTable` and [`9a8b438f`][9a8b438f] removed `NodeVersionTable`. The migration investigation records an intermediate result.

## Original documents

| Document | Earliest revision | Merged into main |
|---|---|---|
| [table-provider-architecture-plan.md](table-provider-architecture-plan.md) | [2025-07-25 · `3feb8f3b`](https://github.com/jmacd/watertown/blob/3feb8f3bc9a9a31659acd64e6a4445ad8ea78ba8/memory-bank/table-provider-architecture-plan.md) | [jmacd/watertown#10][pr10] on 2025-07-27 |
| [nodeversion-table-migration-summary.md](nodeversion-table-migration-summary.md) | [2025-09-13 · `e0c9740b`](https://github.com/jmacd/watertown/blob/e0c9740be6e04c4c8b655ec38b0a69d595c61823/crates/docs/nodeversion-table-migration-summary.md) | [jmacd/watertown#11][pr11] on 2025-09-15 |

Related: [0016 Series tables and the first DataFusion readers](../0016-series-and-tables/README.md) · [0029 File and table duality](../0029-file-table-duality/README.md)

Previous: [0017 July streaming cleanup](../0017-streaming-cleanup/README.md) · [Planning history](../README.md#the-delta-rewrite) · Next: [0019 July duplication cleanup](../0019-duplication-cleanup/README.md)

[a141ce05]: https://github.com/jmacd/watertown/commit/a141ce05dd2b0d129c927b463c45cab0e0e9dfd9 "2025-09-13"
[9a8b438f]: https://github.com/jmacd/watertown/commit/9a8b438f69f867752a9d2cd765a7b0e67c938bfe "2025-09-14"
[pr10]: https://github.com/jmacd/watertown/pull/10
[pr11]: https://github.com/jmacd/watertown/pull/11
