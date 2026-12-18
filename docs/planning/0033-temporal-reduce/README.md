# 0033 - Time-bucketed reductions

**Implemented** · First record: 2025-09-16 (UTC)

The first dynamic directory ([`f16a8b28`][f16a8b28]) exposed problems reading derived inputs. The implementation changed in [`adaa4c8c`][adaa4c8c], [`c029611a`][c029611a] and [`3a1b2b28`][3a1b2b28]. [Incremental rollups](../0078-incremental-rollups/README.md) and their storage policy are separate, later efforts.

## Original documents

| Document | Earliest revision | Merged into main |
|---|---|---|
| [temporal-reduce-implementation-summary.md](temporal-reduce-implementation-summary.md) | [2025-09-16 · `f16a8b28`](https://github.com/jmacd/watertown/blob/f16a8b283e522e0d9ba5c4964f34719268165979/crates/docs/temporal-reduce-implementation-summary.md) | [jmacd/watertown#12][pr12] on 2025-09-27 |
| [temporal-reduce-debugging-summary.md](temporal-reduce-debugging-summary.md) | [2025-09-17 · `ffabb52b`](https://github.com/jmacd/watertown/blob/ffabb52bfab19eaa19f5dc3968e2dc1de87ed3f4/crates/docs/temporal-reduce-debugging-summary.md) | [jmacd/watertown#12][pr12] on 2025-09-27 |
| [temporal-reduce-pattern-project.md](temporal-reduce-pattern-project.md) | [2025-09-30 · `e0ea8fd2`](https://github.com/jmacd/watertown/blob/e0ea8fd2f77b30e37fb8e9fac77784d27cb3304d/docs/temporal-reduce-pattern-project.md) | [jmacd/watertown#13][pr13] on 2025-10-03 |

Related: [0027 SQL-derived tables and series](../0027-sql-derived/README.md)

Previous: [0032 Partition-aware metadata lookup](../0032-partition-pruning/README.md) · [Planning history](../README.md#queries-and-transactions) · Next: [0034 Logging migration](../0034-logging-migration/README.md)

[f16a8b28]: https://github.com/jmacd/watertown/commit/f16a8b283e522e0d9ba5c4964f34719268165979 "2025-09-16"
[adaa4c8c]: https://github.com/jmacd/watertown/commit/adaa4c8c4abaac3ce1059827d68f1f5350e51202 "2025-09-17"
[c029611a]: https://github.com/jmacd/watertown/commit/c029611a23cf8ca41b59b37ce897c2a23103512b "2025-09-30"
[3a1b2b28]: https://github.com/jmacd/watertown/commit/3a1b2b28d5453762d67970a6c1949d5b334d26df "2025-10-01"
[pr12]: https://github.com/jmacd/watertown/pull/12
[pr13]: https://github.com/jmacd/watertown/pull/13
