# 0046 - The provider crate

**Implemented** · First record: 2025-11-16 (UTC)

The original plan and architecture snapshot preceded much of the move. [`ea755072`][ea755072] moved dynamic directories, [`2125ef99`][2125ef99] moved queryable files and [`b9e70dd0`][b9e70dd0] moved more factories. [`7f944774`][7f944774] brought the format-provider work to main. The plan's January update stamp conflicts with the November origin.

## Original documents

| Document | Earliest revision | Merged into main |
|---|---|---|
| [duckpond-architecture.md](duckpond-architecture.md) | [2025-11-16 · `31ba2b3c`](https://github.com/jmacd/watertown/blob/31ba2b3c6b193c8d82151e1ad71ef7843ce8c868/docs/duckpond-architecture.md) | [jmacd/watertown#15][pr15] on 2025-12-19 |
| [provider-crate-plan.md](provider-crate-plan.md) | [2025-11-16 · `31ba2b3c`](https://github.com/jmacd/watertown/blob/31ba2b3c6b193c8d82151e1ad71ef7843ce8c868/docs/provider-crate-plan.md) | [jmacd/watertown#15][pr15] on 2025-12-19 |
| [dynamic-node-architecture.md](dynamic-node-architecture.md) | [2025-12-02 · `aae78374`](https://github.com/jmacd/watertown/blob/aae78374adaa8cdcc615caa3f924efe6750d6236/docs/dynamic-node-architecture.md) | [jmacd/watertown#15][pr15] on 2025-12-19 |
| [provider-crate-migration-report.md](provider-crate-migration-report.md) | [2025-12-07 · `2125ef99`](https://github.com/jmacd/watertown/blob/2125ef9984a3cd6d646ab315724ed6686a429bcc/docs/provider-crate-migration-report.md) | [jmacd/watertown#15][pr15] on 2025-12-19 |

Related: [0027 SQL-derived tables and series](../0027-sql-derived/README.md) · [0029 File and table duality](../0029-file-table-duality/README.md) · [0061 Format caching for site builds](../0061-format-cache/README.md)

Previous: [0045 Joining time series](../0045-timeseries-join/README.md) · [Planning history](../README.md#pipelines-and-replication) · Next: [0047 Missing columns in time-series pivots](../0047-pivot-null-padding/README.md)

[ea755072]: https://github.com/jmacd/watertown/commit/ea75507232f2f2f11ca1cce68b1e5121072ec87c "2025-12-07"
[2125ef99]: https://github.com/jmacd/watertown/commit/2125ef9984a3cd6d646ab315724ed6686a429bcc "2025-12-07"
[b9e70dd0]: https://github.com/jmacd/watertown/commit/b9e70dd0cc37f7e30b9c613824ce6294d4151a60 "2025-12-10"
[7f944774]: https://github.com/jmacd/watertown/commit/7f944774df263ce5b61f202445adde4ba506dbc2 "2025-12-19"
[pr15]: https://github.com/jmacd/watertown/pull/15
