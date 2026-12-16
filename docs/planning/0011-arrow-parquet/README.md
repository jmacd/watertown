# 0011 - Arrow batches and streaming Parquet

**Partial** · First record: 2025-07-13 (UTC)

Record batches, large Parquet fixtures ([`bcde8d31`][bcde8d31]) and seekable reads ([`d37727d2`][d37727d2]) landed. The proposed experimental `copy --format=parquet` interface is distinct from the [URL-based copy](../0058-copy-urls/README.md) that survived. Do not infer that every proposed flag shipped.

## Original documents

| Document | Earliest revision | Merged into main |
|---|---|---|
| [arrow-parquet-implementation-plan.md](arrow-parquet-implementation-plan.md) | [2025-07-13 · `1e111b7d`](https://github.com/jmacd/watertown/blob/1e111b7d9d0ccabf874e0cdb745a2f381ed4bdb6/memory-bank/arrow-parquet-implementation-plan.md) | [jmacd/watertown#10][pr10] on 2025-07-27 |
| [arrow-parquet-integration-complete.md](arrow-parquet-integration-complete.md) | [2025-07-19 · `bcde8d31`](https://github.com/jmacd/watertown/blob/bcde8d31bb4a7fb6ecbd0b79af90e25da5ea7330/memory-bank/arrow-parquet-integration-complete.md) | [jmacd/watertown#10][pr10] on 2025-07-27 |
| [parquet-cli-integration-plan.md](parquet-cli-integration-plan.md) | [2025-07-19 · `c59f1c80`](https://github.com/jmacd/watertown/blob/c59f1c805a92fa670c8aad4e7ebc13ea7f38351e/memory-bank/parquet-cli-integration-plan.md) | [jmacd/watertown#10][pr10] on 2025-07-27 |
| [seek-support-streaming-parquet-complete.md](seek-support-streaming-parquet-complete.md) | [2025-07-20 · `d37727d2`](https://github.com/jmacd/watertown/blob/d37727d2e47e1873a7952d0d332133e49b5fec99/memory-bank/seek-support-streaming-parquet-complete.md) | [jmacd/watertown#10][pr10] on 2025-07-27 |

Related: [0016 Series tables and the first DataFusion readers](../0016-series-and-tables/README.md) · [0051 TinyFS Parquet interface](../0051-tinyfs-parquet/README.md)

Previous: [0010 Node identity and directory placement](../0010-node-identity/README.md) · [Planning history](../README.md#the-delta-rewrite) · Next: [0012 Consolidating OpLog and TLogFS](../0012-oplog-tlogfs-merge/README.md)

[bcde8d31]: https://github.com/jmacd/watertown/commit/bcde8d31bb4a7fb6ecbd0b79af90e25da5ea7330 "2025-07-19"
[d37727d2]: https://github.com/jmacd/watertown/commit/d37727d2e47e1873a7952d0d332133e49b5fec99 "2025-07-20"
[pr10]: https://github.com/jmacd/watertown/pull/10
