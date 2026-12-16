# 0016 - Series tables and the first DataFusion readers

**Implemented, later revised** · First record: 2025-07-21 (UTC)

FileSeries went from plan through basic storage ([`e4542de9`][e4542de9]) to a query path ([`199dcb00`][199dcb00]). FileTable followed in [`7304fe5f`][7304fe5f]. The three phase-two reports describe different aspects of the same change. [Provider consolidation](../0018-table-providers/README.md) later removed the dedicated readers.

## Original documents

| Document | Earliest revision | Merged into main |
|---|---|---|
| [file-series-implementation-plan.md](file-series-implementation-plan.md) | [2025-07-21 · `de4feebd`](https://github.com/jmacd/watertown/blob/de4feebd07f488c3916d6dff099fab11c2b6dd9e/memory-bank/file-series-implementation-plan.md) | [jmacd/watertown#10][pr10] on 2025-07-27 |
| [file-series-phase0-complete.md](file-series-phase0-complete.md) | [2025-07-22 · `765d428d`](https://github.com/jmacd/watertown/blob/765d428d89fade66b5a1b865104dd6005fa0e8d9/memory-bank/file-series-phase0-complete.md) | [jmacd/watertown#10][pr10] on 2025-07-27 |
| [file-series-phase1-complete.md](file-series-phase1-complete.md) | [2025-07-22 · `e4542de9`](https://github.com/jmacd/watertown/blob/e4542de9d3a714732893f80a05537ebbe749f4e2/memory-bank/file-series-phase1-complete.md) | [jmacd/watertown#10][pr10] on 2025-07-27 |
| [datafusion-integration-complete.md](datafusion-integration-complete.md) | [2025-07-23 · `199dcb00`](https://github.com/jmacd/watertown/blob/199dcb00453e78b2777e9460d17ccb941a93ada9/memory-bank/datafusion-integration-complete.md) | [jmacd/watertown#10][pr10] on 2025-07-27 |
| [legacy-cleanup-complete.md](legacy-cleanup-complete.md) | [2025-07-23 · `199dcb00`](https://github.com/jmacd/watertown/blob/199dcb00453e78b2777e9460d17ccb941a93ada9/memory-bank/legacy-cleanup-complete.md) | [jmacd/watertown#10][pr10] on 2025-07-27 |
| [phase2-datafusion-integration-complete.md](phase2-datafusion-integration-complete.md) | [2025-07-23 · `199dcb00`](https://github.com/jmacd/watertown/blob/199dcb00453e78b2777e9460d17ccb941a93ada9/memory-bank/phase2-datafusion-integration-complete.md) | [jmacd/watertown#10][pr10] on 2025-07-27 |
| [filetable-implementation-complete.md](filetable-implementation-complete.md) | [2025-07-26 · `7304fe5f`](https://github.com/jmacd/watertown/blob/7304fe5fccadab25bf9fc1c5044dc3d5cfac517e/memory-bank/filetable-implementation-complete.md) | [jmacd/watertown#10][pr10] on 2025-07-27 |

Related: [0011 Arrow batches and streaming Parquet](../0011-arrow-parquet/README.md)

Previous: [0015 July readiness snapshot](../0015-readiness-jul-2025/README.md) · [Planning history](../README.md#the-delta-rewrite) · Next: [0017 July streaming cleanup](../0017-streaming-cleanup/README.md)

[e4542de9]: https://github.com/jmacd/watertown/commit/e4542de9d3a714732893f80a05537ebbe749f4e2 "2025-07-22"
[199dcb00]: https://github.com/jmacd/watertown/commit/199dcb00453e78b2777e9460d17ccb941a93ada9 "2025-07-23"
[7304fe5f]: https://github.com/jmacd/watertown/commit/7304fe5fccadab25bf9fc1c5044dc3d5cfac517e "2025-07-26"
[pr10]: https://github.com/jmacd/watertown/pull/10
