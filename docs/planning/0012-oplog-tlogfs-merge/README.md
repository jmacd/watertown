# 0012 - Consolidating OpLog and TLogFS

**Implemented** · First record: 2025-07-17 (UTC)

[`12878781`][12878781] began folding the separate OpLog layer into TLogFS. The phase-two report and [`510452ba`][510452ba] document the move toward one persistence path. Compare the [earlier extraction](../0007-tinylogfs-extraction/README.md) with the later [directory snapshots](../0049-directory-snapshots/README.md).

## Original documents

| Document | Earliest revision | Merged into main |
|---|---|---|
| [oplog-tlogfs-merge-plan.md](oplog-tlogfs-merge-plan.md) | [2025-07-17 · `12878781`](https://github.com/jmacd/watertown/blob/128787816d8ed2cfc0704f896b6f79c166597f62/memory-bank/oplog-tlogfs-merge-plan.md) | [jmacd/watertown#10][pr10] on 2025-07-27 |
| [phase2-consolidation-complete.md](phase2-consolidation-complete.md) | [2025-07-18 · `cd5f9353`](https://github.com/jmacd/watertown/blob/cd5f9353caa835a169d5daae67d2b8cbd36e11c7/memory-bank/phase2-consolidation-complete.md) | [jmacd/watertown#10][pr10] on 2025-07-27 |

Related: [0025 Steward and the transaction guard](../0025-transaction-guard/README.md)

Previous: [0011 Arrow batches and streaming Parquet](../0011-arrow-parquet/README.md) · [Planning history](../README.md#the-delta-rewrite) · Next: [0013 External large files](../0013-external-large-files/README.md)

[12878781]: https://github.com/jmacd/watertown/commit/128787816d8ed2cfc0704f896b6f79c166597f62 "2025-07-17"
[510452ba]: https://github.com/jmacd/watertown/commit/510452bac98b7a07fc6b78cc8ab8eeb83433f9d7 "2025-07-21"
[pr10]: https://github.com/jmacd/watertown/pull/10
