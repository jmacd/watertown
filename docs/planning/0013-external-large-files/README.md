# 0013 - External large files

**Implemented, later revised** · First record: 2025-07-18 (UTC)

[`f5a10aa1`][f5a10aa1] and [`b6ac8cb1`][b6ac8cb1] added external storage and binary-data checks. The distinction between inline and external data survived, but the external file encoding changed again with [chunked Parquet](../0052-chunked-files/README.md).

## Original documents

| Document | Earliest revision | Merged into main |
|---|---|---|
| [large-file-storage-plan.md](large-file-storage-plan.md) | [2025-07-18 · `6d1ea9b9`](https://github.com/jmacd/watertown/blob/6d1ea9b9aaa789456c4c076ab79ca36d4c608c23/memory-bank/large-file-storage-plan.md) | [jmacd/watertown#10][pr10] on 2025-07-27 |
| [large-file-storage-implementation.md](large-file-storage-implementation.md) | [2025-07-19 · `f5a10aa1`](https://github.com/jmacd/watertown/blob/f5a10aa1e291e0ee09dc6403e5df65a90d8b79ae/memory-bank/large-file-storage-implementation.md) | [jmacd/watertown#10][pr10] on 2025-07-27 |
| [binary-data-testing.md](binary-data-testing.md) | [2025-07-19 · `b6ac8cb1`](https://github.com/jmacd/watertown/blob/b6ac8cb1648539a436d022461ce9560e1481bc70/memory-bank/binary-data-testing.md) | [jmacd/watertown#10][pr10] on 2025-07-27 |

Previous: [0012 Consolidating OpLog and TLogFS](../0012-oplog-tlogfs-merge/README.md) · [Planning history](../README.md#the-delta-rewrite) · Next: [0014 Typed node metadata](../0014-typed-metadata/README.md)

[f5a10aa1]: https://github.com/jmacd/watertown/commit/f5a10aa1e291e0ee09dc6403e5df65a90d8b79ae "2025-07-19"
[b6ac8cb1]: https://github.com/jmacd/watertown/commit/b6ac8cb1648539a436d022461ce9560e1481bc70 "2025-07-19"
[pr10]: https://github.com/jmacd/watertown/pull/10
