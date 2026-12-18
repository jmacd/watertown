# 0049 - Directory snapshots and pending state

**Implemented** · First record: 2025-11-21 (UTC)

[`af023caa`][af023caa] moved toward one directory record instead of replaying every edit. [`86dc950d`][86dc950d] changed directory entries and [`aae78374`][aae78374] reworked state across TinyFS and TLogFS. The second plan addresses duplicate writes in the first design.

## Original documents

| Document | Earliest revision | Merged into main |
|---|---|---|
| [directory-storage-redesign-plan.md](directory-storage-redesign-plan.md) | [2025-11-21 · `4544125a`](https://github.com/jmacd/watertown/blob/4544125a5635255891112dd01eeecc511b23cf56/docs/directory-storage-redesign-plan.md) | [jmacd/watertown#15][pr15] on 2025-12-19 |
| [tlogfs-directory-state-redesign.md](tlogfs-directory-state-redesign.md) | [2025-12-02 · `aae78374`](https://github.com/jmacd/watertown/blob/aae78374adaa8cdcc615caa3f924efe6750d6236/docs/tlogfs-directory-state-redesign.md) | [jmacd/watertown#15][pr15] on 2025-12-19 |

Related: [0012 Consolidating OpLog and TLogFS](../0012-oplog-tlogfs-merge/README.md) · [0039 Real and dynamic directories](../0039-directory-handling/README.md) · [0070 Delta history and the journal memory experiment](../0070-journal-memory/README.md)

Previous: [0048 Repeated record queries](../0048-repeated-record-queries/README.md) · [Planning history](../README.md#pipelines-and-replication) · Next: [0050 Remote backup in chunked Parquet](../0050-remote-parquet/README.md)

[af023caa]: https://github.com/jmacd/watertown/commit/af023caa4fa88bb026dc7e1625640c3325b00a6d "2025-11-21"
[86dc950d]: https://github.com/jmacd/watertown/commit/86dc950d2f83771a90076c559a94068067b578e0 "2025-11-23"
[aae78374]: https://github.com/jmacd/watertown/commit/aae78374adaa8cdcc615caa3f924efe6750d6236 "2025-12-02"
[pr15]: https://github.com/jmacd/watertown/pull/15
