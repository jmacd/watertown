# 0010 - Node identity and directory placement

**Implemented** · First record: 2025-07-08 (UTC)

[`ea68cd7c`][ea68cd7c] changed node IDs, [`c776cd20`][c776cd20] addressed empty-directory placement and [`7fd6cc91`][7fd6cc91] carried entry types in directories. UUIDs removed the need to search for the highest ID. [File identity](../0036-file-identity/README.md) later combined IDs explicitly.

## Original documents

| Document | Earliest revision | Merged into main |
|---|---|---|
| [uuid7-migration-plan.md](uuid7-migration-plan.md) | [2025-07-08 · `6f5b70e4`](https://github.com/jmacd/watertown/blob/6f5b70e46386dd69c1a5c18f2ce5019c8c2f9713/memory-bank/uuid7-migration-plan.md) | [jmacd/watertown#10][pr10] on 2025-07-27 |
| [empty-directory-partition-issue.md](empty-directory-partition-issue.md) | [2025-07-10 · `c776cd20`](https://github.com/jmacd/watertown/blob/c776cd207be4611eb92c39821d68fa2ad701bf88/memory-bank/empty-directory-partition-issue.md) | [jmacd/watertown#10][pr10] on 2025-07-27 |
| [directory-entry-node-type-enhancement.md](directory-entry-node-type-enhancement.md) | [2025-07-11 · `7fd6cc91`](https://github.com/jmacd/watertown/blob/7fd6cc9148a9f4124dd3f4362051ae11dc15ed42/memory-bank/directory-entry-node-type-enhancement.md) | [jmacd/watertown#10][pr10] on 2025-07-27 |

Related: [0002 TinyLogFS and persistent directory entries](../0002-tinylogfs-persistence/README.md)

Previous: [0009 Allocating transaction numbers](../0009-transaction-allocation/README.md) · [Planning history](../README.md#the-delta-rewrite) · Next: [0011 Arrow batches and streaming Parquet](../0011-arrow-parquet/README.md)

[ea68cd7c]: https://github.com/jmacd/watertown/commit/ea68cd7ca67a77c39297427202955be46e0a0c75 "2025-07-08"
[c776cd20]: https://github.com/jmacd/watertown/commit/c776cd207be4611eb92c39821d68fa2ad701bf88 "2025-07-10"
[7fd6cc91]: https://github.com/jmacd/watertown/commit/7fd6cc9148a9f4124dd3f4362051ae11dc15ed42 "2025-07-11"
[pr10]: https://github.com/jmacd/watertown/pull/10
