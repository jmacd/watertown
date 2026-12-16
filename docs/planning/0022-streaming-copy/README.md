# 0022 - Streaming copy and the writer contract

**Implemented** · First record: 2025-08-03 (UTC)

[`7b0e9b09`][7b0e9b09] revised copy and post-write time extraction; [`1013a81b`][1013a81b] changed the copy and cat paths again. The writer plan says January on its face, but the traced revision and the surrounding rewrite are in August. See the later streaming work in [`c6a549ec`][c6a549ec].

## Original documents

| Document | Earliest revision | Merged into main |
|---|---|---|
| [copy-command-memory-efficient-refactoring.md](copy-command-memory-efficient-refactoring.md) | [2025-08-03 · `4477e606`](https://github.com/jmacd/watertown/blob/4477e606ac42977086a7baa1bba815bd2fb5d0af/memory-bank/copy-command-memory-efficient-refactoring.md) | [jmacd/watertown#11][pr11] on 2025-09-15 |
| [file-writer-redesign-plan.md](file-writer-redesign-plan.md) | [2025-08-10 · `26452e08`](https://github.com/jmacd/watertown/blob/26452e0850c05862c1e1a737ebafc6268e7ed01d/memory-bank/file-writer-redesign-plan.md) | [jmacd/watertown#11][pr11] on 2025-09-15 |

Related: [0006 The first CLI cleanup](../0006-cli-cleanup/README.md) · [0017 July streaming cleanup](../0017-streaming-cleanup/README.md) · [0052 Chunked local files](../0052-chunked-files/README.md)

Previous: [0021 The two storage paths](../0021-storage-paths/README.md) · [Planning history](../README.md#queries-and-transactions) · Next: [0023 HydroVu collection and the long-run experiment](../0023-hydrovu-collection/README.md)

[7b0e9b09]: https://github.com/jmacd/watertown/commit/7b0e9b09f61ca24d1aa3e2c1525c44b78339dfa9 "2025-08-04"
[1013a81b]: https://github.com/jmacd/watertown/commit/1013a81b5bfa9174cf7e8ab10054bd82218056ee "2025-08-23"
[c6a549ec]: https://github.com/jmacd/watertown/commit/c6a549ecd67dbb20d83bd9865522016966556456 "2025-12-11"
[pr11]: https://github.com/jmacd/watertown/pull/11
