# 0084 - Incremental content trees and unified storage

**Implemented** · First record: 2026-07-04 (UTC)

Two plans describe the same transition from [full content folds](../0081-content-addressing/README.md). [`872925ad`][872925ad] added the manifest index, [`12638c4e`][12638c4e] relocated the commit spine, [`dab475d2`][dab475d2] folded changes incrementally and [`95da430d`][95da430d] completed D9 validation. [`7507e54a`][7507e54a] later separated full and incremental code paths and repaired their agreement.

## Original documents

| Document | Earliest revision | Merged into main |
|---|---|---|
| [incremental-content-tree-design.md](incremental-content-tree-design.md) | [2026-07-04 · `1495c98e`](https://github.com/jmacd/watertown/blob/1495c98e511f435616a811e80c432f291e613e07/docs/incremental-content-tree-design.md) | [jmacd/watertown#99][pr99] on 2026-07-05 |
| [unified-pond-storage-architecture.md](unified-pond-storage-architecture.md) | [2026-07-04 · `a23aa7f2`](https://github.com/jmacd/watertown/blob/a23aa7f245f3e74157a6a8a4d48324f1c97ec769/docs/unified-pond-storage-architecture.md) | [jmacd/watertown#99][pr99] on 2026-07-05 |

Related: [0097 Logical series identity and packs](../0097-logical-series/README.md) · [0112 Reusing the manifest map for local reads](../0112-ordered-appends/README.md#reuse-the-incremental-paths)

Previous: [0083 Site export memory](../0083-site-export-memory/README.md) · [Planning history](../README.md#the-remote-rewrite) · Next: [0085 Incremental log prefix verification](../0085-logfile-prefix/README.md)

[872925ad]: https://github.com/jmacd/watertown/commit/872925ad30033676b6a7f2a36315fc765d4e6c37 "2026-07-04"
[12638c4e]: https://github.com/jmacd/watertown/commit/12638c4ea19f024d5d7c58c3a12e52be750a0ef1 "2026-07-04"
[dab475d2]: https://github.com/jmacd/watertown/commit/dab475d26709d4467540533f2b92c725384832d5 "2026-07-04"
[95da430d]: https://github.com/jmacd/watertown/commit/95da430df6797c8294c7affea681254ed4a63539 "2026-07-05"
[7507e54a]: https://github.com/jmacd/watertown/commit/7507e54a7df1e027ab51960ab1068a2ec36d3e75 "2026-12-13"
[pr99]: https://github.com/jmacd/watertown/pull/99
