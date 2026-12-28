# 0014 - Typed node metadata

**Partial** · First record: 2025-07-19 (UTC)

The note stops at a visitor returning the wrong metadata. [`cdfc12b1`][cdfc12b1] added shared metadata and fixtures across TinyFS and TLogFS; [`b739c623`][b739c623] simplified the model again. The [December cleanup](../0107-cleanup-dec-2026/README.md) later addressed logical attributes and the identity of individual records.

## Original documents

| Document | Earliest revision | Merged into main |
|---|---|---|
| [metadata-consolidation-plan.md](metadata-consolidation-plan.md) | [2025-07-19 · `7436afea`](https://github.com/jmacd/watertown/blob/7436afeab35781e154eab4f4e7cd82d9d10b6e39/memory-bank/metadata-consolidation-plan.md) | [jmacd/watertown#10][pr10] on 2025-07-27 |

Related: [0041 Transaction sequences and Delta versions](../0041-transaction-versions/README.md) · [0112 Series metadata and deployment windows](../0112-ordered-appends/metadata-and-deployment-windows.md)

Previous: [0013 External large files](../0013-external-large-files/README.md) · [Planning history](../README.md#the-delta-rewrite) · Next: [0015 July readiness snapshot](../0015-readiness-jul-2025/README.md)

[cdfc12b1]: https://github.com/jmacd/watertown/commit/cdfc12b1a8ee54a2d33dcde79bde5870ba6f8375 "2025-07-20"
[b739c623]: https://github.com/jmacd/watertown/commit/b739c6236798c9b73d74b365722ad52b9e3233c9 "2025-07-22"
[pr10]: https://github.com/jmacd/watertown/pull/10
