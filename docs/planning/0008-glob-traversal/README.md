# 0008 - Root paths and glob traversal

**Implemented** · First record: 2025-07-03 (UTC)

The empty result for `pond list /` led to traversal cases in [`f964be51`][f964be51]. The [glob regression fixture](../../../crates/tinyfs/src/tests/glob_bug.rs) is better evidence of the lasting behavior than the original debugging recipe. Loop state came up again in the [September review](../0101-tinyfs-review/README.md).

## Original documents

| Document | Earliest revision | Merged into main |
|---|---|---|
| [glob-traversal-bug-knowledge-base.md](glob-traversal-bug-knowledge-base.md) | [2025-07-03 · `f964be51`](https://github.com/jmacd/watertown/blob/f964be51f5d9764679e2da48ae1b3a831b22568f/memory-bank/glob-traversal-bug-knowledge-base.md) | [jmacd/watertown#10][pr10] on 2025-07-27 |
| [glob-traversal-knowledge-base.md](glob-traversal-knowledge-base.md) | [2025-07-03 · `f964be51`](https://github.com/jmacd/watertown/blob/f964be51f5d9764679e2da48ae1b3a831b22568f/memory-bank/glob-traversal-knowledge-base.md) | [jmacd/watertown#10][pr10] on 2025-07-27 |

Related: [0039 Real and dynamic directories](../0039-directory-handling/README.md)

Previous: [0007 Extracting TinyLogFS from OpLog](../0007-tinylogfs-extraction/README.md) · [Planning history](../README.md#the-delta-rewrite) · Next: [0009 Allocating transaction numbers](../0009-transaction-allocation/README.md)

[f964be51]: https://github.com/jmacd/watertown/commit/f964be51f5d9764679e2da48ae1b3a831b22568f "2025-07-03"
[pr10]: https://github.com/jmacd/watertown/pull/10
