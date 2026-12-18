# 0009 - Allocating transaction numbers

**Superseded** · First record: 2025-07-05 (UTC)

The early proposal was to avoid scanning history by using the Delta version. [Explicit sequence tracking](../0041-transaction-versions/README.md) and later the per-pond allocator in [`209cc6e1`][209cc6e1] separated the two identities. The proposal is evidence of the problem, not the current algorithm.

## Original documents

| Document | Earliest revision | Merged into main |
|---|---|---|
| [transaction_sequence_analysis.md](transaction_sequence_analysis.md) | [2025-07-05 · `a1917eac`](https://github.com/jmacd/watertown/blob/a1917eac3a4d72232f505b22df80262303b74613/crates/docs/transaction_sequence_analysis.md) | [jmacd/watertown#10][pr10] on 2025-07-27 |

Related: [0043 Control-table lifecycle](../0043-control-table/README.md)

Previous: [0008 Root paths and glob traversal](../0008-glob-traversal/README.md) · [Planning history](../README.md#the-delta-rewrite) · Next: [0010 Node identity and directory placement](../0010-node-identity/README.md)

[209cc6e1]: https://github.com/jmacd/watertown/commit/209cc6e1bec41c11998e906c5898cb6c41cc30b2 "2026-06-10"
[pr10]: https://github.com/jmacd/watertown/pull/10
