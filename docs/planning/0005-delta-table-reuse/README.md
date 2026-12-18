# 0005 - Reusing Delta table state

**Superseded** · First record: 2025-06-25 (UTC)

[`3ba11be4`][3ba11be4] introduced a table manager to reduce repeated opens; [`2b04d29d`][2b04d29d] moved it into OpLog. The later [transaction guard](../0025-transaction-guard/README.md) changed ownership again. This was reuse inside the storage layer, not a multi-command session.

## Original documents

| Document | Earliest revision | Merged into main |
|---|---|---|
| [delta-optimization-plan.md](delta-optimization-plan.md) | [2025-06-25 · `3ba11be4`](https://github.com/jmacd/watertown/blob/3ba11be4722f33d8e7956b8ac7ee806f4e98a39f/memory-bank/delta-optimization-plan.md) | [jmacd/watertown#10][pr10] on 2025-07-27 |

Related: [0099 Reusable sessions for multiple operations](../0099-session-reuse/README.md)

Previous: [0004 June architecture cleanup](../0004-cleanup-jun-2025/README.md) · [Planning history](../README.md#the-delta-rewrite) · Next: [0006 The first CLI cleanup](../0006-cli-cleanup/README.md)

[3ba11be4]: https://github.com/jmacd/watertown/commit/3ba11be4722f33d8e7956b8ac7ee806f4e98a39f "2025-06-25"
[2b04d29d]: https://github.com/jmacd/watertown/commit/2b04d29d215c0ff028bf6b7e13db3051ad556644 "2025-07-06"
[pr10]: https://github.com/jmacd/watertown/pull/10
