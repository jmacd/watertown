# 0074 - Import bandwidth incident

**Fixed** · First record: 2026-05-03 (UTC)

An April incident report entered Git after the fix. [`f4bb7b8b`][f4bb7b8b] repaired watermark loading, [`a637397a`][a637397a] stabilized the key and zero-match case, and [`c30a5130`][c30a5130] covered reconstruction on first pull. Its "active bug" heading is not the outcome. This informed [the redesign](../0075-sync-cost/README.md).

## Original documents

| Document | Earliest revision | Merged into main |
|---|---|---|
| [remote-bandwidth-bug.md](remote-bandwidth-bug.md) | [2026-05-03 · `21ec66ad`](https://github.com/jmacd/watertown/blob/21ec66adba06f06c3ae113e60047479ae047e30e/docs/remote-bandwidth-bug.md) | [jmacd/watertown#80][pr80] on 2026-06-10 |

Previous: [0073 Packaging pump analysis](../0073-pump-packaging/README.md) · [Planning history](../README.md#the-remote-rewrite) · Next: [0075 Redesigning the cost of sync](../0075-sync-cost/README.md)

[f4bb7b8b]: https://github.com/jmacd/watertown/commit/f4bb7b8b1ccc5f14223fe8198857a25c7087fac9 "2026-04-30"
[a637397a]: https://github.com/jmacd/watertown/commit/a637397a54a44ed9b0924f517ca077ffc79e254b "2026-04-30"
[c30a5130]: https://github.com/jmacd/watertown/commit/c30a5130719865f1e48a74e558bcce8acff48863 "2026-05-01"
[pr80]: https://github.com/jmacd/watertown/pull/80
