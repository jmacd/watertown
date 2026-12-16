# 0039 - Real and dynamic directories

**Implemented** · First record: 2025-10-06 (UTC)

The audit and repair report accompanied [`f3bda5d4`][f3bda5d4]. [`1a9c9034`][1a9c9034] separated real directory handling, and [`e74556bb`][e74556bb] added a regression case for duplicate entries. The [directory snapshot redesign](../0049-directory-snapshots/README.md) subsequently changed how edits were accumulated.

## Original documents

| Document | Earliest revision | Merged into main |
|---|---|---|
| [directory-contents-handling-audit.md](directory-contents-handling-audit.md) | [2025-10-06 · `f3bda5d4`](https://github.com/jmacd/watertown/blob/f3bda5d4b4eef45f9bc4b0c0c465f3ce65610bcf/docs/directory-contents-handling-audit.md) | [jmacd/watertown#14][pr14] on 2025-11-12 |
| [directory-contents-handling.md](directory-contents-handling.md) | [2025-10-06 · `f3bda5d4`](https://github.com/jmacd/watertown/blob/f3bda5d4b4eef45f9bc4b0c0c465f3ce65610bcf/docs/directory-contents-handling.md) | [jmacd/watertown#14][pr14] on 2025-11-12 |
| [directory-entry-duplicate-bug-fix.md](directory-entry-duplicate-bug-fix.md) | [2025-10-12 · `d79047ec`](https://github.com/jmacd/watertown/blob/d79047ec44554f33637a13af76514b9bb5f0a0f8/docs/directory-entry-duplicate-bug-fix.md) | [jmacd/watertown#14][pr14] on 2025-11-12 |

Related: [0008 Root paths and glob traversal](../0008-glob-traversal/README.md)

Previous: [0038 Measuring derived-query cost](../0038-query-cost/README.md) · [Planning history](../README.md#pipelines-and-replication) · Next: [0040 Non-null series timestamps](../0040-series-timestamps/README.md)

[f3bda5d4]: https://github.com/jmacd/watertown/commit/f3bda5d4b4eef45f9bc4b0c0c465f3ce65610bcf "2025-10-06"
[1a9c9034]: https://github.com/jmacd/watertown/commit/1a9c90349e97b595726313518d265853d85de9e9 "2025-10-15"
[e74556bb]: https://github.com/jmacd/watertown/commit/e74556bbdf618d5a5d74ecff1fa84b3802a92a0e "2025-10-16"
[pr14]: https://github.com/jmacd/watertown/pull/14
