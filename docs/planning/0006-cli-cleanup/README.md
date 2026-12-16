# 0006 - The first CLI cleanup

**Implemented, later revised** · First record: 2025-06-27 (UTC)

The command work uncovered storage problems as well as CLI complexity. [`fb1da7b7`][fb1da7b7] simplified dispatch and [`8aef492e`][8aef492e] revised copy behavior. The readiness report describes this point in the rewrite, not a deployment. See [streaming copy](../0022-streaming-copy/README.md) and [URL-based copy](../0058-copy-urls/README.md).

## Original documents

| Document | Earliest revision | Merged into main |
|---|---|---|
| [cli-enhancement-complete.md](cli-enhancement-complete.md) | [2025-06-27 · `b3689692`](https://github.com/jmacd/watertown/blob/b3689692f82f9bf2c995deab8f967f44bc8b2945/memory-bank/cli-enhancement-complete.md) | [jmacd/watertown#10][pr10] on 2025-07-27 |
| [cli-simplification-complete.md](cli-simplification-complete.md) | [2025-06-29 · `c451718d`](https://github.com/jmacd/watertown/blob/c451718d892a74713f6943d854a33be431aab0ef/memory-bank/cli-simplification-complete.md) | [jmacd/watertown#10][pr10] on 2025-07-27 |
| [production-ready-status.md](production-ready-status.md) | [2025-06-29 · `c451718d`](https://github.com/jmacd/watertown/blob/c451718d892a74713f6943d854a33be431aab0ef/memory-bank/production-ready-status.md) | [jmacd/watertown#10][pr10] on 2025-07-27 |
| [codebase-modernization-complete.md](codebase-modernization-complete.md) | [2025-06-29 · `d2437438`](https://github.com/jmacd/watertown/blob/d243743898fe4c874e874e59614e342765d26f0d/memory-bank/codebase-modernization-complete.md) | [jmacd/watertown#10][pr10] on 2025-07-27 |
| [cli-copy-enhancement-complete.md](cli-copy-enhancement-complete.md) | [2025-06-30 · `8aef492e`](https://github.com/jmacd/watertown/blob/8aef492ef2c5e99ad9fd74f9ca8af5fe4d9c09e7/memory-bank/cli-copy-enhancement-complete.md) | [jmacd/watertown#10][pr10] on 2025-07-27 |

Related: [0028 Inspecting transactions with show](../0028-show-transactions/README.md)

Previous: [0005 Reusing Delta table state](../0005-delta-table-reuse/README.md) · [Planning history](../README.md#the-delta-rewrite) · Next: [0007 Extracting TinyLogFS from OpLog](../0007-tinylogfs-extraction/README.md)

[fb1da7b7]: https://github.com/jmacd/watertown/commit/fb1da7b7d311e658c687f034327155f6cf4b2dbf "2025-06-29"
[8aef492e]: https://github.com/jmacd/watertown/commit/8aef492ef2c5e99ad9fd74f9ca8af5fe4d9c09e7 "2025-06-30"
[pr10]: https://github.com/jmacd/watertown/pull/10
