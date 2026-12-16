# 0002 - TinyLogFS and persistent directory entries

**Implemented, later revised** · First record: 2025-06-09 (UTC)

The first backend exposed two different problems: confusing a node with its partition, and losing directory state on reopen. See the initial split in [`4fc5268d`][4fc5268d], the backend in [`2eaf2c3f`][2eaf2c3f] and the directory persistence repair in [`698b942b`][698b942b]. The early ID policy gave way to [UUIDs](../0010-node-identity/README.md).

## Original documents

| Document | Earliest revision | Merged into main |
|---|---|---|
| [recent-work-summary.md](recent-work-summary.md) | [2025-06-09 · `4fc5268d`](https://github.com/jmacd/watertown/blob/4fc5268d4cbb020b7e043dc059e365f52c73b699/memory-bank/recent-work-summary.md) | [jmacd/watertown#10][pr10] on 2025-07-27 |
| [synchronization-issue.md](synchronization-issue.md) | [2025-06-09 · `4fc5268d`](https://github.com/jmacd/watertown/blob/4fc5268d4cbb020b7e043dc059e365f52c73b699/memory-bank/synchronization-issue.md) | [jmacd/watertown#10][pr10] on 2025-07-27 |
| [implementation-complete.md](implementation-complete.md) | [2025-06-12 · `2eaf2c3f`](https://github.com/jmacd/watertown/blob/2eaf2c3f6a0a0fe9093721aa5f06370d3c3f04cb/memory-bank/implementation-complete.md) | [jmacd/watertown#10][pr10] on 2025-07-27 |
| [tinyfs-extension-plan.md](tinyfs-extension-plan.md) | [2025-06-16 · `06cef7e3`](https://github.com/jmacd/watertown/blob/06cef7e3ccc531a35a3c974c8d1607155624e99e/memory-bank/tinyfs-extension-plan.md) | [jmacd/watertown#10][pr10] on 2025-07-27 |

Previous: [0001 The rewrite brief](../0001-rewrite-brief/README.md) · [Planning history](../README.md#the-delta-rewrite) · Next: [0003 TinyFS layers and virtual directories](../0003-tinyfs-layers/README.md)

[4fc5268d]: https://github.com/jmacd/watertown/commit/4fc5268d4cbb020b7e043dc059e365f52c73b699 "2025-06-09"
[2eaf2c3f]: https://github.com/jmacd/watertown/commit/2eaf2c3f6a0a0fe9093721aa5f06370d3c3f04cb "2025-06-12"
[698b942b]: https://github.com/jmacd/watertown/commit/698b942bee0040ece0076ad15139d90cf0ca9b86 "2025-06-23"
[pr10]: https://github.com/jmacd/watertown/pull/10
