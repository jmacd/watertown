# 0077 - Remote redesign and operator cutover

**Implemented with deferrals** · First record: 2026-05-06 (UTC)

The handoffs are checkpoints in one D1-D9 plan. The old factory went away in [`e62083d8`][e62083d8]; first-pull mounts ([`7e763a42`][7e763a42]) and restored integration coverage exposed the large-file issue fixed in [`d5bf4b68`][d5bf4b68]. [`8a7b9de4`][8a7b9de4] and [`2df6ea7d`][2df6ea7d] document the operator cutover and compaction. The design records remaining items separately. [Content addressing](../0081-content-addressing/README.md) changed the representation again.

## Original documents

| Document | Earliest revision | Merged into main |
|---|---|---|
| [remote-redesign.md](remote-redesign.md) | [2026-05-06 · `c2b8cc68`](https://github.com/jmacd/watertown/blob/c2b8cc6826f92a74d572f88b27516a600c355db6/docs/remote-redesign.md) | [jmacd/watertown#80][pr80] on 2026-06-10 |
| [d4-resumption.md](d4-resumption.md) | [2026-05-24 · `abf0d5c0`](https://github.com/jmacd/watertown/blob/abf0d5c03e0714a5b76c083ab6ae60931945e284/docs/d4-resumption.md) | [jmacd/watertown#80][pr80] on 2026-06-10 |
| [d5-resume.md](d5-resume.md) | [2026-05-25 · `1137d81d`](https://github.com/jmacd/watertown/blob/1137d81d13f8a6f22d072124f0d5cfea4824d208/docs/d5-resume.md) | [jmacd/watertown#80][pr80] on 2026-06-10 |
| [d5.7-resume.md](d5.7-resume.md) | [2026-05-25 · `a1367d90`](https://github.com/jmacd/watertown/blob/a1367d90ac7b755424ecdb97012c2e137d0b3e7a/docs/d5.7-resume.md) | [jmacd/watertown#80][pr80] on 2026-06-10 |
| [d5.8-resume.md](d5.8-resume.md) | [2026-06-02 · `7e6b1a7b`](https://github.com/jmacd/watertown/blob/7e6b1a7ba2921aad4bcd626377691b602322f461/docs/d5.8-resume.md) | [jmacd/watertown#80][pr80] on 2026-06-10 |

Related: [0043 Control-table lifecycle](../0043-control-table/README.md) · [0062 Partition-cloning CLI](../0062-partition-cloning/README.md) · [0063 Cross-pond imports](../0063-cross-pond-import/README.md) · [0072 The first operator interface](../0072-operator-interface/README.md) · [0075 Redesigning the cost of sync](../0075-sync-cost/README.md) · [0100 Low-cost publication and recovery](../0100-low-cost-publication/README.md)

Previous: [0076 Remote sync sandbox](../0076-sync-sandbox/README.md) · [Planning history](../README.md#the-remote-rewrite) · Next: [0078 Incremental rollups](../0078-incremental-rollups/README.md)

[e62083d8]: https://github.com/jmacd/watertown/commit/e62083d8462c537de2404c8bc029423d65ef2a5e "2026-05-25"
[7e763a42]: https://github.com/jmacd/watertown/commit/7e763a42fc7ba872b822255819e627974840392f "2026-06-01"
[d5bf4b68]: https://github.com/jmacd/watertown/commit/d5bf4b68f399b6305b25b7cd175d7d6ea2a5f550 "2026-06-04"
[8a7b9de4]: https://github.com/jmacd/watertown/commit/8a7b9de486c084cfef198d456c8c40b69a37ff9e "2026-06-06"
[2df6ea7d]: https://github.com/jmacd/watertown/commit/2df6ea7d256504f4785c01bd5079bd2c5cf5a3d1 "2026-06-06"
[pr80]: https://github.com/jmacd/watertown/pull/80
