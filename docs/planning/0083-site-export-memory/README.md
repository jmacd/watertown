# 0083 - Site export memory

**Partial** · First record: 2026-07-02 (UTC)

The profile predates incremental export in [`f83d061d`][f83d061d]. A full-rewrite regression required [`7ef4a037`][7ef4a037]; [`409e4fdb`][409e4fdb] later limited peak memory by chunking writers. Those fixes do not show that every downstream analysis became incremental, or that a five-minute full build would be cheap.

## Original documents

| Document | Earliest revision | Merged into main |
|---|---|---|
| [sitegen-export-memory.md](sitegen-export-memory.md) | [2026-07-02 · `9c98b832`](https://github.com/jmacd/watertown/blob/9c98b832c8dee3b6ea4b140b9f3f7f1e9eb0c1a1/docs/sitegen-export-memory.md) | [jmacd/watertown#97][pr97] on 2026-07-02 |

Related: [0080 End-to-end data path costs](../0080-data-path-costs/README.md) · [0108 Five-minute water monitoring](../0108-five-minute-water-monitoring/README.md)

Previous: [0082 The browser data explorer](../0082-data-explorer/README.md) · [Planning history](../README.md#the-remote-rewrite) · Next: [0084 Incremental content trees and unified storage](../0084-incremental-content-tree/README.md)

[f83d061d]: https://github.com/jmacd/watertown/commit/f83d061d8027e65f84263a17ef6d559c960cdc72 "2026-07-07"
[7ef4a037]: https://github.com/jmacd/watertown/commit/7ef4a037afdcc6939ea7576ba683bc74a002afe8 "2026-07-08"
[409e4fdb]: https://github.com/jmacd/watertown/commit/409e4fdb92a8be38b509e160fce90e8e8e5b5118 "2026-08-03"
[pr97]: https://github.com/jmacd/watertown/pull/97
