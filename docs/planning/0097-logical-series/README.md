# 0097 - Logical series identity and packs

**Implemented** · First record: 2026-08-16 (UTC)

[`58fd3cf3`][58fd3cf3] addressed atomic graft replication. [`8f3e232d`][8f3e232d] separated the identity of ordered logical leaves from their physical packs. This carried [cross-pond imports](../0063-cross-pond-import/README.md) into a new storage format and changed what a [recovery capsule](../0098-recovery-capsules/README.md) must preserve.

## Original documents

| Document | Earliest revision | Merged into main |
|---|---|---|
| [logical-series-identity-design.md](logical-series-identity-design.md) | [2026-08-16 · `cfb79fa0`](https://github.com/jmacd/watertown/blob/cfb79fa01302fcac85eadaaca3c5de742557072c/docs/logical-series-identity-design.md) | [jmacd/watertown#145][pr145] on 2026-08-16 |

Related: [0084 Incremental content trees and unified storage](../0084-incremental-content-tree/README.md) · [0100 Low-cost publication and recovery](../0100-low-cost-publication/README.md) · [0109 Incremental pack maintenance](../0109-selfmon-incremental-packing/README.md) · [0112 Ordered appends](../0112-ordered-appends/README.md)

Previous: [0096 Named storage profiles](../0096-storage-profiles/README.md) · [Planning history](../README.md#cost-recovery-and-operations) · Next: [0098 Portable recovery capsules](../0098-recovery-capsules/README.md)

[58fd3cf3]: https://github.com/jmacd/watertown/commit/58fd3cf39a6dc5032cd58dc064c51940f5faddf3 "2026-08-16"
[8f3e232d]: https://github.com/jmacd/watertown/commit/8f3e232dff46e76bf894dab7ba6102f9dc966172 "2026-08-29"
[pr145]: https://github.com/jmacd/watertown/pull/145
