# 0090 - Journal status with bounded reads

**Implemented** · First record: 2026-07-16 (UTC)

The "unimplemented" label predates event-time pruning ([`9ce877ff`][9ce877ff]), the per-unit summary ([`ac0b3d4d`][ac0b3d4d]) and cache pruning ([`9cd34ffd`][9cd34ffd]). Later performance work narrowed enrichment ([`7fff9d93`][7fff9d93]) and discovery ([`692b9c4e`][692b9c4e]).

## Original documents

| Document | Earliest revision | Merged into main |
|---|---|---|
| [journal-status-bounded-memory-design.md](journal-status-bounded-memory-design.md) | [2026-07-16 · `68f7bbe8`](https://github.com/jmacd/watertown/blob/68f7bbe841a2dabe1271b663f13dad79726f5176/docs/journal-status-bounded-memory-design.md) | [jmacd/watertown#115][pr115] on 2026-07-16 |

Related: [0069 Log viewer](../0069-log-viewer/README.md) · [0070 Delta history and the journal memory experiment](../0070-journal-memory/README.md) · [0088 Selfmon as a workload](../0088-selfmon/README.md) · [0093 Selfmon storage investigation](../0093-selfmon-findings/README.md) · [0112 Incremental alert state](../0112-ordered-appends/README.md#compare-two-uses-of-the-same-prefix)

Previous: [0089 Sealed runs and the hot window](../0089-sealed-rollups/README.md) · [Planning history](../README.md#the-remote-rewrite) · Next: [0091 Previewing a remote pond](../0091-remote-preview/README.md)

[9ce877ff]: https://github.com/jmacd/watertown/commit/9ce877ff4c5d15044c7c770944bfd3f68ca1adfd "2026-07-16"
[ac0b3d4d]: https://github.com/jmacd/watertown/commit/ac0b3d4d26e1bf97c12e5f5e2186d81c1702e561 "2026-07-16"
[9cd34ffd]: https://github.com/jmacd/watertown/commit/9cd34ffda6fe81a8e57275197e19cd1169278bc0 "2026-07-16"
[7fff9d93]: https://github.com/jmacd/watertown/commit/7fff9d93a10368ce74abfa67f1592763ea1cbbaf "2026-10-07"
[692b9c4e]: https://github.com/jmacd/watertown/commit/692b9c4ea38f0b5762c1dbe715a3a9b3a909e24c "2026-10-08"
[pr115]: https://github.com/jmacd/watertown/pull/115
