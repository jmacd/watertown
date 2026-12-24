# 0106 - First-party site analytics

**Implemented with a change of design** · First record: 2026-11-02 (UTC)

A dedicated collector ([`e03f2fe0`][e03f2fe0]) and custom rollups ([`41e726ac`][41e726ac]) gave way to Caddy beacons and ordinary pond queries ([`6f1fcb34`][6f1fcb34]). The [staging](https://github.com/jmacd/caspar.water/commit/0171370) and [cloud](https://github.com/jmacd/caspar.water/commit/107ceaa) configurations followed. [`ce28f06d`][ce28f06d] corrected how daily totals were displayed. See the earlier [web log design](../0067-weblog-ingest/README.md).

**2026-12-23 UTC.** The last Noyo staging view aged out of the 30-day window at 00:00 UTC on December 22. The empty export failed every subsequent run. [Sitegen's opt-in empty export](https://github.com/jmacd/watertown/commit/bfe594e816435ba71c49f4aea9eee5b6c6541e01) and the [activity report configuration](https://github.com/jmacd/caspar.water/commit/d77e7f5e719c8dbb2fec140a11b41e47d9b21605) are pending release. The reports can show a successful empty query without treating missing inputs or failed queries as zero traffic.

## Original documents

| Document | Earliest revision | Merged into main |
|---|---|---|
| [site-analytics-design.md](site-analytics-design.md) | [2026-11-02 · `11834146`](https://github.com/jmacd/watertown/blob/11834146e767e8be3c734cbe647ecd12d528c97f/docs/site-analytics-design.md) | [jmacd/watertown#221][pr221] on 2026-11-11 |

Related: [0103 Typed incremental queries](../0103-typed-queries/README.md)

Previous: [0105 Building the documentation system](../0105-documentation-system/README.md) · [Planning history](../README.md#cost-recovery-and-operations) · Next: [0107 December 2026 cleanup](../0107-cleanup-dec-2026/README.md)

[e03f2fe0]: https://github.com/jmacd/watertown/commit/e03f2fe0c3e709b13e010860bca408a5893860d5 "2026-11-03"
[41e726ac]: https://github.com/jmacd/watertown/commit/41e726acb25b9ec035c3654fecfda0c6900b59d2 "2026-11-03"
[6f1fcb34]: https://github.com/jmacd/watertown/commit/6f1fcb340d947ff2d35c661b120665deb65184ac "2026-11-07"
[ce28f06d]: https://github.com/jmacd/watertown/commit/ce28f06d4482ca716a7a276537b2872bdb94411a "2026-11-27"
[pr221]: https://github.com/jmacd/watertown/pull/221
