# 0078 - Incremental rollups

**Implemented, then superseded in part** · First record: 2026-06-17 (UTC)

The design still says "not yet implemented", but [`672ed930`][672ed930] wired the cache and [`a0d7a2d2`][a0d7a2d2] added sequentiality checks and rebuild. [Sealing](../0089-sealed-rollups/README.md) refined it; [the second storage design](../0094-rollup-storage/README.md) kept aggregate state and replaced per-version storage.

## Original documents

| Document | Earliest revision | Merged into main |
|---|---|---|
| [incremental-timeseries-rollup.md](incremental-timeseries-rollup.md) | [2026-06-17 · `e0fd9328`](https://github.com/jmacd/watertown/blob/e0fd9328fa02d123b4f2b723409d3f2af52bce74/docs/incremental-timeseries-rollup.md) | [jmacd/watertown#85][pr85] on 2026-06-19 |
| [incremental-rollup-implementation.md](incremental-rollup-implementation.md) | [2026-06-20 · `21aa5347`](https://github.com/jmacd/watertown/blob/21aa5347c8774897271278fd832791d6b0dca11f/docs/incremental-rollup-implementation.md) | [jmacd/watertown#87][pr87] on 2026-06-21 |

Related: [0033 Time-bucketed reductions](../0033-temporal-reduce/README.md) · [0061 Format caching for site builds](../0061-format-cache/README.md)

Previous: [0077 Remote redesign and operator cutover](../0077-remote-redesign/README.md) · [Planning history](../README.md#the-remote-rewrite) · Next: [0079 Duckpond logo](../0079-duckpond-logo/README.md)

[672ed930]: https://github.com/jmacd/watertown/commit/672ed93045f778650450171a78cf573a2a437260 "2026-06-20"
[a0d7a2d2]: https://github.com/jmacd/watertown/commit/a0d7a2d28b4bafe94931ef2a29dc4e91edf0934d "2026-06-20"
[pr85]: https://github.com/jmacd/watertown/pull/85
[pr87]: https://github.com/jmacd/watertown/pull/87
