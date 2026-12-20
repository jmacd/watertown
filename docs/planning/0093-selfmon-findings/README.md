# 0093 - Selfmon storage investigation

**Partial** · First record: 2026-07-27 (UTC)

The July field findings produced reclamation work ([`d0764d01`][d0764d01]), a read-duplication fix ([`7beb8f87`][7beb8f87]) and the [rollup storage redesign](../0094-rollup-storage/README.md). Further work on repeated reads landed in [`03a1d7fe`][03a1d7fe] and [`3cf700cb`][3cf700cb]. Those changes do not prove that every listed gap closed or that a one-minute schedule became sustainable.

## Original documents

| Document | Earliest revision | Merged into main |
|---|---|---|
| [SELFMON-FINDINGS.md](SELFMON-FINDINGS.md) | [2026-07-27 · `8e0cabe2`](https://github.com/jmacd/watertown/blob/8e0cabe2b6edb72e8095308ac25655336604ad3d/SELFMON-FINDINGS.md) | [jmacd/watertown#122][pr122] on 2026-07-27 |

Related: [0088 Selfmon as a workload](../0088-selfmon/README.md) · [0090 Journal status with bounded reads](../0090-journal-status/README.md) · [0109 Incremental pack maintenance](../0109-selfmon-incremental-packing/README.md) · [0110 Semantic instrumentation](../0110-semantic-instrumentation/README.md)

Previous: [0092 Scriptable pond analysis](../0092-analysis-cli/README.md) · [Planning history](../README.md#the-remote-rewrite) · Next: [0094 Rollup storage redesign](../0094-rollup-storage/README.md)

[d0764d01]: https://github.com/jmacd/watertown/commit/d0764d014ddf662961baf5194371591e12b20985 "2026-07-26"
[7beb8f87]: https://github.com/jmacd/watertown/commit/7beb8f8788e6986fefaabcfd8e6df9a792a3cb78 "2026-07-26"
[03a1d7fe]: https://github.com/jmacd/watertown/commit/03a1d7fec4eb9d5153d8de677b8f97fe961ac2c4 "2026-11-19"
[3cf700cb]: https://github.com/jmacd/watertown/commit/3cf700cba789fe273421549e23e7e83449a6a515 "2026-11-24"
[pr122]: https://github.com/jmacd/watertown/pull/122
