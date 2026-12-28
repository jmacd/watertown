# 0103 - Typed incremental queries

**Implemented** · First record: 2026-09-27 (UTC)

[`e5825834`][e5825834] delivered the typed foundation, including the [pivot work](../0047-pivot-null-padding/README.md). Live qualification prompted [`51daac4e`][51daac4e], and further work on sparse inputs and repeated reads followed in [`03a1d7fe`][03a1d7fe]. [`1666047d`][1666047d] folded later Selfmon findings into this record; the October completion date does not date every section.

## Original documents

| Document | Earliest revision | Merged into main |
|---|---|---|
| [timeseries-datafusion-correctness-plan.md](timeseries-datafusion-correctness-plan.md) | [2026-09-27 · `4ce99e90`](https://github.com/jmacd/watertown/blob/4ce99e9099ef12933045a47c9491505c795159c2/docs/timeseries-datafusion-correctness-plan.md) | [jmacd/watertown#173][pr173] on 2026-10-03 |

Related: [0092 Scriptable pond analysis](../0092-analysis-cli/README.md) · [0094 Rollup storage redesign](../0094-rollup-storage/README.md) · [0106 First-party site analytics](../0106-site-analytics/README.md) · [0107 December 2026 cleanup](../0107-cleanup-dec-2026/README.md) · [0112 Ordered appends](../0112-ordered-appends/README.md)

Previous: [0102 Post-commit monitoring](../0102-post-commit-monitoring/README.md) · [Planning history](../README.md#cost-recovery-and-operations) · Next: [0104 External programs as factories](../0104-exec-factory/README.md)

[e5825834]: https://github.com/jmacd/watertown/commit/e58258346d8d85984ca8c1d84b1e03a8685c9b6b "2026-10-03"
[51daac4e]: https://github.com/jmacd/watertown/commit/51daac4ec6461965ee7e5236757d2b375490405e "2026-10-03"
[03a1d7fe]: https://github.com/jmacd/watertown/commit/03a1d7fec4eb9d5153d8de677b8f97fe961ac2c4 "2026-11-19"
[1666047d]: https://github.com/jmacd/watertown/commit/1666047d079788c95d8c13eb3bc422d103fe05e0 "2026-11-17"
[pr173]: https://github.com/jmacd/watertown/pull/173
