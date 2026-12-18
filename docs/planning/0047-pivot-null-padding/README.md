# 0047 - Missing columns in time-series pivots

**Implemented with a different approach** · First record: 2025-11-18 (UTC)

The "dead end" was one approach, not the end of the feature. [`33cc47c1`][33cc47c1] added a null-padding provider, [the transform](../../../crates/provider/src/transform/null_padding.rs) survives, and [`a135b315`][a135b315] later checked pivot behavior under the typed query foundation.

## Original documents

| Document | Earliest revision | Merged into main |
|---|---|---|
| [timeseries-pivot-null-padding-dead-end.md](timeseries-pivot-null-padding-dead-end.md) | [2025-11-18 · `575b8741`](https://github.com/jmacd/watertown/blob/575b8741a20c859243da2fd5a579d8cdcc2b2415/docs/timeseries-pivot-null-padding-dead-end.md) | [jmacd/watertown#15][pr15] on 2025-12-19 |
| [null-padding-integration-status.md](null-padding-integration-status.md) | [2025-11-19 · `12cc96c5`](https://github.com/jmacd/watertown/blob/12cc96c573d5d58ff733621be904ff0fd3af4fa6/docs/null-padding-integration-status.md) | [jmacd/watertown#15][pr15] on 2025-12-19 |

Related: [0045 Joining time series](../0045-timeseries-join/README.md) · [0103 Typed incremental queries](../0103-typed-queries/README.md)

Previous: [0046 The provider crate](../0046-provider-crate/README.md) · [Planning history](../README.md#pipelines-and-replication) · Next: [0048 Repeated record queries](../0048-repeated-record-queries/README.md)

[33cc47c1]: https://github.com/jmacd/watertown/commit/33cc47c1fdf2352dd72dbef4844debf10eca8e03 "2025-11-18"
[a135b315]: https://github.com/jmacd/watertown/commit/a135b31550c1cf55ebe7ae1ff7ba5f3bcb30392a "2026-09-29"
[pr15]: https://github.com/jmacd/watertown/pull/15
