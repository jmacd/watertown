# 0048 - Repeated record queries

**Partial** · First record: 2025-11-19 (UTC)

The two reports count different workloads. [`34511601`][34511601] removed a version listing, [`645e8234`][645e8234] added batch loading and [`7fbf1c29`][7fbf1c29] later narrowed metadata reads. Preserve the tracing recipe with these measurements, not as evidence that all proposed optimizations shipped.

The tracing quick start cites `performance-tracing.md`, which was not found in the repository history. See [the tracing implementation at the time](https://github.com/jmacd/watertown/blob/7f944774/crates/utilities/src/perf_trace.rs).

## Original documents

| Document | Earliest revision | Merged into main |
|---|---|---|
| [query-records-optimization.md](query-records-optimization.md) | [2025-11-19 · `5bff5cff`](https://github.com/jmacd/watertown/blob/5bff5cffac94a0260a073efd2afbac24637bb00e/docs/query-records-optimization.md) | [jmacd/watertown#15][pr15] on 2025-12-19 |
| [query-repetition-analysis-session.md](query-repetition-analysis-session.md) | [2025-11-19 · `5bff5cff`](https://github.com/jmacd/watertown/blob/5bff5cffac94a0260a073efd2afbac24637bb00e/docs/query-repetition-analysis-session.md) | [jmacd/watertown#15][pr15] on 2025-12-19 |
| [perf-trace-quickstart.md](perf-trace-quickstart.md) | [2025-11-21 · `adf47db1`](https://github.com/jmacd/watertown/blob/adf47db1ac490b38c7749b982270b72fd98b165a/docs/perf-trace-quickstart.md) | [jmacd/watertown#15][pr15] on 2025-12-19 |
| [query-optimization-opportunities.md](query-optimization-opportunities.md) | [2025-12-02 · `aae78374`](https://github.com/jmacd/watertown/blob/aae78374adaa8cdcc615caa3f924efe6750d6236/docs/query-optimization-opportunities.md) | [jmacd/watertown#15][pr15] on 2025-12-19 |

Related: [0032 Partition-aware metadata lookup](../0032-partition-pruning/README.md) · [0038 Measuring derived-query cost](../0038-query-cost/README.md) · [0112 Ordered appends](../0112-ordered-appends/README.md)

Previous: [0047 Missing columns in time-series pivots](../0047-pivot-null-padding/README.md) · [Planning history](../README.md#pipelines-and-replication) · Next: [0049 Directory snapshots and pending state](../0049-directory-snapshots/README.md)

[34511601]: https://github.com/jmacd/watertown/commit/34511601ca5196e97194870d3b8cb47e3114415b "2025-11-21"
[645e8234]: https://github.com/jmacd/watertown/commit/645e8234c4e8155e7639b7bb77f719742571c6f3 "2025-11-27"
[7fbf1c29]: https://github.com/jmacd/watertown/commit/7fbf1c290363d94363d82047816f6386365922c8 "2026-11-13"
[pr15]: https://github.com/jmacd/watertown/pull/15
