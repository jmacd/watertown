# 0037 - Partitioned export and templates

**Implemented, later revised** · First record: 2025-09-19 (UTC)

SQL export developed into a multi-stage pipeline ([`035abc38`][035abc38], [`8207f417`][8207f417]). Duplicate partitions and missing timestamps prompted [`bf489734`][bf489734] and [`cba29247`][cba29247]. The template retrospective was written at retirement, not inception: [Sitegen](../0056-sitegen/README.md) took over page rendering while Parquet export survived.

## Original documents

| Document | Earliest revision | Merged into main |
|---|---|---|
| [pond-export-sql-copy-plan.md](pond-export-sql-copy-plan.md) | [2025-09-19 · `6152d0dc`](https://github.com/jmacd/watertown/blob/6152d0dcdc3a123323138142a76bdb429a9f8ea5/crates/docs/pond-export-implementation-plan.md) | [jmacd/watertown#12][pr12] on 2025-09-27 |
| [pond-export-multi-stage-plan.md](pond-export-multi-stage-plan.md) | [2025-09-19 · `0b049e47`](https://github.com/jmacd/watertown/blob/0b049e47225d163909bb8bf71b539144d101bdf8/crates/docs/pond-export-multi-stage-plan.md) | [jmacd/watertown#12][pr12] on 2025-09-27 |
| [export-duplication-analysis.md](export-duplication-analysis.md) | [2025-09-23 · `ee3248db`](https://github.com/jmacd/watertown/blob/ee3248dba9be1d4a4137392aaf0a6d4252612ff0/crates/docs/export-duplication-analysis.md) | [jmacd/watertown#12][pr12] on 2025-09-27 |
| [export-debug-progress-summary.md](export-debug-progress-summary.md) | [2025-09-24 · `3ad24c6d`](https://github.com/jmacd/watertown/blob/3ad24c6d0fce1adf3a8ff069ac6b4f639d1407a7/crates/docs/export-debug-progress-summary.md) | [jmacd/watertown#12][pr12] on 2025-09-27 |
| [export-timestamp-regression-analysis.md](export-timestamp-regression-analysis.md) | [2025-10-03 · `20fce11f`](https://github.com/jmacd/watertown/blob/20fce11f45c85b00d24cb2f28fbcfec157dd0419/docs/export-timestamp-regression-analysis.md) | [jmacd/watertown#13][pr13] on 2025-10-03 |
| [template-variables-and-factory.md](template-variables-and-factory.md) | [2026-02-20 · `632557d5`](https://github.com/jmacd/watertown/blob/632557d5bee6114b054421a4e9ca3556a5d882d3/docs/archive/template-variables-and-factory.md) | [jmacd/watertown#52][pr52] on 2026-02-22 |

Related: [0040 Non-null series timestamps](../0040-series-timestamps/README.md)

Previous: [0036 A single file identity](../0036-file-identity/README.md) · [Planning history](../README.md#queries-and-transactions) · Next: [0038 Measuring derived-query cost](../0038-query-cost/README.md)

[035abc38]: https://github.com/jmacd/watertown/commit/035abc389916cb6a1a50c99173ca81c7396693d4 "2025-09-19"
[8207f417]: https://github.com/jmacd/watertown/commit/8207f417b1da3ac759427057c07c433cb4e15297 "2025-09-27"
[bf489734]: https://github.com/jmacd/watertown/commit/bf489734d2664db61d8bc9a090fd3d116ce82cd5 "2025-09-24"
[cba29247]: https://github.com/jmacd/watertown/commit/cba292478f6c0d7f07d3839c9f0c465b9e1724b3 "2025-10-03"
[pr12]: https://github.com/jmacd/watertown/pull/12
[pr13]: https://github.com/jmacd/watertown/pull/13
[pr52]: https://github.com/jmacd/watertown/pull/52
