# 0045 - Joining time series

**Implemented** · First record: 2025-11-13 (UTC)

[`0b35178b`][0b35178b] introduced the join factory and [`36798b45`][36798b45] exercised it. Later, [`fb635d25`][fb635d25] and [`a069e67e`][a069e67e] handled empty matches and repeated registration. See [the current join contract](../../../crates/provider/src/factory/timeseries_join/documentation.md).

## Original documents

| Document | Earliest revision | Merged into main |
|---|---|---|
| [timeseries-join-factory.md](timeseries-join-factory.md) | [2025-11-13 · `0b35178b`](https://github.com/jmacd/watertown/blob/0b35178b5d647f35588ccf9be5f543f6bacd7664/docs/timeseries-join-factory.md) | [jmacd/watertown#15][pr15] on 2025-12-19 |
| [timeseries-join-implementation.md](timeseries-join-implementation.md) | [2025-12-06 · `2ae64d56`](https://github.com/jmacd/watertown/blob/2ae64d56fe349ab766a181e9635771b0454f6d06/docs/timeseries-join-implementation.md) | [jmacd/watertown#15][pr15] on 2025-12-19 |

Related: [0047 Missing columns in time-series pivots](../0047-pivot-null-padding/README.md)

Previous: [0044 First backup and replica protocol](../0044-first-backup/README.md) · [Planning history](../README.md#pipelines-and-replication) · Next: [0046 The provider crate](../0046-provider-crate/README.md)

[0b35178b]: https://github.com/jmacd/watertown/commit/0b35178b5d647f35588ccf9be5f543f6bacd7664 "2025-11-13"
[36798b45]: https://github.com/jmacd/watertown/commit/36798b45a0f5ef3c84971ab294f2c4869c06d2fa "2025-12-06"
[fb635d25]: https://github.com/jmacd/watertown/commit/fb635d2515eac32646a5c404c5dbce716ff23316 "2026-06-13"
[a069e67e]: https://github.com/jmacd/watertown/commit/a069e67e9c64b22c51cf41e2d8b59b8c50038321 "2026-06-13"
[pr15]: https://github.com/jmacd/watertown/pull/15
