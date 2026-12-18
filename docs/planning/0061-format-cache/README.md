# 0061 - Format caching for site builds

**Implemented, later revised** · First record: 2026-02-25 (UTC)

A full-site memory analysis motivated caching parsed files in Parquet ([`ddbd20cb`][ddbd20cb], [`0b98cb60`][0b98cb60]). This cache avoids repeated input conversion; [incremental rollups](../0078-incremental-rollups/README.md) target aggregation. [`7beb8f87`][7beb8f87] later corrected duplicate rows after collapse.

## Original documents

| Document | Earliest revision | Merged into main |
|---|---|---|
| [format-cache-design.md](format-cache-design.md) | [2026-02-25 · `ddbd20cb`](https://github.com/jmacd/watertown/blob/ddbd20cb043014af0d6ecc96ae3c54f272aa6fa3/docs/format-cache-design.md) | [jmacd/watertown#53][pr53] on 2026-02-27 |
| [format-cache-implementation.md](format-cache-implementation.md) | [2026-02-25 · `ddbd20cb`](https://github.com/jmacd/watertown/blob/ddbd20cb043014af0d6ecc96ae3c54f272aa6fa3/docs/format-cache-implementation.md) | [jmacd/watertown#53][pr53] on 2026-02-27 |
| [memory-analysis-2026-02-23.md](memory-analysis-2026-02-23.md) | [2026-02-25 · `ddbd20cb`](https://github.com/jmacd/watertown/blob/ddbd20cb043014af0d6ecc96ae3c54f272aa6fa3/docs/memory-analysis-2026-02-23.md) | [jmacd/watertown#53][pr53] on 2026-02-27 |

Related: [0046 The provider crate](../0046-provider-crate/README.md)

Previous: [0060 Host files and factory overlays](../0060-hostmount/README.md) · [Planning history](../README.md#from-experiments-to-sites) · Next: [0062 Partition-cloning CLI](../0062-partition-cloning/README.md)

[ddbd20cb]: https://github.com/jmacd/watertown/commit/ddbd20cb043014af0d6ecc96ae3c54f272aa6fa3 "2026-02-25"
[0b98cb60]: https://github.com/jmacd/watertown/commit/0b98cb6050e8460ec52f17d9744bf3e2ba73a518 "2026-02-27"
[7beb8f87]: https://github.com/jmacd/watertown/commit/7beb8f8788e6986fefaabcfd8e6df9a792a3cb78 "2026-07-26"
[pr53]: https://github.com/jmacd/watertown/pull/53
