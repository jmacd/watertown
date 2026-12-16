# 0029 - File and table duality

**Implemented, later revised** · First record: 2025-09-05 (UTC)

[`8966a307`][8966a307] changed file-table integration while the redundant providers were being removed. [`139bb586`][139bb586] later moved the query provider down a layer. Compare [table providers](../0018-table-providers/README.md) and [the provider crate](../0046-provider-crate/README.md).

## Original documents

| Document | Earliest revision | Merged into main |
|---|---|---|
| [tinyfs-datafusion-integration.md](tinyfs-datafusion-integration.md) | [2025-09-05 · `f6ca184e`](https://github.com/jmacd/watertown/blob/f6ca184e38667b60f63a606ad45bf3546955b59f/crates/docs/tinyfs-datafusion-integration.md) | [jmacd/watertown#11][pr11] on 2025-09-15 |

Previous: [0028 Inspecting transactions with show](../0028-show-transactions/README.md) · [Planning history](../README.md#queries-and-transactions) · Next: [0030 Time overlap detection and manual bounds](../0030-temporal-overrides/README.md)

[8966a307]: https://github.com/jmacd/watertown/commit/8966a307e583113973ba7b23ddd9d98c1a4b9383 "2025-09-13"
[139bb586]: https://github.com/jmacd/watertown/commit/139bb58606cce64f01dc0f9cfaeabcc3f9739ccb "2025-12-08"
[pr11]: https://github.com/jmacd/watertown/pull/11
