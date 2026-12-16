# 0089 - Sealed runs and the hot window

**Implemented, later revised** · First record: 2026-07-15 (UTC)

[`09283ff8`][09283ff8] added the lateness watermark and [`e6473e37`][e6473e37] folded coarser resolutions from finer ones. [The later cache redesign](../0094-rollup-storage/README.md) changed the storage unit. [`8f235c8a`][8f235c8a] revisited sparse workloads after the typed query work.

## Original documents

| Document | Earliest revision | Merged into main |
|---|---|---|
| [temporal-reduce-bounded-memory-design.md](temporal-reduce-bounded-memory-design.md) | [2026-07-15 · `5abf80f2`](https://github.com/jmacd/watertown/blob/5abf80f2b4bae59058e46a2de8304c4d937f3fca/docs/temporal-reduce-bounded-memory-design.md) | [jmacd/watertown#114][pr114] on 2026-07-16 |

Related: [0078 Incremental rollups](../0078-incremental-rollups/README.md)

Previous: [0088 Selfmon as a workload](../0088-selfmon/README.md) · [Planning history](../README.md#the-remote-rewrite) · Next: [0090 Journal status with bounded reads](../0090-journal-status/README.md)

[09283ff8]: https://github.com/jmacd/watertown/commit/09283ff856f29edf1244958bbf76a39e9613274e "2026-07-15"
[e6473e37]: https://github.com/jmacd/watertown/commit/e6473e37a497a0a37e6d1f896bc88e79a522238e "2026-07-16"
[8f235c8a]: https://github.com/jmacd/watertown/commit/8f235c8a48c4e18fac3a08634ef39d1f6fe374d5 "2026-11-15"
[pr114]: https://github.com/jmacd/watertown/pull/114
