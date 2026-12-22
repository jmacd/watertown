# 0088 - Selfmon as a workload

**Record** · First record: 2026-07-15 (UTC)

The long-lived workload predates this design summary: [`e147236e`][e147236e] and [`aa7a3d82`][aa7a3d82] document the earlier debugging and Sitegen work. Selfmon made [rollup](../0089-sealed-rollups/README.md) and [journal](../0090-journal-status/README.md) costs measurable. The [July investigation](../0093-selfmon-findings/README.md) is a distinct follow-up, not another version of the design.

## Original documents

| Document | Earliest revision | Merged into main |
|---|---|---|
| [selfmon-design.md](selfmon-design.md) | [2026-07-15 · `5abf80f2`](https://github.com/jmacd/watertown/blob/5abf80f2b4bae59058e46a2de8304c4d937f3fca/docs/selfmon-design.md) | [jmacd/watertown#114][pr114] on 2026-07-16 |

Related: [0064 Collecting system journals](../0064-journal-ingest/README.md) · [0070 Delta history and the journal memory experiment](../0070-journal-memory/README.md) · [0099 Reusable sessions for multiple operations](../0099-session-reuse/README.md) · [0109 Incremental pack maintenance](../0109-selfmon-incremental-packing/README.md) · [0110 Semantic instrumentation](../0110-semantic-instrumentation/README.md)

Previous: [0087 Selfmon Debian updates](../0087-selfmon-deb/README.md) · [Planning history](../README.md#the-remote-rewrite) · Next: [0089 Sealed runs and the hot window](../0089-sealed-rollups/README.md)

[e147236e]: https://github.com/jmacd/watertown/commit/e147236e6e4cc3dc78d64495c4e6885493bc27e9 "2026-05-01"
[aa7a3d82]: https://github.com/jmacd/watertown/commit/aa7a3d820266370f106a21e7aeeb52135f62bc73 "2026-05-07"
[pr114]: https://github.com/jmacd/watertown/pull/114
