# 0094 - Rollup storage redesign

**Implemented** · First record: 2026-07-27 (UTC)

[Selfmon measurements](../0093-selfmon-findings/README.md) undermined the file-count assumptions behind [the first rollup implementation](../0078-incremental-rollups/README.md). [`a300e048`][a300e048] replaced per-version partials with time-range segments. This is a new effort, not a correction to the first proposal's status line.

## Original documents

| Document | Earliest revision | Merged into main |
|---|---|---|
| [rollup-storage-redesign.md](rollup-storage-redesign.md) | [2026-07-27 · `7e8ef846`](https://github.com/jmacd/watertown/blob/7e8ef8464d4c54db7c1e273f8c8752defc867981/docs/rollup-storage-redesign.md) | [jmacd/watertown#123][pr123] on 2026-07-29 |

Related: [0089 Sealed runs and the hot window](../0089-sealed-rollups/README.md) · [0103 Typed incremental queries](../0103-typed-queries/README.md) · [0112 Ordered appends](../0112-ordered-appends/README.md)

Previous: [0093 Selfmon storage investigation](../0093-selfmon-findings/README.md) · [Planning history](../README.md#the-remote-rewrite) · Next: [0095 Remote resource limits](../0095-rate-limits/README.md)

[a300e048]: https://github.com/jmacd/watertown/commit/a300e048da6001ac0b06935bae714db1cafe133d "2026-07-29"
[pr123]: https://github.com/jmacd/watertown/pull/123
