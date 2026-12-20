# 0092 - Scriptable pond analysis

**Partial** · First record: 2026-07-20 (UTC)

The design grew out of pump and leak queries. [The CLI](../../../crates/cmd/src/cli.rs) has CSV output, `--sql` and `--explain`; the proposed multiple named inputs and richer output contract are not established by that surface. The interactive recommendation pointed to [the explorer](../0082-data-explorer/README.md).

## Original documents

| Document | Earliest revision | Merged into main |
|---|---|---|
| [pond-analysis-cli-design.md](pond-analysis-cli-design.md) | [2026-07-20 · `b9804a2c`](https://github.com/jmacd/watertown/blob/b9804a2c3348da8bad70c0da65ce9cfb601ca19e/docs/pond-analysis-cli-design.md) | [jmacd/watertown#117][pr117] on 2026-07-21 |

Related: [0073 Packaging pump analysis](../0073-pump-packaging/README.md) · [0103 Typed incremental queries](../0103-typed-queries/README.md) · [0110 Semantic instrumentation](../0110-semantic-instrumentation/README.md)

Previous: [0091 Previewing a remote pond](../0091-remote-preview/README.md) · [Planning history](../README.md#the-remote-rewrite) · Next: [0093 Selfmon storage investigation](../0093-selfmon-findings/README.md)

[pr117]: https://github.com/jmacd/watertown/pull/117
