# 0036 - A single file identity

**Partial** · First record: 2025-09-19 (UTC)

The proposal catalogued repeated node and partition plumbing. [`d673ab02`][d673ab02] introduced `FileID`; [TinyFS node definitions](../../../crates/tinyfs/src/node.rs) show what survived. This supports the identity goal, not every proposed builder or helper API.

## Original documents

| Document | Earliest revision | Merged into main |
|---|---|---|
| [api-simplification-analysis.md](api-simplification-analysis.md) | [2025-09-19 · `67db068a`](https://github.com/jmacd/watertown/blob/67db068aec3d9d43105f767b29b14be8cbd38f23/crates/docs/api-simplification-analysis.md) | [jmacd/watertown#12][pr12] on 2025-09-27 |

Related: [0010 Node identity and directory placement](../0010-node-identity/README.md) · [0063 Cross-pond imports](../0063-cross-pond-import/README.md)

Previous: [0035 Parallel test isolation](../0035-test-isolation/README.md) · [Planning history](../README.md#queries-and-transactions) · Next: [0037 Partitioned export and templates](../0037-export-and-templates/README.md)

[d673ab02]: https://github.com/jmacd/watertown/commit/d673ab02e21f60c3e9a0efa5de6b84750aa14d94 "2025-11-25"
[pr12]: https://github.com/jmacd/watertown/pull/12
