# 0055 - CLI usability experiments

**Partial** · First record: 2026-02-03 (UTC)

The first [CLI reference](../inventory.md#cli-compatibility-index) and experiments appeared together. `pond cat --sql` survives with `--query` as an alias, and `copy` documents the host prefix in [the command definitions](../../../crates/cmd/src/cli.rs). The proposed root-list diagnostic needs separate confirmation.

## Original documents

| Document | Earliest revision | Merged into main |
|---|---|---|
| [cli-improvements.md](cli-improvements.md) | [2026-02-03 · `9775becb`](https://github.com/jmacd/watertown/blob/9775becb2c9a22d4d19aa05c67dce7aa822d6f01/docs/cli-improvements.md) | [jmacd/watertown#46][pr46] on 2026-02-04 |

Related: [0035 Parallel test isolation](../0035-test-isolation/README.md) · [0058 URL-based copy](../0058-copy-urls/README.md)

Previous: [0054 Streaming integrity with Bao](../0054-bao-integrity/README.md) · [Planning history](../README.md#from-experiments-to-sites) · Next: [0056 Sitegen and the Caspar site](../0056-sitegen/README.md)

[pr46]: https://github.com/jmacd/watertown/pull/46
