# 0099 - Reusable sessions for multiple operations

**Proposed** · First record: 2026-09-08 (UTC)

The design calls for one open pond across a sequence of factory runs and, separately, explicit groups of writes. [`3cf700cb`][3cf700cb] added timing and reduced repeated work, but [the run command](../../../crates/cmd/src/commands/run.rs) still opens a pond for an invocation. That is different from reusing a DataFusion session within one command.

## Original documents

| Document | Earliest revision | Merged into main |
|---|---|---|
| [session-reuse-design.md](session-reuse-design.md) | [2026-09-08 · `32e14977`](https://github.com/jmacd/watertown/blob/32e149770149992e20565dd0847193f2eae45367/docs/session-reuse-design.md) | [jmacd/watertown#161][pr161] on 2026-09-11 |

Related: [0005 Reusing Delta table state](../0005-delta-table-reuse/README.md) · [0088 Selfmon as a workload](../0088-selfmon/README.md)

Previous: [0098 Portable recovery capsules](../0098-recovery-capsules/README.md) · [Planning history](../README.md#cost-recovery-and-operations) · Next: [0100 Low-cost publication and recovery](../0100-low-cost-publication/README.md)

[3cf700cb]: https://github.com/jmacd/watertown/commit/3cf700cba789fe273421549e23e7e83449a6a515 "2026-11-24"
[pr161]: https://github.com/jmacd/watertown/pull/161
