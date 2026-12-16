# 0043 - Control-table lifecycle

**Implemented, later revised** · First record: 2025-10-19 (UTC)

[`6028511f`][6028511f] added control-table and CLI work, followed by [`91fcb440`][91fcb440] and [`c310004a`][c310004a]. The November proposal raised pond isolation and initialization questions. The later [remote redesign](../0077-remote-redesign/README.md) replaced the implementation with [`85eba5c4`][85eba5c4] and per-pond partitioning.

## Original documents

| Document | Earliest revision | Merged into main |
|---|---|---|
| [control-table-redesign.md](control-table-redesign.md) | [2025-10-19 · `6028511f`](https://github.com/jmacd/watertown/blob/6028511fa860574c82e429463ccedc195ce8c453/docs/control-table-redesign.md) | [jmacd/watertown#14][pr14] on 2025-11-12 |
| [steward-pond-control.md](steward-pond-control.md) | [2025-10-19 · `6028511f`](https://github.com/jmacd/watertown/blob/6028511fa860574c82e429463ccedc195ce8c453/docs/steward-pond-control.md) | [jmacd/watertown#14][pr14] on 2025-11-12 |
| [control-table-refactoring-plan.md](control-table-refactoring-plan.md) | [2025-11-06 · `89a60040`](https://github.com/jmacd/watertown/blob/89a6004056db6927ed3384e353ee7dfcaeef505c/docs/control-table-refactoring-plan.md) | [jmacd/watertown#14][pr14] on 2025-11-12 |

Related: [0009 Allocating transaction numbers](../0009-transaction-allocation/README.md) · [0028 Inspecting transactions with show](../0028-show-transactions/README.md) · [0041 Transaction sequences and Delta versions](../0041-transaction-versions/README.md)

Previous: [0042 Executable factories and post-commit work](../0042-executable-factories/README.md) · [Planning history](../README.md#pipelines-and-replication) · Next: [0044 First backup and replica protocol](../0044-first-backup/README.md)

[6028511f]: https://github.com/jmacd/watertown/commit/6028511fa860574c82e429463ccedc195ce8c453 "2025-10-19"
[91fcb440]: https://github.com/jmacd/watertown/commit/91fcb4405658b9297b6cd97f97a1b2fbfd2845af "2025-10-19"
[c310004a]: https://github.com/jmacd/watertown/commit/c310004ac31e8e424749599aef25ca0f4386c688 "2025-10-19"
[85eba5c4]: https://github.com/jmacd/watertown/commit/85eba5c4968489edf47f5144422054d90db4c1c2 "2026-05-24"
[pr14]: https://github.com/jmacd/watertown/pull/14
