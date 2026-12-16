# 0025 - Steward and the transaction guard

**Implemented** · First record: 2025-08-07 (UTC)

[`715c1b7d`][715c1b7d] introduced the guard; [`2956c04f`][2956c04f] migrated Ship, command and HydroVu callers. [`1b664185`][1b664185] reworked Steward again. This is the predecessor of [post-commit execution](../0042-executable-factories/README.md), not the later remote redesign.

## Original documents

| Document | Earliest revision | Merged into main |
|---|---|---|
| [steward-design.md](steward-design.md) | [2025-08-07 · `649abbec`](https://github.com/jmacd/watertown/blob/649abbec155723db31858b3acaf533ffa3e3bc82/crates/docs/steward-design.md) | [jmacd/watertown#11][pr11] on 2025-09-15 |
| [transaction-guard-implementation-plan.md](transaction-guard-implementation-plan.md) | [2025-08-08 · `a39a1172`](https://github.com/jmacd/watertown/blob/a39a117204a54e498dcb3cbdbb2acb4a35cbc4fc/crates/docs/transaction-guard-implementation-plan.md) | [jmacd/watertown#11][pr11] on 2025-09-15 |
| [legacy-transaction-removal-plan.md](legacy-transaction-removal-plan.md) | [2025-08-12 · `8748cebe`](https://github.com/jmacd/watertown/blob/8748cebe0fdba516186aa76e3ffbd94207eb94f8/crates/docs/legacy-transaction-removal-plan.md) | [jmacd/watertown#11][pr11] on 2025-09-15 |
| [tlogfs-overview.md](tlogfs-overview.md) | [2025-08-31 · `d966286b`](https://github.com/jmacd/watertown/blob/d966286b17ea4e467a8708036d29956ae13a5c7a/crates/docs/tlogfs-overview.md) | [jmacd/watertown#11][pr11] on 2025-09-15 |

Related: [0005 Reusing Delta table state](../0005-delta-table-reuse/README.md) · [0012 Consolidating OpLog and TLogFS](../0012-oplog-tlogfs-merge/README.md) · [0021 The two storage paths](../0021-storage-paths/README.md)

Previous: [0024 The fallback audit](../0024-fallback-audit/README.md) · [Planning history](../README.md#queries-and-transactions) · Next: [0026 Duplication review and guidance](../0026-duplication-review/README.md)

[715c1b7d]: https://github.com/jmacd/watertown/commit/715c1b7d30c783ecc993f4cedba93bf2e0520f24 "2025-08-08"
[2956c04f]: https://github.com/jmacd/watertown/commit/2956c04f4b4ce72196157cc16e818149ea5d44f0 "2025-08-13"
[1b664185]: https://github.com/jmacd/watertown/commit/1b664185ef3754208ff24b95a2a018a3566c1104 "2025-10-13"
[pr11]: https://github.com/jmacd/watertown/pull/11
