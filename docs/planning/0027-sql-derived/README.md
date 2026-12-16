# 0027 - SQL-derived tables and series

**Implemented** · First record: 2025-09-02 (UTC)

[`d75eff3d`][d75eff3d] split table and series outputs. Chaining required dynamic inputs to be queryable too; [`bef7eaf1`][bef7eaf1] exercised column assembly and [`b6c9de65`][b6c9de65] later moved the implementation into the [provider crate](../0046-provider-crate/README.md).

## Original documents

| Document | Earliest revision | Merged into main |
|---|---|---|
| [sql-derived-design.md](sql-derived-design.md) | [2025-09-02 · `dd13ec4a`](https://github.com/jmacd/watertown/blob/dd13ec4aae86fc466aecb20512f6963f65a9c812/crates/docs/sql-derived-design.md) | [jmacd/watertown#11][pr11] on 2025-09-15 |
| [sql-derived-chaining-problem.md](sql-derived-chaining-problem.md) | [2025-09-14 · `885880fe`](https://github.com/jmacd/watertown/blob/885880fe2b3d4b5edb28a068a1bf15ae9d63256a/crates/docs/sql-derived-chaining-problem.md) | [jmacd/watertown#11][pr11] on 2025-09-15 |

Related: [0020 Dynamic files](../0020-dynamic-files/README.md) · [0033 Time-bucketed reductions](../0033-temporal-reduce/README.md)

Previous: [0026 Duplication review and guidance](../0026-duplication-review/README.md) · [Planning history](../README.md#queries-and-transactions) · Next: [0028 Inspecting transactions with show](../0028-show-transactions/README.md)

[d75eff3d]: https://github.com/jmacd/watertown/commit/d75eff3de6b832d3de83b1411ce158e153d5e054 "2025-09-02"
[bef7eaf1]: https://github.com/jmacd/watertown/commit/bef7eaf1e213a02d2a141025ebb0edbf23b8e063 "2025-09-16"
[b6c9de65]: https://github.com/jmacd/watertown/commit/b6c9de657d4af8cc9f7daf34ef0ec560e3e87306 "2025-12-10"
[pr11]: https://github.com/jmacd/watertown/pull/11
