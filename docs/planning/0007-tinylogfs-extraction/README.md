# 0007 - Extracting TinyLogFS from OpLog

**Superseded** · First record: 2025-06-29 (UTC)

The dead-code survey and proposal led to query changes in [`a5670411`][a5670411] and a separate TinyLogFS crate in [`6bea8dba`][6bea8dba]. Within weeks the project went the other way: [consolidating the persistence layer](../0012-oplog-tlogfs-merge/README.md).

## Original documents

| Document | Earliest revision | Merged into main |
|---|---|---|
| [oplog_dead_code_analysis.md](oplog_dead_code_analysis.md) | [2025-06-29 · `a5670411`](https://github.com/jmacd/watertown/blob/a5670411e7bd72133b3a0ebbd596f42f7bff4fe8/crates/docs/oplog_dead_code_analysis.md) | [jmacd/watertown#10][pr10] on 2025-07-27 |
| [oplog_restructure_proposal.md](oplog_restructure_proposal.md) | [2025-06-29 · `a5670411`](https://github.com/jmacd/watertown/blob/a5670411e7bd72133b3a0ebbd596f42f7bff4fe8/crates/docs/oplog_restructure_proposal.md) | [jmacd/watertown#10][pr10] on 2025-07-27 |
| [module-restructuring-june29.md](module-restructuring-june29.md) | [2025-06-29 · `6bea8dba`](https://github.com/jmacd/watertown/blob/6bea8dbaac665513c4478946b677191d087f9084/memory-bank/module-restructuring-june29.md) | [jmacd/watertown#10][pr10] on 2025-07-27 |

Previous: [0006 The first CLI cleanup](../0006-cli-cleanup/README.md) · [Planning history](../README.md#the-delta-rewrite) · Next: [0008 Root paths and glob traversal](../0008-glob-traversal/README.md)

[a5670411]: https://github.com/jmacd/watertown/commit/a5670411e7bd72133b3a0ebbd596f42f7bff4fe8 "2025-06-29"
[6bea8dba]: https://github.com/jmacd/watertown/commit/6bea8dbaac665513c4478946b677191d087f9084 "2025-06-29"
[pr10]: https://github.com/jmacd/watertown/pull/10
