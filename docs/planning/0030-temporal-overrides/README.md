# 0030 - Time overlap detection and manual bounds

**Superseded** · First record: 2025-09-07 (UTC)

[`e15cae8d`][e15cae8d] and [`9a8b438f`][9a8b438f] show the override and overlap work. [`e404217a`][e404217a] explicitly removed the manual bounds feature; [`3bdb08ec`][3bdb08ec] recorded and replicated event-time metadata instead. This was a shipped mechanism subsequently withdrawn, not an unimplemented draft.

## Original documents

| Document | Earliest revision | Merged into main |
|---|---|---|
| [temporal-overlap-detection.md](temporal-overlap-detection.md) | [2025-09-07 · `97b5312c`](https://github.com/jmacd/watertown/blob/97b5312c66371f8a65149ea6ee57d39d571bce0d/crates/docs/temporal-overlap-detection.md) | [jmacd/watertown#11][pr11] on 2025-09-15 |
| [temporal-filter-debug.md](temporal-filter-debug.md) | [2025-09-12 · `8e45301c`](https://github.com/jmacd/watertown/blob/8e45301c7276edd80d9e923cbad857b5b5c2c889/crates/docs/temporal-filter-debug.md) | [jmacd/watertown#11][pr11] on 2025-09-15 |

Related: [0032 Partition-aware metadata lookup](../0032-partition-pruning/README.md) · [0112 Series metadata and deployment windows](../0112-ordered-appends/metadata-and-deployment-windows.md)

Previous: [0029 File and table duality](../0029-file-table-duality/README.md) · [Planning history](../README.md#queries-and-transactions) · Next: [0031 September development and debugging notes](../0031-development-notes-sep-2025/README.md)

[e15cae8d]: https://github.com/jmacd/watertown/commit/e15cae8d49df055e51f6fd0e7095c44caef55825 "2025-09-10"
[9a8b438f]: https://github.com/jmacd/watertown/commit/9a8b438f69f867752a9d2cd765a7b0e67c938bfe "2025-09-14"
[e404217a]: https://github.com/jmacd/watertown/commit/e404217a6a61d3b10f71da6dbe8cede73c4aed67 "2026-08-01"
[3bdb08ec]: https://github.com/jmacd/watertown/commit/3bdb08ecfb0aec6d3228f7d1595f0b3e8d2b6687 "2026-08-02"
[pr11]: https://github.com/jmacd/watertown/pull/11
