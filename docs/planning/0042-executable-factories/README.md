# 0042 - Executable factories and post-commit work

**Implemented** · First record: 2025-10-16 (UTC)

[`907c18d6`][907c18d6] introduced execution support, [`25120f5f`][25120f5f] connected HydroVu, and [`9292415c`][9292415c] began Steward dispatch. [`b487ea3f`][b487ea3f] added subcommands. The queue became the basis for [post-commit monitoring](../0102-post-commit-monitoring/README.md).

## Original documents

| Document | Earliest revision | Merged into main |
|---|---|---|
| [run-config-factory-design.md](run-config-factory-design.md) | [2025-10-16 · `9b4e4421`](https://github.com/jmacd/watertown/blob/9b4e4421cddaa8a57cd3cb3581c794a2ba6064e5/docs/run-config-factory-design.md) | [jmacd/watertown#14][pr14] on 2025-11-12 |
| [steward-run-factory.md](steward-run-factory.md) | [2025-10-19 · `9292415c`](https://github.com/jmacd/watertown/blob/9292415c00feb101493c7d84d48926f49be62354/docs/steward-run-factory.md) | [jmacd/watertown#14][pr14] on 2025-11-12 |
| [factory-subcommands.md](factory-subcommands.md) | [2025-10-26 · `b487ea3f`](https://github.com/jmacd/watertown/blob/b487ea3fd52e182e8d9a60d00eaf8194e305ce8e/docs/factory-subcommands.md) | [jmacd/watertown#14][pr14] on 2025-11-12 |

Related: [0025 Steward and the transaction guard](../0025-transaction-guard/README.md) · [0104 External programs as factories](../0104-exec-factory/README.md) · [0111 Steward pre-commit hooks](../0111-pre-commit-hooks/README.md)

Previous: [0041 Transaction sequences and Delta versions](../0041-transaction-versions/README.md) · [Planning history](../README.md#pipelines-and-replication) · Next: [0043 Control-table lifecycle](../0043-control-table/README.md)

[907c18d6]: https://github.com/jmacd/watertown/commit/907c18d6b6c7902d06f29eb23e6acaa26d802943 "2025-10-17"
[25120f5f]: https://github.com/jmacd/watertown/commit/25120f5f9db1145eec001c998000ad371575e7c2 "2025-10-18"
[9292415c]: https://github.com/jmacd/watertown/commit/9292415c00feb101493c7d84d48926f49be62354 "2025-10-19"
[b487ea3f]: https://github.com/jmacd/watertown/commit/b487ea3fd52e182e8d9a60d00eaf8194e305ce8e "2025-10-26"
[pr14]: https://github.com/jmacd/watertown/pull/14
