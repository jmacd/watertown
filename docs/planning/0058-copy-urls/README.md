# 0058 - URL-based copy

**Partial** · First record: 2026-02-14 (UTC)

The [copy command](../../../crates/cmd/src/commands/copy.rs) accepts host URLs and type modifiers. This replaced a separate entry-type flag. The proposal explicitly cancelled the host-authority phase; the plan is not a complete description of today's parser.

## Original documents

| Document | Earliest revision | Merged into main |
|---|---|---|
| [copy-url-design.md](copy-url-design.md) | [2026-02-14 · `43b16be2`](https://github.com/jmacd/watertown/blob/43b16be2be672ff1dd529f4029ae1d9a339472f4/docs/copy-url-design.md) | [jmacd/watertown#51][pr51] on 2026-02-15 |

Related: [0006 The first CLI cleanup](../0006-cli-cleanup/README.md) · [0011 Arrow batches and streaming Parquet](../0011-arrow-parquet/README.md) · [0055 CLI usability experiments](../0055-cli-usability/README.md) · [0060 Host files and factory overlays](../0060-hostmount/README.md)

Previous: [0057 HydroVu archive and resume](../0057-hydrovu-archive/README.md) · [Planning history](../README.md#from-experiments-to-sites) · Next: [0059 Lazy chart loading](../0059-lazy-charts/README.md)

[pr51]: https://github.com/jmacd/watertown/pull/51
