# 0054 - Streaming integrity with Bao

**Implemented** · First record: 2026-01-03 (UTC)

The transition to BLAKE3 and Bao ([`346e1190`][346e1190], [`05087646`][05087646]) enabled verification without retaining the entire input. See the [validating reader](../../../crates/tinyfs/src/bao_validating_reader.rs) and [incremental outboard](../../../crates/utilities/src/bao_outboard.rs). This fed both large-file storage and rotating-log ingestion.

## Original documents

| Document | Earliest revision | Merged into main |
|---|---|---|
| [blake3-bao-tree-encoding-validation.md](blake3-bao-tree-encoding-validation.md) | [2026-01-03 · `8d4c18b5`](https://github.com/jmacd/watertown/blob/8d4c18b5b9952fa2fcee3edd296ed3703219fd73/docs/blake3-bao-tree-encoding-validation.md) | [jmacd/watertown#45][pr45] on 2026-02-01 |
| [bao-tree-design.md](bao-tree-design.md) | [2026-01-05 · `1dac8286`](https://github.com/jmacd/watertown/blob/1dac8286aa1c297e985f9c62b9b5a1b843cdd349/docs/bao-tree-design.md) | [jmacd/watertown#45][pr45] on 2026-02-01 |

Related: [0052 Chunked local files](../0052-chunked-files/README.md) · [0085 Incremental log prefix verification](../0085-logfile-prefix/README.md)

Previous: [0053 Ingesting rotating logs](../0053-logfile-ingest/README.md) · [Planning history](../README.md#from-experiments-to-sites) · Next: [0055 CLI usability experiments](../0055-cli-usability/README.md)

[346e1190]: https://github.com/jmacd/watertown/commit/346e1190ceefe0dc20e1f5f2890960a6a08f9c13 "2026-01-02"
[05087646]: https://github.com/jmacd/watertown/commit/050876465795c43f56642ebb6ec9c751e47862a5 "2026-01-03"
[pr45]: https://github.com/jmacd/watertown/pull/45
