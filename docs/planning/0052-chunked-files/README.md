# 0052 - Chunked local files

**Implemented** · First record: 2026-01-02 (UTC)

The January note still says "Planning", but [`7c5b9a3f`][7c5b9a3f] wrote large files as Parquet. [The large-file writer](../../../crates/tlogfs/src/large_files.rs) uses the [chunk writer](../../../crates/utilities/src/chunked_files.rs). Later, [`fe614cfe`][fe614cfe] kept external blobs out of the main content push.

## Original documents

| Document | Earliest revision | Merged into main |
|---|---|---|
| [large-file-parquet-storage-design.md](large-file-parquet-storage-design.md) | [2026-01-02 · `92088660`](https://github.com/jmacd/watertown/blob/920886608b9fd6e940713659997a75d781a847a3/docs/large-file-parquet-storage-design.md) | [jmacd/watertown#45][pr45] on 2026-02-01 |

Related: [0013 External large files](../0013-external-large-files/README.md) · [0022 Streaming copy and the writer contract](../0022-streaming-copy/README.md) · [0050 Remote backup in chunked Parquet](../0050-remote-parquet/README.md) · [0054 Streaming integrity with Bao](../0054-bao-integrity/README.md)

Previous: [0051 TinyFS Parquet interface](../0051-tinyfs-parquet/README.md) · [Planning history](../README.md#from-experiments-to-sites) · Next: [0053 Ingesting rotating logs](../0053-logfile-ingest/README.md)

[7c5b9a3f]: https://github.com/jmacd/watertown/commit/7c5b9a3f4f9b91af29a87c8b7222b6aea519e19e "2026-02-01"
[fe614cfe]: https://github.com/jmacd/watertown/commit/fe614cfe027953890603403080381a4bd220c977 "2026-06-29"
[pr45]: https://github.com/jmacd/watertown/pull/45
