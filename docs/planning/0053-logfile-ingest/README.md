# 0053 - Ingesting rotating logs

**Implemented** · First record: 2026-01-02 (UTC)

[`8f380634`][8f380634] exercised the first ingestion path; [`3af0e302`][3af0e302] added rename handling. Prefix checks were [reworked in July](../0085-logfile-prefix/README.md); [`51622cb4`][51622cb4] fixed the accounting of a rotated tail. This is the writer the [five-minute proposal](../0108-five-minute-water-monitoring/README.md) would schedule.

## Original documents

| Document | Earliest revision | Merged into main |
|---|---|---|
| [logfile-ingestion-factory-design.md](logfile-ingestion-factory-design.md) | [2026-01-02 · `bc6dbfa3`](https://github.com/jmacd/watertown/blob/bc6dbfa362318e60d3574cc93a0286427563490b/docs/logfile-ingestion-factory-design.md) | [jmacd/watertown#45][pr45] on 2026-02-01 |

Previous: [0052 Chunked local files](../0052-chunked-files/README.md) · [Planning history](../README.md#from-experiments-to-sites) · Next: [0054 Streaming integrity with Bao](../0054-bao-integrity/README.md)

[8f380634]: https://github.com/jmacd/watertown/commit/8f380634f5166eee7f02c9385f764d2da1d3d515 "2026-01-04"
[3af0e302]: https://github.com/jmacd/watertown/commit/3af0e302988720408f791f249f9c645ebf2a81d2 "2026-01-06"
[51622cb4]: https://github.com/jmacd/watertown/commit/51622cb43aacbc5f26abdb6008fc5f45a88623a6 "2026-11-22"
[pr45]: https://github.com/jmacd/watertown/pull/45
