# 0050 - Remote backup in chunked Parquet

**Superseded** · First record: 2025-12-21 (UTC)

[`19f9f574`][19f9f574], [`a9eff37c`][a9eff37c] and [`6df5847a`][6df5847a] put a remote factory and chunking on Delta. This followed [the first backup protocol](../0044-first-backup/README.md). [`e62083d8`][e62083d8] later removed the old remote crate, not the need to transfer large files.

## Original documents

| Document | Earliest revision | Merged into main |
|---|---|---|
| [remote-backup-chunked-parquet-design.md](remote-backup-chunked-parquet-design.md) | [2025-12-21 · `1c000293`](https://github.com/jmacd/watertown/blob/1c00029335968eaa116c5f95476467c599ec13b7/docs/remote-backup-chunked-parquet-design.md) | [jmacd/watertown#42][pr42] on 2025-12-28 |
| [remote-backup-architecture.md](remote-backup-architecture.md) | [2025-12-23 · `6df5847a`](https://github.com/jmacd/watertown/blob/6df5847a3c9fc004aeddf14bb78435f5f7485e70/docs/remote-backup-architecture.md) | [jmacd/watertown#42][pr42] on 2025-12-28 |

Related: [0052 Chunked local files](../0052-chunked-files/README.md)

Previous: [0049 Directory snapshots and pending state](../0049-directory-snapshots/README.md) · [Planning history](../README.md#pipelines-and-replication) · Next: [0051 TinyFS Parquet interface](../0051-tinyfs-parquet/README.md)

[19f9f574]: https://github.com/jmacd/watertown/commit/19f9f574fa7e9139d3d0cd7c3e3d25f874eb1250 "2025-12-21"
[a9eff37c]: https://github.com/jmacd/watertown/commit/a9eff37cd61fe007b2d8879a6ba57f33e63a130f "2025-12-21"
[6df5847a]: https://github.com/jmacd/watertown/commit/6df5847a3c9fc004aeddf14bb78435f5f7485e70 "2025-12-23"
[e62083d8]: https://github.com/jmacd/watertown/commit/e62083d8462c537de2404c8bc029423d65ef2a5e "2026-05-25"
[pr42]: https://github.com/jmacd/watertown/pull/42
