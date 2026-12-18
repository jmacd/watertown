# 0044 - First backup and replica protocol

**Superseded** · First record: 2025-10-20 (UTC)

[`29a24e5b`][29a24e5b] and [`e46bac2d`][e46bac2d] show restore and replication work; [`5a04458f`][5a04458f] changed remote configuration to URLs. The original tar-and-compression proposal is not the later [chunked Parquet protocol](../0050-remote-parquet/README.md).

## Original documents

| Document | Earliest revision | Merged into main |
|---|---|---|
| [remote-backup-design.md](remote-backup-design.md) | [2025-10-20 · `5f44817f`](https://github.com/jmacd/watertown/blob/5f44817f51d89a9a286be9a419d044dec69b460b/docs/remote-backup-design.md) | [jmacd/watertown#14][pr14] on 2025-11-12 |
| [remote-restore-replication-design.md](remote-restore-replication-design.md) | [2025-10-22 · `29a24e5b`](https://github.com/jmacd/watertown/blob/29a24e5b006a5dea65aa1fe8c2680b79f8b345d8/docs/remote-restore-replication-design.md) | [jmacd/watertown#14][pr14] on 2025-11-12 |
| [remote-config-url-migration.md](remote-config-url-migration.md) | [2025-10-28 · `5a04458f`](https://github.com/jmacd/watertown/blob/5a04458f911dbf58837b4aebf99540f9a9249046/docs/remote-config-url-migration.md) | [jmacd/watertown#14][pr14] on 2025-11-12 |

Previous: [0043 Control-table lifecycle](../0043-control-table/README.md) · [Planning history](../README.md#pipelines-and-replication) · Next: [0045 Joining time series](../0045-timeseries-join/README.md)

[29a24e5b]: https://github.com/jmacd/watertown/commit/29a24e5b006a5dea65aa1fe8c2680b79f8b345d8 "2025-10-22"
[e46bac2d]: https://github.com/jmacd/watertown/commit/e46bac2d4c8b823522a2113effbd2d06e86089d5 "2025-10-26"
[5a04458f]: https://github.com/jmacd/watertown/commit/5a04458f911dbf58837b4aebf99540f9a9249046 "2025-10-28"
[pr14]: https://github.com/jmacd/watertown/pull/14
