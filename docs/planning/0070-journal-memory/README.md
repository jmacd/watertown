# 0070 - Delta history and the journal memory experiment

**Partial** · First record: 2026-04-04 (UTC)

Long-running journal collection exposed growing read costs. [`571ef470`][571ef470] changed the experimental timer; [`82d886d6`][82d886d6] retired the Linux demo in favor of Selfmon in caspar.water. [The remote cost study](../0075-sync-cost/README.md) and [the journal status work](../0090-journal-status/README.md) address different parts of that original problem.

## Original documents

| Document | Earliest revision | Merged into main |
|---|---|---|
| [deltalake-efficiency.md](deltalake-efficiency.md) | [2026-04-04 · `45d45a5d`](https://github.com/jmacd/watertown/blob/45d45a5d7867e4ac619ff903e9a5da065e19e67e/docs/deltalake-efficiency.md) | [jmacd/watertown#61][pr61] on 2026-04-10 |
| [journal-memory-monitor-ingest.md](journal-memory-monitor-ingest.md) | [2026-04-04 · `45d45a5d`](https://github.com/jmacd/watertown/blob/45d45a5d7867e4ac619ff903e9a5da065e19e67e/docs/journal-memory-monitor-ingest.md) | [jmacd/watertown#61][pr61] on 2026-04-10 |

Related: [0049 Directory snapshots and pending state](../0049-directory-snapshots/README.md) · [0088 Selfmon as a workload](../0088-selfmon/README.md)

Previous: [0069 Log viewer](../0069-log-viewer/README.md) · [Planning history](../README.md#from-experiments-to-sites) · Next: [0071 Coordinating maintenance](../0071-maintenance/README.md)

[571ef470]: https://github.com/jmacd/watertown/commit/571ef470f1db6340547fdf77372c201c0ba14793 "2026-04-04"
[82d886d6]: https://github.com/jmacd/watertown/commit/82d886d69a25732d2c35830d03f871713c7fdba2 "2026-04-26"
[pr61]: https://github.com/jmacd/watertown/pull/61
