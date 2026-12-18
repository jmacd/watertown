# 0085 - Incremental log prefix verification

**Implemented** · First record: 2026-07-07 (UTC)

[`9a37a674`][9a37a674] replaced rehashing the entire active file prefix with a check resumed from the [Bao frontier](../0054-bao-integrity/README.md). [`51622cb4`][51622cb4] later fixed rotation accounting. This reduces one cost of [more frequent ingestion](../0108-five-minute-water-monitoring/README.md), not the cost of every step in a producer job.

## Original documents

| Document | Earliest revision | Merged into main |
|---|---|---|
| [logfile-ingest-prefix-rehash.md](logfile-ingest-prefix-rehash.md) | [2026-07-07 · `d7fb01b6`](https://github.com/jmacd/watertown/blob/d7fb01b63483119de051b95deb1f69c27176c639/docs/logfile-ingest-prefix-rehash.md) | [jmacd/watertown#101][pr101] on 2026-07-07 |

Related: [0053 Ingesting rotating logs](../0053-logfile-ingest/README.md) · [0080 End-to-end data path costs](../0080-data-path-costs/README.md)

Previous: [0084 Incremental content trees and unified storage](../0084-incremental-content-tree/README.md) · [Planning history](../README.md#the-remote-rewrite) · Next: [0086 Duckpond becomes Watertown](../0086-watertown-rename/README.md)

[9a37a674]: https://github.com/jmacd/watertown/commit/9a37a6740d15e4dcbeecd7c14aa3484f7e39ad79 "2026-07-07"
[51622cb4]: https://github.com/jmacd/watertown/commit/51622cb43aacbc5f26abdb6008fc5f45a88623a6 "2026-11-22"
[pr101]: https://github.com/jmacd/watertown/pull/101
