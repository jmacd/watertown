# 0040 - Non-null series timestamps

**Implemented** · First record: 2025-10-08 (UTC)

After the [export regression](../0037-export-and-templates/README.md), [`1387b645`][1387b645] tightened timestamps and [`6749aa26`][6749aa26] recorded the fix. This concerns the timestamp column, distinct from the later treatment of valid messages containing no samples.

## Original documents

| Document | Earliest revision | Merged into main |
|---|---|---|
| [nullable-timestamp-fix.md](nullable-timestamp-fix.md) | [2025-10-08 · `6749aa26`](https://github.com/jmacd/watertown/blob/6749aa263eb5bb223c0c48f698a1410d9f5c5bbc/docs/nullable-timestamp-fix.md) | [jmacd/watertown#14][pr14] on 2025-11-12 |

Previous: [0039 Real and dynamic directories](../0039-directory-handling/README.md) · [Planning history](../README.md#pipelines-and-replication) · Next: [0041 Transaction sequences and Delta versions](../0041-transaction-versions/README.md)

[1387b645]: https://github.com/jmacd/watertown/commit/1387b6455b10a17cf1ee89372ffe44474dab4439 "2025-10-07"
[6749aa26]: https://github.com/jmacd/watertown/commit/6749aa263eb5bb223c0c48f698a1410d9f5c5bbc "2025-10-08"
[pr14]: https://github.com/jmacd/watertown/pull/14
