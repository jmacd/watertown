# 0038 - Measuring derived-query cost

**Partial** · First record: 2025-10-02 (UTC)

[`b247a9d6`][b247a9d6] recorded the SQL-derived slowdown and [`1569ace1`][1569ace1] introduced caching work. The benchmark was a start, not evidence for every target in the proposal. [Repeated record queries](../0048-repeated-record-queries/README.md) exposed further cost.

## Original documents

| Document | Earliest revision | Merged into main |
|---|---|---|
| [performance-optimization-plan.md](performance-optimization-plan.md) | [2025-10-02 · `64903251`](https://github.com/jmacd/watertown/blob/6490325156a1d12e1dc177a303f377516533d344/docs/performance-optimization-plan.md) | [jmacd/watertown#13][pr13] on 2025-10-03 |

Related: [0034 Logging migration](../0034-logging-migration/README.md)

Previous: [0037 Partitioned export and templates](../0037-export-and-templates/README.md) · [Planning history](../README.md#queries-and-transactions) · Next: [0039 Real and dynamic directories](../0039-directory-handling/README.md)

[b247a9d6]: https://github.com/jmacd/watertown/commit/b247a9d6958a315ec6ed00b57e6e06e5817bb17e "2025-10-02"
[1569ace1]: https://github.com/jmacd/watertown/commit/1569ace1ee4b3b6b38565300b8c2e6503829ec64 "2025-10-03"
[pr13]: https://github.com/jmacd/watertown/pull/13
