# 0024 - The fallback audit

**Partial** · First record: 2025-08-07 (UTC)

The scan instructions and first findings were revised as callers changed ([`fe838e32`][fe838e32], [`32649656`][32649656]). This was an early version of the distinction between missing data and failed reads that resurfaced in the [December cleanup](../0107-cleanup-dec-2026/README.md). The [review rule](../inventory.md#storage-and-catalog-review-rule) now lives in the contributor instructions.

## Original documents

| Document | Earliest revision | Merged into main |
|---|---|---|
| [fallback-audit-findings.md](fallback-audit-findings.md) | [2025-08-07 · `649abbec`](https://github.com/jmacd/watertown/blob/649abbec155723db31858b3acaf533ffa3e3bc82/memory-bank/fallback-audit-findings.md) | [jmacd/watertown#11][pr11] on 2025-09-15 |
| [fallback-scan-instructions.md](fallback-scan-instructions.md) | [2025-08-07 · `649abbec`](https://github.com/jmacd/watertown/blob/649abbec155723db31858b3acaf533ffa3e3bc82/memory-bank/fallback-scan-instructions.md) | [jmacd/watertown#11][pr11] on 2025-09-15 |
| [fallback-audit-findings-updated.md](fallback-audit-findings-updated.md) | [2025-08-08 · `fe838e32`](https://github.com/jmacd/watertown/blob/fe838e325f48406b9d69b3318d5c49cf406b055a/memory-bank/fallback-audit-findings-updated.md) | [jmacd/watertown#11][pr11] on 2025-09-15 |

Previous: [0023 HydroVu collection and the long-run experiment](../0023-hydrovu-collection/README.md) · [Planning history](../README.md#queries-and-transactions) · Next: [0025 Steward and the transaction guard](../0025-transaction-guard/README.md)

[fe838e32]: https://github.com/jmacd/watertown/commit/fe838e325f48406b9d69b3318d5c49cf406b055a "2025-08-08"
[32649656]: https://github.com/jmacd/watertown/commit/326496569ba0c54cd32ffe7764c450b71f425f54 "2025-09-06"
[pr11]: https://github.com/jmacd/watertown/pull/11
