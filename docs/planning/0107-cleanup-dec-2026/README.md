# 0107 - December 2026 cleanup

**Implemented with deferrals** · First record: 2026-12-03 (UTC)

A valid empty OTLP message stalled ingestion ([`ad9f75e3`][ad9f75e3]); the first optimization then exhausted the staging memory pool ([`44019f6e`][44019f6e]). The retrospective ordered the repairs. The ledger widened the same investigation to storage, transactions and deployment scripts. Both changed together from [`e4c1dacd`][e4c1dacd] through [`36895162`][36895162].

The numbered repairs landed through [`5b187cb0`][5b187cb0]; [`7507e54a`][7507e54a] finished the seven module splits and [the companion change](https://github.com/jmacd/caspar.water/commit/59fa8a6) added script coverage. At handoff, live production status delivery, script promotion and retirement of old storage readers remained. The ledger records that handoff. Earlier related work: [fallback audit](../0024-fallback-audit/README.md), [duplication review](../0026-duplication-review/README.md), [typed queries](../0103-typed-queries/README.md) and [post-commit monitoring](../0102-post-commit-monitoring/README.md).

## Original documents

| Document | Earliest revision | Merged into main |
|---|---|---|
| [watertown-otlp-retrospective.md](watertown-otlp-retrospective.md) | [2026-12-03 · `6f53c190`](https://github.com/jmacd/watertown/blob/6f53c1901d6392bbaa674dc68d257cba8de423aa/docs/watertown-otlp-retrospective.md) | [jmacd/watertown#233][pr233] on 2026-12-05 |
| [debt-ledger.md](debt-ledger.md) | [2026-12-09 · `772d097a`](https://github.com/jmacd/watertown/blob/772d097a79ba985fc77c7d653dcbb2e122a61f25/docs/debt-ledger.md) | [jmacd/watertown#236][pr236] on 2026-12-10 |

Related: [0014 Typed node metadata](../0014-typed-metadata/README.md)

Previous: [0106 First-party site analytics](../0106-site-analytics/README.md) · [Planning history](../README.md#december-cleanup-and-a-new-proposal) · Next: [0108 Five-minute water monitoring](../0108-five-minute-water-monitoring/README.md)

[ad9f75e3]: https://github.com/jmacd/watertown/commit/ad9f75e33bc99df278b143db877dfc665034bb49 "2026-12-03"
[44019f6e]: https://github.com/jmacd/watertown/commit/44019f6e9644d3e1d0e9ff01d10de42dd1c5d7cd "2026-12-05"
[e4c1dacd]: https://github.com/jmacd/watertown/commit/e4c1dacd2cf7d6830bcce7546c0ccfaa97b2995c "2026-12-10"
[36895162]: https://github.com/jmacd/watertown/commit/368951628c340e44ae35c3903404ca4f2b0894fd "2026-12-16"
[5b187cb0]: https://github.com/jmacd/watertown/commit/5b187cb0a04b94f53469a6d3a2c77abf69dd6b39 "2026-12-11"
[7507e54a]: https://github.com/jmacd/watertown/commit/7507e54a7df1e027ab51960ab1068a2ec36d3e75 "2026-12-13"
[pr233]: https://github.com/jmacd/watertown/pull/233
[pr236]: https://github.com/jmacd/watertown/pull/236
