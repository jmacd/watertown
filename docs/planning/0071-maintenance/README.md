# 0071 - Coordinating maintenance

**Partial** · First record: 2026-04-06 (UTC)

Control-table pruning reached `pond maintain` in [`ea55b4c7`][ea55b4c7]; [`8bfb48c6`][8bfb48c6] limited control-log retention. The later remote design made producer compaction explicit ([`2df6ea7d`][2df6ea7d]). These changes do not establish the entire coordination protocol proposed here.

## Original documents

| Document | Earliest revision | Merged into main |
|---|---|---|
| [delta-cleanup-synchronization.md](delta-cleanup-synchronization.md) | [2026-04-06 · `3c0f7ea2`](https://github.com/jmacd/watertown/blob/3c0f7ea2c30eab7dbfaa81b3e3e9429c4c469d72/docs/delta-cleanup-synchronization.md) | [jmacd/watertown#61][pr61] on 2026-04-10 |

Related: [0075 Redesigning the cost of sync](../0075-sync-cost/README.md) · [Configurable settings](../inventory.md#configurable-settings)

Previous: [0070 Delta history and the journal memory experiment](../0070-journal-memory/README.md) · [Planning history](../README.md#from-experiments-to-sites) · Next: [0072 The first operator interface](../0072-operator-interface/README.md)

[ea55b4c7]: https://github.com/jmacd/watertown/commit/ea55b4c73cdb2ea452b1a4087488b9cf022e6e45 "2026-06-21"
[8bfb48c6]: https://github.com/jmacd/watertown/commit/8bfb48c621eb5a7a702de50c50acd714398e96f3 "2026-06-22"
[2df6ea7d]: https://github.com/jmacd/watertown/commit/2df6ea7d256504f4785c01bd5079bd2c5cf5a3d1 "2026-06-06"
[pr61]: https://github.com/jmacd/watertown/pull/61
