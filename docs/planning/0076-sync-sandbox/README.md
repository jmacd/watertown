# 0076 - Remote sync sandbox

**Implemented, then absorbed** · First record: 2026-05-03 (UTC)

The stand-alone workspace exercised storage and transaction lifecycles, compaction and remote verification. [`3da57249`][3da57249] added randomized operation sequences and [`d6b79e62`][d6b79e62] used MinIO. [`bd965792`][bd965792] moved the crates into the product and the three notes into the archive. That move predates their first appearance on main.

## Original documents

| Document | Earliest revision | Merged into main |
|---|---|---|
| [sandbox-readme.md](sandbox-readme.md) | [2026-05-03 · `ac769e77`](https://github.com/jmacd/watertown/blob/ac769e77825463d1fdf7e462a7e228772d5a3810/sandbox/README.md) | [jmacd/watertown#80][pr80] on 2026-06-10 |
| [sandbox-design.md](sandbox-design.md) | [2026-05-03 · `e93504a0`](https://github.com/jmacd/watertown/blob/e93504a0922659c7036fa2774264d258c24e9e02/sandbox/DESIGN.md) | [jmacd/watertown#80][pr80] on 2026-06-10 |
| [sandbox-impl-progress.md](sandbox-impl-progress.md) | [2026-05-03 · `ee09468a`](https://github.com/jmacd/watertown/blob/ee09468a28a32159fc49d526b1c6d26a89a0ab19/sandbox/IMPL-2.md) | [jmacd/watertown#80][pr80] on 2026-06-10 |

Previous: [0075 Redesigning the cost of sync](../0075-sync-cost/README.md) · [Planning history](../README.md#the-remote-rewrite) · Next: [0077 Remote redesign and operator cutover](../0077-remote-redesign/README.md)

[3da57249]: https://github.com/jmacd/watertown/commit/3da57249439f3e52f7ffa601770d78f060dd33d6 "2026-05-04"
[d6b79e62]: https://github.com/jmacd/watertown/commit/d6b79e620b7dfbde61389f63ac8b7eb2009176f3 "2026-05-04"
[bd965792]: https://github.com/jmacd/watertown/commit/bd9657924a8efb1d48b5fac33fe9e743fa1ffc69 "2026-05-06"
[pr80]: https://github.com/jmacd/watertown/pull/80
