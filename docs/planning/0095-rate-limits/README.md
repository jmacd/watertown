# 0095 - Remote resource limits

**Implemented** · First record: 2026-08-04 (UTC)

[`db32ffc5`][db32ffc5] introduced the limiter factory; [`3952343d`][3952343d] applied it to pushes and [`f9303eef`][f9303eef] recorded usage. [`3ef9bb02`][3ef9bb02] and [`d1bdf905`][d1bdf905] addressed actual work and multipart uploads. The proposal predates these commits. See [the deployment change](https://github.com/jmacd/caspar.water/commit/dce6cac).

## Original documents

| Document | Earliest revision | Merged into main |
|---|---|---|
| [rate-limiter-design.md](rate-limiter-design.md) | [2026-08-04 · `ed12ddad`](https://github.com/jmacd/watertown/blob/ed12ddad179190da8f19333908ac3c112f09c6ed/docs/rate-limiter-design.md) | [jmacd/watertown#130][pr130] on 2026-08-05 |

Related: [0100 Low-cost publication and recovery](../0100-low-cost-publication/README.md)

Previous: [0094 Rollup storage redesign](../0094-rollup-storage/README.md) · [Planning history](../README.md#cost-recovery-and-operations) · Next: [0096 Named storage profiles](../0096-storage-profiles/README.md)

[db32ffc5]: https://github.com/jmacd/watertown/commit/db32ffc5af9e1663f48dd6c2fbe965458fe744b1 "2026-08-04"
[3952343d]: https://github.com/jmacd/watertown/commit/3952343d946fe03ea7d0a26ee5babc553ee09c46 "2026-08-04"
[f9303eef]: https://github.com/jmacd/watertown/commit/f9303eef2373c8a5888d642859158fe45dafb778 "2026-08-04"
[3ef9bb02]: https://github.com/jmacd/watertown/commit/3ef9bb02163ff3902112726a9ffa6585179b1c6c "2026-08-07"
[d1bdf905]: https://github.com/jmacd/watertown/commit/d1bdf9053ac90ca74bad4eb6c56cf038508841ad "2026-08-09"
[pr130]: https://github.com/jmacd/watertown/pull/130
