# 0060 - Host files and factory overlays

**Implemented** · First record: 2026-02-18 (UTC)

The phase records belong together. [`1f3225a4`][1f3225a4] introduced host persistence, [`632557d5`][632557d5] added the host variant and [`c6997188`][c6997188] unified scheme handling and execution. [`728144d9`][728144d9] implemented the overlay; [the overlay fixture](../../../testsuite/tests/304-hostmount-overlay-dyndir.sh) exercises dynamic directories. See the [later conformance review](../0101-tinyfs-review/README.md).

## Original documents

| Document | Earliest revision | Merged into main |
|---|---|---|
| [hostmount-design.md](hostmount-design.md) | [2026-02-18 · `b2623679`](https://github.com/jmacd/watertown/blob/b2623679bd31e6b4eeed79be8fa50d162eaa7953/docs/hostmount-design.md) | [jmacd/watertown#52][pr52] on 2026-02-22 |
| [hostmount-phase1.md](hostmount-phase1.md) | [2026-02-20 · `632557d5`](https://github.com/jmacd/watertown/blob/632557d5bee6114b054421a4e9ca3556a5d882d3/docs/hostmount-phase1-implementation.md) | [jmacd/watertown#52][pr52] on 2026-02-22 |
| [hostmount-phase2.md](hostmount-phase2.md) | [2026-02-20 · `632557d5`](https://github.com/jmacd/watertown/blob/632557d5bee6114b054421a4e9ca3556a5d882d3/docs/hostmount-phase2-progress.md) | [jmacd/watertown#52][pr52] on 2026-02-22 |
| [hostmount-phase3.md](hostmount-phase3.md) | [2026-02-20 · `51b020fb`](https://github.com/jmacd/watertown/blob/51b020fb84f3a1c9369b12e1856d334ead6d5673/docs/hostmount-phase3-questions.md) | [jmacd/watertown#52][pr52] on 2026-02-22 |
| [hostmount-phase4+5.md](hostmount-phase4+5.md) | [2026-02-21 · `c6997188`](https://github.com/jmacd/watertown/blob/c699718858467444242949dc800dbfe6950280c0/docs/hostmount-phase4+5.md) | [jmacd/watertown#52][pr52] on 2026-02-22 |
| [hostmount-phase6.md](hostmount-phase6.md) | [2026-02-21 · `c4db6a08`](https://github.com/jmacd/watertown/blob/c4db6a08d20c159b1fc9606c19d391384b03c40f/docs/hostmount-phase6.md) | [jmacd/watertown#52][pr52] on 2026-02-22 |
| [hostmount-phase7.md](hostmount-phase7.md) | [2026-02-22 · `4f50bbec`](https://github.com/jmacd/watertown/blob/4f50bbeccf78c65790a21a6f6761c806faca0d83/docs/hostmount-overlay-design.md) | [jmacd/watertown#52][pr52] on 2026-02-22 |

Related: [0058 URL-based copy](../0058-copy-urls/README.md) · [0063 Cross-pond imports](../0063-cross-pond-import/README.md)

Previous: [0059 Lazy chart loading](../0059-lazy-charts/README.md) · [Planning history](../README.md#from-experiments-to-sites) · Next: [0061 Format caching for site builds](../0061-format-cache/README.md)

[1f3225a4]: https://github.com/jmacd/watertown/commit/1f3225a47ca4676b7afb74ae872298f74decbe23 "2026-02-18"
[632557d5]: https://github.com/jmacd/watertown/commit/632557d5bee6114b054421a4e9ca3556a5d882d3 "2026-02-20"
[c6997188]: https://github.com/jmacd/watertown/commit/c699718858467444242949dc800dbfe6950280c0 "2026-02-21"
[728144d9]: https://github.com/jmacd/watertown/commit/728144d9025c7090593af57624c9103a9b059c80 "2026-02-22"
[pr52]: https://github.com/jmacd/watertown/pull/52
