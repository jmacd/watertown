# 0100 - Low-cost publication and recovery

**Implemented** · First record: 2026-09-10 (UTC)

An extended [remote redesign](../0077-remote-redesign/README.md) follow-up. [`91e9ebc6`][91e9ebc6] introduced incremental native publication, acknowledgements and crash recovery; [`164889bd`][164889bd] through [`7aecbc9e`][7aecbc9e] corrected Azure and external-commit behavior. The review records production qualification on September 12. Its cost criteria are evidence of intent, not a guarantee about every later workload.

## Original documents

| Document | Earliest revision | Merged into main |
|---|---|---|
| [low-cost-correctness-review.md](low-cost-correctness-review.md) | [2026-09-10 · `7fd7c630`](https://github.com/jmacd/watertown/blob/7fd7c6300f30ae163832432b021973f28a947369/docs/low-cost-correctness-review.md) | [jmacd/watertown#161][pr161] on 2026-09-11 |

Related: [0075 Redesigning the cost of sync](../0075-sync-cost/README.md) · [0095 Remote resource limits](../0095-rate-limits/README.md) · [0097 Logical series identity and packs](../0097-logical-series/README.md) · [0098 Portable recovery capsules](../0098-recovery-capsules/README.md) · [0109 Incremental pack maintenance](../0109-selfmon-incremental-packing/README.md) · [0112 Local series lookup](../0112-ordered-appends/README.md#reuse-the-incremental-paths)

Previous: [0099 Reusable sessions for multiple operations](../0099-session-reuse/README.md) · [Planning history](../README.md#cost-recovery-and-operations) · Next: [0101 TinyFS conformance review](../0101-tinyfs-review/README.md)

[91e9ebc6]: https://github.com/jmacd/watertown/commit/91e9ebc6a096774d5ec013ac45582ebf67688126 "2026-09-11"
[164889bd]: https://github.com/jmacd/watertown/commit/164889bd1632a31f9e505bdc653d0c1e0c1b4414 "2026-09-11"
[7aecbc9e]: https://github.com/jmacd/watertown/commit/7aecbc9ea2c6de5dbbeb83f05fde6a13b18336f0 "2026-09-12"
[pr161]: https://github.com/jmacd/watertown/pull/161
