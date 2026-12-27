# 0102 - Post-commit monitoring

**Implemented with deferrals** · First record: 2026-09-16 (UTC)

The design began on September 16 and changed twice before [`0d213240`][0d213240] added the monitor and committed-snapshot fixture on September 20. [`185133f4`][185133f4] made JSON authoritative. [`05db7f18`][05db7f18] and [the host configuration](https://github.com/jmacd/caspar.water/commit/849df6d) added read-only reevaluation and status delivery. That work did not increase ingestion frequency. See [the December cleanup](../0107-cleanup-dec-2026/README.md) for the rollout boundary and [part two](../0108-five-minute-water-monitoring/README.md) for fresh readings and alert evidence.

## Original documents

| Document | Earliest revision | Merged into main |
|---|---|---|
| [live-monitoring-projection-design.md](live-monitoring-projection-design.md) | [2026-09-16 · `9f2d8de7`](https://github.com/jmacd/watertown/blob/9f2d8de7d969f0c1ac3c78d94db5005f9aefec9d/docs/live-monitoring-projection-design.md) | [jmacd/watertown#167][pr167] on 2026-09-20 |

Related: [0042 Executable factories and post-commit work](../0042-executable-factories/README.md) · [0111 Steward pre-commit hooks](../0111-pre-commit-hooks/README.md)

Previous: [0101 TinyFS conformance review](../0101-tinyfs-review/README.md) · [Planning history](../README.md#cost-recovery-and-operations) · Next: [0103 Typed incremental queries](../0103-typed-queries/README.md)

[0d213240]: https://github.com/jmacd/watertown/commit/0d213240e0fb1419d065a932866dd406a84b8cb4 "2026-09-20"
[185133f4]: https://github.com/jmacd/watertown/commit/185133f4bca7478f8501ba54ae761c36237072a2 "2026-09-24"
[05db7f18]: https://github.com/jmacd/watertown/commit/05db7f1810fd1fdec782dcce5b0bfde458b129b4 "2026-12-06"
[pr167]: https://github.com/jmacd/watertown/pull/167
