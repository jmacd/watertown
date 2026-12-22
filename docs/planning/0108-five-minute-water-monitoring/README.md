# 0108 - Five-minute water monitoring

**Proposed** · First record: 2026-12-15 (UTC)

An operator opening a pressure alert after the pressure recovers needs to see both the drop and the recovery. A report that only shows the latest state loses the evidence for the original alarm.

This is part two of [post-commit monitoring](../0102-post-commit-monitoring/README.md). The existing five-minute job reevaluates the last committed data. The [original proposal](five-minute-water-monitoring-plan.md) would schedule [log ingestion](../0053-logfile-ingest/README.md) every five minutes and preserve the readings behind each alert without accelerating [site export](../0083-site-export-memory/README.md).

**At handoff:** [`d00c1aff`][d00c1aff] added the plan. The next merge, [`ad2a76ae`][ad2a76ae], changed dependencies and chart assets. [Watershop still scheduled water ingestion hourly](https://github.com/jmacd/caspar.water/blob/5b9bedd/terraform/station/watershop/watershop.tf#L51-L68). Neither the new cadence nor the evidence view was implemented. The [December cleanup](../0107-cleanup-dec-2026/README.md) tracked the separate problem of delivering the latest reports to the public site.

**2026-12-22 — [Pressure alert delivery](pressure-alert-delivery-plan.md).** For the first release, assume Watershop can remain the single point of failure for fresh readings. During an outage, show the last observation time and the gap, preserve existing alert evidence and catch up on restart. Defer an independent gateway feed unless live pressure detection during outages becomes a requirement.

Start with the original 10:05 alarm and 10:10 recovery example. Prove that a pressure sparkline and a simulated SMS link still explain the alarm at 10:12. Then compare SSH delivery with evaluation beside Caddy using the same readings before choosing a schedule. The delivery path and alert policy remain open.

## Original documents

| Document | Earliest revision | Merged into main |
|---|---|---|
| [five-minute-water-monitoring-plan.md](five-minute-water-monitoring-plan.md) | [2026-12-15 · `d00c1aff`](https://github.com/jmacd/watertown/blob/d00c1aff1a6b695f5ba6a6d4a4a6478ab4d5ec95/docs/five-minute-water-monitoring-plan.md) | [jmacd/watertown#240][pr240] on 2026-12-16 |
| [pressure-alert-delivery-plan.md](pressure-alert-delivery-plan.md) | [2026-12-22 · `8aab217a`](https://github.com/jmacd/watertown/commit/8aab217a655245e7fe5b645f746ea0f1d6be7e90) | Pending |

Related: [0085 Incremental log prefix verification](../0085-logfile-prefix/README.md) · [0100 Low-cost publication and recovery](../0100-low-cost-publication/README.md)

Previous: [0107 December 2026 cleanup](../0107-cleanup-dec-2026/README.md) · [Planning history](../README.md#december-cleanup-and-a-new-proposal) · Next: [0109 Incremental pack maintenance](../0109-selfmon-incremental-packing/README.md)

[d00c1aff]: https://github.com/jmacd/watertown/commit/d00c1aff1a6b695f5ba6a6d4a4a6478ab4d5ec95 "2026-12-15"
[ad2a76ae]: https://github.com/jmacd/watertown/commit/ad2a76ae3e032f8101d17d4219d797cfebba20d8 "2026-12-16"
[pr240]: https://github.com/jmacd/watertown/pull/240
