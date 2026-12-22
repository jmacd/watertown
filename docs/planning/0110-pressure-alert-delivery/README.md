# 0110 - Pressure alert delivery

**Proposed** · First record: 2026-12-22 (UTC)

The [five-minute proposal](../0108-five-minute-water-monitoring/README.md)
starts with a faster writer on Watershop. The December 20-21 outage raised
a different question: **where can we detect a pressure loss and serve its
evidence if Watershop is offline?** A cloud replica can detect a stalled
feed. It needs an independent source to see new readings during that stall.

The [investigation](pressure-alert-delivery-plan.md) keeps the original
alarm-and-recovery example. It starts with the pressure tile and a simulated
SMS link, then compares delivery paths using the same readings. The cloud
design is a candidate. No new feed, schedule, public route or notifier has
been deployed as part of this proposal.

## Original documents

| Document | Earliest revision | Merged into main |
|---|---|---|
| [pressure-alert-delivery-plan.md](pressure-alert-delivery-plan.md) | 2026-12-22 | Pending |

Related: [0100 Low-cost publication and recovery](../0100-low-cost-publication/README.md) · [0102 Post-commit monitoring](../0102-post-commit-monitoring/README.md) · [0108 Five-minute water monitoring](../0108-five-minute-water-monitoring/README.md)

Previous: [0109 Incremental pack maintenance](../0109-selfmon-incremental-packing/README.md) · [Planning history](../README.md#pressure-alert-delivery)
