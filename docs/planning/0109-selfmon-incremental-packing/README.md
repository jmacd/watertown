# 0109 - Incremental pack maintenance

**Proposed** · First record: 2026-12-18 (UTC)

[Selfmon](../0088-selfmon/README.md) deliberately exercises a growing pond.
The [July investigation](../0093-selfmon-findings/README.md) led to storage
and query work. In November, [batched discovery](https://github.com/jmacd/watertown/commit/39f20618)
cut the time to find series needing maintenance from minutes to seconds.
By December, most maintenance time went into reading and repacking the
selected series, even after small appends.

The [December measurements and plan](incremental-pack-maintenance-plan.md)
ask how much of a previously verified pack can survive an append without
reprocessing its contents. [Logical series identity](../0097-logical-series/README.md)
already lets different physical layouts represent the same series.
[Incremental publication](../0100-low-cost-publication/README.md) already
handles append segments. The work here concerns local maintenance.

**At proposal:** The baseline is complete. Maintenance already skips
duplicate writes. Avoiding the corresponding reads requires an integrity
decision, an implementation and a live comparison.

## Original documents

| Document | First record | Merged into main |
|---|---|---|
| [incremental-pack-maintenance-plan.md](incremental-pack-maintenance-plan.md) | 2026-12-18 | Pending |

Previous: [0108 Five-minute water monitoring](../0108-five-minute-water-monitoring/README.md) · [Planning history](../README.md#revisiting-selfmon)
