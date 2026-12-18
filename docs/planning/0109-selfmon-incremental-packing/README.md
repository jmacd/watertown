# 0109 - Incremental pack maintenance

**Partial** · First record: 2026-12-18 (UTC)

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

## Implementation

**2026-12-18 — measurement on the development branch.**
[`10323090`](https://github.com/jmacd/watertown/commit/10323090bf561177fce55a5cd6471c26025ac804)
added [per-pass counters](../../../crates/steward/src/pack_maintenance/work.rs)
to `CollapseReport.pack_work` and the `pond::maintain_phases=debug` summaries
that Selfmon already collects. File and table work are reported separately.

- `pack/discover` measures current index lookup time and bytes. `no_cover`
  means the current manifest lacks a complete pack; `relayout` means its
  existing pack could use fewer objects.
- `pack/spool` compares requested versions with rows and content bytes
  returned by the query, including discarded pairs, and bytes actually
  spooled. `Pack spool detail` separates query setup, time waiting for
  batches, Arrow deserialization and temporary file writes.
- `pack/repack` counts external payload reads, file bytes hashed and Parquet
  bytes sent to the decoder. `objects_reused` counts objects that were
  assembled but already present at write time. It measures avoided writes,
  not avoided reads.

The [fixed-tail fixture](../../../crates/steward/tests/pack_maintenance_test.rs#L1635)
compares one and two complete 4 MiB file objects followed by the same
seven-byte tail and eleven new bytes. Today's full path should read both
prefixes in full even though each run writes only 18 new file-pack bytes.

**Next:** Compare these counters on Watershop and measure predecessor lookup
without changing which versions are read. Skipping prefix reads still needs
an integrity decision. Deployment and live qualification are pending.

## Original documents

| Document | Earliest revision | Merged into main |
|---|---|---|
| [incremental-pack-maintenance-plan.md](incremental-pack-maintenance-plan.md) | [2026-12-18 · `a299fd21`](https://github.com/jmacd/watertown/blob/a299fd21f142b32d83a03d8c7b32d233de97885a/docs/planning/0109-selfmon-incremental-packing/incremental-pack-maintenance-plan.md) | Pending |

Previous: [0108 Five-minute water monitoring](../0108-five-minute-water-monitoring/README.md) · [Planning history](../README.md#revisiting-selfmon)
