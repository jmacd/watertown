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

The [fixed-tail fixture](../../../crates/steward/tests/pack_maintenance_test.rs#L1679)
compares one and two complete 4 MiB file objects followed by the same
seven-byte tail and eleven new bytes. The full path reads the entire
prefix even though the new file-pack object is only 18 bytes.

**2026-12-18 — predecessor comparison on the development branch.**
[`56b6b396`](https://github.com/jmacd/watertown/commit/56b6b3964dc9b99f2fc63ea2e3c1a56ba3ad75ed)
added the [file prefix planner](../../../crates/steward/src/pack_maintenance/prefix.rs).
One search of at most 64 recent commits supplies the append segment
locations for the pass. Each selected file can follow up to 64 parent
links. This avoids a full replay on cold ponds. Tables keep the full path.

The `pack/prefix` phase reports elapsed time, metadata bytes, matches and
misses. Compare `whole_leaf_bytes` with `file_hashed_bytes` to estimate
how many source bytes might be skipped. `prefix_bytes` instead counts
complete 4 MiB objects. For three 2.5 MiB leaves the first object covers
one whole leaf and part of the next. Only 2.5 MiB counts toward potential
read savings, even though the object covers 4 MiB.

In default mode every selected file still gets a full rebuild. Before
publishing its index, maintenance compares the predicted prefix with the
rebuilt spans. A missing optional cover costs a full rebuild; a missing
advertised object or contradictory proof fails the operation.

**2026-12-18 — separate historical verification from timed maintenance.**
The operator chose incremental packing for the Selfmon stress test and
a separate full audit. The tradeoff is detection latency: a retained
object's length and metadata cannot establish that its bytes are still
intact. A damaged source prefix or a same-size change to a packed copy
may only surface on a later verified read or full audit.

- [Full `pond fsck`](https://github.com/jmacd/watertown/commit/cc4dbb6015295b14488307f5b864fd6040e576c2)
  recomputes source leaf identities and verifies retained pack indexes and
  objects [once per check](https://github.com/jmacd/watertown/commit/fd45ac68630f3d96415d8e4472eed446fc2a9574).
  `--quick` remains structural.
- [Opt-in `--incremental-packs`](https://github.com/jmacd/watertown/commit/5c91528c9872ce1cf0a632260bbe2f642901b9d2)
  retains complete file objects. It skips whole prefix leaves in the shared
  source query, verifies a crossing leaf in full and feeds only the remaining
  bytes into the new tail. The fixed-tail fixture now requires 18 file bytes
  hashed in either case and the same index bytes as a full rebuild.
- [Watershop wiring](https://github.com/jmacd/caspar.water/commit/059739404741cc01b42a34991fdf7ecf4f1aa1b0)
  defaults off. A baseline check precedes activation. A separate daily
  service waits for the current tick to finish; a failed or interrupted
  check holds Selfmon for operator review. Audit time and I/O stay outside
  tick measurements.

**2026-12-18 — container coverage.**
[`1bbe2a72`](https://github.com/jmacd/watertown/commit/1bbe2a72a68793230696d0593b197c75f34a465f)
added three CLI experiments. [734](../../../testsuite/tests/734-incremental-pack-cost.sh)
requires the same 18 bytes of hashing behind 4 MiB and 8 MiB prefixes.
[735](../../../testsuite/tests/735-incremental-pack-recovery.sh) simulates
interrupted index publication, checks reclamation over three append cycles
and compares a fresh restore with the host log. It withholds the consolidated
prefix first to prove the reader needs it.
[736](../../../testsuite/tests/736-incremental-pack-fsck.sh) independently
damages a source leaf and a shared pack object. Full `fsck` must identify
each fault while `--quick` reports the original root.

**Next:** Confirm the container results in CI before merging. Publish the
native package before enabling incremental packing. After an approved
[Selfmon rollout](https://github.com/jmacd/caspar.water/blob/059739404741cc01b42a34991fdf7ecf4f1aa1b0/README.operations.md#selfmon-incremental-packs-and-the-daily-audit),
compare warm ticks and matched 24-hour windows, including actual
`file_hashed_bytes`, `file_external_bytes`, spooled bytes and total
maintenance time. Record audit duration and missed tick opportunities
separately. Live qualification and table prefix reuse remain open.

## Original documents

| Document | Earliest revision | Merged into main |
|---|---|---|
| [incremental-pack-maintenance-plan.md](incremental-pack-maintenance-plan.md) | [2026-12-18 · `a299fd21`](https://github.com/jmacd/watertown/blob/a299fd21f142b32d83a03d8c7b32d233de97885a/docs/planning/0109-selfmon-incremental-packing/incremental-pack-maintenance-plan.md) | Pending |

Previous: [0108 Five-minute water monitoring](../0108-five-minute-water-monitoring/README.md) · [Planning history](../README.md#revisiting-selfmon) · Next: [0110 Semantic instrumentation and agent-assisted observability](../0110-semantic-instrumentation/README.md)
