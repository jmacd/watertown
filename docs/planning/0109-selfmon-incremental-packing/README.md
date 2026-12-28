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

## Watershop qualification

**2026-12-19 (UTC) — same binary, two packing modes.**
[jmacd/watertown#244](https://github.com/jmacd/watertown/pull/244) merged
as [`c0bffdda`](https://github.com/jmacd/watertown/commit/c0bffdda830886d5016745a0e1f7f5b2fd16b644)
after [all 126 container experiments](https://github.com/jmacd/watertown/actions/runs/50455165978/job/155681975053)
passed. Watershop installed the [native 0.324.244 package](https://github.com/jmacd/watertown/releases/tag/v0.324.244)
at 08:41:15. The existing runner continued full packing. All 50 complete
post-install ticks succeeded. In every pass the predicted prefix size
matched the file bytes deduplicated by the full rebuild.

The last full tick finished at 21:54:34. The first deployment stopped
the timer and lost its SSH session before the audit started. The
[Selfmon-only rollout](https://github.com/jmacd/caspar.water/blob/059739404741cc01b42a34991fdf7ecf4f1aa1b0/README.operations.md#selfmon-incremental-packs-and-the-daily-audit)
resumed with the same pond and cache. The baseline full `fsck` took
227 seconds (23:36:23–23:40:10), verified 33,929 blobs and 4,406 pack
objects and passed all 11 partitions. The deployment gap was 105 minutes
36 seconds including the audit, about seven normal full ticks. Tick
measurements exclude that gap. The first incremental tick began at
23:40:10. The daily audit is scheduled for host midnight (16:00 UTC).

**2026-12-20 (UTC) — first warm comparison.** All 24 incremental ticks
through 05:15:05 succeeded. The comparison excludes the tick spanning the
package upgrade, the first complete tick after it, the first incremental
tick that ingested the backlog and the next one, which packed that
28.91 MB journal append. It covers 49 full ticks (Dec 19, 09:11:31–21:54:34)
and the first 20 warm incremental ticks (Dec 20, 00:09:27–04:46:41).
Service and phase records share an invocation ID. Journal count time
comes from the current tick's `_self.jsonl` reading.

Median / nearest-rank p95 per tick. Byte counters use decimal MB;
peak is the largest logged Pond allocation, not host RSS.

| Measure | Full | Incremental |
|---|---:|---:|
| Wall time (s) | 922 / 1,017 | 832 / 867 |
| CPU (s) | 1,052 / 1,156 | 909 / 935 |
| Maintenance (s) | 317 / 400 | 209 / 216 |
| Spool (s) | 147 / 152 | 141 / 142 |
| Repack (s) | 143 / 230 | 43 / 50 |
| Full-history journal count (s) | 234 / 250 | 236 / 252 |
| Sitegen (s) | 98 / 113 | 126 / 134 |
| Prior tick's journal append (MB) | 3.57 / 6.57 | 3.07 / 5.84 |
| Selected series | 28 / 35 | 28 / 33 |
| File bytes hashed (MB) | 10,300 / 15,713 | 52 / 65 |
| External file payloads read (MB) | 9,983 / 15,368 | 27 / 41 |
| Inline bytes spooled (MB) | 542 / 578 | 247 / 272 |
| New pack writes (MB) | 47 / 64 | 47 / 61 |
| Logical reads, `rchar` (MB) | 26,157 / 27,061 | 24,209 / 24,571 |
| Physical reads (MB) | 2.2 / 31.6 | 7.0 / 58.7 |
| Physical writes (MB) | 1,070 / 1,115 | 779 / 815 |
| Peak allocation (logged MB) | 1,889 / 1,904 | 1,905 / 1,916 |

The 20 warm ticks skipped 237.59 GB of whole file leaves and hashed
1.04 GB. Across 529 file selections, the planner found 304 matching
prefixes; the other 225 were too short. There were no history-limit,
missing-predecessor or layout misses.
Maintenance stayed between 196 and 218 seconds as the selected files
ranged from 10.29 to 15.75 GB (skipped plus hashed bytes).

As a load check, each warm tick in order was paired with the unused full
tick minimizing the sum of absolute log ratios for the prior journal append
and selected file bytes. All 20 pairs favored incremental mode for both
maintenance and total time. The paired full medians were 315 and 927
seconds. Time of day matters too: during the same UTC hours a day earlier
on 0.323.243, Sitegen already took 125 seconds and the complete tick 931
seconds (17 runs). Physical reads rose across the whole tick, but the
maintenance step's median fell from 139 kB to 4 kB.

The largest remaining maintenance cost is waiting for the shared Delta
stream: 135 seconds of the 141-second spool. Tables account for 91% of
spooled bytes; the counters do not attribute stream time by type. The
deliberate journal count still set the allocation peak in all 20 runs.

**Next:** Compare matched 24-hour windows and repeat as history grows.
Keep daily audit duration and delayed ticks separate. Table prefix reuse
remains open.

## Original documents

| Document | Earliest revision | Merged into main |
|---|---|---|
| [incremental-pack-maintenance-plan.md](incremental-pack-maintenance-plan.md) | [2026-12-18 · `a299fd21`](https://github.com/jmacd/watertown/blob/a299fd21f142b32d83a03d8c7b32d233de97885a/docs/planning/0109-selfmon-incremental-packing/incremental-pack-maintenance-plan.md) | [jmacd/watertown#244](https://github.com/jmacd/watertown/pull/244) on 2026-12-19 |

Related: [0112 Finding the last append to a quiet series](../0112-ordered-appends/README.md#which-step-is-missing)

Previous: [0108 Five-minute water monitoring](../0108-five-minute-water-monitoring/README.md) · [Planning history](../README.md#revisiting-selfmon) · Next: [0110 Semantic instrumentation and agent-assisted observability](../0110-semantic-instrumentation/README.md)
