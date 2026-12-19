# Selfmon: make pack maintenance incremental after an append

**Proposal.** Keep the workload intact. When a long series grows by a small
append, make the payload work of `pond maintain --collapse-versions N` depend
on the append and the unfinished tail of the previous pack. Preserve the
logical series, the ability to recover it and the errors that reveal damage.

**Acceptance example:** With the fixture's threshold of one, pack three
2 MiB file appends into a complete 4 MiB object and a 2 MiB tail. Append
another 2 MiB and reopen the pond. Today
[the prefix reuse test](../../../crates/steward/tests/pack_maintenance_test.rs#L1624-L1793)
already proves that only one new 4 MiB object is **written**. The new
question is whether maintenance can also avoid **reading and assembling**
the first 4 MiB again. Repeat with 100 complete prefix objects and the same
tail. Count the work, verify the resulting pack against a full rebuild and
recover the original byte stream through a fresh reader.

## Why this round

The [November plan and results](https://github.com/jmacd/caspar.water/blob/dc723f0/docs/selfmon-performance-plan.md)
identified expensive discovery and small-append commits.
[Phase timings](https://github.com/jmacd/watertown/commit/3cf700cb) and
[batched discovery](https://github.com/jmacd/watertown/commit/39f20618)
made the next cost visible. The time spent committing the twelve measurement
feeds dropped around the [December 3 upgrade](https://github.com/jmacd/watertown/commit/ad9f75e3).
The time spent processing already selected series kept climbing.

Median per completed Watershop tick, UTC. Durations are seconds. Rows overlap;
spooling and repacking are part of maintenance. MB and GB are decimal.

| Measure | Nov 29 (104 ticks) | Dec 4 (115 ticks) | Dec 16-17 (95 ticks) |
|---|---:|---:|---:|
| Whole tick | 822 | 732 | 899 |
| Maintenance | 129 | 158 | 282 |
| Find series to repack | 6.4 | 6.5 | 8.2 |
| Copy inline payloads into the temporary spool | 36 | 54 | 127 |
| Repack | 68 | 85 | 131 |
| Deliberate full-history journal count | 191 | 191 | 228 |
| Local commits across twelve feeds | 105 | 12 | 13 |
| Logical reads (`rchar`, GB) | 21.19 | 19.76 | 24.98 |
| Physical writes (MB) | 645 | 742 | 1,006 |
| Largest logged Pond allocation peak (MB, not RSS) | 1,179 | 1,324 | 1,760 |

The windows were the 24 hours ending Nov 30 01:38, the Dec 4 UTC day and
the 24 hours ending Dec 17 05:47:21 UTC. Match the [runner](https://github.com/jmacd/caspar.water/blob/5b9bedd/config/scripts/run-selfmon.sh)
and [journal counters](https://github.com/jmacd/caspar.water/blob/5b9bedd/README.operations.md#selfmon-io-diagnostics)
by service invocation. `read.seconds` in `_self.jsonl` measures the current
tick; `sitegen.seconds` and `tick.failures` describe the previous one.
Use the journal for the current tick's outcome. Logical reads include cache
hits; the December median physical read was only 2.3 MB.

**How much history did a small append revisit?** We reconstructed 94 passes
in the last window using consecutive compaction sequences and the Delta
snapshot's version metadata. We excluded the reserved log and index. For
each series changed since the previous pass with more than 100 live versions,
we summed the sizes of all its inline versions (under 64 KiB). Both the
predicted series count and byte sum matched `pack/discover selected` and
`pack/spool inline_bytes` in all 94 passes. This reconstruction describes
this pond, not a new selection rule.

- A median pass followed 3.07 MB of new user-series data. The 25 selected
  series represented about 87,857 versions and 9.73 GB of history. That
  last number is the sum of version sizes, not measured disk traffic.
- The spool held 511 MB, including only about 121 kB of new inline data in
  the selected series. Even charging **all** new user-series bytes to the
  spool, the median older share was 99.4%. New pack writes were 40 MB.
- Spooling took 3.5 times as long as in November for 1.8 times the bytes.
  Measure query, per-row and temporary-file costs separately before
  attributing that difference to any one of them.

**What about the Parquet footer fix?** Watershop installed
[jmacd/watertown#242](https://github.com/jmacd/watertown/pull/242) at
08:40 UTC on Dec 16. We split the period through Dec 17 05:47 at the next
install (17:40 UTC), then compared those same hours a day earlier. We took
only complete ticks and omitted the first in each window. The median tick
went from 904 to 897 seconds (80 vs 81 runs); Sitegen went from 127 to 112
seconds. The daily drop had already started before installation. These
observations show no new slowdown at that release and do not isolate its
benefit. Leave the footer fix in place.

## Where the work repeats

At [the investigated revision](https://github.com/jmacd/watertown/tree/84e2dcc8),
an append changes the series manifest hash. [Discovery](../../../crates/steward/src/pack_maintenance.rs#L364-L417)
looks for a complete pack under **that hash**. Without one it counts one
physical object per leaf. Once the series qualifies, [maintenance](../../../crates/steward/src/pack_maintenance.rs#L1560-L1644)
requests every leaf-bearing version. [One Delta scan](../../../crates/steward/src/content_tree/series/rows.rs#L78-L219)
spools inline content; the repacker also opens external blobs. It rebuilds
and hashes the objects before [the store](../../../crates/steward/src/pack_store.rs#L148-L168)
can recognize identical bytes and skip a write.

Keep metadata work distinct from payload work. The existing survey still
needs all live series for garbage collection, and a whole-range index still
describes every leaf. This proposal targets repeated payload processing.

## 1. Measure work at the read boundary

Extend the existing [phase summaries](../../../crates/steward/src/maintenance.rs#L39-L76)
for `pack/discover`, `pack/spool` and `pack/repack`.
Separate files from tables and record requested versions, payload rows and
bytes returned by Delta, bytes spooled, external bytes read, prior pack bytes
read, bytes hashed or decoded, objects reused and bytes actually written.
Include the cost of finding and verifying an old pack. Count why a series
took the full path. Keep output aggregated per pass.

Start with the [existing maintenance fixtures](../../../crates/steward/tests/pack_maintenance_test.rs).
Compare cold, settled, one-append and multiple-append runs across a reopen.
Hold the tail and append fixed while growing history. Include small inline
measurements, large external journal leaves and a mixture in one pass.
Establish which work grows before changing selection. A smaller spool alone
is inconclusive if Delta still fetches and discards all the old payloads.

## 2. Prove a reusable prefix before requesting content

Under the existing write lock and survey snapshot, plan each selected series
once. Start with file series. Follow the parent hashes of [ordinary append
segments](../../../crates/steward/src/content_tree/incremental.rs#L197-L298)
to look for the most recent complete local pack, allowing several appends
between passes. First run the planner without changing the payload requests.
Measure how often it finds a usable predecessor and how much work it predicts
would disappear. Cap the search so a cold pond never needs to walk back to
genesis for every series. Keep the full rebuild for a lookup limit, missing
optional pack, ineligible layout or valid history that is not an extension.

Verify the old index under its own content address and old manifest.
Compare the ordered prefix against the current authoritative fold: leaf
hashes, counts, event bounds, logical attributes, payload kind and applicable
schema fingerprints. Extending the old frontier with the suffix must recover
the current manifest exactly. A node ID, version watermark, modification
time or matching byte count alone proves none of this. Propagate I/O errors,
malformed indexes, contradictory proofs and missing advertised objects.

**Integrity decision before enabling reuse:** Today's [repacker](../../../crates/steward/src/pack_maintenance.rs#L20-L35)
recomputes every claimed leaf hash from live content. [Manifest verification](../../../crates/sync-store/src/content/series_pack.rs#L1026-L1040)
alone cannot detect damaged source bytes or a corrupt physical object. Specify
what proves the reused bytes are still valid, where corruption is detected,
and what a failed check prevents. Exercise damage to both the source and
the packed copy. If skipping a read would weaken that guarantee, retain
the full path and bring the tradeoff back for review. Never report a cache
hit on the strength of a filename or a layout marker.

If the prefix cannot safely be skipped, use the phase data to investigate
the full path instead. In particular, separate the cost of the long version
predicate and one-row output batches from copying payloads. A faster scan
that still verifies every leaf is useful, but record it separately from
incremental packing.

## 3. Rebuild the file tail, then evaluate tables

For an approved prefix, retain complete 4 MiB object spans. Rebuild the old
partial object and new bytes together. A leaf may straddle the cut: verify
the entire crossing leaf as needed and feed only its tail bytes into the
new accumulator. Count boundary work separately. Derive the shared spool
request from this plan, including full rebuilds in the same pass. Keep at
most one payload scan, bounded streaming memory and the existing no-op path.

Publish a new parentless, whole-range index for the **current** manifest.
Use the same deterministic layout and verification as a full build. Preserve
[objects first, index last, then reclamation](../../../crates/steward/src/pack_maintenance.rs#L1481-L1526).
Keep the old pack available through the [reader grace period](../../../crates/steward/src/pack_store.rs#L648-L692).
Sweep only after every replacement is durable and all retained indexes
have been checked for shared objects. Ordinary pushes, incremental pulls
and explicit consolidated publication keep their existing contracts.

Keep tables on the full path until separate counters justify extending reuse.
For tables, a safe cut must respect schema transitions, canonical dictionary
handling, row limits, the byte safeguard and layout version. Rebuild from
the first affected object; require the same rows, schema fingerprints and
deterministic object boundaries as a full repack. Stop for design review if
either path requires a new persisted format or a different recovery protocol.

## 4. Qualify the change

**In CI**, run the incremental and full paths from equivalent snapshots.
Compare object hashes, spans, leaf descriptors, index bytes, logical roots
and a fresh `fetch_object_graph` / `rebuild_pond` round trip. Check the
pack-only operation leaves Delta version, transaction sequence and user
rows untouched. Cover exact boundaries, a crossing leaf, empty and repeated
appends, changed history, missing or corrupt inputs, interrupted publication,
retry, shared objects and repeated GC. An unchanged second pass writes no
pack and fetches no series payload.

**Cost gate:** For the fixed-tail fixture, increasing the number of complete
prefix objects must not increase payload reads or rehashing on the eligible
path. Include old pack reads and any additional verification. Measure
metadata separately. Preserve the full path as the correctness comparison.

**On Watershop**, compare at least five completed warm ticks at comparable
input sizes, then matched 24-hour windows on the native Debian builds.
Record actual install times, separate the first catch-up tick and exclude
ticks spanning upgrades. Report median and p95 wall time, CPU, logical and
physical I/O, peak allocation, failures, series selected, new bytes and
phase counters. Repeat as retained history grows. Require less spool and
repack work, lower maintenance time and no new failures or compensating
increase elsewhere. Record the result, including misses, in this effort's
[README](README.md).

Keep the one-minute timer, pre-tick maintenance, threshold of 100, twelve
independent feed transactions, retention, full-history journal count and
dashboard. No pond reset or cache clearing. The count alone took nearly
four minutes; success here means cheaper maintenance for the same stress
test, not a promise of one-minute ticks.
