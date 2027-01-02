# 0112 - Ordered appends and latest-row reads

**Partial** · First record: 2026-12-27 (UTC)

Can Watertown read the last observation from each of six independently
updated table series without visiting their histories? When does that
also answer "which observation has the greatest timestamp?"

## Starting point and outcome

**2027-01-02 UTC · [SQL time windows](#sql-time-windows).**
The development branch uses the shared range tree for time predicates
on native table series. The provider can reopen the same series from
the saved SQL schema without listing its versions.

**2027-01-02 UTC · [Shared series structures](#shared-series-structures).**
The development branch uses one leaf representation and one append
frontier across storage, replication and queries. Complete listings are
shared across readers in one transaction generation.

**2027-01-01 UTC · [Selecting logical leaves](#selecting-logical-leaves).**
The development branch replaces the one-commit rule with a check of
each selected leaf in the reader's transaction. The [direct latest
read](#reading-the-range-index-after-reopen) can skip whole pages of
the saved index. A full snapshot still describes every occurrence.

**2026-12-31 UTC · [One commit after capture](#one-commit-after-capture).**
The adapter can carry saved footers across an unrelated commit or
extend them after a verified append. It checks local record names
separately from logical series membership.

**2026-12-31 UTC · [Reusing footer evidence after reopen](#reusing-footer-evidence-after-reopen).**
Reopening the same snapshot reduced capture from four pressure files
to zero. Both captures opened one commit-log file to verify the series.

**2026-12-31 UTC · [Latest by event time on a captured snapshot](#latest-by-event-time-on-a-captured-snapshot).**
[jmacd/watertown#274](https://github.com/jmacd/watertown/pull/274) merged
the latest-version and raw table reads. The next question is which rows
have the greatest eligible observation time, even when a later append
has an earlier timestamp. After opening four files for snapshot capture,
the explicit query opened two for a tie, one for the late observation
and zero for an empty window.

**2026-12-29 UTC · [Explaining a cold read](#explaining-a-cold-read).**
Sprintr now distinguishes a search without a usable version hint from
a second search after the first found no live payload. It also records
whether a pending append needed a committed lookup.

**2026-12-29 UTC · [Six wells outside the sample](#six-wells-outside-the-sample).**
Without a version hint for any of the six requested wells, discovery
opened their 12 files and none of the other 64 wells' histories.

**2026-12-29 UTC · [Reading a native table by path](#reading-a-native-table-by-path).**
The path-based read opened one pressure file at 10, 100 and 1,000
prior versions. The hook read one sample file and one decision file
after reopen, then neither on a repeat tick.

**2026-12-29 UTC · [Explicit latest-version reads](#explicit-latest-version-reads).**
The provider opened one pressure file at all three history sizes for
`LatestVersion`. This selects one physical version, which can contain
many rows. An all-versions query for the greatest observation time
still needs its own evidence.

**2026-12-29 UTC · [Cold discovery from six file IDs](#cold-discovery-from-six-file-ids).**
After [jmacd/watertown#267](https://github.com/jmacd/watertown/pull/267)
established the cost of saved answers, a grouped query starting with
just file IDs used Delta statistics to open six files instead of
8, 10 and 12. The same six files supplied the decisions.

**2026-12-28 UTC · [Six decisions and their observation times](#six-decisions-and-their-observation-times).**
Both test producers [matched full replay at `7c653d0e`](https://github.com/jmacd/watertown/actions/runs/52391355182/job/162056447652).
With six answers saved in memory, a late append required one pressure
file at all three history sizes. Grouped discovery opened the same
series files as replay. The second producer uses an
[0111 hook](../0111-pre-commit-hooks/README.md#a-late-pressure-reading)
to derive the decision from a pending sample. The [disk-backed follow-up](../0111-pre-commit-hooks/README.md#committed-answers-across-a-rejected-write)
confirmed reuse after both commit and rollback with one prior decision per series.

**2026-12-28 UTC · [Quiet-tick milestone](#quiet-tick-milestone).**
[jmacd/watertown#255](https://github.com/jmacd/watertown/pull/255)
stops at recovering the existing per-report ledger across processes.
Each tick still evaluates all six checks and their freshness. This ledger
remains the reference for the [six-series comparison](#compare-two-uses-of-the-same-prefix).
The production alert rollout belongs to [0108](../0108-five-minute-water-monitoring/README.md).

[0103](../0103-typed-queries/README.md) gave queries a vocabulary for
time ranges, ordering and late changes. [0094](../0094-rollup-storage/README.md)
made rollups repairable. [0097](../0097-logical-series/README.md) separated
logical append order from physical layout. None of those properties alone
establishes chronological order at a table writer.

The [0108 quiet tick comparison](../0108-five-minute-water-monitoring/README.md#quiet-tick-cost)
on [jmacd/watertown#255](https://github.com/jmacd/watertown/pull/255) found
that reconstructing 24 transitions took longer than evaluating six water
checks. Even the plain write slowed down. The [0111](../0111-pre-commit-hooks/README.md)
producer makes a useful first client: it owns the order of its decisions
even when sensor observations arrive late.

**2026-12-28 UTC · [Verified appends](#extending-a-saved-result).**
The experimental alert hook can [reuse an unchanged ledger](#reuse-on-a-quiet-tick)
and process only the new transitions after a verified append.
[Measuring Delta reads](#measuring-delta-reads) showed one ledger file
per suffix lookup at all three history sizes. Finding the committed
snapshot opened 7, 13 and 29 commit-log files, confirming the
[growing scan identified with Sprintr](#finding-the-commit-tip).
With Delta file statistics the same lookup opened one at each size.
TLogFS [reuses the writer's metadata](#reserving-the-next-version) for allocation
and [checks a suffix of the byte stream](#resuming-a-byte-stream)
before reading older revisions. After commit, [a matching export](#publishing-one-commit)
can reuse the new leaf without recounting the log. [Checkpoint publication](#appending-a-checkpoint)
reads the end of the local history; verification reads the whole file.

**2026-12-28 UTC · [Reopening Delta](#reopening-delta).** Periodic
checkpoints reduced the 24-transition snapshot load from 31 log files
to two in case 065. [Pond startup](#recovering-transaction-sequences)
shares one data snapshot between identity and sequence recovery. A
marked single-owner commit can supply the sequence in one read. One
[matching active partition](#confirming-pond-identity) can confirm the
pond ID without building a second inventory.

**2026-12-28 UTC · [Direction adopted](#end-to-end-incremental-query-planning).**
The [range prototype](#incremental-range-index) and [six-series control](#six-heads-after-reopen)
[passed in CI at `2b2e4f4a`](https://github.com/jmacd/watertown/actions/runs/52223548460/job/161494815996).
Both are test-only comparisons. General latest-row planning remains open.

**2026-12-28 UTC.** [Series metadata and instrument deployment windows](metadata-and-deployment-windows.md)
develops the distinction between facts about an append, obligations of
future writers and an operator's choice of site readings. It follows
[0014](../0014-typed-metadata/README.md), the removal of
[0030](../0030-temporal-overrides/README.md) and the [HydroVu archive](../0057-hydrovu-archive/README.md).
[Case 105](../../../testsuite/tests/105-instrument-deployment.sh)
[passed in CI](https://github.com/jmacd/watertown/actions/runs/52205459570/job/161436813593)
with today's inclusive joins. Exclusive handoffs and contract inheritance
remain proposals.

## End-to-end incremental query planning

**Decision, 2026-12-28 UTC.** Make the work of discovering and reading
an append depend on what changed and what the query needs. Start with
ordered appends and latest-row reads. The alert monitor is the first
client; the shared storage and query layers own the optimization.

Carry evidence up from the writer. Push query constraints down before
opening the objects they can exclude.

| Layer | Evidence from the write | Use at read time |
|---|---|---|
| Parquet | Schema, row-group statistics and any verified key order | Read the required columns and candidate row groups. Apply the exact filter to their rows. |
| TLogFS | Record identity, logical leaf, time column, precision and known event-time range | Select live versions before opening their payloads. Keep candidates whose ranges are unknown. |
| Delta Lake | Committed files, pond and directory partitions, node and version statistics | Restrict the scan to the caller's snapshot and eliminate unrelated files before reading records. |

Use [Steward's existing manifest map and append proofs](#reuse-the-incremental-paths)
to recognize unchanged inputs and verified extensions across transactions.
An inline table's footer is inside the Delta record. Carry enough evidence
outward to skip that record without reading the footer first. A range
alone never establishes row order.

**First milestone: a quiet tick.** With a verified prior result, unchanged
ledger and recipe, and no pending ledger writes, recover the same state as
full replay with **zero historical versions enumerated, zero segment
lookups and zero ledger payload reads**. Still evaluate the current
observations and their freshness. Count the work of finding the snapshot
and checking identity, even on a hit.

Then [compare one append and restart](#compare-two-uses-of-the-same-prefix)
at 10, 100 and 1,000 versions. Check the last decision by producer sequence
and the latest eligible observation by event time against their respective
full reads. Keep late arrivals, ties and read failures visible. Choose
the ledger layout and any additional persistent index from those results.

### Quiet-tick milestone

[Case 065 at `70ffa2b9`](https://github.com/jmacd/watertown/actions/runs/52360506975/job/161950943983)
used the same three days of readings with and without twelve pressure
alarm and recovery pairs. The six decisions and their evidence matched.
The first read after the 24th transition processed one new row. Warm
reads listed zero versions and decoded zero rows. Removing the summary
replayed all 24 rows and produced the same snapshot as reuse after an
unrelated commit. Damaging the summary stopped the hook.

| Prior transitions | Plain write | Hooked write | Ledger | Six checks |
|---|---:|---:|---:|---:|
| 0 | 428.3 ms | 1,033.9 ms | 0.020 ms | 493.1 ms |
| 24 | 433.7 ms | 965.0 ms | 18.651 ms | 415.0 ms |

These are medians of three fresh-process samples in a debug image.
The [earlier increase in check time](https://github.com/jmacd/watertown/actions/runs/52356601018/job/161937570665)
did not repeat. These timings exclude pond open, backup and delivery.
Use equal results and the work performed as the acceptance criteria.

[`dda63eaa`](https://github.com/jmacd/watertown/commit/dda63eaa5309cd344d4c02521cf95c05dd397453)
adds one final check to the two untimed runs. The [store meter](../../../crates/steward/tests/read_after_write/ledger_reads.rs)
must see the commit-log lookup in both processes, **zero ledger files
on reuse and all 24 on replay**. This distinguishes avoiding the reads
from merely returning zero rows. The exact-hit path returns before
segment discovery. [Case 065 at `cbe19cbe`](https://github.com/jmacd/watertown/actions/runs/52374750958/job/161999792053)
confirmed **0 versus 24** for versions listed, rows decoded and ledger
files opened after the unrelated commit.

### Reuse on a quiet tick

[`20cc56e0`](https://github.com/jmacd/watertown/commit/20cc56e0980d260ff622713a71fa4e70df546977)
shares the [committed parent](../../../crates/steward/src/guard/series_identity.rs)
between the query and commit preparation. A point lookup in the parent's
manifest map identifies the series even when a sibling changed. The
[provider checkpoint](../../../crates/provider/src/version_cache/summary.rs)
holds one checksummed result per file and computation. Its key includes
the complete file identity, series hash and recipe. Pending appends
bypass both reads and writes of that checkpoint.

The [alert hook](../../../crates/sitegen/src/monitor/alerts.rs) saves only
the result of replaying committed transitions: the active flag and last
sequence for each check and signal, plus the total row count. It always
evaluates the readings again. Delivery continues to read the original
transitions. At [`54d4caac`](https://github.com/jmacd/watertown/commit/54d4caacf72a65da391f778f791cdb94364c1eed),
a missing checkpoint or changed input required replay. The
[identity and rollback cases passed in CI](https://github.com/jmacd/watertown/actions/runs/52233620305/job/161526827820).
Unreadable metadata and damaged summaries fail the operation.

[Case 065](../../../testsuite/tests/065-monitor-cost.sh) distinguishes
prior transitions from rows read in this invocation. It compares reuse
after an unrelated commit with a fresh replay after removing the summary.
The ledger timer includes finding the parent commit and traversing the
map. Zero replayed rows does not establish constant cost for that lookup.

### Extending a saved result

[`5e8e25e1`](https://github.com/jmacd/watertown/commit/5e8e25e144fbfc0ccc3f9fdb8d1b2f9aab06d97b)
uses the last local version as a **seek hint**. [TLogFS](../../../crates/tlogfs/src/persistence/metadata.rs)
asks Delta for metadata after that version in the same pond, partition
and node. Steward appends the candidate leaf hashes in version order to
the previous manifest's frontier. The result must equal the current
manifest's frontier. A gap in version numbers is fine; a skipped logical
leaf invalidates the split. No walk of intervening commits is needed.

The [provider](../../../crates/provider/src/version_cache/summary.rs)
requires a common schema fingerprint across the prefix and suffix.
It opens only the new records and keeps the restricted provider out of
the all-versions cache. A missing prior manifest, unproven extension or
schema change requires full replay. A failed read remains an error.

[`c830f54a`](https://github.com/jmacd/watertown/commit/c830f54af55b40d9453b7f3e645ae2a3f3f72657)
checks producer sequence separately. A late observation can accompany
a new decision. If the decision sequence overlaps the saved state,
the alert fold requests full replay and sorts the complete history.
Case 065 now requires one new row on the first read after the 24th
transition, zero on subsequent reads and 24 after checkpoint loss.
It reports identity lookup time within the ledger timer.

[`3a152d7c`](https://github.com/jmacd/watertown/commit/3a152d7c91db4e0966313d3d17c3c7d061cef5f7)
shares decoded manifest paths across provider contexts in a transaction.
The [six-series comparison](../../../crates/steward/src/guard/series_identity/tests.rs)
holds five series fixed, grows one to 10, 100 and 1,000 versions and
reopens the pond after a single late append at each size. It checks
map-node reads and exact suffix membership. Seeding many versions in one
commit isolates version count from the cost of opening many Delta files.

### Measuring Delta reads

The [case 065 probe](../../../crates/steward/tests/read_after_write/ledger_reads.rs)
holds the change at one transition and grows the ledger to **2, 8 and
24 separately committed versions**. It saves the series identity before
each measured append. A fresh process reopens the on-disk Delta table
through the [instrumented object store](../../../crates/query-foundation/src/testkit.rs)
and checks that the snapshot version agrees with the ordinary open.
These reads take place outside the timing samples.

| Phase | Question |
|---|---|
| Open Delta | How much of `_delta_log` does a data-table reopen read? |
| Resolve path | What does opening the read transaction and locating `/alerts.series` cost? |
| Series identity | How many `.pond-commit-log` objects does finding the current tip open? |
| Suffix metadata | How many ledger objects does the version predicate reach? |
| Exact payload | Which objects supply the last record's bytes? |
| Full listing | Can a fresh session see all the ledger objects and identify the same final record? |

The [CI report](../../../.github/workflows/integration-tests.yml) counts
distinct files with successful data reads per phase. A ranged GET counts
toward total GETs. Bytes include metadata such as Parquet footers. A
file may appear in several phases. The probe checks the exact payload's
length and hash and requires the control to read every ledger file.
The optimized phases report their actual counts so a growing scan stays
visible even when the right row comes back.

This measures requests at the Delta store, not disk-cache misses or the
entire command. The initial pond open, control table, local manifest map,
alert summary file and sensor queries are outside the meter. The exact
payload phase reads one inline version directly; it does not price all
the inner Parquet reads a SQL query might make.

**Before commit-tip pruning, 2026-12-28 UTC.** [Case 065 at `b93cfe15`, attempt 1](https://github.com/jmacd/watertown/actions/runs/52343274556/job/161891823751)
passed after the probe began sorting the underlying filesystem's Delta
listings. Each cell shows **distinct files / GETs / bytes returned**.

| Phase | 2 transitions | 8 transitions | 24 transitions |
|---|---:|---:|---:|
| Open Delta | 9 / 18 / 59,704 | 15 / 30 / 90,202 | 31 / 62 / 171,638 |
| Resolve path | 7 / 48 / 40,756 | 7 / 48 / 40,756 | 7 / 48 / 40,756 |
| Series identity | 7 / 28 / 42,619 | 13 / 52 / 82,369 | 29 / 116 / 188,449 |
| Suffix metadata | 1 / 3 / 8,212 | 1 / 3 / 8,212 | 1 / 3 / 8,212 |
| Exact payload | 1 / 1 / 3,613 | 1 / 1 / 3,613 | 1 / 1 / 3,613 |
| Full listing | 2 / 6 / 16,399 | 8 / 24 / 65,596 | 24 / 72 / 196,788 |

The suffix query and the payload read each reached one ledger file.
At 24 transitions the identity lookup alone returned almost as many
bytes as listing every ledger version. All 29 files in that phase
belonged to `.pond-commit-log`. Opening `_delta_log` also grew, even
before resolving a path. These are two separate costs.

### Finding the commit tip

**2026-12-28 UTC.** In the [case 065 report at `56f463d3`](https://github.com/jmacd/watertown/actions/runs/52238380319/job/161541943018),
the first read after 24 transitions decoded one row. Subsequent reads
listed zero ledger versions and decoded zero ledger rows. The median
ledger time was 70.974 ms, including 70.631 ms to identify the series.
What did finding the snapshot cost as the pond grew?

The [Sprintr artifact](https://github.com/jmacd/watertown/actions/runs/52238380319/artifacts/18028208812)
from attempt 1 contains two successful `pond copy` commands on the
same history pond, before and after the 24 transitions. These commands
use the same [parent lookup](../../../crates/steward/src/guard/series_identity.rs)
as the hook. Both detailed threaded recordings were complete, with
matching file hashes, event counts and unique addresses (1,507 and
2,246). The fixture's own process is outside these recordings.

| Execution GUID | Plan root | Scan end | Log files | Scan rows | Bytes scanned | Root end | Result rows |
|---|---|---|---:|---:|---:|---|---:|
| `53605f8f01e0444d96a183b7279e46d6` | 464/142 | 467/88 | 4 | 4 | 5,870 | 464/170 | 1 |
| `4b72f4f7982f4b49a21773f909a1f064` | 1158/142 | 1162/291 | 29 | 29 | 60,230 | 1158/170 | 1 |

Addresses are thread/record within each execution. Follow
`datafusion.plan_node` and `datafusion.parent_node` from the source
partition through `SortExec(TopK)` to the root. In that partition's
trace and span, count distinct `metadata get` paths for the reserved
log node. Read `datafusion.output_rows` and `datafusion.bytes_scanned`
once on its complete end event. The two copies wrote different inputs;
compare the tip query, not total command times. These are DataFusion
counters, not physical disk reads. The separate log-writer and
transparency-log queries still have their own costs.

In [`64e5e00a`](https://github.com/jmacd/watertown/commit/64e5e00a474d5d3c95a96832c6353b276b46bb84),
the [TLogFS lookup](../../../crates/tlogfs/src/persistence/metadata.rs)
examines at most 64 active file descriptions already in the pinned
Delta snapshot. A nonempty file containing only the requested node,
with non-null versions and no deletion vector, proves the winning
version is at least that file's minimum. The [two reserved readers](../../../crates/steward/src/content_tree/commit_log.rs)
keep `ORDER BY version DESC LIMIT 1` and add `version >= minimum` when
they have such evidence. A newer file without statistics stays eligible.
With no evidence, the original query runs. File order affects how much
work this saves, never which row wins.

**After pruning, 2026-12-28 UTC.** [Case 065 at `f5b159ed`, attempt 1](https://github.com/jmacd/watertown/actions/runs/52346722574/job/161903626489)
used the [same probe and layout](#measuring-delta-reads). All five
other phases returned the same file, GET and byte counts as before.

| Series identity | Commit-log files | GETs | Bytes returned |
|---|---:|---:|---:|
| 2 transitions | 1 | 3 | 6,574 |
| 8 transitions | 1 | 3 | 6,589 |
| 24 transitions | 1 | 3 | 6,589 |

At 24 transitions this took the lookup from 116 GETs to 3. The
[next run at `8ca13fbd`](https://github.com/jmacd/watertown/actions/runs/52348101370/job/161908370546)
reported the same counts. The one-file requirement applies to this
layout. The reader can visit more files when the sample is less useful.

### Reopening Delta

**2026-12-28 UTC.** [0070's journal experiment](../0070-journal-memory/deltalake-efficiency.md)
found 1,390 data log entries and no checkpoints. [0075](../0075-sync-cost/efficiency-priorities.md)
described a checkpoint every ten versions. The [case 065 run at `071031e2`](https://github.com/jmacd/watertown/actions/runs/52350950638/job/161918160454)
still opened 9, 15 and 31 files under `_delta_log`. With the additional
size and collapse statistics, the last open read 189,630 bytes in 62 GETs.

The [fixture](../../../crates/steward/tests/read_after_write/monitor.rs)
and ordinary scoped writes commit through the transaction guard.
The interval check lived behind [Ship::commit_transaction](../../../crates/steward/src/ship.rs),
which requires another mutable borrow of the ship that lent out the guard.
The [factory writer](../../../crates/steward/src/guard/post_commit/factories.rs)
commits its own data transaction. Neither path reached the check.

[`74ada87f`](https://github.com/jmacd/watertown/commit/74ada87fedf9ca2c8e83d0b589255c36f072c01b)
keeps Delta's implicit expired-log cleanup out of [ordinary data appends](../../../crates/tlogfs/src/persistence/commit.rs).
Creating a checkpoint can make older JSON commits eligible for deletion.
[Explicit maintenance](../../manual/guides/operations.md#housekeeping)
retains responsibility for cleanup and vacuum.

[`eeebf389`](https://github.com/jmacd/watertown/commit/eeebf389535c4d158f5f590ba4f4db94b11e0277)
shares [post-commit publication](../../../crates/steward/src/guard/post_commit.rs)
between both writers. Under the write lock, after recording the durable
commit, Steward applies the [existing interval](../../../crates/steward/src/maintenance.rs)
to the finalized data Delta version. A failed checkpoint is reported
separately. Reads and idle writes skip publication.

[Case 065 at `70ffa2b9`](https://github.com/jmacd/watertown/actions/runs/52360506975/job/161950943983)
distinguishes JSON commits and checkpoint Parquet files within the
Delta log totals. The preceding [run at `07a88e9c`](https://github.com/jmacd/watertown/actions/runs/52356601018/job/161937570665)
used the same layout before periodic checkpoints.

| Transitions | Log files before | Log files after | JSON after | Checkpoints after | GETs after | Bytes after |
|---|---:|---:|---:|---:|---:|---:|
| 2 | 9 | 9 | 9 | 0 | 18 | 64,596 |
| 8 | 15 | 6 | 4 | 1 | 20 | 79,125 |
| 24 | 31 | 2 | 0 | 1 | 12 | 87,158 |

The log totals include the checkpoint pointer when read. The last
sample landed on a checkpoint boundary. Between boundaries, readers
also replay newer JSON commits. The checkpoint still represents the
active file inventory. All three identity lookups used one commit-log
file, and the full listing still found every ledger version.

### Recovering transaction sequences

**2026-12-28 UTC.** The case 065 meter starts after the initial pond
open. [0005](../0005-delta-table-reuse/README.md) addressed earlier
repeated opens. [0063](../0063-cross-pond-import/README.md) and the
[remote redesign](../0077-remote-redesign/README.md) explain why the
data table may hold more than one pond's history.

[`69dcdcad`](https://github.com/jmacd/watertown/commit/69dcdcad44cfe0e0a4080bc4d444ff7f932e162a)
reuses the data table opened by [Steward](../../../crates/steward/src/ship/bootstrap.rs).
With multiple pond partitions, the oldest named local transaction
identifies the pond. The same pass recovers the maximum sequence for
each owner. An empty restoration scaffold uses the cached control ID.
Legacy transactions without a pond ID count toward the resolved local
sequence.

[`a2d6d7e8`](https://github.com/jmacd/watertown/commit/a2d6d7e8197b29b22932ccaa7f8fd8ebb924e41f)
adds `pond_single_sequence_base` beside `pond_txn` in the Delta commit
metadata. The [writer](../../../crates/tlogfs/src/persistence/commit.rs)
can mark an advancing local write after an empty table or a prefix with
one named sequence owner. A foreign data partition alone says nothing
about who assigned the transaction sequence.

[Recovery](../../../crates/tlogfs/src/persistence/startup.rs) starts at
the loaded version. A marked commit at version `N` covers the earlier
sequence history only if it was prepared at `N - 1`. A retry that
lands later must include intervening imports. Unmarked commits still
contribute their own sequences. If cleanup left a gap, list the
remaining older JSON files rather than assuming they all expired.
Malformed transaction metadata fails recovery.

The [comparison](../../../crates/tlogfs/src/persistence/metadata_query_tests.rs)
holds two snapshots open while a newer transaction lands. After snapshot
loading it requires one GET for a marked tip, two for a maintenance
commit after that tip, and no directory listings in either case. A
second history includes foreign sequence 91, unnamed sequence 7, a
retention gap and a retried local write. The next local write must
advance to 8 and preserve 91 across reopen. [Both passed at `a0e6261e`](https://github.com/jmacd/watertown/actions/runs/52364768438/job/161965508380),
along with stale control ID repair and rejection of malformed transaction
metadata.

### Confirming pond identity

**2026-12-28 UTC.** At `a2d6d7e8`, confirming the pond ID still built
an Arrow table from every active Delta file. This work occurs in memory
after loading the snapshot, so a count of store GETs misses it.

[`4c4e0e25`](https://github.com/jmacd/watertown/commit/4c4e0e2576398ff241582dc7e4084319ef9cb3f5)
uses the oldest named local writer found during [sequence recovery](#recovering-transaction-sequences).
[TLogFS](../../../crates/tlogfs/src/persistence/startup.rs) checks up
to 64 active file descriptions in the same snapshot. If any file's
`pond_id` matches that writer, the answer is the same whether the
writer owns every file or shares the table with other ponds.

On a miss, the full inventory decides. A local transaction can write
only foreign data. If those are the only active files, the sole partition
owner wins. An empty scaffold still uses the control ID. Standalone
identity inspection keeps the full lookup for comparison.

The [startup cases](../../../crates/tlogfs/src/persistence/metadata_query_tests.rs)
require the first file to confirm both single-pond snapshots. They
compare cached opens with standalone inspection as an empty scaffold
gains a foreign partition and then a local one.
[Both cases passed at `23748682`](https://github.com/jmacd/watertown/actions/runs/52409619095/job/162118127620).

### Reserving the next version

**2026-12-28 UTC.** The [same two captures](#finding-the-commit-tip)
also show the cost of appending to `.pond-commit-log`. Before the write,
the byte writer needs the end of the live stream and the version allocator
needs the greatest physical version. A historical merge or an empty
append can make those different rows.

| Command | Metadata sort: root / scan end | Allocation aggregate: root / scan end | Files in each | Bytes scanned: sort / aggregate |
|---|---|---|---:|---:|
| Copy pressure | `464/229` / `469/70` | `464/268` / `467/157` | 4 | 1,256 / 468 |
| Copy unrelated file | `1158/229` / `1161/189` | `1158/268` / `1163/232` | 29 | 9,106 / 3,393 |

Compare the sets of `metadata get` paths on the completed source
partitions, not just the counts. The sets match exactly in each pair.
The [writer](../../../crates/tlogfs/src/persistence.rs) called both
operations under the same transaction lock. The [candidate query](../../../crates/tlogfs/src/persistence/metadata.rs)
already returned `version`, `collapsed_from` and `collapsed_through` for
every committed revision, including the rows skipped during tail selection.
The later aggregate at `1158/335` (scan end `1161/285`) saw **30** files:
the [transparency-log export](../../../crates/steward/src/content_tree/commit_log.rs)
runs after commit and needs the new snapshot.

[`1eee4652`](https://github.com/jmacd/watertown/commit/1eee4652188327d924421634903ceebc98cab19b)
uses the committed candidates to initialize the allocator. Pending
imports and reservations still advance its local position. The
[cold-writer case](../../../crates/tlogfs/src/persistence/metadata_query_tests.rs)
requires a single history scan, resuming bytes from version 3 while
reserving 8 after an empty version 7. This removes the allocation scan;
the first pass still grows with retained history.

### Resuming a byte stream

**2026-12-28 UTC.** [`f1cb3c1a`](https://github.com/jmacd/watertown/commit/f1cb3c1ac50f99a7e4c47810b7d53b13149f8fd7)
uses the [Bao block size](../../../crates/utilities/src/bao_outboard.rs)
to choose how far back to look. The previous outboard gives the cumulative
length. Only the unfinished block needs bytes from prior appends. A full
16 KiB of live data covers every possible remainder.

The [commit writer](../../../crates/tlogfs/src/persistence/commit.rs)
records logical sizes and collapse statistics in new Delta Add actions.
Within the same 64-file sample used for the commit tip,
[TLogFS](../../../crates/tlogfs/src/persistence/metadata.rs)
counts `minimum size * row count` for files with known sizes and no
merges. It works back from the greatest minimum version until it has
one block. The query keeps that version and above, **plus every row
carrying either collapse endpoint**, including older imports.

After adding pending rows, the writer checks live bytes in stream order.
Only loose rows before the chosen version could be missing. They cannot
hide later content or affect the version and collapse maxima. If a merge
leaves the suffix short, the writer repeats discovery over full metadata.
With too little evidence it starts with full metadata. Old files without
collapse statistics can still cost a read even on a hit.

The [physical-read comparison](../../../crates/tlogfs/src/persistence/metadata_query_tests.rs)
requires the cold writer to open three of four files: versions 5 and 7
supply the partial block and empty version 12 requires reserving 13.
A fresh full read must open all four and return the same outboard. A
second case imports a merge at version 2 covering 3 through 7; the writer
must recover the prefix before that merge. [Both passed at `071031e2`](https://github.com/jmacd/watertown/actions/runs/52350950714/job/161918160574).
The [case 065 identity probe](#measuring-delta-reads) measures a separate
read, not the cost of opening a byte writer.

### Publishing one commit

**2026-12-28 UTC.** [0084](../0084-incremental-content-tree/unified-pond-storage-architecture.md)
made the pond's commit log authoritative. The transparency-log tiles
are a derived export. The [30-file scan](#reserving-the-next-version)
after commit counted leaves and found the last version so that Steward
could read back the commit it had just written.

[`b3575521`](https://github.com/jmacd/watertown/commit/b3575521cef561068d010cdfc33d0e58e57d718d)
passes the [reserved writer's bytes](../../../crates/steward/src/guard/reserved_nodes.rs)
through both primary and factory commits. [TLogFS](../../../crates/tlogfs/src/persistence.rs)
checks for a single local log row with the expected content hash in the
root partition and no external Adds. The [exporter](../../../crates/steward/src/content_tree/commit_log.rs)
checks that the finalized Delta snapshot immediately follows the one
used for preparation.

`cache/tlog-export` holds one digest of the last published checkpoint,
Delta version and commit hash. The writer compares it with the checkpoint
on disk, the previous snapshot version and the new commit's parent.
A match permits publishing just the new leaf. The checkpoint counts
leaves independently of both transaction sequences and Delta versions.
Steward replaces the receipt only after the tile writer succeeds.
Missing or stale evidence, ambiguous writes and compaction use the
existing [reconciliation path](../../../crates/steward/tests/tlog_materialize_test.rs).
A receipt I/O or decode failure also reports the error. A failed export
leaves the data commit intact.

The comparison starts the Delta meter after local commit and suppresses
factory dispatch. It requires zero data-store GETs on a match, positive
reads after receipt loss or damage, and identical tile leaves to a full
read in every case. [It passed at `4628af08`](https://github.com/jmacd/watertown/actions/runs/52354281662/job/161929579354),
alongside recovery from a lagging or deleted export. The meter excludes
local files: at that revision, checkpoint publication still read the full
`checkpoints` history before appending a line.

### Appending a checkpoint

**2026-12-28 UTC.** [0107](../0107-cleanup-dec-2026/debt-ledger.md#1-errors-that-become-ordinary-results)
distinguished a torn final line from a malformed complete record.
[`2dc0e583`](https://github.com/jmacd/watertown/commit/2dc0e5832caab64314199fa07e29313069b2fd3a)
separates the decision to append from a full history check.

Both [tile writers](../../../crates/sync-store/src/tlog/tiles.rs) use
[the same history append](../../../crates/sync-store/src/tlog/checkpoint.rs).
It reads backwards in 1 KiB blocks until it can parse the last complete
line. A malformed last record stops the append. A repeated or smaller
size leaves the file alone, including any torn suffix. A larger size
replaces only that suffix and adds one line. [The comparison passed at `07a88e9c`](https://github.com/jmacd/watertown/actions/runs/52356601049/job/161937571408):
one block at both 100 and 1,000 ordinary checkpoints.

Earlier malformed lines remain visible to [full inspection and verification](../../../crates/cmd/src/commands/tlog.rs).
Run `pond tlog verify` periodically to check each earlier checkpoint
against the current tree. Routine publication leaves those checks to
the verifier.

## Reestablishing a single writer

**2026-12-28 UTC · Design clarification.** Start with one origin per
logical series. The [OpenTelemetry Single-Writer principle](https://opentelemetry.io/docs/specs/otel/metrics/data-model/#single-writer)
identifies one source of truth at a time. For Watertown's observations
we also expect ascending timestamps from that writer. A collector can
receive those points in a different order. The pond write lock serializes
transactions; it establishes neither source identity nor event-time order.

An SDK instance or an instrument deployment can supply a writer for a
period. A handoff names which origin owns each observation time. A
delayed reading still belongs to the original deployment. Closing that
deployment does not establish that every reading has arrived. A restart
may begin a new writer epoch without moving the instrument.

The [Metrics integrator RFC](https://github.com/open-telemetry/otel-arrow/pull/5087)
addresses the harder case of combining writers. It [distinguishes the
writer, original measurement interval and revision](https://github.com/jmacd/otel-arrow/blob/3597b0f375f70ca71f89f97d3811dcbb8849d5e1/rust/otap-dataflow/rfcs/0000-metrics-integrator.md#single-writer-property).
Resolve retries and corrections within an origin before combining
contributions. Sorting two writers' points together cannot do that.
Start with single-origin reconstruction here; leave multi-writer
aggregation and its wire conventions to separate work.

### Two ways to establish an ordered prefix

**HydroVu: assume a complete prefix per device.** Once a completed pull
advances through second `T`, we expect the service to have exposed all
readings through `T`, across parameters. A point first made available
later at or before `T` would violate this assumption. This is the
contract we rely on, not a verified vendor guarantee.

The [collector](../../../crates/hydrovu/src/lib.rs) resumes at `T + 1s`.
[Building a wide row per timestamp](../../../crates/hydrovu/src/models.rs)
orders the fetched points but cannot establish completeness. Verify that
the [page limit](../../../crates/hydrovu/src/client.rs) cannot split the
last second across pulls before treating that second as complete. A
forward-only cursor cannot detect a subsequent backfill. An overlapping
audit can reveal a discrepancy; retain evidence of page completion to
distinguish a service violation from a locally truncated pull. Surface
the device, affected time and cursor. Keep the original observation time
when reconciling the point.

**Collector logs: repair delivery disorder within a declared window.**
Keep source bytes in arrival order. Reconstruct one logical stream across
files and rotations, using a stable origin and an explicit point identity.
The [current gauge reader](../../../crates/provider/src/format/oteljson/documentation.md#full-reference)
keeps the last value per metric and timestamp within one file and preserves
separate rows across files. It drops attributes. Those rules alone cannot
establish writer identity or distinguish a correction from a retry.

Track progress per origin. For a source promising at most `L` of event-time
disorder, let `H` be its greatest **validated** observation time. One policy
can settle times strictly before `H - L`, keeping the exact boundary
repairable. In [0103's inclusive frontier](../../../crates/query-foundation/src/frontier.rs)
that means the last representable tick *before* `H - L`. For `H = 10:30`
and `L = 15m`, 10:15 is still in the unsettled region. This window is
measured against source progress, not elapsed wall time. Check any
proposed advance against the source's clock policy first. One erroneous
future timestamp must not close the window on the rest of the stream.

When materializing a strictly ordered output, sort and reconcile the
unsettled rows before appending a verified prefix. A reader can instead
order the relevant rows at query time and use the provisional tail.
An alert need not wait for settlement. A change to settled history
requires explicit repair or a diagnostic, never silent loss or a false
ordering claim. The [rollup sealing policy](ordered-appends-plan.md#what-the-acceptance-window-means-today)
and the pressure alarm duration remain independent of this window.

### Consistency experiment

Compare a chronological source with the same observations delivered
out of order, split across files and retried across restart. Require
identical settled rows and derived results, with each original archive
preserved byte for byte. Include a point at the window edge, a point
behind it, a clock jump, a writer handoff and a conflicting value with
no revision information. A conflict needs an explicit rule or an error.
For HydroVu, simulate a page split inside a second and a later read that
reveals a previously absent point. Only the latter is a service violation
once completeness of the original pull is established.

## Incremental range index

**2026-12-28 UTC · Experiment.** Ordering is a verified property.
Lateness is a declared tolerance. Pruning is a consequence of evidence.
Start with one origin, retain the observations in arrival order and
answer three questions from the ranges of its nonempty versions:

| Append | Earliest | Latest |
|---|---|---|
| A | 10:00 | 10:05 |
| B | 10:06 | 10:10 |
| C | 10:08 | 10:15 |

1. **Where is the latest eligible observation?** Try C first. If it
   returns 10:15, neither B nor A can improve the answer. If a deployment
   ended before 10:12 and C returns only 10:08, B is still a candidate.
   A recorded upper limit is not itself a qualifying observation.
2. **Which versions can contribute to a window?** For `[10:05, 10:08)`
   keep A and B. C starts on the excluded endpoint. Apply the exact
   predicate to the selected rows.
3. **Which versions need a merge?** For the full stream, A precedes
   the group containing B and C. Sort individual inputs where row order
   is unproven, merge overlapping inputs, then concatenate disjoint groups.
   A later append spanning 10:05 to 10:06 would connect all three. A gap
   in today's snapshot says nothing about future settlement.

Strict event-time appends are the simplest case. Even zero permitted
lateness does not certify order within a batch or resolve equal keys.
Keep the [writer checks](ordered-appends-plan.md#verify-once-at-the-write-boundary)
for a strict declaration. For ordinary input, do not use an expected
lateness window as a reason to skip a version.

### What the prototype does

The [original test-only index](../../../crates/query-foundation/src/statistics/range_index.rs)
in [`25f6c29b`](https://github.com/jmacd/watertown/commit/25f6c29b4eacc066477c820f11ecc464ce963470)
uses [0103's chunk descriptors](../../../crates/query-foundation/src/snapshot.rs)
and [query predicates](../../../crates/query-foundation/src/statistics.rs).
Each append adds one leaf and combines adjacent equal-sized trees, much
like carrying a bit in a binary counter. Each parent covers the minimum
and maximum of its children. One unknown child makes its parent unknown;
the other child still has usable evidence. An empty chunk adds no leaf.
The trees follow append order even when a new point is a month late.

This representation has fewer than `2N` nodes for `N` nonempty chunks.
It creates at most logarithmically many parents on one append, fewer
than one per append on average. A reader starts at the remaining roots,
skips proven misses and visits candidates by descending upper limit.
For a latest read, stop only when the best remaining upper limit is
strictly below an actual matching time. Preserve all tied versions for
the caller's identity policy. Unknown ranges stay eligible. Broad or
interleaved ranges can still require the whole history.

The experiment compares candidate membership and winning versions with
full scans after successive appends, including a late bridge, loose
statistics, ties and a missing range. It checks actual object opens
on three Parquet files and counts summary visits and payload requests
on ordered histories of 10, 100 and 1,000 chunks. It identifies merge
groups; it does not implement a new merge operator.

### Latest by event time on a captured snapshot

**2026-12-31 UTC · [Query foundation](https://github.com/jmacd/watertown/commit/405852781a31f46269fef772c85213c4c8df3527).**
[`DatasetSnapshot::latest_by_event_time`](../../../crates/query-foundation/src/snapshot.rs)
returns every row tied at the greatest non-null event time, optionally
inside an inclusive interval in the column's native units. It accepts
preserve-all and disjoint snapshots. Callers must resolve revision
policies before this search. An empty answer keeps the logical schema.
Ordinary SQL and `LatestVersion` keep their existing selection rules.

The first query builds the range index from the captured descriptors.
Clones share it. DataFusion applies the exact interval to each candidate
and the reader keeps the winning rows across batches and chunks. A late
append can win a narrower query and lose the unrestricted one.
[Footer inference](https://github.com/jmacd/watertown/commit/b6da55e91180f3eefdd8d10f7857bc5db95a7913)
now resolves the Parquet leaf by path. A nonempty row group with unknown
times makes the file range unknown unless all its times are null. Snapshot
reads keep that file eligible; writes requiring a range reject incomplete
statistics instead of publishing a partial range.

The [TinyFS adapter](https://github.com/jmacd/watertown/commit/781a813a494792bb56368694a053e2f812aeb609)
holds a query guard on the captured generation and uses its own session.
The [reopened pond comparison](../../../crates/steward/src/guard/series_identity/tests.rs)
writes four versions at 100, 2,000, 2,000 and 500.
[CI at `379d0652`](https://github.com/jmacd/watertown/actions/runs/52900439351/job/163773669868)
confirmed that capture opened all four files. The queries then opened
two files for the tied maximum, one through 500 and zero through 99.
Each result matched the all-versions sort. The [ordered history comparison](../../../crates/query-foundation/src/statistics/range_index.rs)
opened one Parquet object after capture at 10, 100 and 1,000 chunks.
These counts exclude the cost of building the in-memory index.

### Reusing footer evidence after reopen

**2026-12-31 UTC · [Provider change](https://github.com/jmacd/watertown/commit/b4bdc80c18846eb234b4ef60d9f4e480aea1fd84).**
The [adapter](../../../crates/provider/src/query_foundation_adapter.rs)
saves the exact local record names, logical chunk IDs, row counts,
native time ranges and distinct Arrow schemas in the [checksummed table
summary](../../../crates/provider/src/version_cache/summary.rs). The
series manifest identifies the logical rows. The [physical snapshot
identity](../../../crates/tinyfs/src/persistence.rs) covers the local
mapping to records. The recipe includes the time column and format
version. Each caller supplies its own snapshot label, logical schema
and overlap policy, which are checked against the restored membership.

At this revision even an unrelated data commit changed the physical
snapshot and triggered a fresh capture. Pending writes bypass reuse. A missing summary can be
rebuilt; a damaged one returns an error. Sprintr records the source as
`footers` or `summary` in `watertown.snapshot.evidence`.

[CI at `c6e09aad`](https://github.com/jmacd/watertown/actions/runs/52912908425/job/163814395187)
confirmed four pressure files on first capture and zero after reopening
the same snapshot, plus one commit-log file each time. Both sets of
answers matched the same full sort. The [comparison](../../../crates/steward/src/guard/series_identity/tests.rs)
also covered a pending append, rollback, a changed time column, a
damaged summary and reconstruction after its removal. The Delta store meter excludes
the local snapshot identity and summary files. Decoding the saved list
and building the range index still take work proportional to membership.

### One commit after capture

**2026-12-31 UTC · [Provider change](https://github.com/jmacd/watertown/commit/c0be5338af3146c0e51c3109d215a5100caddd6a).**
When the physical snapshot changes, [TLogFS at this revision](https://github.com/jmacd/watertown/blob/d033391bd5b23d2cb3cc86d5e651143588bd5566/crates/tlogfs/src/persistence/layout.rs)
checks the pinned Delta commit and its immediate predecessor against
the current and saved snapshot identities. It accepts a local append
only when the actions establish that the old record names still refer
to the same data. A repeated prior version can change occurrence ranks.
A covering merge can hide an earlier record. Either requires a fresh
listing, as do removals, a missing predecessor and a gap of more than
one commit. A failed read returns an error.

The [adapter](../../../crates/provider/src/query_foundation_adapter.rs)
also checks the logical series. After a sibling write, the original
manifest must still match. After an append, Steward must verify the
[new leaves against the prior frontier](#extending-a-saved-result).
Only then does the adapter read the new footers and add their schemas
and ranges. Sprintr distinguishes `unchanged_records` and
`verified_suffix` from an exact `summary` hit or fresh `footers`.

The [comparison](../../../crates/steward/src/guard/series_identity/tests.rs)
targets zero pressure files after a sibling write, one after a late
append, and both files after two intervening commits. The late row at
500 should win through that cutoff, while the row at 2,000 remains
latest overall. These counts exclude local Delta JSON reads and rewriting
the summary. Reuse over longer gaps and automatic SQL planning remain open.

### Selecting logical leaves

**2027-01-01 UTC.** [The adjacent-commit comparison](https://github.com/jmacd/watertown/actions/runs/53007427183/job/164128519185)
confirmed the cost of skipping a read: two unrelated commits caused
both pressure files to reopen. Neither pressure observation changed.

[Two identical appends](https://github.com/jmacd/watertown/commit/63e3878372d1983def20de1db8b496a387bc2242)
have the same [0097](../0097-logical-series/README.md) leaf hash and
different positions. The hash identifies the content. The position
identifies its occurrence and orders ties. Previously, snapshot
validation rejected the second append.

[The replacement](https://github.com/jmacd/watertown/commit/a44a26239c5d7ce7ec2e54a240a3f476772dec66)
checks the ordered leaf hashes against the committed manifest before
saving ranges. The same series and time column can reuse them across
any number of sibling commits. On a change, Steward tries the same
[suffix proof](#extending-a-saved-result) used for saved answers.
Pending writes to this series bypass the summary.

After pruning, [TinyFS](../../../crates/tinyfs/src/persistence.rs)
checks the selected leaf hash at its saved record name. An absent or
different record triggers one shared listing in live order. The reader
checks the leaf at the requested position and reports a disagreement.
If equivalent rows have different physical bytes, the adapter rechecks
the selected Parquet footer and encoding policy. Read failures propagate.

### Reading the range index after reopen

**2027-01-01 UTC · [Paged index](https://github.com/jmacd/watertown/commit/9f34f2af1acca0d48a60fb0a32c1d42ecfc9d7a2).**
[`latest_tinyfs_by_event_time`](../../../crates/provider/src/query_foundation_adapter.rs)
reads a preserve-all series directly. Every 64 leaves complete an
[immutable page](../../../crates/provider/src/query_foundation_adapter/pages.rs).
Pairs of equal-sized trees form a parent. The checksummed summary holds
the roots, unfinished page, distinct schemas and a suffix seek hint.
After reopen the reader checks all distinct schemas and opens only
pages that can still contribute. Unknown ranges stay eligible. The
[resident and paged searches](../../../crates/query-foundation/src/statistics/range_index.rs)
share the cutoff rule, row filter and tie handling.

The [129-append comparison](../../../crates/steward/src/guard/series_identity/tests.rs)
damages the first completed page and adds two commits. The unrestricted
read should return both occurrences of 128 without reading the damaged
page. A query for 64 should report the checksum error. Removing the page
should trigger reconstruction and recover both occurrences of 64.
Sprintr records `watertown.snapshot.range_pages` and
`watertown.snapshot.candidates` separately from Delta file opens.
These are branch targets pending CI.

Cold discovery still reads every footer. Full snapshot capture still
enumerates membership, and broad or unknown ranges may require every
page. Automatic SQL selection and reclaiming unused cache pages remain open.

### Shared series structures

**2027-01-02 UTC.** [CI at `851f9af1`](https://github.com/jmacd/watertown/actions/runs/53108975020/job/164458419218)
confirmed the 129-append page comparison, the repeated-append case and
reuse after unrelated commits. These results precede the consolidation.

The [architecture chapter](../../manual/guides/incremental-storage.md#what-the-implementations-share)
describes the common model. [One frontier](https://github.com/jmacd/watertown/commit/0bd28e953e370b32b1b2a143122b168693d1f3f2)
owns the order of joins for Merkle peaks, resident ranges and pages.
[One leaf](https://github.com/jmacd/watertown/commit/2551592839ae9bbb8afae189dabce4bef1573e6f)
carries identity, count, schema and time evidence. Manifest folds, pack
validation and pull planning aggregate the writer's known endpoints.
Range pruning requires complete coverage. The full and incremental
manifest folds remain separate comparisons.

[Shared membership](https://github.com/jmacd/watertown/commit/0379208161e72258ea1767b3922d821d86b2bcfb)
lets SQL, source discovery, summaries and snapshots reuse the complete
listing. The [presence check](https://github.com/jmacd/watertown/commit/ec3b10e6258a8ec0c1ebbdbde07f1a2af211e463)
accepts a verified record instead of issuing a second explicit HEAD.
The [recipe correction](https://github.com/jmacd/watertown/commit/b3f31c82b6a1902671e5acea88cbfb370feed24e)
extends [0107's golden-output rule](../0107-cleanup-dec-2026/debt-ledger.md#3-persisted-formats-versioned-by-hand)
to event-time evidence and alert state. Old derived answers need a fresh
read. The committed series and pack formats are unchanged.

The new comparisons count complete listings across a pending mutation
and presence checks before a scan. General SQL still plans its own
filters and ordering. Sharing discovery does not turn `LIMIT 1` into
a query for every tie at the latest time.

### SQL time windows

**2027-01-02 UTC.** [Typed comparisons](https://github.com/jmacd/watertown/commit/7064541a5ff73dd8e9fadfc025868be85fca8a50)
keep literals in the column's native units. The [SQL scan](https://github.com/jmacd/watertown/commit/41ca78eaf64610adaf01fd94ef5460c91496932f)
uses the same page walker as snapshot capture. Skipping a page preserves
the positions of later leaves. DataFusion retains the original predicate,
including conditions outside the time interval.

[Schema reuse](https://github.com/jmacd/watertown/commit/a2edaf9973cb00f3b9069b6b03b4277752b15b4c)
addresses a separate cost: the SQL planner asks for a schema before it
supplies the filters. The checksummed header can also hold the column
and full schema inferred by the ordinary provider for this exact series.
A direct read can populate the range tree first. SQL can add its schema
later without rebuilding the tree.

The [SQL comparison](../../../crates/steward/src/guard/series_identity/tests.rs)
targets four pressure files for cold provider discovery and zero after
reopen following an unrelated write. It counts scans separately: two
files for a tie, one for a half-open window and zero for an empty window
on reuse. It also exercises a residual predicate, a disjunction, a
pending schema change and a damaged page. These targets await CI.

Changing the series still requires full SQL schema discovery. Automatic
planning for a descending sort with a limit remains open. See the
[manual](../../manual/guides/incremental-storage.md#sql-time-windows)
for the eligibility rules.

## Six heads after reopen

**2026-12-28 UTC · [Storage control](https://github.com/jmacd/watertown/commit/4823492211e747f8fecf1b1bede31b7a375cec13).** A head names the last nonempty
append to one series. The [TLogFS fixture](../../../crates/tlogfs/src/persistence/metadata_query_tests.rs)
`six_series_heads_after_reopen` writes six one-row tables together,
then updates three, two and one in successive transactions. A sibling
file changes every time. Modification times go backwards and the final
decision refers to an older observation. Keep the six answers from the
writer for comparison, close the pond and reopen it with just the file
identities as query inputs.

| Operation | Expected result | Columns needed from history |
|---|---|---|
| [Batched listing](../../../crates/tlogfs/src/persistence/metadata.rs) | 12 version descriptions | All version metadata |
| Group `MAX(version)` by requested node | 6 head positions | Node and version within the partition |
| Fetch the six exact `(node, version)` pairs | 6 matching records | Payload only in this query |

The first two are alternative ways to discover the heads. The fixture
checks the returned bytes and records the Delta scans and projections.
Grouping reduces the rows returned to the caller. It can still examine
every version. One scan can open many objects: [each changed node gets
its own Parquet file](../../../crates/tlogfs/src/persistence/commit.rs).
The [Steward comparison](#six-decisions-and-their-observation-times)
measures physical reads with one growing series and five unchanged ones.

`MAX(version)` answers this fixture's question because the writer owns
the sequence, every append contributes one row and each version is
unique. Keep the [ordinary selection rules](../../../crates/provider/src/table_creation.rs)
for general inputs. Empty appends, [repeated version numbers](../../../crates/tinyfs/src/persistence.rs)
and replacement of historical runs all require more evidence.

## Reuse the incremental paths

**2026-12-28 UTC · Architecture review.** [What one append costs](../../manual/guides/architecture.md#what-one-append-costs)
describes the current implementation. The important precedent for 0112
is [0100's destination planner](../../../crates/steward/src/content_pull/plan/target.rs).
It starts from a known commit boundary, looks up the changed nodes in
[0084's manifest map](../0084-incremental-content-tree/README.md) and
loads a changed series' prior manifest. Its [one-leaf comparison](../../../crates/steward/src/content_pull.rs)
requires the same local planning work after 1, 100 and 1,000 leaves,
with zero retained leaf hashes scanned. That comparison starts with
the boundary in hand. A fresh local query has to find it.

### Which step is missing?

| From | To | Existing mechanism |
|---|---|---|
| A committed pond snapshot | Manifest root | [Commit tip and reserved index](../../../crates/steward/src/content_tree/commit_log.rs). The local cursor is useful once checked against the expected root. Charge the tip query itself. |
| Root and node ID | Exact series identity | [`ManifestMapEditor::lookup`](../../../crates/sync-store/src/content/manifest_map.rs) and the entry's child hash. Share one map reader across the requested nodes. |
| Series identity | Last append segment | [0100](../0100-low-cost-publication/README.md) supplies a [fixed-key locator on the remote](../../../crates/sync-store/src/content_remote/packs.rs). Locally, the introducing commit names the segment by pack hash. |
| Segment | Logical leaves and physical spans | [0097's pack index](../../../crates/sync-store/src/content/series_pack.rs) carries the leaf range, descriptors and object spans. A segment can cover several leaves. |
| Local file and record name | Exact payload | [TLogFS](../../../crates/tlogfs/src/persistence.rs) reads a particular version and resolves its occurrence. A logical leaf position alone does not supply this name. |

The local [pond-to-pond source](../../../crates/steward/src/content_source.rs)
builds its series-to-pack map by replaying commits. [0109](../0109-selfmon-incremental-packing/README.md)
instead [searches up to 64 recent commits](../../../crates/steward/src/pack_maintenance/prefix.rs)
for file-pack reuse. A miss can cost a full repack. A quiet alarm may
be older than every commit searched. A miss cannot mean that the alarm
is clear. Measure **local discovery of an unchanged series' last append**
before adding a persistent event-time index.

### Compare two uses of the same prefix

Start with a quiet tick. Other files in the pond have changed, but the
ledger's manifest hash is the same. A previously verified answer for
that exact input and recipe should require **no segment lookup and no
ledger payload read**. Check for closed pending writes first. On a
changed hash, establish that the new series extends the verified prefix
before applying a suffix. A larger count alone cannot establish that.

1. **Keep the current ledger.** [0090's status grid](../0090-journal-status/README.md)
   folds new journal versions into a small summary. It still
   [lists versions](../../../crates/sitegen/src/factory/mod.rs) to find the
   latest, and its initial seed covers a recent window. For the
   [alert ledger](../../../crates/sitegen/src/monitor/alerts.rs), compare a
   verified prefix plus the new transitions against full replay. Keep
   condition and monitor health separately for each check. Check the
   first new transition against the saved state and sequence for its
   kind. Losing a derived summary requires a full replay, including
   the old well alarm.
2. **Try six independently changing series.** Compare the grouped Delta
   query with a lookup of the same six nodes through one manifest root.
   First try the existing segment descriptors and exact record reads.
   If finding the segment dominates, compare a local equivalent of the
   remote locator with recording the exact local record at append time.
   A complete state row per check can answer the current-state question.
   [Delivery](../../../crates/sitegen/src/monitor/alerts/delivery.rs) still
   needs every unacknowledged transition in producer sequence.

Neither comparison requires a chronological sensor stream. Evaluate the
range prototype separately for observation-time queries where the last
append may lose to an earlier one.

### Six decisions and their observation times

**2026-12-28 UTC · [Steward fixture](https://github.com/jmacd/watertown/commit/d2ee5ebeee6e6973528964c9c1b1c813acfd0c7e).**
The [direct writer](../../../crates/steward/src/guard/series_identity/tests.rs)
saves six answers in memory, appends one pressure decision and reopens
the pond. At 10, 100 and 1,000 prior pressure versions the new decision
opens an alarm at observation time 500. The latest observation by time
still says clear at 2,000. Through the inclusive cutoff of 500 the new
row wins, including ties settled by producer sequence. The original
well alarm stays open.

| Read after reopen | Comparison |
|---|---|
| Saved answers | Look up all six identities through one manifest root. Verify the changed series' suffix and read its exact record. Repeat with no change. |
| Grouped Delta query | Find `MAX(version)` for each of the same six nodes and fetch each decision by its record name. |
| Full replay | Decode every row and sort separately by producer sequence and by `(timestamp, producer_seq)`. Check all three answers per series. |

[CI at `7c653d0e`](https://github.com/jmacd/watertown/actions/runs/52391355182/job/162056447652)
passed these assertions. The [store meter](../../../crates/steward/src/ship/tests.rs)
counts distinct series files opened per phase on the same Delta snapshot,
starting with file IDs in hand.

| Prior pressure versions | Verified suffix / payload | Unchanged repeat | Grouped discovery / payload | Full replay files / rows |
|---:|---:|---:|---:|---:|
| 10 | 1 / 1 | 0 | 8 / 6 | 8 / 16 |
| 100 | 1 / 1 | 0 | 10 / 6 | 10 / 106 |
| 1,000 | 1 / 1 | 0 | 12 / 6 | 12 / 1,006 |

Checking the six identities opened one commit-log file on each read.
Suffix metadata and payload came from the **same** pressure file.
The grouped query returned six positions, but grouping saved no file
opens during discovery. Each round adds two pressure files: one batch of
seed versions and one late decision. Five files never change.

Keep the per-report ledger for the monitor experiment. Both layouts
can reuse an unchanged result without opening a series file. This
comparison gives no reason to add a persistent index for that case.
It excludes pond startup, preparing the saved answers and work inside
the [separate hook fixture](../0111-pre-commit-hooks/README.md#a-late-pressure-reading).

### Cold discovery from six file IDs

**2026-12-29 UTC · [Steward experiment](https://github.com/jmacd/watertown/commit/efb60fcf062018a37c7811e9d5cbe950672b5dc9).**
The first read after reopening takes only the six file IDs. As in
[commit-tip discovery](#finding-the-commit-tip), a live single-node
file proves that the latest version is at least that file's minimum.
[TLogFS](https://github.com/jmacd/watertown/commit/e4119b178fd5af29dd4181db4a26b2ee91bed4f8)
examines up to 64 cached file descriptions once, keeping the greatest
proven minimum for each node in the requested pond and partition.

The [fixture](../../../crates/steward/src/guard/series_identity/tests.rs)
groups nodes with the same minimum into one predicate and still asks
Delta for `MAX(version)` per node. A node missing from the sample stays
in the query without a version restriction. Before the late append, the
fixture withholds the well's hint and checks that the pressure query
finds the end of a multi-version file rather than returning its minimum.

[CI at `9ca3598f`](https://github.com/jmacd/watertown/actions/runs/52451055672/job/162257038259)
confirmed **six distinct files for discovery** at 10, 100 and 1,000 prior
pressure versions. Sampling the pinned snapshot issued zero data GETs.
Discovery and payload reads opened the same six files. The positions
matched unrestricted grouping and the decisions matched full replay,
including the original well alarm. This counts files after snapshot
loading, not the work Delta does to plan a scan. A less useful sample
can require more reads.
The result answers the producer-order question only for this fixture's
one nonempty decision per unique version. The grouped query lives in
the fixture.

### Six wells outside the sample

**2026-12-29 UTC · [Steward fixture](https://github.com/jmacd/watertown/commit/c2c046d4087882185f13e226fbfd7edf7f5988d0).**
Each of 70 wells has two separately committed decisions: clear, then an
alarm for an older observation. A later commit changes unrelated files
inside and outside the directory. After reopen, at least six wells must
be absent from the 64-file sample, regardless of Delta's file order.
Choose six of those wells and compare the answers with replay.

[CI at `4e28aa38`](https://github.com/jmacd/watertown/actions/runs/52468892576/job/162315530531)
confirmed 12 files for grouped discovery and six for exact payloads.
The explicit provider opened both files of one well. The raw reader
opened one or two; the assertion allows either. None of the three reads
opened another well's files. All six decisions matched replay. Missing
the sample cost a search of the requested histories, not a scan of all
70 wells.

### Explicit latest-version reads

**2026-12-29 UTC · [Provider change](https://github.com/jmacd/watertown/commit/5c1f0d7b1fbd1b79c158c5476369f0fd08280ee0).**
[`create_latest_table_provider`](../../../crates/provider/src/table_creation.rs)
and `create_table_provider` with `VersionSelection::LatestVersion` ask
for the highest live version with nonzero size. The provider keeps its
selection rule. [TinyFS](../../../crates/tinyfs/src/persistence.rs)
lets a backend omit older candidates when it can prove the same result.

For a native table series, [TLogFS](../../../crates/tlogfs/src/persistence/metadata.rs)
reads metadata from the sampled minimum onward, plus any earlier merge
that could hide a newer row. It includes closed pending writes and ranks
repeated version numbers before discarding empty records. A live payload
at or above the minimum proves that no omitted version can win. With no
useful minimum or no such payload, use the full listing. A failed read
or a snapshot that contradicts its own statistics returns an error.

[In the same CI run](https://github.com/jmacd/watertown/actions/runs/52451055672/job/162257038259),
the [pressure comparison](../../../crates/steward/src/guard/series_identity/tests.rs)
opened one pressure file for provider construction and execution together
in a fresh transaction at each history size. The late alarm at 500 won
this read even though the greatest timestamp was 2,000.
The [metadata cases](../../../crates/tlogfs/src/persistence/metadata_query_tests.rs)
cover an empty occurrence sharing a version with a payload, a missing
legacy size, a pending append, a covering merge and an invalid size.

### Reading a native table by path

**2026-12-29 UTC · [TLogFS change](https://github.com/jmacd/watertown/commit/bbc5d9d89f14a40af9ee27cdaa40bd9decb8e908).**
The [pressure hook](../../../crates/steward/src/guard/series_identity/tests/pre_commit.rs)
uses `read_table_as_batch` for the sample. On a cache miss the
[raw reader](../../../crates/tlogfs/src/persistence.rs) used to load every
revision's contents and keep the first record with a positive stored
size, ordered by decreasing version and then modification time.

The reader now applies `size > 0` while locating the revision and again
when fetching its payload. An empty override cannot establish a useful
minimum. The [file statistics](../../../crates/tlogfs/src/persistence/metadata.rs)
must show no missing sizes and a positive minimum size before the reader
can skip older versions. Without that evidence it searches all eligible
revisions. A closed pending append above the allocator's committed
maximum can supply the bytes directly. Other pending rows compete with
the committed result in the same order as before.

[CI at `c8f92875`](https://github.com/jmacd/watertown/actions/runs/52459866129/job/162285905891)
confirmed that the [fixture](../../../crates/steward/src/guard/series_identity/tests.rs)
opened one pressure file when reading `/alerts/pressure.series` by path
in a fresh transaction at each history size. The late alarm at 500 won.
On reopen, the hook opened one sample file and one decision file. The
next tick opened neither. The [TLogFS cases](../../../crates/tlogfs/src/persistence/metadata_query_tests.rs)
also checked a pending append with zero Delta scans, an integrity failure
and a repeated version below empty and missing-size revisions.
Byte series still concatenate their live contents, and all-versions SQL
still sees the complete table history.

### Explaining a cold read

**2026-12-29 UTC · [TLogFS instrumentation](https://github.com/jmacd/watertown/commit/1dde4827d5500123ee63227f08365651f21574a0).**
Start with [0110's lookup records](../0110-semantic-instrumentation/README.md#diagnostic-coverage).
For the same file, transaction attempt and Delta snapshot,
`watertown.oplog.table_read` distinguishes `latest_version` from `raw`.
The [read plan](../../../crates/tlogfs/src/persistence/recording.rs)
explains the work each requested:

| `watertown.oplog.read_plan` | Meaning |
|---|---|
| `suffix` | Start the search at `watertown.oplog.version_floor`. Earlier covering merges remain eligible for provider selection. |
| `unrestricted` | Search without a version floor. The raw reader still requires a positive stored size. |
| `retry_full` | The provider found no live payload at or above the recorded floor and requested the full listing. |
| `pending` | The pending version exceeded the known committed maximum. Skip the committed lookup. |
| `pending_after_lookup` | The raw reader compared against the snapshot before choosing the pending version. |

Both pending decisions carry `watertown.oplog.pending_version`. The
[recording fixture](../../../crates/tlogfs/src/persistence/metadata_query_tests.rs)
uses an empty version 4 above a payload at 3. The provider must retry
from its floor of 4, while the raw reader can start at 3. These events
explain the choice of search. The store meter measures files opened.

### Conditions for reusing a lookup

Both [cold all-versions selection](../../../crates/provider/src/table_creation.rs)
and a [cold snapshot capture](../../../crates/provider/src/query_foundation_adapter.rs)
list every version. Cold capture also reads each footer. The
[saved evidence](#selecting-logical-leaves) follows the committed series
identity. A [direct latest read](#reading-the-range-index-after-reopen)
can also skip irrelevant pages of membership.

Share the read-only part of Steward's sparse lookup with the query
path. Steward should supply the root for the caller's snapshot; TinyFS
should resolve local records. Keep manifest traversal and commit-log
access out of the monitor. A reader must never combine a newer pond
tip with an older open transaction.

[Commit preparation](../../../crates/steward/src/guard/reserved_nodes.rs)
already checks the prior manifest root against the parent commit.
The [series update](../../../crates/steward/src/content_tree/incremental.rs)
has the prior series manifest and the appended versions together.
If a derived lookup proves necessary, this is where to extend it.
Add range summaries only for queries that need them. The [manifest fold](../../../crates/steward/src/content_tree/series.rs)
aggregates known endpoints even when other leaves lack them. Its
maximum alone cannot exclude a leaf of unknown time.

1. Match the exact pond, node and series manifest. For a derived answer,
   also match its recipe and any time column, unit and interpretation.
   Keep logical leaf positions separate from the local mapping to records
   and packs. Recheck the mapping after repacking or replication.
2. [Hooks run before commit preparation](../../../crates/steward/src/guard.rs).
   Overlay closed pending writes on the committed positions for hook
   reads. Make the new lookup visible only with its committed root.
   Abort leaves the old snapshot usable.
3. Report and rebuild a missing or stale optional lookup from the
   authoritative snapshot. Propagate unreadable records, contradictory
   evidence and corrupt required metadata to the caller.

Repeat the [six-file comparison](ordered-appends-plan.md#first-experiment-count-the-work)
at 10, 100 and 1,000 versions. Reuse the categories in
[`LocalPullCost`](../../../crates/steward/src/content_pull.rs) for manifest
work. Count Delta files, object opens and bytes separately for locating
the committed root, finding heads and fetching rows. Vary unrelated
commits and directory width independently. Include no change, one append
and restart. Charge maintenance and recovery separately.

## Original documents

| Document | First record (UTC) | Merged into main |
|---|---|---|
| [Ordered appends and latest-row reads](ordered-appends-plan.md) | 2026-12-27 | [jmacd/watertown#255](https://github.com/jmacd/watertown/pull/255) on 2026-12-28 |
| [Series metadata and instrument deployment windows](metadata-and-deployment-windows.md) | 2026-12-28 | [jmacd/watertown#255](https://github.com/jmacd/watertown/pull/255) on 2026-12-28 |

Related: [0048 Repeated record queries](../0048-repeated-record-queries/README.md) · [0094 Rollup storage](../0094-rollup-storage/README.md) · [0097 Logical series identity](../0097-logical-series/README.md) · [0103 Typed incremental queries](../0103-typed-queries/README.md) · [0108 Water monitoring](../0108-five-minute-water-monitoring/README.md)

Previous: [0111 Steward pre-commit hooks](../0111-pre-commit-hooks/README.md) · [Planning history](../README.md#ordered-appends-and-latest-row-reads) · Next: none yet
