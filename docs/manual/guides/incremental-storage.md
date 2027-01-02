---
title: Incremental storage architecture
doc_id: guide:incremental-storage
---

# Incremental storage architecture

A station has a year of pressure readings. It appends one more reading,
publishes it to a backup, and a second pond pulls the change. Tomorrow a
fresh process asks for the latest pressure. **Which of those operations
should have to read a year of observations?**

With a verified starting point and enough evidence to locate the latest
reading, all four can reuse the year of work already done. Follow the
reading through a [local write](#incremental-writes), a
[local read](#incremental-reads) and [both sides of replication](#incremental-replication).
The [cost inventory](#cost-inventory) distinguishes what we have measured
from what can still grow with history.

## The cost contract

Hold the change or the question fixed. Increase the retained history.
In steady state, a writer should pay for the change and the paths it
updates. A reader should pay for finding the relevant inputs and processing
the ones that can affect the answer. Apply that rule on **each side** of
a transfer, including the work done before the first byte crosses the network.

| | Write | Read |
|---|---|---|
| Local | Append one reading and update its series and ancestors. | Find the observations that can win, then read their rows. |
| Remote | Publish the missing objects and advance one named reference. | Find publications since the last accepted one and fetch the missing data. |

**Count discovery.** A query that lists a million versions to read one row
still depends on a million versions. So does a writer that rewrites a
million-entry index to make that query fast. Treat a scan of unrelated
history on the ordinary path as a defect, even when the result is right.
Count metadata examined, objects opened, requests, bytes transferred and
rows decoded separately.

**Start a fresh process.** It can reuse a durable checkpoint or a verified
on-disk cache. Charge it for finding and validating that state. Measure
initial construction, an unchanged operation, one change and recovery
separately. Keeping a process alive can hide an expensive open.

The amount of *relevant* work can grow. A request for every reading
includes a year of rows. Even a latest-row query can have a year of ties.
The useful question is what evidence lets each layer safely skip work.

## Storage structures

### Where the bytes live

TinyFS presents a filesystem. TLogFS stores its records in one Delta Lake
data table. Steward commits related changes together and records the
identity of the resulting contents. Here is a local pond, with paths
abbreviated:

```text
{POND}/
  data/
    _delta_log/                    Active files, commits and checkpoints
    pond_id=.../part_id=.../       Parquet files of filesystem records
    _large_files/                  External payloads addressed by hash
    _content/v2/objects/           Commits, trees, manifests and pack indexes
    _content/v2/state/             Local pointers into those objects
    _packs/                        Packs built by explicit maintenance
  control/                         Local settings, diagnostics and acknowledgements
  cache/                           Reusable query results, indexes and receipts
  tlog/                            Transparency log exported from committed history
  git/                             Local Git repository cache
```

The durable, shared state lives in `data/`. The other directories serve
this replica. For example, rebuilding control history can recover the fact
of a write, while the operator must reestablish local settings. See
[authority and ownership](architecture.md#authority-and-ownership) and
[backup and recovery](operations.md) for what to keep independently.

Each physical directory owns a partition. Files in that directory share
it. For an ordinary write, TLogFS groups records by pond, partition and
node. A single transaction can write several versions of a node into one
Parquet file. One series can span many such files.

For a small table append there are **two levels of Parquet**:

```text
Delta data file                              filesystem records
  record for pressure, version 42
    node ID, version, size, hashes, time metadata
    content: Parquet bytes                   application rows
      timestamp | pressure
      row groups and footer statistics
```

Delta can skip an outer file using partition values and record statistics.
The inner footer can exclude row groups once the reader locates the payload.
Large payloads live outside the record. The record still identifies them.
This is why good statistics inside a table alone cannot make discovery cheap.

### What the bytes mean

A versioned file or table replaces the previous value. A series accumulates
appends. A byte series joins the bytes in order; a table series contributes
rows from successive Parquet payloads. A dynamic node stores the recipe for
a computation. [Choosing the node](architecture.md#choose-a-node-before-inventing-a-store)
determines what a reader must include.

For each nonempty native series append TLogFS records a **logical leaf**.
A file leaf describes the appended bytes. A table leaf identifies the
ordered rows, schema, row count, event-time endpoints and logical attributes.
The table's physical byte hash can change with Parquet encoding while its
logical leaf hash stays the same. Appending identical readings twice gives
two positions with the same hash. Both contribute to a preserve-all query.

```text
Content commit
  parent commit                 Which history did this extend?
  root tree hash                What is in the filesystem hierarchy?
  manifest root
    persistent map by node ID   Which content does this node name?
      pressure -> SeriesManifest
        leaf count, row count, aggregate time metadata
        Merkle root and frontier of the ordered leaf hashes
  introduced packs              How can a replica obtain the new leaves?
```

The manifest map lets Steward look up one node without walking the
directory tree. A series manifest summarizes an ordered sequence without
listing every append. Its **Merkle frontier** retains the hashes of the
complete subtrees that make up the sequence so far. Appending a leaf
combines adjacent equal-sized subtrees and reuses the rest.

Three structures describe the same sequence for different readers:

| Structure | Question it answers |
|---|---|
| Series manifest | Does this ordered prefix plus these new leaves produce the expected series? |
| Pack index | Which physical objects and spans carry those leaves for a replica? |
| Event-time range index | Which positions might contain the latest eligible observation? |

The series manifest defines identity. Repacking can change the pack
index. A reader can rebuild the range index from the committed series.
The manifest's aggregate maximum covers only leaves with known endpoints.
A leaf without a maximum might still contain the latest observation.

### What the implementations share

Start with two structures in `series-core`: **a leaf describes one
contribution, and a frontier describes an ordered prefix**.

```text
Leaf = identity + count + schema + time evidence

Seven appends:   [ A B C D ] [ E F ] [ G ]
Append H:        [ A B C D ] [ E F ] [ G H ]
                 [ A B C D ] [ E F G H ]
                 [ A B C D E F G H ]
```

`Frontier` owns the order of those joins. The caller supplies the meaning
of a join. `MerkleFrontier` combines child hashes. `RangeTree` combines
child intervals and records where to find the children. Its addresses
can point into memory or to immutable pages on disk. In the paged tree
each letter above represents a completed page.

`RecordedLeaf` carries the writer's fingerprint and independently optional
time endpoints. `QueryLeaf` carries an Arrow schema or its index, and a
complete interval for the requested column in its native units. This
distinction matters for a missing endpoint: the manifest can summarize
the known values, while the reader must keep the unknown range eligible.
Neither representation uses a local record number as content identity.

## Incremental writes

### How a commit reuses history

1. **Write the append.** TLogFS allocates a local version and records
   the payload, logical leaf hash, count and table schema fingerprint.
   The writer supplies time metadata while it has the data in hand.
2. **Find the previous series.** Steward checks the local manifest-root
   cursor against the parent commit. It can recover the pointer from the
   reserved `.pond-node-index` node. A lookup by node ID supplies the
   prior `SeriesManifest`.
3. **Extend the series.** Steward adds the new hashes to the frontier
   and builds a pack index describing just the suffix. It reuses unchanged
   branches of the manifest map and recomputes affected directory trees.
   Directory width still matters: hashing a changed directory visits its
   children.
4. **Commit together.** The new root pointer and a `.pond-commit-log`
   entry land in the same Delta transaction as the data. The entry names
   the parent, content roots and new packs. A local cursor can be refreshed
   after commit. The transaction determines what becomes visible.

An unchanged collection should leave the content tip alone. A genuine
second append of identical rows changes the tip: it adds an occurrence.
This distinction matters for both retries and duplicate observations.

### Resuming a byte stream

For a byte series, track both the last live bytes and the greatest physical
version. If an older pond has an empty record at version 7 after data at
version 3, resume the bytes from 3 and reserve 8. The writer shares metadata between these
decisions. An allocator without evidence of the committed maxima queries
them separately.

Resuming the Bao integrity tree needs at most one partial 16 KiB block.
Delta statistics suggest where to start reading version metadata. TLogFS
keeps covering merges, includes pending writes and checks live byte
coverage. If the suffix cannot establish coverage, it reads the full
metadata history. It reads payloads backwards only until it has the
partial block.

## Incremental reads

### Reopening the data table

A fresh process reconstructs a Delta snapshot from a [periodic checkpoint](operations.md#housekeeping)
and newer commits. The checkpoint itself grows with the active file
inventory. Steward shares the loaded snapshot between pond identification
and transaction sequence recovery.

If several ponds share the table, the oldest named local transaction
identifies the local pond. Steward first samples active file descriptions
and checks the full inventory if the sample is inconclusive. A writer
that knows the preceding history has one sequence owner records the
previous Delta version. An immediately following commit with that evidence
can supply the sequence in one JSON read. Otherwise recovery walks backwards,
keeping the highest sequence for each pond until it reaches such evidence
or exhausts the retained history.

For the reserved index and commit log, a nonempty Delta file containing
only the requested node establishes that at least one version reaches
the file's minimum. TLogFS can start the search there and still consider
newer files with missing statistics.

### Which reading is latest?

Suppose four appends each contain one reading. The fourth reading arrived
late. The numbers below are event times in the column's native units.

```text
Append position                A       B       C       D
Event time                   100    2000    2000     500

Last append                                            D
Greatest event time                    B       C
Greatest through 500                                   D
Greatest through 99                              no rows
```

The Delta version identifies a physical snapshot. A pond transaction
sequence orders that pond's writes. A logical position orders appends.
Event time comes from the rows. Maintenance can advance the Delta version
while all four observations stay the same.

Given a `FileID` and a `RecordName` (local version and occurrence within
that version), TLogFS can read a record directly. Finding the right
record depends on the question. Batching a listing across several files
saves separate queries but can still return their entire histories.

When they need a complete listing, ordinary SQL, snapshot capture, saved
answers and source discovery share `LiveVersions` for the file in the
current transaction generation. A mutation invalidates that listing.
A latest-version probe or a verified suffix answers a narrower question
and never replaces the full membership. A format projection separately
records whether it prepared the required sidecars.

**Last append.** `VersionSelection::LatestVersion` selects the highest
live version with a nonempty payload. TLogFS can use a version minimum
from Delta statistics, check covering merges and include closed pending
writes. Without a useful minimum or a qualifying payload in the suffix,
it searches the requested history. A version can contain many rows.

**Latest observation.** The direct Rust query `latest_tinyfs_by_event_time`
preserves all rows tied at the greatest non-null time in an optional
inclusive window. It shares the following evidence with full snapshot
capture:

```text
Pinned commit -> manifest map -> series identity
                                      |
                            event-time range index
                                      |
                         selected positions and hashes
                                      |
                       TinyFS record lookup -> Parquet rows
```

On first use the adapter lists live versions, checks the ordered leaves
against the committed manifest and reads the footers. The saved index
identifies the file, series, recipe and time column. Unrelated commits
leave it usable. After an append, Steward checks that extending the saved
frontier with the proposed suffix produces the current frontier. An
unproven extension requires fresh discovery. Pending writes to this
series bypass the committed index.

Every 64 leaves fill an immutable page. Equal-sized trees join under
a parent whose interval covers both children. An unknown child makes
the parent range unknown. The summary retains the roots, unfinished page,
distinct schemas and a version hint. A direct read checks the schemas
and explores ranges by descending upper endpoint. Unknown ranges stay
eligible. Only an actual matching row establishes a cutoff. Stop when
the best remaining upper endpoint is **strictly earlier** than that row.
Equality keeps both B and C in the example.

TinyFS checks the selected leaf hash at its saved record name in the
open transaction. A missing or different record triggers a shared live
listing to recover positions. A disagreement at the recovered position
is an error. If the physical bytes changed, the adapter checks the new
footer and encoding policy. DataFusion applies the exact time filter.

Use `capture_tinyfs_snapshot` when the caller needs every member. It
enumerates the full index and shares an in-memory range tree across
latest queries on that snapshot.

### SQL time windows

An ordinary SQL read of a committed native table series can use the same
range tree. For example, with the four appends above, `timestamp >= 500
AND timestamp < 2000` needs D alone. `timestamp = 2000` needs both B and
C. The provider skips disjoint pages, then disjoint leaves, before
resolving records. DataFusion still applies the complete predicate,
projection, ordering and limit.

The first eligible filtered read uses the table's declared time column
and saves the full SQL schema with the index. This first capture can
read every footer. On reopen, a matching series and recipe supply the
schema before the provider lists any versions. A change to another
series leaves that evidence usable. A change to this series requires
schema discovery again, even when the range tree can extend by a
verified suffix.

Pruning requires a common time column and comparisons in its native
units. A timestamp in milliseconds cannot be compared as a raw integer
with a nanosecond endpoint. Unknown ranges remain eligible. Pending
series writes, explicit version selection and queries without usable
time comparisons retain their ordinary scan paths.

`ORDER BY timestamp DESC LIMIT 1` asks for a single row. A time predicate
can narrow its input, but the sort alone does not request the direct
latest-observation search, which returns every tie.

### Reusing a result

A range index saves the work of finding candidate rows. A
[saved answer](architecture.md#reusing-a-saved-answer) can also save
the work of processing them. For example, an alert monitor can recover
the state of a month-old alarm from an unchanged decision ledger. It
still evaluates today's readings and their freshness. A summary hit
requires the same committed input and computation. Extending a summary
also requires that processing just the new rows gives the same answer as
replaying the whole series.

The event-time index and the alert ledger fold each have a `Recipe`.
The recipe identifies the computation by the hash of its output on a
fixed example. The cache key also includes the actual inputs, such as
the selected column or the monitor configuration. A checksum verifies
the saved bytes; the recipe tells us what those bytes mean.

## Incremental replication

### Publish a change

The producer keeps an acknowledgement for a remote URL, pond and named
reference. A match on the local tip and manifest root lets automatic
publication skip opening that remote. This tells us what publication
previously succeeded. Use [verification](operations.md#inspection-and-maintenance)
to check what the remote holds now.

First publication to an empty remote materializes the live snapshot.
For a later push, Steward finds commits since the accepted tip. It writes
the required immutable payloads and receipts, pack indexes and a publication
record, in that order. Finally it conditionally replaces the active row
for the named reference. A failure before that last step leaves the
previous publication visible. A retry can reuse already written objects.
A failed push leaves the local commit durable.

### Pull a change

An incremental consumer starts with its last accepted publication.
It follows newer publication records, looks up changed nodes and parents
in the destination manifest map, and checks the retained prefix before
requesting pack payloads. A fixed key derived from the series hash locates
the append segment. Each segment names the preceding series, so the
consumer can stop at its verified prefix.

```text
Destination already has       A  B  C
Producer now has              A  B  C  D
Incremental transfer                   D  + metadata and proof
Fresh restore                 A  B  C  D  via segments or a consolidated pack
```

The destination verifies fetched objects and the resulting content roots
before committing the mirror or imported partition. If the destination
manifest contradicts the expected starting point, the incremental pull
fails. A [fresh restore or explicit import rebuild](operations.md#backup-versus-import)
has a different cost and a different purpose.

## Maintenance and recovery

**Three logs serve different readers.** Delta's `_delta_log/` reconstructs
the active physical files. The pond's `.pond-commit-log` records the
content history. After commit, Steward exports a Merkle tree over those
commit objects to `tlog/`. Its unsigned checkpoint records the pond,
commit count and tree root. Readers can check membership and whether an
older checkpoint describes a prefix of the new history.

When the checkpoint, parent and previous Delta version match the receipt
in `cache/tlog-export`, a single new log entry can be exported from the
just-committed bytes. Losing the receipt costs a lookup. Losing the export
costs a replay. The checkpoint writer reads backwards to the last complete
line, replaces a torn suffix on advance and reports malformed complete
records. `pond tlog verify` checks the whole local export.

**Packing trades maintenance work for fewer reads during restore.**
Consolidated packs provide another physical representation of the same
leaves. Local packing keeps the original series records. With incremental
file packing, complete 4 MiB objects can survive an append. A leaf crossing
the retained boundary needs verification in full. Table packs and files
without a usable predecessor take the full path. Publishing consolidated
packs is a separate operation. See [housekeeping](operations.md#housekeeping).

**Recovery depends on what was lost.** A missing optional range page
triggers one rebuild from the live series. A checksum mismatch or a
failed read stops the query. Rebuilding control history cannot recover
local publication acknowledgements. Full integrity checks deliberately
read historical data that an incremental operation skipped. See
[recovery after a failed job](operations.md#if-a-job-fails).

## Cost inventory

These comparisons measure specific phases and layouts. File counts refer
to distinct files opened. One file can require several requests.
The [CI run for these comparisons](https://github.com/jmacd/watertown/actions/runs/53108975020/job/164458419218)
includes the linked Rust fixtures.

| Operation and target | What the comparison establishes | What can still grow |
|---|---|---|
| Repeat an unchanged write or push | [Queued usage metrics](https://github.com/jmacd/watertown/blob/main/crates/steward/tests/limiter_test.rs) waited for a real write instead of advancing the Delta version. A repeat push used the same request count with 4 and 12 retained blobs. | Looking up the tip and reconciling missing acknowledgements. |
| Reopen from a checkpoint | At 24 transitions, [the startup comparison](https://github.com/jmacd/watertown/actions/runs/52360506975/job/161950943983) opened 2 Delta log files at a checkpoint boundary, down from [31 before periodic checkpoints](https://github.com/jmacd/watertown/actions/runs/52356601018/job/161937570665). | Checkpoint bytes, newer commits and sequence recovery. |
| Extend a local series | [One new leaf after 1, 100 or 1,000](https://github.com/jmacd/watertown/blob/main/crates/steward/src/content_tree/series/tests.rs) produced suffix metadata describing just the change. | Finding the previous version and hashing wide directories. |
| Find the last append | [The pressure reader](https://github.com/jmacd/watertown/blob/main/crates/steward/src/guard/series_identity/tests.rs) opened one pressure file at histories of 10, 100 and 1,000 versions. | An inconclusive statistics sample can require the requested node's history. |
| Find the latest observation | With a saved index, [the pressure query](https://github.com/jmacd/watertown/blob/main/crates/steward/src/guard/series_identity/tests.rs) opened 2, 1 and 0 series files through 2000, 500 and 99 respectively. At 129 appends, the query skipped a damaged page until a narrower window needed it. | First capture, distinct schemas, overlapping or unknown ranges, ties and stale record hints. |
| Recover an unchanged alarm | After an unrelated commit, [the monitor comparison](https://github.com/jmacd/watertown/actions/runs/52374750958/job/161999792053) opened 0 ledger files on reuse and 24 on replay. Both checked the commit log. | Replaying after a missing checkpoint or a change in the computation. |
| Publish one new leaf | [The producer](https://github.com/jmacd/watertown/blob/main/crates/steward/tests/publication_cost_test.rs) created one segment pack at 1, 100 and 1,000 prior leaves. Retrying after an interrupted pack upload kept the object and pack counts unchanged. | Unpublished changes since the last accepted tip; first publication covers the live snapshot. |
| Pull a fixed change | [The consumer](https://github.com/jmacd/watertown/blob/main/crates/steward/tests/publication_cost_test.rs) used the same request count after 1, 100 and 1,000 prior publications on an in-memory remote. Transferred bytes varied by at most 1 KiB. | Publications since the known head; a fresh clone needs the complete live contents. |
| Repack a file tail | [The maintenance comparison](https://github.com/jmacd/watertown/blob/main/crates/steward/tests/pack_maintenance_test.rs) processed 18 file bytes after both 4 MiB and 8 MiB retained prefixes. | Discovery, boundary leaves, full repacks and separately scheduled integrity checks. |

### Check the work as well as the result

Vary prior versions, unrelated commits and directory width independently.
Compare the same snapshot with a full read, including late arrivals, ties
and missing time ranges. Sprintr records `watertown.snapshot.range_pages`
and `watertown.snapshot.candidates` for direct reads. Count these alongside
the underlying store operations. A page examined and a payload read are
different costs.

For a write comparison, `POND_VERIFY_FOLD=1` makes Steward recompute the
tree and manifest roots from the full live state and compare them with the
incremental result. Leave it unset when measuring ordinary work.

For implementation entry points and the rules for extending these services,
return to [Architecture for developers](architecture.md#implementation-map).
