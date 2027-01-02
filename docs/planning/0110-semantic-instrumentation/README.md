# 0110 - Semantic instrumentation and agent-assisted observability

**Partial** · First record: 2026-12-20 (UTC)

**Next: verify the installed builds on Watershop.** The first producer
shipped in [v0.326.245](https://github.com/jmacd/watertown/releases/tag/v0.326.245).
Installing the image alone leaves capture off. [Testsuite recordings](#testsuite-recordings)
and [Steward transaction decisions](https://github.com/jmacd/watertown/pull/265)
now support investigations from closed recordings. [jmacd/watertown#266](https://github.com/jmacd/watertown/pull/266)
merged [one level of diagnostic detail](#diagnostic-coverage) for service
and suite recordings. In the [failure-chain comparison](#following-command-failures),
opaque root causes fell from 74 to one across the same 77 failed commands.
All 17 failed factory runs linked the same exception from the run and
the command. [Factory invocation spans](#which-factory-made-the-decision)
on the development branch link work to the exact transaction attempt.
[Log verification spans](#what-did-log-verification-cost) separate the
bytes read and hashed from the bytes appended.

## Progress and next steps

Check off each step with its UTC date and evidence. Keep recordings private.
The [Watershop plan](semantic-instrumentation-plan.md#watershop-and-selfmon)
has the procedure and rollout limits.

- [x] **Producer on the Watertown branch (2026-12-22).** Watertown
  [pins the merged SDK](https://github.com/jmacd/watertown/commit/ca8a344de88942ad2082cf7421d5b923b64d7580)
  at `3b85886f` with the DFE ID fix at `d9fd366f`. Both [recording forms](#two-recording-forms)
  work. The [image and Debian builds](#watershop-recording-and-access)
  enable Sprintr and include package checks.
- [x] **Local readback and failure isolation (2026-12-22).** At [`30bdf297`](https://github.com/jmacd/watertown/commit/30bdf297e8d115b38c40ca475283729e5c08fd9a),
  a CSV query yielded 39 joined OTAP events across four Parquet files.
  Invalid setup and a forced exporter write failure left stdout and exit
  status unchanged and produced `INCOMPLETE`. [Regression cases](#recording-failures)
  also cover SQL errors and a publication conflict after a successful mutation.
- [x] **Release (2026-12-22).** [jmacd/watertown#245](https://github.com/jmacd/watertown/pull/245)
  merged as [`556e944b`](https://github.com/jmacd/watertown/commit/556e944b5189b60165c09a76a7e4d15fb0b2d124).
  The [publication run](https://github.com/jmacd/watertown/actions/runs/51129511375)
  published the image and Debian package for amd64 and arm64. The
  independent dependency audit failed.
- [ ] **Watershop verification.** Record the actual image digest and
  installed Debian version separately; the two update on different schedules.
  Compare the same synthetic CSV query with capture off and on. Require
  identical stdout and exit status and inspect the recorded fields.
- [ ] **First investigation.** [Read the same `water-staging` rollup twice](semantic-instrumentation-plan.md#2-prove-capture-and-access-on-one-host)
  (`series:///reduced/well-depth/data/res=1m.series`) with unchanged inputs,
  a fresh private `POND_SPRINTR_DIR` per `pond cat` and stacks off. Open
  both locally in `sprintr-serve`. Record the two execution IDs, which
  ranges repeated and which versions, cache lookups and operators explain
  them. Note missing evidence. This step needs neither Selfmon nor a remote.
- [ ] **Automatic staging capture** ([jmacd/caspar.water#89](https://github.com/jmacd/caspar.water/issues/89)).
  Review redaction and disk limits, then provision and mount only
  `/var/log/watertown-sprintr/water-staging` (`0700`). Leave
  `POND_SPRINTR_DIR` unset. Verify distinct `run` and `maintain` manifests
  survive container exit, and check an unselected instance stays quiet.
  Production requires separate approval.
- [ ] **Selfmon ingestion.** [Validate and ingest](semantic-instrumentation-plan.md#4-ingest-complete-recordings-into-selfmon)
  a complete bundle, index row and receipt together. Prove a duplicate
  is a no-op and incomplete evidence stays out of the index.
- [ ] **MinIO publication.** Resolve [safe pruning after push](https://github.com/jmacd/watertown/issues/247)
  on a disposable copy before attaching `s3://watershop-selfmon` as
  Selfmon's only remote. Verify outage recovery and the published receipt.
  No Azure mirror.
- [ ] **Private retrieval.** [Import the published pond](semantic-instrumentation-plan.md#6-browse-the-published-pond),
  select executions by ID and reproduce the comparison with the original
  spool unavailable. Verify the exported files against their manifests.

[Performance qualification](semantic-instrumentation-plan.md#proposed-acceptance-criteria),
DFE adoption, sampling and [independent diagnosis](semantic-instrumentation-plan.md#a-diagnostic-contract-for-agents-and-people)
remain open separately.

## Results so far

Recording remains opt-in. When requested, `pond` now offers [two forms](#two-recording-forms):
threaded OTAP Parquet by default and legible Sprintr JSON Lines for replay
or embedding in another log. With ten caller frames the 2,749-event append
took a median 186 ms threaded and 181 ms legible. The JSON file used
6.9 times the space of the four Parquet files combined.

The [mixed-thread pipeline](#mixed-thread-parquet-recording) recorded the
same 2,749 append events in four Parquet files instead of a median 3,816.
On the same host the append took 157 ms with recording off, 181 ms with
the pipeline and 794 ms with synchronous Parquet.
The [stack comparison](#caller-stacks-and-event-handoff) keeps caller
capture as a separately priced option. Ten frames added a median 15.8 ms
to the pipeline append in the follow-up run.
The [contention comparison](#producer-contention) found that the shared
writer limits sustained bursts. On a small scheduled append the pipeline
recorded 3,998 events with 1.64 ms of total producer lock wait.
[Independent producers](#independent-producers) raised four-worker burst
throughput 3.4 times, with little change to the rollup and scheduled runs.
The [queue pressure probe](#queue-pressure) reached the row limit even
with a running consumer. The [debug recorder](#blocking-debug-recordings)
now waits for space and retains the events.
[Recorder failures](#recording-failures) mark incomplete evidence while
preserving the command result.
The [SDK measurements](#direct-otap-baseline) separately cover statements
and [published entity references](#published-entity-references).

Can an agent explain why Watertown did unnecessary work from the records
alone, at a cost low enough to leave recording on? The [plan](semantic-instrumentation-plan.md)
sets the order of evaluation: **performance impact first, instrumentation
style and legibility second, browser and diagnostic tools third**. Sprintr
is also intended for the OpenTelemetry Arrow dataflow engine (DFE). Its
workers need a cheap way to record statements even when nobody runs a
Parquet writer or opens a browser.

**Ownership requirement (2026-12-20).** [Create cheaply, define on first
use and share explicitly](semantic-instrumentation-plan.md#who-owns-an-entity).
The declaration fixes the key type and [where the key is unique](semantic-instrumentation-plan.md#which-bank-issued-the-account-number).
Construction supplies the concrete scope for a local ID and returns a
handle directly; observations record changes in state. An unused local entity
should cost no synchronization or wire encoding.
The pinned SDK already defers logging at construction, but eagerly encodes
the payload and uses a global ID counter and atomic reference counts.
This criterion remains open.

**Compiled model proposal (2026-12-20).** [Compile the entity model with
the callsites](semantic-instrumentation-plan.md#compile-the-entity-model-with-the-callsites).
Sprintr can already list linked statements before any of them run. Start
with ordinary statements in Watertown. Generate typed Rust sets for shared
roles, Weaver definitions and an interactive SVG from the same declarations.
Teams that monitor specific events could use catalog history and CI rules
to control changes to those statements. The map shows possible relationships;
a recording identifies the instances.

**Sampling requirements (2026-12-20).** [Choose detail in context](semantic-instrumentation-plan.md#choose-detail-in-context).
Keep errors independently, follow a span, operation, trace or scoped entity
consistently, and turn up detail for selected work. A span can carry policy
without exporting a record. For slow operations, price a duration summary,
detail after the threshold and a buffered history from the start separately.

**Future direction (2026-12-20).** [Compile a query into a live diagnostic](semantic-instrumentation-plan.md#compile-a-query-into-a-live-diagnostic).
A SQL or OPL query could select the Sprintr events needed to show active
work and independently sample completed spans by latency bucket.

**Continuous recording proposal (revised 2026-12-21 UTC).** [Batch once in
the telemetry pipeline](semantic-instrumentation-plan.md#continuous-recording-batch-once-in-the-telemetry-pipeline).
Send individual events through `flume` instead of [batching on each
worker](https://github.com/jmacd/watertown/blob/d7e45b0e775aff57cbf2d282f962386e94891d9b/docs/planning/0110-semantic-instrumentation/semantic-instrumentation-plan.md#continuous-recording-use-the-dfe-as-an-embedded-sdk).
One consumer combines threads into OTAP batches. The DFE Parquet writer
manager appends successive batches to four open files per partition until
rotation or shutdown. The [first implementation](#mixed-thread-parquet-recording)
uses the ID fix on the fork.

## Evidence at proposal time

- [Watertown's recording draft](https://github.com/jmacd/watertown/pull/245)
  adds opt-in OTAP Parquet capture and a [cold/append example](../../../scripts/record-rollup.sh).
  A local append produced 2,749 records in **4,376 Parquet files**. The
  [measurements](semantic-instrumentation-plan.md#what-we-know) describe the
  workload and file layout. They establish no production latency result.
- [jmacd/sprintr#3](https://github.com/jmacd/sprintr/pull/3) shipped an
  explorer for closed recordings. Watertown [initially pinned that merge](https://github.com/jmacd/watertown/commit/722c131a1b9667b9ee015273f3bd79c9c89b74a3).
  [Borrowed operations](https://github.com/jmacd/sprintr/commit/6123a0e0840c86d8f651387474b5efe927ba8528)
  and [scoped associations](https://github.com/jmacd/sprintr/commit/008f2cdcfd8f843f6dd6e5e9ce8ba1533ef09568)
  are subsequent SDK work, outside that pin.
- [Selfmon](../0088-selfmon/README.md) already measures a growing pond.
  The [storage investigation](../0093-selfmon-findings/README.md) and
  [incremental packing](../0109-selfmon-incremental-packing/README.md)
  supply workloads and independent work counters. [Scriptable analysis](../0092-analysis-cli/README.md)
  considered machine-readable pond queries. This effort concerns recording
  and explaining the work of the program itself.

## Outcome

### Direct OTAP baseline

On 2026-12-20, [Sprintr's hosted run](https://github.com/jmacd/sprintr/actions/runs/50691982425)
measured [the scoped producer at `bddda925`](https://github.com/jmacd/sprintr/blob/bddda92537d3b9ae10bd581582a178ba33460a0e/README.md#direct-otap-producer-baseline)
with DFE `92c9008f`, optimized Rust 1.96.1 and one emitting thread on
GitHub's Ubuntu 24.04 x86-64 runner. This is a later SDK revision than
Watertown's pin. The two writers produced identical `LOGS` and `LOG_ATTRS`
tables for the same startup and workload rows.

Times are medians of 101 batch means in ns/call, rounded to whole numbers.
Each batch has 256 calls. The first three columns use no stack capture.
Arrow alone replays prepared rows. SDK alone stages into a counting sink;
the allocation columns measure that path in a separate binary.

| Call | Arrow | SDK | SDK + Arrow | SDK + Arrow, stack limit 10 | SDK allocations/call | SDK bytes/call |
|---|---:|---:|---:|---:|---:|---:|
| Fixed statement | 232 | 139 | 407 | 1,789 | 0 | 0 |
| Changing string and integer | 348 | 146 | 549 | 1,963 | 0 | 0 |
| Record reference | 278 | 312 | 684 | 2,089 | 4 | 165 |
| Published entity reference | 275 | 458 | 837 | 2,275 | 8 | 390 |
| Enter prepared context and log | 343 | 156 | 559 | 2,018 | 0 | 0 |
| Fresh span: start, member and end | 939 | 3,593 | 5,041 | 9,578 | 45.14 | 3,805 |

**Baseline decision:** keep the zero-allocation criterion open for both kinds of
reference. The prepared context case excludes binding creation; it does
not establish the cost of creating a new entity. Treat the timings as
exploratory. The hosted run excludes batch sealing, the process writer,
contention and disk I/O.

### Published entity references

On 2026-12-21 (UTC), the [hosted comparison](https://github.com/jmacd/sprintr/actions/runs/50697933764)
measured **zero SDK allocations and zero allocated bytes** across 256
repeated entity mentions at both stack limits, down from eight allocations
and 390 bytes per call. [Sprintr `dd34796`](https://github.com/jmacd/sprintr/commit/dd34796b354f0b50ee19f244e997bb7cc9cc9041)
prepares the qualified reference at publication or span export. Arguments
and context bindings borrow the same immutable map. Publication and retained
handle storage are outside the repeated-call measurement. A bare record
address still costs four allocations and 165 bytes per call.

The measured revision also [starts fresh columns on rollover](https://github.com/jmacd/sprintr/commit/61a98a64a6fab0f3dee7fe387f08438d675c6229).
Otherwise a batch with no span IDs could leave leading nulls in the
next batch's first span columns. This changes Arrow allocation behavior;
the two hosted timings do not isolate the effect of preparing references.
Watertown still pinned `9fd5b7d6` at this point.

### Watertown rollup baseline

On 2026-12-21 (UTC), the [hosted run](https://github.com/jmacd/watertown/actions/runs/50735253163)
used [Watertown `60045166`](https://github.com/jmacd/watertown/commit/60045166e3a1c88440edbc9849abc641b16a4f48),
Sprintr `9fd5b7d6` and DFE `92c9008f`. The release build used Rust 1.100.1
on Ubuntu 24.04, four AMD EPYC 7763 vCPUs, four Tokio workers and ext4.
Stack depth was 10, the log bridge was off and the batch limits were
1,024 records and 8 MiB. This measures the original process writer.

The [rollup fixture](../../../scripts/record-rollup.sh) ran four rounds per
phase, rotating the mode order. Each `pond cat` started from a fresh copy
of the same pond and cache for that phase. Cold means an empty rollup cache,
not a cold OS page cache. All 32 queries matched the unrecorded CSV exactly:
two buckets and two samples cold, four and four after the append. Every
enabled mode recorded 2,314 events cold and 2,749 after the append.

Median milliseconds per process, including startup and final flush:

| Mode | Cold wall | Cold CPU | Append wall | Append CPU |
|---|---:|---:|---:|---:|
| Recording off, same binary | 147 | 171 | 184 | 215 |
| Capture into a counting sink | 162 | 192 | 202 | 241 |
| Capture, build and seal OTAP in memory | 230 | 272 | 282 | 334 |
| Publish a closed Parquet recording | 1,013 | 1,081 | 1,269 | 1,353 |

The median within-round cost of adding Parquet publication to in-memory
batching was **986 ms on append**. The exporter wrote 4,160 to 4,268 files
for those 2,749 events. Thread scheduling changed the number of batches
between modes, so the difference includes the effect of synchronous writes
on the application. Four hosted rounds locate the main cost; they do not
establish a production latency budget.

### Mixed-thread Parquet recording

On 2026-12-21 (UTC), [Watertown `1830f775`](https://github.com/jmacd/watertown/commit/1830f7756595b7bcf8b3e777433a041e90bceb5c)
compared both writers in one release binary. [Sprintr `44422ef`](https://github.com/jmacd/sprintr/commit/44422ef3e15c863a63f06dba3fd4212b5420b868)
pins the [DFE fork at `d9fd366`](https://github.com/jmacd/otel-arrow/commit/d9fd366f2eb5d8d812eddb65bb710b36c1b19615).
With `POND_SPRINTR_WRITER=pipeline`, the process logger stages each event
and sends it through a bounded `flume` channel. One consumer builds native
OTAP batches and writes them through DFE's `WriterManager`. The process
lock still covers capture and queue admission. Arrow construction and file
I/O run on the consumer. The default writer is still synchronous.

The [five-round comparison](https://github.com/jmacd/watertown/actions/runs/50747304648)
used four Intel Xeon 6975P-C vCPUs, four Tokio workers, ext4 and the same
compiler and capture limits as the first run. Compare modes within this
run: the earlier baseline used a different CPU and SDK. Median milliseconds
per command, including drain and close:

| Mode | Cold wall | Cold CPU | Append wall | Append CPU |
|---|---:|---:|---:|---:|
| Recording off | 128 | 156 | 157 | 190 |
| Capture only | 138 | 168 | 172 | 213 |
| Synchronous OTAP in memory | 190 | 227 | 234 | 280 |
| Synchronous Parquet | 641 | 699 | 794 | 858 |
| Pipeline through Parquet | 144 | 190 | 181 | 240 |

All 50 queries returned identical CSVs within their phase. Every recording
had 2,314 events cold or 2,749 after the append. Each pipeline run sealed
three batches into one partition with four files. The median append wrote
471,752 Parquet bytes, versus 10,946,119 synchronously. Joining the four
tables recovered a unique execution, thread and sequence address for every
log. The [SDK readback](https://github.com/jmacd/sprintr/actions/runs/50746639643)
also checked the exact originating thread and sequence when two producers
reversed order between batches.

### Caller stacks and event handoff

**Decision (2026-12-21 UTC):** keep native caller stacks available at the
platform default. Compare recording alternatives at the same stack depth
and report the extra cost of stacks separately. `POND_SPRINTR_STACK_DEPTH=0`
keeps statement source locations, entity links and spans while skipping
native unwinding and module maps.

In the [SDK run](https://github.com/jmacd/sprintr/actions/runs/50848898412),
raising the limit from zero to ten added 1.71 to 1.78 microseconds per
single-event call across fixed text, scalars, record and entity references
and prepared context. A span start, member and end together added 5.61
microseconds. These are differences of median batch means for SDK staging
alone. The four previously allocation-free cases stayed allocation-free.

The [Watertown comparison](https://github.com/jmacd/watertown/actions/runs/50849395778)
used [Watertown `4e366e25`](https://github.com/jmacd/watertown/commit/4e366e2561bcbce107f00abf8756dc9ba098d3d5),
[Sprintr `22d1492`](https://github.com/jmacd/sprintr/commit/22d149244d94f07484a6dca56ee6cc6372fddbd7)
and DFE `d9fd366`. The release build ran on four AMD EPYC 7763 vCPUs with
four Tokio workers, Rust 1.100.1 and ext4. Each of seven rounds paired
depths 0 and 10 on fresh copies of the same pond, alternating which ran
first. All 182 queries matched the expected CSV. Every enabled mode saw
2,314 events cold and 2,749 on append.

Append wall time in milliseconds. Recording off took a median 180.3 ms.
The last column is the median of the seven **within-round differences**,
which can differ from subtracting the two medians.

| Mode | Depth 0 | Depth 10 | Paired extra ms |
|---|---:|---:|---:|
| Capture only | 188.9 | 195.9 | 6.9 |
| Copy into a reusable buffer | 187.8 | 196.1 | 10.0 |
| Copy, send, drain and recycle | 198.6 | 209.8 | 15.0 |
| Synchronous OTAP in memory | 257.9 | 288.2 | 33.2 |
| Synchronous Parquet | 925.8 | 1,238.6 | 322.6 |
| Pipeline through Parquet | 202.1 | 216.6 | 15.8 |

The queue added a median 13.1 ms over copying at depth zero and 12.9 ms
at depth ten. This includes a worker, buffer recycling and shutdown.
Copying alone was hard to distinguish from run-to-run variation. The
pipeline kept three batches and four files at both depths. Its median
Parquet size rose from 435,508 to 471,885 bytes. The synchronous writer
also changed how often it sealed: 728 versus 1,057 median batches. Its
timing difference includes that extra file work as well as unwinding.

### Producer contention

The [2026-12-21 SDK run](https://github.com/jmacd/sprintr/actions/runs/50859646517)
at [Sprintr `8675039`](https://github.com/jmacd/sprintr/commit/8675039870acef0f0e23b63308c499679ba75b9e)
split **4,000 total** scalar `context!` statements across warmed workers
at depth zero. Each round used a fresh process per mode. The clock ran
from releasing the workers until the last emission, excluding startup and
drain. The off loop kept the same inputs and skipped the statement.
Both copy modes staged the same fields; scoped loggers had independent
scratch and definition state. The queue consumer recycled buffers without
building Arrow batches.

Median elapsed nanoseconds per event over 12 rounds, with mode order
rotated. These are inverse aggregate throughput, not individual latencies.

| Workers | Off | Scoped copy | Process copy | Process queue |
|---:|---:|---:|---:|---:|
| 1 | 6 | 272 | 289 | 844 |
| 2 | 5 | 136 | 419 | 1,931 |
| 4 | 15 | 173 | 720 | 1,845 |

The shared writer lost throughput even with copying alone. With four
workers the scoped copy ranged from 114 to 240 ns/event, the process
copy from 650 to 764 and the queue from 1,684 to 2,112. A separate
four-worker queue profile saw 770 contended acquisitions out of 4,004,
21.36 ms of summed wait and 6.70 ms holding the lock. All 4,005 events
including startup and warmup were admitted. Native unwinding happens
before locking; encoding the addresses, copying and sending happen inside.

The [Watertown run](https://github.com/jmacd/watertown/actions/runs/50860184444)
at [`4a4faa4c`](https://github.com/jmacd/watertown/commit/4a4faa4cb9ff664acfa63dc14e878b959145e5d0)
used the same Sprintr revision, DFE `d9fd366`, release Rust 1.100.1,
four Intel Xeon 6975P-C vCPUs, four Tokio workers and ext4. Alongside the
two rollup reads, `pond run /materialize` processed an unchanged source
and a one-row append. Every replay started from a copy of its phase's pond.
The saved series matched the source and retained its four-row version;
only the append produced a second, one-row version. Each pipeline recording
had four files with unique joined record addresses.

Median wall milliseconds including shutdown. The last column gives the
median within-round increase with ten frames over off, with the observed
range. The 238 timed runs excluded profiling.

| Work | Rounds | Events | Off | Pipeline 0 | Pipeline 10 | Paired extra ms (range) |
|---|---:|---:|---:|---:|---:|---:|
| Cold rollup | 7 | 2,314 | 128.0 | 139.5 | 144.6 | 17.6 (15.3-24.5) |
| Append rollup | 7 | 2,749 | 160.0 | 175.7 | 182.7 | 23.3 (19.3-36.7) |
| Unchanged tick | 4 | 1,596 | 162.1 | 171.1 | 173.2 | 10.7 (5.8-16.7) |
| One-row tick | 4 | 3,998 | 340.3 | 355.0 | 365.6 | 27.7 (22.5-32.3) |

Another 72 runs profiled copy, queue and pipeline at both depths, three
times each per phase. The following are ten-frame pipeline medians in
milliseconds. Wait sums across threads. Hold includes admission, which
includes `try_send`; startup uses the sink before the process lock is
installed. Drain measures shutdown through the final Parquet flush.

| Work | Wait | Hold | Admission | Send | Drain | Reused buffers | Peak pending bytes |
|---|---:|---:|---:|---:|---:|---:|---:|
| Cold rollup | 1.09 | 5.61 | 3.17 | 1.69 | 1.82 | 2,250 | 77,624 |
| Append rollup | 1.54 | 7.12 | 4.14 | 2.06 | 2.32 | 2,585 | 132,295 |
| Unchanged tick | 0.57 | 3.66 | 2.09 | 1.20 | 1.83 | 1,550 | 15,662 |
| One-row tick | 1.64 | 9.02 | 5.18 | 2.96 | 2.32 | 3,942 | 19,610 |

No profiled queue rejected an event. The median ten-frame queue cost
over copying on the rollup append was 2.4 ms here versus 12.9 ms on the
earlier host. These small workloads spent little time waiting for the
writer compared with the sustained burst. The two hosts give different
estimates of the handoff cost.

### Independent producers

**Ownership (2026-12-21 UTC).** With `POND_SPRINTR_WRITER=threaded` each
thread stages individual events in its own scratch space and keeps its
own first-use state. To share an entity, log the definition, wait for
admission and pass the immutable reference. It names the original
execution, thread, sequence and definition key. A rejected publication
returns no reference. The consumer coalesces repeated catalog entries in
queue order and keeps each entity publication at its own record address.

Producers reserve bytes atomically and send through one `flume` queue.
A shared read guard allows concurrent writers while shutdown waits for
in-flight admissions. Thread-local state holds no sender or batch. One
consumer still builds OTAP batches and closes the four Parquet files.
`pipeline` retains the serialized encoder for comparison; leaving the
writer unset retains synchronous recording.

The [SDK comparison](https://github.com/jmacd/sprintr/actions/runs/50872249677)
at [Sprintr `5897b1c`](https://github.com/jmacd/sprintr/commit/5897b1c7ea85f4d3cdcefda0a590ba8ce90237b3)
repeated the 4,000-event depth-zero burst for 15 rounds per worker count.
Median elapsed ns/event through the same draining queue, excluding drain:

| Workers | Serialized | Thread-local | Faster thread-local rounds |
|---|---:|---:|---:|
| 1 | 465 | 472 | 7/15 |
| 2 | 1,019 | 272 | 15/15 |
| 4 | 1,003 | 292 | 15/15 |

At four workers the ranges were 869-1,103 and 254-340 ns/event.
The separate threaded profile admitted every event but reused only 2,066
buffers in 4,005 admissions versus 3,991 when serialized. The faster
producers left more work queued: peak pending payload grew from 1,503 to
24,330 bytes and final drain from 17 to 157 microseconds in that sample.

The [Watertown run](https://github.com/jmacd/watertown/actions/runs/50872638927)
at [`97a4b27d`](https://github.com/jmacd/watertown/commit/97a4b27d0e29e53c35d30b1c3bff222e79a5996e)
used the same Sprintr revision, DFE `d9fd366`, release Rust 1.100.1,
four AMD EPYC 7763 vCPUs, four Tokio workers and ext4. Median ten-frame
wall milliseconds including drain, with thread-local minus serialized
within each round:

| Work | Rounds | Serialized | Thread-local | Paired difference (range) |
|---|---:|---:|---:|---:|
| Cold rollup | 8 | 178.2 | 178.1 | -0.5 (-10.3 to +4.1) |
| Append rollup | 8 | 219.8 | 219.1 | -2.0 (-14.3 to +19.6) |
| Unchanged tick | 5 | 208.2 | 206.5 | -0.6 (-9.3 to +0.9) |
| One-row tick | 5 | 427.8 | 422.8 | -3.5 (-27.6 to +3.8) |

Across 330 timed and 128 profiled commands the answers and materialized
versions matched. Both pipelines retained the same event counts, four
files and exactly one catalog definition for each recorded statement.
No profiled queue rejected an event. The small application runs show
no consistent wall-time advantage at either depth.

### Two recording forms

**Decision (2026-12-21 UTC).** [Watertown `14c0e2e2`](https://github.com/jmacd/watertown/commit/14c0e2e24778588959a91884a05d245e7299f459)
uses [Sprintr `2527cfb`](https://github.com/jmacd/sprintr/commit/2527cfb9199cdaadee325489f5e871e24823072b)
for both forms. `POND_SPRINTR_DIR` requests a recording. With the writer
unset or set to `threaded`, producers send events to one OTAP batcher and
DFE Parquet exporter. This replaces the synchronous and serialized Parquet
choices measured above.

`POND_SPRINTR_WRITER=legible` writes `sprintr.jsonl` using the original
Sprintr schema. Each thread encodes independently, sharing the destination
only to append complete lines. Startup identifies the execution so readers
can follow published references. An enclosing log can carry each object
as a field and recover the stream in order. The [SDK replay](https://github.com/jmacd/sprintr/actions/runs/50918288180)
uses this form without OTAP. Both writers keep command results on stdout.

The [matched comparison](https://github.com/jmacd/watertown/actions/runs/50918982565)
used the revisions above, release Rust 1.100.1, four Intel Xeon 6975P-C
vCPUs, four Tokio workers and ext4. Both forms recorded the same event
counts at depths zero and ten. All 48 legible streams replayed. The 272
timed commands and 72 separate profiles preserved query results and
materialized versions.

Median wall milliseconds with ten frames, including shutdown. The paired
column is legible minus threaded within each round, with the observed
range. Data bytes exclude the module map.

| Work | Rounds | Off | Threaded | Legible | Paired ms (range) | Parquet bytes | JSON bytes |
|---|---:|---:|---:|---:|---:|---:|---:|
| Cold rollup | 7 | 130.7 | 146.1 | 143.9 | -1.7 (-4.0 to -0.2) | 402,152 | 2,502,766 |
| Append rollup | 7 | 163.1 | 186.3 | 181.1 | -4.4 (-9.7 to +0.4) | 471,732 | 3,253,440 |
| Unchanged tick | 5 | 165.3 | 173.0 | 172.9 | -0.2 (-5.3 to +3.0) | 254,683 | 1,113,980 |
| One-row tick | 5 | 342.4 | 364.0 | 372.9 | +8.8 (-9.5 to +19.0) | 620,139 | 3,090,382 |

Wall time favored different writers on different workloads. The clearest
tradeoff was size: JSON Lines used 4.4 to 6.9 times the Parquet space at
depth ten. The legible form is useful for direct inspection and embedding;
the threaded form remains the default for columnar analysis.

### Queue pressure

The [pressure probe](https://github.com/jmacd/sprintr/blob/79f7372febc54e52b7eb552ba7aefe9826ac4f84/crates/sprintr-otap/benches/pressure.rs)
offers 65,536 events with a 128-byte string, a counter and no caller
stack. One consumer recycles the owned buffers without building Arrow
batches. In the two stalled cases the consumer waits until all producers
finish. The local development build gave these results on 2026-12-21 UTC:

| Consumer | Producers | Accepted events | Rejected events | Peak pending bytes |
|---|---:|---:|---:|---:|
| Running | 1 | 65,536 | 0 | 5,662 |
| Running | 4 | 64,116 | 1,420 | 610,900 |
| Stalled, 4,096 rows | 1 | 4,095 | 61,441 | 612,651 |
| Stalled, 4,096 rows | 4 | 4,095 | 61,441 | 615,552 |
| Stalled, 64 KiB | 1 | 423 | 65,113 | 65,523 |
| Stalled, 64 KiB | 4 | 403 | 65,133 | 65,444 |

Startup takes one additional slot. The consumer drained every admitted
record and released all reserved bytes. Every run with rejections reported
`WouldBlock` at `finish()`, which would prevent `pond` from publishing a
partial recording. The running case depends on scheduling: a prior
four-producer run rejected 768 events. Use these counts to understand
overload behavior, not to estimate release throughput.

The [release run](https://github.com/jmacd/sprintr/actions/runs/50925091576)
also reached capacity with a running consumer: four producers had 21,324
of 65,536 events rejected. The counts describe that run, not a drop rate
for Watertown.

### Blocking debug recordings

**Decision (2026-12-21 UTC).** For debugging, keep the complete stream
even if recording slows the application. [Sprintr `a09a0fb`](https://github.com/jmacd/sprintr/commit/a09a0fbedb16d0cb25719c4a15f20560d66b3847)
waits for both payload bytes and a channel slot. An event that cannot fit
the entire budget still fails immediately. Consumer failure wakes blocked
producers and prevents publication. The existing shutdown deadline applies
to draining after producers stop, not to an individual log call.

In the revised local pressure probe the consumer starts draining as soon
as a producer encounters the selected limit. With one and four producers,
all six cases drained all 65,536 events plus startup, with zero rejections.
The row stalls reached 4,096 entries. With a 64 KiB budget, the byte stalls
occurred at 424 and 404 queued entries respectively. The legible writer
continues to append complete JSON lines directly.

**Deferred:** consistent threshold sampling and nonblocking drops on
overload are a separate policy. First use the complete recordings to
diagnose application work. Record application budgets before qualification.

### Recording failures

**2026-12-22 UTC.** Waiting for a healthy debug queue is distinct from a
failed recording. The Watertown adapters remember the first observation
failure and skip new instrumentation. A missing operation link no longer
prevents the future from running. Provider, optimizer, cache and TinyFS
observers fall back to the application path without replaying work.
The CLI reports setup, delivery and publication failures separately.

Where storage permits, partial output carries an `INCOMPLETE` marker
and the command outcome. A failed command may still produce a complete
recording. The [failure cases](../../../crates/cmd/tests/sprintr_failure.rs)
cover a rejected operation start, an oversized provider definition with
both successful and invalid SQL, and a publication conflict after
`pond init` creates a pond. The [package check](../../../scripts/check-sprintr-package.sh)
also exercises failure before recording starts.

### Watershop recording and access

**Revised 2026-12-22 UTC.** The [Watershop proposal](semantic-instrumentation-plan.md#watershop-and-selfmon)
builds on [native package updates](../0087-selfmon-deb/README.md),
[Selfmon's existing workload](../0088-selfmon/README.md) and
[incremental publication](../0100-low-cost-publication/README.md).
The [index-only proposal](https://github.com/jmacd/watertown/blob/07b9f50cdc7ed77b6cf5a8439fe41dbd4cb0ea33/docs/planning/0110-semantic-instrumentation/semantic-instrumentation-plan.md#watershop-and-selfmon)
treated replication as avoidable overhead. The operator chose to exercise
the full path now that recordings have a remote consumer. Selfmon would
commit the original files, manifest, index and receipt together and push
to `s3://watershop-selfmon` only. The planned reader imports the published
pond and exports selected runs for Sprintr.

**Producer implementation, 2026-12-22 UTC.** The [restricted profile](https://github.com/jmacd/watertown/commit/4c8ba2d40144108771e0b7c9118fca985cd9c070)
and [automatic recorder](https://github.com/jmacd/watertown/commit/f2a031b506bbdd54593697e0938215ac28250b9e)
use the existing instance name and a private directory as the opt-in.
Pond-backed `run` and `maintain` publish closed recordings and manifests.
Capture pauses at 256 directories or 1 GiB per instance. [Release builds](https://github.com/jmacd/watertown/commit/01ff83e07008a05a03f191a0cb87f109e17fa9cc)
select Sprintr for the image and Debian package. These changes supersede
the [per-invocation host wiring proposal](https://github.com/jmacd/watertown/blob/a63d8bc72ebb7fd3957f76eb13cd3f6949e59e30/docs/planning/0110-semantic-instrumentation/semantic-instrumentation-plan.md#watershop-and-selfmon).
The [deployment issue](https://github.com/jmacd/caspar.water/issues/89)
covers provisioning and mounting the directory after artifact verification.

The first supervised comparison still uses explicit recording for two reads
of the same `water-staging` rollup. Before attaching
MinIO, reconcile control pruning's legacy sequence watermark with native-v2
publication acknowledgements ([jmacd/watertown#247](https://github.com/jmacd/watertown/issues/247)).
Scheduled deployment, the private execution
portal and the Selfmon backup remain proposed. Producer
qualification, adoption in the DFE and independent agent evaluation also
remain open. No rollout is authorized by this proposal.

### Fluent scopes

**Development branch, 2026-12-23 UTC.** [Sprintr's scope API](https://github.com/jmacd/sprintr/commit/1c8d01e2094688ce9064f0e067076c7191f150d2)
lets a synchronous function enter a span or role until the guard drops.
Watertown uses this for blocking tasks and provider observations. Async
operations and oplog lookups attach a prepared role to the span once,
then instrument the future. Each poll and cancellation sees the role.
The span's own endpoints keep their original roles so they do not count
as additional uses of the entity.

In a local `pond cat` comparison, two CSV files containing 3 and 7 gave
the same sum (10) with recording off, legible and threaded. Before and
after the change both writers emitted 92 events. The revised OTAP and
JSON recordings matched the original JSON counts: 87 operation links,
45 operator links, 25 provider links and two distinct input providers.
All 92 OTAP events joined to their definitions across four Parquet files.
This checks attribution on the example, not release throughput.

### Following a pond run

**Readability review, 2026-12-23 UTC.** Start with
[`run_pond_command`](../../../crates/cmd/src/commands/run.rs). Read down
from opening the pond to beginning a read or write, preparing and executing
the factory, then aborting or finishing the transaction. Host and pond
invocations share the same factory execution path.

The [recorder](../../../crates/cmd/src/commands/run_summary/recording.rs)
uses the run span as the identity of the invocation. The `watertown.run`
role follows its work across nested operations. The transaction record
distinguishes a read snapshot from a proposed write sequence. The
[phase timer](../../../crates/cmd/src/commands/run_summary.rs) marks local
completion at Steward's existing callback. A failure after that point is
a post-commit failure, not an instruction to repeat the factory.

Runtime comparison is pending review. Compare a changed write, no-op,
read, setup failure, factory abort and failed post-commit push with the
ordinary phase report and transaction history. Check that the recording
omits unreached phases and keeps configuration, paths and errors private.

### Runtime recording

**Development branch, 2026-12-23 UTC.** All `pond` builds include Sprintr.
The [recording settings](../../../README.md#record-a-sprintr-log) select
capture at runtime. Source builds, the image and the Debian package use
the same instrumentation. Without an explicit request or a provisioned
service directory, the recorder stays off.

The [earlier measurement harness](https://github.com/jmacd/watertown/blob/cc1edec28111ae0e03dc400ec89399b7636d1751/scripts/measure-rollup.py)
and its discard writers are retired from Watertown. The results above
refer to their original revisions. [Producer benchmarks](https://github.com/jmacd/sprintr/blob/ff866d00dc44e0c60cadb99b69a824db995f270e/GUIDE.md#direct-otap-producer-baseline)
belong to Sprintr. Watertown keeps the [two-query example](../../../scripts/record-rollup.sh)
for inspecting actual recordings.

### Testsuite recordings

**Development branch, 2026-12-24 UTC.** The [suite runner](../../../testsuite/README.md#inspect-sprintr-recordings)
groups recordings by test and invocation, separate from reusable site
output. The CI jobs retain the public test captures for three days.
Inspect the records before choosing new instrumentation or performance
thresholds. The service spool keeps its restricted profile and limits.

Local runs of 001, 057 and 100 produced ten recordings. All 5,730 OTAP
events joined to their statement definitions. In 001, `pond init` recorded
24 events and the first `pond list /` recorded 449. Of those 449 events,
152 reported DataFusion metrics and 48 started operator partitions.
Event volume alone does not establish unnecessary work.

### Diagnostic coverage

**2026-12-28 UTC, development branch.** The [follow-up run](https://github.com/jmacd/watertown/actions/runs/52240705377)
and [main-branch recording](#which-command-did-the-work) agree on which
command ingested the file in tests 030-032. The fixtures still need
independent assertions about persisted data.

**One recording policy, 2026-12-28 UTC.** [Automatic and grouped capture](https://github.com/jmacd/watertown/commit/ea8523c546a5eda9a3434b1c59fd7187cda1ea05)
now retain the same evidence. This supersedes the restricted service
profile of December 22. Both include command arguments, provider and scan
details, paths and error references. The recorder masks known credential
options, URL user information and common credential parameters. Keep
free-form input private. Service opt-in, directory permissions and
admission limits are unchanged. Deployment remains a separate decision.

Use the next [suite recordings](../../../testsuite/README.md#inspect-sprintr-recordings)
to check the following questions.

- **What did the command return?** [Root completion](https://github.com/jmacd/watertown/commit/ebb4fa070ba0256475d1f802590fafb63831a72f)
  records `span.outcome`. Compare `ok` and `err` with the manifest's
  `success` and `error`, including help, version, usage and dispatch
  failures. Follow `span.outcome.error` to `watertown.command.usage_error`
  for a rejected invocation.
- **Which validator rejected the document?** [Fixture 043](https://github.com/jmacd/watertown/issues/260)
  originally failed on the outer `mknod` spec. The [revised fixture](https://github.com/jmacd/watertown/commit/c14fc6f2dbcc41730580de623cfcc7cadc1890e4)
  supplies a valid spec with empty SQL patterns. In the mixed batch, look
  for `preflight` / `validated` on `good.yaml[0]` and `factory_config` /
  `rejected` on `bad.yaml[0]`. [Apply records](https://github.com/jmacd/watertown/commit/07885a1da059ef8fbd570f8d59f23e0643dd80f5)
  keep the original file and document index through sorting. Check the
  transaction outcome separately from each resource's local result.
- **Did `pond cat` resolve the same node twice?** In [fixture 100](../../../testsuite/tests/100-synthetic-timeseries-basic.sh),
  compare [input inspection and provider resolution](https://github.com/jmacd/watertown/commit/2956c82e63368e36427035d9c1e719f1275c58e4)
  before `plan SQL`. A [latest-record lookup](https://github.com/jmacd/watertown/commit/ec299654e25225bb53ad89b7ed47d2eb98974444)
  selects a revision before fetching its payload. Both phases share
  `watertown.requested_by`. Compare distinct requests by `watertown.file.id`,
  `watertown.oplog.lookup`, `watertown.oplog.transaction_id` and
  `watertown.oplog.snapshot`, then compare the selected version and timestamp.
  [Whether the second lookup can safely be reused](https://github.com/jmacd/watertown/issues/253)
  remains open.
- **How many rows reached the formatter?** The [result event](https://github.com/jmacd/watertown/commit/8963eb51c6171dac23978a5e919a6fcac78237de)
  counts only the final stream, once per query. In [fixture 020](../../../testsuite/tests/020-cat-with-sql.sh),
  expect `watertown.cat.outcome = complete` and `watertown.cat.rows` of
  2, 1 and 5 for the filter, averages and conversion. A failed stream
  reports the prefix consumed. A header-only CSV can have zero batches.
  The [revised CSV fixtures](https://github.com/jmacd/watertown/commit/367178ed9715514823eb71c08b452336aa260b23)
  check the actual values independently of the recording.
- **Why did the factory fail?** [Structured causes](https://github.com/jmacd/watertown/commit/7ed046f5ede83063f6991bfdf0ff5a30981943f3)
  distinguish a missing or unusable timestamp (056), a changed prefix
  (634) and an empty required export (049). Follow `watertown.run.outcome.error`
  through `exception.cause`. Check the field and absolute byte offset
  against the fixture and confirm that the optional export still succeeds.
  In 213, [Sitegen validation](https://github.com/jmacd/watertown/commit/01e1765aa24e84ff7312599ae3459b1f7fa046fb)
  records `watertown.sitegen.check` with the source and target at the
  rejection site, even when the returned error loses that detail.
- **Did the child write before it failed?** [Fixture 741](https://github.com/jmacd/watertown/issues/254)
  passed with child exit 2 when the intended exit was 1. The [revised
  fixtures](https://github.com/jmacd/watertown/commit/93a39be8eb3ef76a1e2296017f13cf9c0ebbdbd2)
  reserve exit 42 for a verified write inside staging. Compare
  `watertown.exec.exit_code` with `watertown.exec.decision`: expect
  `discard_on_exit` in 741, `stage_changes` then `unchanged` in 740.
  [Exec observations](https://github.com/jmacd/watertown/commit/145504c950f5bedf510739b6f41becc54ded1c8a)
  distinguish the child's staging directory from [writes handed to the
  transaction](../0104-exec-factory/README.md). In 744, check that
  `watertown.exec.bytes_written` counts only the appended suffix.
- **Where did ingestion resume?** [Logfile decisions](https://github.com/jmacd/watertown/commit/f9274d4ffe00814d53579c2a4357a2a0bc431012)
  record `[start_offset, end_offset)` and the bytes deferred at a partial
  line. In 056, compare the first staged end with the next append's start.
  In 633, follow `rotation_tail` from the [tracked prefix](../0085-logfile-prefix/README.md)
  to the matched archive. `watertown.ingest.versions_staged` counts closed
  writers. Steward reports whether the transaction committed.
- **Which level did the work?** [Per-level decisions](https://github.com/jmacd/watertown/commit/11672c46713aa182fd8e75dcd9d032c621381cfd)
  identify the input, resolution and reason. In 732, compare the first
  and repeated hourly reads at 60, 600 and 3,600 seconds. Follow each
  `watertown.rollup.decision` to its operation and check which level
  recomputed the hot window. Reuse at 60 seconds alone cannot settle that
  question.
- **Why did Sitegen rewrite a partition?** [Export decisions](https://github.com/jmacd/watertown/commit/a703cd220b36d18e291b036864606f49f2032aae)
  distinguish a matching digest, an unchanged output, reconciliation and
  a complete rewrite. Compare `watertown.export.changed_since` with
  `watertown.export.rewrite_from`: a change in July can require scanning
  from July 1 while retaining June.
- **Did materialization read the source?** [Checkpoint decisions](https://github.com/jmacd/watertown/commit/7846e2e0ce46b612428bf8cd5c07034be361005b)
  distinguish an exact match from verifying history, scanning a tail or
  appending. A `progress_only` result means the scan produced no new rows.
- **Why did maintenance select this series?** [Pack decisions](https://github.com/jmacd/watertown/commit/8cf4e987b044d2d2bbb7b3271e27f5932fb490c9)
  compare live versions, physical objects and the proposed layout. Compare
  the selection with the published pack and a repeat run. Checkpoint and
  vacuum decisions are per Delta table.
- **What crossed the replication boundary?** [Push and pull records](https://github.com/jmacd/watertown/commit/a05b44e4a613f7fd7fb9cbbae2fc12674d04129e)
  compare local acknowledgements, remote tips and graft pins. Distinguish
  an object already present from one newly created. A blob stream opening
  establishes neither the bytes consumed nor the physical network cost.

### Following command failures

**2026-12-29 UTC.** The [baseline run](https://github.com/jmacd/watertown/actions/runs/52410833897)
at `a786d417` has the same source tree as the merge `ebb9d271`. Across
the container, Compose and browser captures, all 2,457 root outcomes
agreed with their manifests. Count invocations, including repeated
Compose cases, rather than independent tests. The 77 failures include
deliberately rejected commands. Follow `span.outcome.error` and then
`exception.cause` to the last exception: 74 ended in `opaque Rust error`.
The other three classified CLI usage errors.

In the 17 failed `pond run` recordings, starting instead at
`watertown.run.outcome.error` recovered nine specific causes. The other
eight were Sitegen checks in 213: the rejection event had the source
and target, but the error returned through the renderer had only text.
The [command report](https://github.com/jmacd/watertown/commit/44257e2934505546148223701d002e899cd15a41)
retains the original cause across a Steward abort, and [Sitegen](https://github.com/jmacd/watertown/commit/e7aea7cd9f2e2bddf81e178038d1e8e59af2d285)
carries the masked relationship to the factory report. Compare the
exception references, not just the two rendered messages.

The [branch run](https://github.com/jmacd/watertown/actions/runs/52442910999)
at `84e2408d` recorded 2,459 commands: 2,047 container, 357 Compose and
55 browser. All root outcomes agreed with their manifests. Grouping by
job, fixture, command and outcome found the same failures, plus one
additional successful invocation each in 710 and 715.

| Evidence | Baseline | Branch |
|---|---:|---:|
| Opaque terminal cause from `span.outcome.error` | 74/77 | 1/77 |
| Opaque terminal cause from `watertown.run.outcome.error` | 8/17 | 0/17 |
| Run and root refer to the same exception | 8/17 | 17/17 |

Each of the eight failures in 213 reached a typed check with its source
and target. The remaining opaque root was the rejected directory copy in
044, execution `4a44ae8fd91343f8be5c564edf6bd59b`. The resource event
identified the failing transaction step. [The follow-up](https://github.com/jmacd/watertown/commit/ea190da9fa7a88224415a04723dba826675fb9b5)
preserves `apply_copy` / `overwrite_required` when adding the source
filename. Verify that in the next capture. A named operation can still
leave the underlying cause open: the four copy failures reported
`filesystem`, and 713 and 735 identified only rebuild and pull.

The same branch run recorded five individual remote failures, eight blob
readers reaching EOF after delivering 5,114,692 bytes in total, and six
compactions that rewrote files. The 19 materialization watermark plans
comprised seven empty targets and twelve nanosecond tail reads. These
counts describe the captured invocations, including repeated Compose
cases; reader bytes measure logical delivery rather than network cost.

Two other baseline questions now have direct evidence. In 732 the first
hourly read reused 60 and 600 seconds and rebuilt 3,600 seconds; the
repeat reused all three. In both queries in 100, input inspection and
provider resolution selected the same node, transaction, snapshot,
version and timestamp under different request IDs. [Safe reuse](https://github.com/jmacd/watertown/issues/253)
remains a separate change.

### Which command did the work?

**2026-12-28 UTC.** [jmacd/watertown#265](https://github.com/jmacd/watertown/pull/265)
moved transaction recording into Steward. The [main-branch capture](https://github.com/jmacd/watertown/actions/runs/52329061421/artifacts/18068067414)
at `8780ae50`, attempt 1, answers the open question in
[jmacd/watertown#258](https://github.com/jmacd/watertown/issues/258).
In 030, 031 and 032, `mknod` committed Delta version 4. Its automatic
`logfile-ingest` child committed version 5 before either manual run.
Both manual runs reported zero pending records and `unchanged`.

In 030, execution `e9c3bab972704d8ab31cfda27da0ce9c`, follow the child
begin at thread/record `46/709` back to `46/54` through
`watertown.transaction.parent`. Its commit at `46/1063` points to
`46/709`. Match the parent and execution sequence 1 to the successful
factory result at `46/1114`. The manual attempts both proposed sequence
6, so sequence alone cannot identify the attempt.

The corresponding [Sprintr query guide](https://github.com/jmacd/sprintr/blob/9302292c/.github/skills/sprintr-debug/queries.md)
explains how to join these records. Check coverage before comparing
work: [case 065](../0112-ordered-appends/README.md#measuring-delta-reads)
also runs `pre-commit-fixture`, which does not start the `pond` CLI
recorder. Its own counters cover the hook and Delta probe.

### Which factory made the decision?

**2027-01-02 UTC.** In [main's container recordings](https://github.com/jmacd/watertown/actions/runs/52895938538/artifacts/18302498929),
fixture 056, execution `98d217ab59444b188ee1e6327b7eb1c6`, thread 330,
two automatic writes began at records 982 and 1279. Their outcomes at
1274 and 1492 named the correct attempts. Both `skip_same_size` decisions
(1272 and 1490) shared the `finish transaction` span at 413. The span
alone could not distinguish the two invocations.

[The producer change](https://github.com/jmacd/watertown/commit/f0b35c819511a014d51c6256b541aa5392264588)
records `watertown.transaction` once on each pond factory span start.
In the next recording, follow each decision's span ancestry to
`watertown.run.factory`, then follow its transaction link. Expect two
distinct child begins sharing one parent, even if both children proposed
the same sequence. An explicit reference on a decision remains a separate
fact from the transaction that owns the work.

### What did log verification cost?

**2027-01-02 UTC.** In [the same container job](https://github.com/jmacd/watertown/actions/runs/52895938538/job/163759002366),
fixture 632, execution `8ac85b8659cb411cb1dbea52f716ba84`, thread 314,
record 523 selected a 7,600-byte append at offset 12,850,060. The
automatic child reported `skip_same_size` at 1302. That decision says
how much it wrote, not what it read.

[The verification spans](https://github.com/jmacd/watertown/commit/e514f7c305a50e8065ad8a1166d12f335f76059d)
give each comparison a duration and separate byte counts. Check these
predictions against fresh recordings:

- **632:** With the [saved frontier](../0085-logfile-prefix/README.md),
  the active check and append guard should each read and hash 5,004 bytes
  (the prior offset modulo 16,384). The child's full check should read
  and hash 12,857,660 bytes.
- **633:** The last rotation candidate should read 45,200 bytes but hash
  only the 41,400-byte prefix. The remaining 3,800 bytes belong to the
  later `rotation_tail` append.

These are application bytes. Measuring [archive verification on staging](https://github.com/jmacd/watertown/issues/275)
still requires a recording from that deployment.

## Original documents

| Document | Earliest revision | Merged into main |
|---|---|---|
| [semantic-instrumentation-plan.md](semantic-instrumentation-plan.md) | 2026-12-20 · [`fa63ea8f`](https://github.com/jmacd/watertown/commit/fa63ea8f18d6a94c5cef1a320c2744dd8370f430) | [jmacd/watertown#245](https://github.com/jmacd/watertown/pull/245) on 2026-12-22 |

Previous: [0109 Incremental pack maintenance](../0109-selfmon-incremental-packing/README.md) · [Planning history](../README.md#semantic-instrumentation) · Next: [0111 Steward pre-commit hooks](../0111-pre-commit-hooks/README.md)
