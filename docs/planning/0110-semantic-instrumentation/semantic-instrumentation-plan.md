# What does it cost to explain a Watertown run?

See [Progress and next steps](README.md#progress-and-next-steps) for the
producer, release artifacts, first Watershop comparison and Selfmon access.

**Proposal · 2026-12-20 (UTC).** Record enough of an operation's inputs,
decisions and effects that an agent can find a behavior problem, explain it
and point a person to the evidence. The application should still do the same
work for its users. A recorder that changes scheduling enough to conceal the
problem defeats the experiment.

Judge the work in this order:

1. **Performance impact.** What does one statement cost the calling worker?
   What does continuous recording cost the whole application?
2. **Style, idioms and legibility.** Can a maintainer read the instrumentation
   as an explanation of the program, and tell which facts it records?
3. **Browser and diagnostics.** Can a person and an agent reach the same
   conclusion from the same records?

Correct attribution, faithful results and visible failures are required
throughout. A faster run that skipped work or lost evidence fails the
comparison. More elaborate tooling cannot compensate for expensive capture.

## What we know

Sprintr's [direct OTAP writer][encoder] captures typed arguments and appends
them to [Arrow log builders][builder]. It need not render a message, parse a
JSON log line or construct an OTLP protobuf on the way to OTAP. That is a
reason to expect low statement cost, **not a measurement**. The existing
[warm allocation checks][allocations] exercise the JSON writer. We need the
equivalent evidence for direct OTAP, including references.

The [Watertown draft][draft] uses a process-wide logger and writes one
closed recording per command. The [rollup example](../../../scripts/record-rollup.sh)
queries the same pond before and after appending two samples. These are
observations from local development recordings; the recordings are not
checked in. Scheduling and file counts can vary.

| Recording | Buckets / samples | Stale metadata replacements | TinyFS range reads | Logical bytes returned | OTAP partitions |
|---|---:|---:|---:|---:|---:|
| `rollup-0009` append | 4 / 4 | 6 | 14 | 3,323 | 1,205 |
| `rollup-0010` append | 4 / 4 | 0 | 8 | 1,137 | 1,094 |

The later build includes [persisted modification times][footer]. The
observations agree with the expected reduction in repeated footer reads.
Other changes landed between captures; use a controlled comparison to
attribute a speedup. Returned ranges measure the TinyFS API, not disk I/O.

In `rollup-0010/append`, 12 native threads emitted 2,749 records. Of the
1,094 partitions, 805 held **one record**. Each partition has four Parquet
files, for 4,376 files in total. The [sink][builder] seals on a thread
change as well as on row or byte limits. The [process writer][process] holds
its mutex through acceptance, which can flush a batch and invoke [synchronous
Parquet output][parquet]. Measure the resulting stalls separately from
encoding. A slow disk can hold up an unrelated worker.

## 1. Establish the recording budget

**Measure before extending coverage.** The first deliverable is a matched
comparison on a controlled CI or performance host. Publish a
reproducible workload, revisions of Sprintr, Watertown and otel-arrow,
release profile, hardware, worker count, event rate and mix, writer limits,
stack depth and output device. Keep the application inputs, answers and
accepted event population comparable. Record cold startup separately from
repeated calls at warmed sites.

### Follow one statement to its destination

| Comparison | What it isolates | Evidence |
|---|---|---|
| Instrumentation compiled out vs compiled in but disabled | Cost paid by every installation | CPU, wall time, allocations, binary size, evaluations of otherwise unused arguments |
| Enabled, append directly to OTAP builders without rollover | Synchronous baseline | ns/call, p50/p95/p99 latency, allocations and allocated bytes per accepted event, bytes appended |
| Send one event through the channel to a draining consumer | Cost paid by the emitting worker | ns/call, tail latency, copies, allocations, queue wait and rejected events |
| Combine the same events into OTAP batches in memory | Batching independent of storage | events/s, CPU/event, records/batch, queue depth and retained bytes |
| Same stream through closed Parquet publication | Compression, file creation, backpressure and shutdown | worker stalls, queue high-water mark, files, physical bytes/event, flush and final drain time |
| Matched application runs with collection off and on | Effect on useful work | completed work/s, CPU, p95/p99 latency, wall time, RSS, logical and physical I/O, failures and missed schedules |

Use the same statement shapes in each comparison: fixed text, changing
strings and integers, repeated record and entity references, inherited
associations, span members, start/end pairs and partition metrics. Price
first-use definitions, creation of a new entity, preparation of a binding
and buffer growth separately. Include them at their observed rates in the
application comparison.

**How much does the abstraction cost?** Start with a hand-written append
to the same OTAP builders. Give it the same values, timestamps, identities,
definitions and stack policy as the Sprintr statement. Check the decoded
rows for equivalence, then report the difference in CPU time and allocations.
This comparison can expose a redundant copy or lookup even if both writers
beat JSON plus conversion. Include that conversion and an equally featured
OTLP-to-OTAP path as in [Sprintr's performance goals][goals]. The application
baseline is still **recording off**.

Exercise one worker, many workers, rapid alternation and sustained load.
Compare stack capture off and on, including the [current default][stack],
and measure the compatibility `log` bridge separately. Count work done by
the caller, including URL formatting, schema serialization, timestamp
formatting and filter rendering. Report producer and sink costs separately
and together. Charge queued work and final flush to the run that produced it.

### Compile the entity model with the callsites

**Declare once what a set of statements can say.** DFE's [metric and
attribute macros][dfe-sets] give the worker typed Rust fields and give
tools ordered descriptors of those fields. Newer DFE work [checks a Weaver
v2 registry against Rust declarations][dfe-registry] and generates an
[interactive SVG][dfe-map] from the registry. For Sprintr, generate the
registry itself from the linked program. A reviewer should be able to
explore the model of a particular `pond` build before running a query.

The pinned SDK already gathers `DECLARATIONS` and `CATALOG_SITES` with
[`linkme`][linked-sites]. [`schema::catalog()`][catalog] resolves the same
names as the writer and includes sites that never ran. The [scalar
example][wire-registry] generates Weaver definitions for physical fields.
That answers "what can be stored in `args.0`?" A semantic catalog can also
answer "which statement uses that slot for a file path, and in what role
does it refer to a provider?"

**Start with statements in Watertown.** Write the sentence where the
decision is made, using typed attributes and entity roles. Let the macro
produce the descriptor. An ordinary statement needs no event name, version
or separate registry entry. Where several statements share a context,
declare the roles once and generate a typed struct with a method for each
statement. Both forms should check role targets, key types and argument
bindings in Rust and produce the same kind of descriptor.

**Make change control optional.** Today's [`sprintr schema diff`][schema-diff]
compares linked catalogs and reports changes for review. A team running
alerts on particular events could retain catalogs by build, give those
statements stable names and track revisions to their wording, severity,
slots and roles. CI could require approval or a new version for a breaking
change to a monitored statement while leaving ordinary diagnostics alone.
Keep ambiguous edits as removals and additions. A source line or a
process-local statement number cannot establish continuity across builds.

Emit the templates, ordered slots, fixed OTAP keys and definition
dependencies alongside the code. From these descriptors produce two views:

- **Recording.** Resolve cross-crate names and collisions once. Give each
  worker direct access to the prepared sites. An enabled call captures
  changing values and actual entity references for the consumer. Keep
  catalog walks, name lookups and Weaver out of the call. Compare a compact
  [append plan with specialized code][append-plan] for the same statements;
  measure startup, binary size and worker memory as well as warmed calls.
- **Discovery.** Export the linked catalog for the exact target and feature
  set, without starting a logger, evaluating arguments or assigning runtime
  IDs. Generate a Weaver v2 registry of entities, attributes and named
  events. Retain unnamed statements, dynamic slots and Sprintr-specific
  bindings in the catalog. Use both to generate a searchable SVG linking
  types to their identity scopes, roles, statements and source. Validate
  the physical wire fields separately.

Use [Watertown's composite provider](../../../crates/utilities/src/recording.rs)
as the first example. `datafusion.provider` and `datafusion.input_provider`
both target `datafusion.table_provider`. The `combined input` statement
binds only a path; today both providers arrive through context. Declare the
two roles on the set so the map can show both without guessing from the
sentence. Only the recording can say **which** provider used **which**
input. Neither role establishes an identity scope.

In CI, export the catalog before calling that site. Require both roles in
the model and zero emitted instances. Then record one combination and
verify that the decoded roles, slot and resolved names agree with the
catalog. Reject the first write and retry: the first accepted record must
still carry any pending definitions.

### Who owns an entity?

**Make the unused entity cheap. Define it on first recorded use. Pay for
sharing only when requested.** A worker might create a handle for every
request and log only the failures. Price the successful requests as well
as the failures. Keep two decisions independent: has a record used this
entity, and does another worker need it?

**Construction is infallible.** The declaration fixes both the Rust type
of the key (a scalar, newtype or struct) and **where that key is unique**.
Given the right key and scope, the constructor returns a handle directly.

#### Which bank issued the account number?

Suppose each bank issues account numbers independently and `BankId` comes
from a globally unique identifier scheme. Declare `bank` as global and
`bank.account` as local within `bank`. The declaration identifies the
**type** of scope; the caller supplies the **particular bank**. Proposed
typed syntax:

```rust
entities! {
    /// Bank identified by its global institution ID.
    #[named(global)]
    bank: BankId = "bank";
    /// Account number issued by one bank.
    #[named(within = bank)]
    bank_account: AccountNumber = "bank.account";
}

let issuer = bank.named(bank_id);
let accounts = bank_account.within(&issuer);
let account = accounts.named(account_number);
```

Only the scoped constructor `accounts` accepts the number alone. Rust
should reject `bank_account.named(account_number)`, a non-bank scope, and
a `CustomerId` with the same underlying representation as `AccountNumber`.
Validate external input before construction. If a bank reissues numbers,
include the identifying fields that distinguish account incarnations in
the local key. A deposit references the account and records the amount and
resulting balance as observations.

The [OpenTelemetry identity scope proposal][otel-scope] distinguishes
`global`, `local` and `unspecified`. The account's own ID contains only
its local key. Its global identity combines that key with the bank's
global identity. If the bank ID is itself local, continue through its
declared scope. Identity scope describes uniqueness, independently of
ownership, topology, the current `with!` context or a span's parent.
One transfer can refer to accounts at two different banks.

Sprintr's [existing `within` implementation][scoped-keys] already retains
the typed chain, even when only the child is logged. Preserve each level's
type, key names, types and order through first use and export. A handle
must keep its identity after the issuer handle is dropped. For imported
OpenTelemetry data, an unspecified scope, missing or ambiguous issuer, or
a cycle leaves identity unresolved. Keep the local evidence; never merge
across Resources on account number alone. An OTel Entity State event can
identify its scoping entity [explicitly or through its Resource][otel-events].
Sprintr's native key encoding and that carrier need separate checks.

#### Local use and transfer

Here *local* refers to the worker holding the handle, not the uniqueness
of its ID. Anonymous construction returns a fresh local handle. Local aliases
must already agree on its identity before a writer assigns a wire ID.
Report schema errors at registration and ID exhaustion, encoding errors or
sink rejection at the operation that encounters them. Moving a `Result`
behind an `unwrap` or returning a dummy handle fails this contract.

| Event | Required behavior |
|---|---|
| Create, bind, clone locally or drop unused | No log record, definition, stack capture or writer access. No coordination with other workers. Defer building the wire representation. |
| First enabled mention in an argument or context | Include the definition with the referencing record. Two mentions in one record share the definition. Only acceptance establishes its address. |
| Filtered or rejected first attempt | A filtered statement leaves the entity untouched. A rejected write reports the error and leaves the definition available for retry. |
| Later mentions | Record each observation, referring to the accepted definition without re-encoding it. Respect the output's identity scope across batch boundaries. |
| Promote for sharing | Change the ownership representation explicitly, preserving identity. Promotion alone emits nothing. Explicit publication of a pending entity counts as a use. |

Today [the SDK][handles] checks `impl Into<IdentityValues>` at runtime
and accepts a separate serializable payload. Construction emits nothing
but already snapshots the object into a JSON value and encodes its
definition. The JSON writer emits that definition on first use per output
and thread. [Native OTAP][native-entities] currently requires an explicitly
published reference for an application entity. Keep existing payload
snapshots stable during migration; the proposed identity-only path has
no application object to serialize or revisit.

The [Sprintr design][ownership] describes local handles and explicit
export. The [pinned implementation][handles] still calls a process-wide
`AtomicU64::try_update` for both anonymous and named handles. Relaxed
ordering still writes the same cache line. Payloads and identity chains
use `Arc`; cloning and dropping them updates atomic reference counts.
Follow those costs through [pending definitions][pending], parent identities,
[bindings and snapshots][bindings], spans and future wrappers. A zero
allocation count does not detect an atomic increment.

| Use | Rust contract to demonstrate | Cost to account for |
|---|---|---|
| Work on one worker | Borrow `&T`; use owned storage or `Rc` for local aliases. An `Rc`-backed handle and a snapshot retaining it are `!Send` and `!Sync`. | Creation, nested identity, binding, local clone, use and drop have no shared counter, lock or atomic reference counting. |
| Hand off sole ownership | Move a `Send` value into the receiving task. A move transfers ownership; it does not create another owner. | No shared ownership bookkeeping just to move the value. Measure queue or executor handoff separately. |
| Refer to an entity elsewhere | Explicitly publish or export an immutable `Send + Sync` reference. A worker that needs only the address takes that value. | Charge publication once. A reference need not keep the original payload alive or acquire the right to close an operation. |
| Keep several owners | Use an explicit conversion to a shareable representation; use `Arc` when several owners need the same backing storage. | Measure promotion, fan-out, contention and last drop separately. Borrow the shared value for repeated log statements. |

`Send` permits ownership transfer. `Sync` permits sending `&T`. Both are
compile-time properties. Judge the cost of the representation, not the
absence of a trait. A uniquely owned value can already be `Send` at no
extra cost. For thread-confined data, promotion produces a different type;
wrapping `Rc<T>` in `Arc` does not make it shareable.
Prefer the [existing local error / transferable reference split][errors]
as a model. Specify which values cross the boundary before choosing API
names. Preserve the existing transferable `Context` and `SpanRef` contracts;
keep local-only captures in a distinct type or borrow scope. `with!`,
`.scope()` and `.instrument()` must not silently promote local handles.

**Identity across the handoff.** Investigate assigning a disjoint ID
namespace at worker registration, then using checked worker-local counters.
Account for registration separately, including schema initialization.
Check the [schema registry][registry] too: moving initialization to startup
still leaves a `OnceLock` check if every constructor calls `runtime()`.
Do not move coordination into a hidden refill or first-use path. Prove
uniqueness across worker churn and native thread ID reuse; reject exhaustion
before aliasing an ID. Preserve named-key conflict checks and per-output
definition acceptance. Export an existing accepted origin when available;
if a worker needs a recorded address before first mention, explicitly
publish on the owning worker before handing out that address.
A rejected publication leaves the original usable and supplies no target.
Sharing must not mint a second logical entity.

**Required evidence in CI:**

- Compile construction of scalar, newtype, compound, scoped and anonymous
  handles in functions returning `()`, with no logger installed. Reject a
  wrong key type, a lookalike struct, an omitted scope and a wrong scope
  type at compile time.
- Give two banks the same account number. Record a transfer between them
  after dropping the bank handles. Require two distinct accounts. Rebuild
  one handle independently and record a second balance: the same qualified
  account has two observations. Repeat with an unrelated bank in the active
  context and with incomplete scope information on import.
- Compare identical workloads in which zero, one in a hundred and all
  requests log their entity. Hold creation count fixed. Report time and
  allocated bytes per entity created, per first use, per subsequent use
  and per promotion. Count definition encodes and emissions independently.
  With no mentions or explicit publications, require zero of both. Repeat
  with larger compound keys to expose eager copying and with a failed first use.
- Exercise create/drop without a logger, then local aliases, nested names,
  context capture, repeated mentions and cleanup with a worker-local sink.
  Compare one worker with many creating unrelated entities. Inspect optimized
  code and count SDK synchronization operations, including ID assignment
  and reference counts. Require zero on the local path. Report allocator,
  registry initialization and sink costs separately, and include them in the
  application measurement.
- Compile positive `Send` and `Sync` assertions separately for the intended
  public types. Compile-fail examples must reject sending a local alias,
  borrowing it across threads and spawning a future retaining it over
  `.await` on an executor requiring `Send`. The corresponding local future
  must work, and a future carrying only transferable bindings must remain
  `Send` when its underlying work is `Send`.
- Race readers of the exported reference after dropping the local owner.
  Verify exact definition resolution, retry after rejection, no duplicate
  publication from aliases and one close for a transferred operation.

### Choose detail in context

Suppose we want every error, the duration of every slow rollup and the
individual range reads for just one pond while investigating it. Leave
the statements in the code. **Verbosity chooses which details are eligible.
Sampling chooses whose work to follow. A deferred decision chooses which
of the captured observations to keep.** These are requirements to explore,
not a configuration syntax or a default sampling rate.

**Keep the operation alive independently of its recording.** A span or
operation can propagate identity and policy without writing a start,
can record locally pending a decision, or can record for export. Keep
the single owner responsible for closing it in all three cases. A child
can inherit a decision even when there is no published parent record.
Preserve [trace flags and tracestate][propagation] independently of local
logging decisions.

This matters in Watertown. [The command's `POND_SPRINTR_LOG` filter](../../../crates/cmd/src/recording.rs)
selects `log` bridge events. Several [native adapters](../../../crates/utilities/src/recording.rs)
gate work on `Context::span()`, which [requires a recorded start][recorded-span].
Use the policy in the active context to decide what to capture. Keep
`SpanRef` for an accepted start. Skipping a start by policy must neither
fail the wrapped query nor hide an independently selected error.

**Decide as early as the inputs allow.** Let an operator change policy
for new work without rebuilding. Carry the chosen revision in context so
a change halfway through a trace doesn't resample its children.

| Decision point | Example policy | Work to do |
|---|---|---|
| Load a policy | Keep errors, enable one statement, leave per-read detail off by default. | Resolve selectors against the compiled catalog. Report stale or ambiguous selectors. Prepare a cheap per-site check before evaluating arguments, formatting or capturing a stack, as in [DFE's sampler][dfe-sampler]. |
| Enter a context | Follow a fraction of traces, one operation and its children, or every use of a selected entity. | Decide once for the chosen unit. Carry the decision through child tasks, polls, retries and worker changes. For independently created handles, select by the typed key and its full identity scope. |
| Request more detail | Enable range reads for the next rollup of one pond. | Match the pond at entry, carry the extra verbosity in that scope and restore the caller's policy on exit. Interleaved work on the same worker keeps its own policy. |
| Close an operation | Retain spans whose elapsed time exceeds a threshold. | Carry the criterion and monotonic start time in context. Decide once at close, including a defined outcome for cancellation. |

An "always record errors" rule overrides ordinary sampling within an
enabled, permitted capture. Keep the error and its required definitions
even if the surrounding span is discarded. Recording an error and retaining
the whole operation on error are separate policies. Neither overrides the
data allowlist or guarantees delivery through a failed sink.

**What should survive a slow operation?** Compare three costs explicitly:

- **Duration only.** Remember enough at entry to report the operation and
  elapsed time at close. Fast operations emit nothing under this rule.
- **Detail from the threshold onward.** Enable selected statements once
  the operation has run long enough. Mark where detail began; earlier
  range reads were never captured.
- **Detail from the start.** Capture eligible records provisionally and
  export them only if the operation qualifies. Fast operations pay capture
  and buffering costs too. Limit retained bytes, concurrent candidates and
  time waiting for a decision. Report truncation, expiry and late arrivals.

For deferred capture, keep provisional references private until acceptance.
Discarding a fast operation must leave [first-use definitions][first-use]
available to a later retained record. Preserve the original timestamps and
worker attribution. Account for any coordination needed when several
workers contribute to one decision; keep it off the ordinary local path.

**Evidence.** Interleave two rollups, migrate one across workers and inject
an error into the unselected one. Verify the error survives exactly once,
the selected detail stays with its operation and skipped arguments never
run. Repeat just below and above the duration threshold, with cancellation
and under memory pressure. Compare context-only, immediate and deferred
costs against recording off, including discarded work. Give readers the
policy revision and distinguish intentional omissions from lost records.
One future source of these decisions is a [query for a live diagnostic](#compile-a-query-into-a-live-diagnostic).

### Proposed acceptance criteria

- Fully disabled instrumentation evaluates no diagnostic-only payloads,
  allocates nothing per call, captures no stack and installs no provider,
  plan or cache wrappers. Check both compile-time and runtime disablement.
  With sampling active, measure the rejected call separately. Require no
  diagnostic payload evaluation, allocation, stack capture or writer access
  when the site and context suffice to skip it.
- For warmed statements that fit prepared storage, require **zero SDK heap
  allocations and zero allocated bytes per call** for scalar, prepared
  context and repeated reference cases. Keep a separate end-to-end allocation
  count including the caller and Arrow builders. In particular, investigate
  the [qualified entity reference converted to a string][reference] on each
  use. Measure snapshot entry and repeated poll/drop separately from creating
  or extending a snapshot.
- Hold the event stream and budgets fixed. Interleaving worker threads must
  not cause one seal per switch. For example, emit 8,192 small records from
  eight workers, 1,024 each, alternating workers after every record. With
  1,024-row batches, sufficient byte capacity and no timed flush, expect
  eight full batches, each containing all eight threads. With one partition
  and no file rotation, expect **four Parquet files total**. Verify every
  thread and sequence after decoding. Also exercise a partial final batch,
  an idle stream and file rotation.
- Set application budgets **before** comparing candidate implementations.
  Derive the producer budget from the allowed CPU share and the peak event
  rate per worker. For example, 1% of one core at 100,000 events/s leaves
  100 ns/event for all additional CPU charged to that core. This illustrates
  the calculation, not a measured rate or an approved limit. Agree separately
  on allowable throughput loss, tail latency, memory, drain time, disk per
  day and backlog age for DFE and Watershop. Record the numbers in the
  [decision record](README.md); missing budgets or inconclusive measurements
  leave qualification open.
- Alternate baseline and candidate runs from equivalent snapshots. Report
  repeated paired differences, sample counts and uncertainty. Use deterministic
  allocation, work-count and correctness checks in CI; use controlled hardware
  for timing decisions. Require the upper estimate of each regression to fit
  its agreed budget. Report overload, rejected events and missing data even
  when the throughput target passes.

### Two consumers of one producer

**DFE.** The intended integration is inside the OpenTelemetry Arrow dataflow
engine. Measure the cost on its workers while they process a fixed input
stream, including burst load and a stalled consumer. Compare input and
output counts, throughput, queue delay, CPU per item and tail latency.
Keep event capture and channel handoff independent of the
Watertown, DataFusion, browser and Parquet dependencies. Measure direct
delivery to an in-memory consumer before adding an exporter. Prevent the
engine from recursively recording its own telemetry delivery. A Watertown
result alone cannot qualify the SDK for DFE.

**Watertown.** Repeat the small rollup and a representative scheduled
`pond run` from identical starting ponds. Include a no-change run, a small
append, an error and cancellation. Compare output, transaction outcomes,
versions selected and independent I/O counters. Measure default continuous
capture separately from temporary deep diagnostics with stacks and verbose
events. A profile that meets the budget only with expensive fields disabled
must say which questions it can still answer.

### Continuous recording: batch once in the telemetry pipeline

Follow the DFE's [internal log path][dfe-its]. Producers send individual
events through a [bounded `flume` channel][dfe-channel]. One consumer
builds OTAP batches from all threads and feeds one [DFE Parquet
exporter][dfe-parquet].

```text
Sprintr events from all threads -> flume -> OTAP batcher -> Parquet exporter
```

**Capture on the emitting thread.** Carry the original timestamp, thread,
sequence, statement, typed arguments, definitions and active context.
Sprintr's [`LogRow`][log-row] borrows caller and logger storage. The queued
event must own what it needs after the call returns. Measure that cost,
including reuse of prepared references. Keep local handles local. Thread
scratch space is useful for encoding; producers need no batch or flush timer.

**Batch on receipt.** The pinned DFE [internal receiver][dfe-receiver]
batches log events as OTLP. For Sprintr, append directly to the OTAP
builders and pass [`Logs` as native Arrow records][dfe-logs]. Give each
emitting thread its own scope in the batch so `log.thread` identifies the
producer even after a task migrates. Seal on row, byte or age limits and
at shutdown. A change of thread costs a scope selection, not a flush.

**Append across batches.** Today's [recording callback][parquet] creates
a partition and closes four files on every batch. The [DFE exporter][dfe-export]
keeps a partition ID generator and a [writer per table and partition][dfe-writers]
across batches. Use `_part_id` partitioning for the reader. Append to the
four open writers until rotation or shutdown. OTAP batch size and Parquet
file size serve different purposes.

**Check the second batch first.** The [pinned ID generator][dfe-ids]
offsets top-level `id` and `parent_id` columns but leaves `resource.id` and
`scope.id` inside each log unchanged. The [reader rejects orphaned
attributes][reader]. Before adopting the exporter, require a round trip
with two batches reusing local IDs in one partition. Reverse the thread
order in the second batch and verify each record's GUID and thread.
Both sides of each join must be remapped together.

**Admission and shutdown (revised 2026-12-22 UTC).** For a debugging recording,
wait for space when either the row or byte limit is reached. A slow
exporter can stall the emitting worker. An event that cannot fit even in
an empty queue must fail immediately. If the consumer exits, wake blocked
producers and report the failure. Only accepted events commit first-use
definitions. Stop producers, [drain with a deadline][dfe-drain], seal the
tail and close the exporter before declaring a recording complete.

**Failure belongs to the recording.** A failed span or entity definition
supplies no reference. Continue the original operation exactly once, using
its original provider, cache, physical plan or I/O request if observation
fails. Keep the application's own failures intact. Report recording errors
independently and mark partial evidence `INCOMPLETE` when storage permits.

**Deferred sampled mode.** Use a consistent sampling threshold to keep
the offered rate within the consumer's capacity. If the queue still fills,
drop without blocking and report that loss separately from sampling.

### Verify the data at each boundary

Preserve the four OTAP tables: `logs`, `log_attrs`, `resource_attrs` and
`scope_attrs`. Check joins by recording, partition and local ID. Remap
both ends of every physical link when combining batches. Preserve the
logical `(execution GUID, native thread, sequence)` address, entity
definition origin, typed argument slots, context references and span IDs.
An accepted record includes all its rows. Rejecting it must leave first-use
definitions available for retry. Distinguish acceptance, delivery and
publication of a closed recording.

Decode the same fixture at the SDK boundary, after DFE transport/export and
after a Selfmon round trip. Force ID reuse in different partitions, thread
changes, reordered inputs, size limits, failed sinks, cancellation and
shutdown. Check exact memberships, span parentage and unresolved references,
not merely row totals. The [split-batch DFE example][dfe-example] demonstrates
why resource and thread attribution need an independent check. Reproduce
that class of failure on the logs path rather than assuming the same behavior.

## 2. Make the instrumentation read like the work

Once the producer passes, review a small change to an actual scheduled
command. Compare the instrumented and original Rust side by side. A reviewer
should be able to identify the operation's owner, the inputs, the decision,
the measured effect and the error path without expanding a macro. Keep
feature switches, export plumbing and recording errors in shared adapters.
Measure the change again with the same inputs.

- **An operation is a span.** Use `span!` for work owned by a future and
  `operation!` for work held by a request or stream across polls. Borrow an
  operation for an attempt; close it once when its owner finishes. Preserve
  the distinction between completion, failure, partial consumption and
  cancellation. Neither spelling adds a second telemetry identity.
- **State associations separately from sentences.** Prepare a binding once.
  Use `with!` and `.in_scope()` for synchronous work, `.scope()` or
  `.instrument()` around independently polled futures, and `#[sprintr::with]`
  when the whole function shares its inputs. Carry the submission context
  explicitly into workers. Check interleaved siblings and cleanup. Avoid a
  thread-local guard held across an await.
- **Name the decision and its evidence.** Keep identity in the handle.
  Put changing values in typed arguments and references in the sentence
  or context where they matter. Prefer a recorded reason for a
  rebuild over a message saying only that it happened. Keep rendering,
  symbolization and aggregation in the reader.
- **Preserve the meaning of a link.** Compare querying span ancestry with
  propagating `watertown.operation` on every descendant before removing or
  adding such links. Keep explicit cross-task or cross-trace evidence where
  ancestry alone cannot establish the association. Distinguish an inherited
  provider from a provider that actually supplied a scan.

Use the [new SDK idioms][scopes] only after selecting an available, reviewed
Sprintr revision. The first review should cover the existing
[recording adapters](../../../crates/utilities/src/recording.rs) and
[`pond run` phases](../../../crates/cmd/src/commands/run.rs). Retain the
current CLI output and independent phase timings as a comparison.

| Investigation | Facts to capture once or link |
|---|---|
| Why did this tick run so long? | Instance and environment, tick, command invocation, build, pond, factory, transaction or read snapshot, open/begin/setup/factory/local commit/post-commit or abort, outcomes |
| Why did this rollup rebuild? | Resolution, previous and current source identities, changed version or invalidation reason, reuse/incremental/rebuild decision, affected interval and rows written |
| Why were these bytes read twice? | Query, provider, operator and partition, input version and occurrence, schema vs row selection, metadata cache result, request and returned half-open range |
| Why did maintenance revisit history? | Series, selected versions, reusable prefix and rejection reason, bytes queried, spooled, hashed and written, linked to the [independent pack counters](../../../crates/steward/src/pack_maintenance/work.rs) |

Exercise one success and one failure from each selected path. Keep
unreached phases absent. Preserve a failed command's diagnostics, and
distinguish a telemetry failure after commit from a failed transaction.
Never retry a committed mutation to repair its recording.

## 3. Put the evidence to work

### Watershop and Selfmon

**Proposed rollout · 2026-12-22 UTC.** Start with a question we can answer
today: for two reads of the same water series, which versions supplied
rows, which supplied schema, and which byte ranges came back twice?
Get one real recording off Watershop and open it before adding more
instrumentation. Then make the same operation discoverable from Selfmon.

```text
selected pond invocation (Podman or /usr/bin/pond)
  -> private spool under /var/log on Watershop
  -> Selfmon pond: recording files + execution index + receipt
  -> pond push origin -> Watershop MinIO (s3://watershop-selfmon)
  -> private reader pond -> export selected runs -> local sprintr-serve
```

**Use Selfmon as the producer.** Its original local-only arrangement
avoided the cost of replicating a stress workload. Execution recordings
give the workload a real consumer. Exercise normal pond ingestion,
maintenance, incremental publication and retrieval end to end. Selfmon
stores the original files and indexes one row per execution. Sprintr
opens the selected records. **MinIO is Selfmon's only destination.** No
Azure push, mirror or fallback, and no separate Sprintr uploader or bucket.
Everything below is proposed unless identified as existing.

#### 1. Ship a capable binary before enabling capture

The [original release builds](https://github.com/jmacd/watertown/blob/556e944b5189b60165c09a76a7e4d15fb0b2d124/Dockerfile#L22)
selected recording explicitly. With [runtime recording](README.md#runtime-recording),
the [container](../../../Dockerfile#L22), [Debian package](../../../.github/workflows/rust-ci.yml#L465)
and [tagged binary](../../../.github/workflows/slsa-provenance.yml#L40) use the
ordinary build. The [package check](../../../scripts/check-sprintr-package.sh)
exercises `maintain --dry-run` with and without a private directory, a
failed `run` and an explicit legible recording in disposable containers.
Retain matching build IDs and trusted symbol files separately from the logs.

Exercise the **final image** and **installed Bookworm package** on each
shipped architecture. Run the same small CSV query with capture off and
on. Require identical stdout and exit status, no output directory when
off, and a readable recording when on. Publish both artifacts, then
verify the actual image digest and installed package version on Watershop.
The [container wrapper][podman] refreshes a mutable tag per tick; the
[native updater][deb-update] has a separate clock. Gate each runtime on
its verified build. A [shared config upload][deployment] reaches production
even on a staging apply. Enable only a named staging instance first;
production needs separate approval.

#### 2. Prove capture and access on one host

Start with a supervised read of the [water-staging well-depth rollup][water-rollup].
Repeat the same read against unchanged inputs. Use the existing threaded
writer, capture no native stacks initially (`POND_SPRINTR_STACK_DEPTH=0`),
and leave `POND_SPRINTR_LOG` unset. Keep ordinary stdout, stderr and the
systemd outcome intact. Capture only approved inputs: today's `pond cat`
records argv verbatim. Use a synthetic input first and inspect the actual
tables before collecting real data.

For the supervised `cat` comparison, set `POND_SPRINTR_DIR` for each
invocation to a different, absent `capture/` path under a mounted private
parent. For scheduled `run` and `maintain`, the [automatic recorder](../../../crates/cmd/src/recording/spool.rs)
instead creates a unique directory per execution:

```text
/var/log/watertown-sprintr/water-staging/<execution-guid>/
  capture/
    logs/                  # preserve _part_id=... and every rotated file
    log_attrs/
    resource_attrs/
    scope_attrs/
  manifest.json            # closed capture and command result
```

Provision the spool for the service user with mode `0700` and a private
umask. Keep it separate from pond data, the resettable Selfmon metrics
directory, Caddy roots and file rotation. [jmacd/caspar.water#89](https://github.com/jmacd/caspar.water/issues/89)
tracks this work. The existing `POND_INSTANCE` selects the directory.
Leave `POND_SPRINTR_DIR` unset for automatic recording.

| Launch path | Wiring |
|---|---|
| [Podman][podman] | Bind only the selected instance's directory read-write at the same absolute path in the container. Verify host ownership and persistence after `--rm`. |
| [Native runner][native] | `/usr/bin/pond` uses the provisioned host directory directly. |
| [Selfmon][selfmon] | Defer provisioning its own directory until the collector can exclude itself. Probing `list`, `log` and `limits` does not trigger capture. |

For the first supervised pair, wait for process exit, validate both
directories and copy them over SSH to a private workstation directory.
Use the existing [loopback viewer][viewer] with one input per execution:

```sh
sprintr-serve --input first=first/capture --input repeat=repeat/capture
```

Compare the rollup decision, version selection, cache lookups and returned
ranges. Follow one request back to its operator or report the missing link.
Check the same result without access to the live pond. This is the first
useful delivery; it requires neither a portal nor object storage.

#### 3. Make unattended recordings safe to collect

Automatic capture omits argv, imported `log` text, stacks, provider URLs,
columns, file paths, filters and I/O error details. Before enabling a
timer, review event payloads as well as the index:
exclude credentials, SQL, URL parameters, expanded configuration, arbitrary
bridge and error text, and sensitive paths. Treat stacks and module maps as
private. Verify with recognizable synthetic secrets in both data and metadata.

The recorder writes the versioned manifest after closing Parquet and
renames the hidden staging directory to its execution GUID. The manifest
contains the instance, GUID, pond version, command, resolved factory when
known, outcome, timing, recording policy, event count and file inventory
with lengths and BLAKE3 digests. Require `complete: true` and no
`INCOMPLETE` marker before consuming a directory.

One [runner tick][runner] can invoke `pond` many times. A later runner
change should give the tick a stable ID (systemd invocation ID or a
generated equivalent), and every launch a step name, ordinal and fresh
attempt ID. Record intent before launch. Join the execution GUID and
manifest to the host attempt. A process exit code alone cannot tell
whether a mutation committed before recording failed. Preserve unknown
outcomes as unknown. Never replay a mutation to recover a recording.

After exit, add the host, environment, image digest or package identity,
exit status or signal and capture status to the host attempt record.

Separate command success from capture completeness. A failed command can
have a complete, useful recording. A crash, disk error, failed drain or
missing manifest leaves an incomplete attempt. Reconcile stale attempts
against the active invocation and journal, expose the gap and quarantine
partial data. Readers consume only validated, complete bundles. Never
infer completion from a directory appearing, a quiet period or four files.

#### 4. Ingest complete recordings into Selfmon

Add a separately accounted, unrecorded collector step to the [native
tick][selfmon]. Limit work per tick by time and bytes. Read the ready
queue, not historical files or a timestamp watermark. [Logfile ingest](../../../crates/provider/src/factory/logfile_ingest/documentation.md)
follows one active file; an OTAP recording is a closed set of related
tables. Validate paths, inventory, checksums, GUID and the [cross-table
joins](#verify-the-data-at-each-boundary) before indexing it. Preserve
partition-local IDs and the original bytes.

Commit the manifest, recording, index row and receipt in one Selfmon
transaction. Store the original files as opaque data under a logical path
such as `/logs/sprintr/<producer>/<guid>/`, preserving `capture/` and its
partition directories. Keep the searchable fields in a separate execution
series. The receipt identifies the producer, execution GUID and manifest
digest. Identical retries are no-ops; conflicting content is an alarm.
Distinguish incomplete attempts by attempt ID even without a GUID.

A local receipt means **ingested**. A published Selfmon snapshot containing
that receipt and its files means **available remotely**. If publication
fails after commit, reconcile the local receipt and retry `pond push origin`,
not the recorded command or its ingestion. Keep the spool copy until
publication is verified and the recovery window has elapsed.

#### 5. Publish Selfmon to Watershop MinIO only

[Watershop already provisions the bucket and environment][selfmon-remote].
Use the [MinIO producer attachment][minio-producer] pattern on the native
Selfmon pond: one push-mode `origin` at `s3://watershop-selfmon`, with
Selfmon-specific operation and byte budgets. Check the resolved destination
and the full attachment list. Leave the other ponds' Azure policies alone.
Keep captures outside the originating ponds so a production pond's own
backup cannot carry them to Azure.

This is a **whole-pond backup**. Review access to the journal, metrics
and other existing Selfmon data as well as the new recordings. Restrict
the bucket to the producer and authorized readers. Protect transport
and keep credentials out of the browser. Guard the [existing reset
path][selfmon-reset], which can empty this bucket. Do not reset or
reinitialize the live pond to enable publication.

**Resolve pruning before attachment.** Both [post-commit push](../../../crates/steward/src/guard/post_commit/remotes.rs)
and [explicit push](../../../crates/cmd/src/commands/push.rs) persist a
[native-v2 acknowledgement](../../../crates/steward/src/publication_ack.rs)
of the snapshot tip and manifest. The [prune calculation](../../../crates/cmd/src/commands/control.rs#L843-L927)
still requires `last_pushed_seq:<url>`. A fresh v2 push does not supply
that key. `--allow-no-remote` only applies when there are no push remotes.
With a missing watermark, [maintenance](../../../crates/cmd/src/commands/maintain.rs#L87-L126)
returns before packing, checkpoint and vacuum. Establish a safe local
transaction horizon from confirmed publication before enabling the remote.
Never treat the remote generation as a local transaction sequence.

Qualify the change on a disposable copy with retained history and a
private test destination. Exercise initial publication, normal commits,
compaction, pruning, vacuum, a MinIO outage and catch-up. Require safe
pruning after successful publication, preservation of unreplicated work
when behind, and recovery without a stuck writer or missing payload.
Verify the published tip with `pond verify --exact origin` while quiescent.
Then attach the verified live destination and retire the runner's
`--allow-no-remote` exception. Measure the first full snapshot separately
from steady-state post-commit pushes, including the cost of publishing
all the existing feeds. Keep the initial seed within an approved budget.

#### 6. Browse the published pond

Use the existing [read-only cross-pond import](../../manual/guides/operations.md#backup-versus-import)
in a private reader pond. Attach the MinIO source at `/imports/selfmon`
and refresh with `pond pull selfmon`. The initial import materializes a
snapshot; subsequent pulls track new publications. MinIO holds Watertown's
content-addressed representation. Resolve the logical paths through the
pond rather than guessing object keys or handing a bucket URL to Sprintr.
Export the selected directories, verify the files against the manifest
and use the same local viewer as in step 2. Prove this works with the
original spool unavailable.

The first portal is an **Executions** list: filter by instance, tick,
step, time, outcome and build; show duration, records, bytes, capture
status and availability. Select a slow run and its last successful peer.
An authorized fetch by ID materializes just those verified directories
for the viewer or an agent. Keep a stable link to the execution and, for
a finding, the `(GUID, thread, sequence)` record address. Show expired
targets as unavailable rather than linking to another run.

The existing [Selfmon and monitor routes][caddy] serve static files over
HTTP. Publish only approved aggregate health there. Put the execution
list and retrieval behind operator authentication, initially SSH. Keep
raw Parquet, private indexes, symbols, object keys and credentials out of
the generated site. The existing [run report][run-report] describes a
service outcome, not every process it launched.

#### Operating limits and rollout gates

The recorder warns and pauses new captures at 256 directories or 1 GiB
per instance, including staging. It never evicts existing evidence.
Before unattended capture, agree on a per-instance disk and inode budget,
free-space reserve, retention window, maximum backlog age and allowable
tick delay. Measure bytes and files per execution times actual executions
per day, including peaks and MinIO outages. Enforce a separate spool
quota. At the reserve, suspend **new** capture for that instance, alert
independently and keep normal work running. The debugging writer blocks
under pressure; it does not sample a running capture. Expire recordings
as whole units through pond retention, never by deleting individual MinIO
objects. Report gaps, stale attempts, publication lag and oldest pending age.

After the read-only pair, try one `water-staging` `run /etc/ingest` per
selected tick, including that tick's maintenance. Then capture one existing
native [materialize-perf][perf-step] invocation under explicit opt-in.
Exclude collection, publication and browsing from capture. Keep
Selfmon's pre-tick maintenance, full-history journal
count, feed transactions, retention and cadence intact. Compare five warm
ticks and then matched 24-hour windows using the [independent counters][counters].
Measure CPU, RSS, I/O, backlog, write-lock time, MinIO requests and bytes,
and missed ticks separately from catch-up. Hold the new input fixed and
verify that increasing retained history does not reread old payloads.
Compare the existing workload, MinIO replication alone and replication
with recording ingestion enabled.

Exercise a failed command, kill during capture, full spool, duplicate
receipt, late arrival, interrupted push, denied access and expiry. Stop
new capture on excessive overhead, privacy failure or incorrect attribution.
Keep monitoring and ordinary commands running, preserve pending evidence
and reconcile it without resetting a pond. Widen coverage only when a real
investigation shows which fact was missing.

### Compile a query into a live diagnostic

**Could the query that describes a view also decide what to record?**
Consider a subset of SQL or [DFE's OPL][opl] as input. DFE translates
queries to an [intermediate language][dfe-query] for processing OTAP
batches. Here the compiler would also work backwards from the requested
result to the [linked callsites](#compile-the-entity-model-with-the-callsites),
before the events exist.

Compile the query into two parts. A small sampling program tells workers
which sites to enable, which context and argument slots to read, and which
predicates to evaluate at start, on an event or at close. A consumer uses
the grouping and retention rules to maintain the result in memory.
Show the required capture and estimated memory cost before activation.
Reject requests that need unavailable fields or exceed policy limits.
Measure the producer cost against the same decisions written by hand.

For example, a z-page could show active work alongside completed spans
sampled by latency bucket. A start event with no matching end yet signifies
active work. The query needs only those events, not an in-memory index of
all active contexts.

### A diagnostic contract for agents and people

Reuse the [DataFusion reader][reader]. Start with a documented, read-only
query surface over records, statements, typed values, definitions, references
and span intervals. Expose schema discovery, paged machine-readable results
and exact addresses. Distinguish direct mentions, enclosing context and
expansion to a trace. Show the [capture policy](#choose-detail-in-context)
and any interval with partial detail. A missing endpoint or a sampling gap
cannot prove that an operation took zero time or did no work.

Give an agent a recording and the question **"What work looks unnecessary,
and what evidence would change your conclusion?"** Withhold the diagnosis.
Require a reproducible query, scope, units, record addresses, counterevidence
and a link a person can open in the explorer. Compare with the same task
using the ordinary service logs. Track correct diagnoses, false alarms,
unanswered questions, time and records examined. Have a reviewer reproduce
each finding without the agent's narrative.

Use the earlier footer problem as a positive control. For a negative control,
the later append returned `[4,85)` of `2.parquet` twice: one request belonged
to **Write sealed segment**, the other to **Recompute hot window**. Matching
offsets alone establish neither a cache fault nor an avoidable read. A useful
agent should identify both operations and say what comparison would show
whether sharing a scan is safe. Repeat with a small-append maintenance case
and a deliberately incomplete capture. Keep public walkthrough examples
separate from held-out exercises.

Record qualification results and deferrals in the [effort README](README.md).
Adopt a diagnostic only when its claim survives the independent check and
its required recording profile still passes the performance and readability
criteria.

[draft]: https://github.com/jmacd/watertown/pull/245
[footer]: https://github.com/jmacd/watertown/pull/242
[goals]: https://github.com/jmacd/sprintr/blob/9fd5b7d6ce66d1cc70a570fdf81cd7173f26741f/ARCHITECTURE.md#performance-goals
[ownership]: https://github.com/jmacd/sprintr/blob/9fd5b7d6ce66d1cc70a570fdf81cd7173f26741f/ARCHITECTURE.md#references
[handles]: https://github.com/jmacd/sprintr/blob/9fd5b7d6ce66d1cc70a570fdf81cd7173f26741f/crates/sprintr-prototype/src/entity.rs
[scoped-keys]: https://github.com/jmacd/sprintr/blob/9fd5b7d6ce66d1cc70a570fdf81cd7173f26741f/crates/sprintr-prototype/tests/identity.rs#L78-L133
[otel-scope]: https://github.com/open-telemetry/opentelemetry-specification/pull/5361
[otel-events]: https://github.com/open-telemetry/opentelemetry-specification/blob/7263f288ea6dc2af7e564d11f7d3282a05c28a2c/specification/entities/entity-events.md#identity-scope
[native-entities]: https://github.com/jmacd/sprintr/blob/9fd5b7d6ce66d1cc70a570fdf81cd7173f26741f/README.md#direct-otap-logs-scalar-prototype
[registry]: https://github.com/jmacd/sprintr/blob/9fd5b7d6ce66d1cc70a570fdf81cd7173f26741f/crates/sprintr-prototype/src/runtime.rs#L41-L54
[pending]: https://github.com/jmacd/sprintr/blob/9fd5b7d6ce66d1cc70a570fdf81cd7173f26741f/crates/sprintr-prototype/src/stream.rs#L68-L143
[bindings]: https://github.com/jmacd/sprintr/blob/9fd5b7d6ce66d1cc70a570fdf81cd7173f26741f/crates/sprintr-prototype/src/context.rs
[errors]: https://github.com/jmacd/sprintr/blob/9fd5b7d6ce66d1cc70a570fdf81cd7173f26741f/crates/sprintr-prototype/src/exception.rs#L21-L85
[encoder]: https://github.com/jmacd/sprintr/blob/9fd5b7d6ce66d1cc70a570fdf81cd7173f26741f/crates/sprintr-prototype/src/otap.rs
[reference]: https://github.com/jmacd/sprintr/blob/9fd5b7d6ce66d1cc70a570fdf81cd7173f26741f/crates/sprintr-prototype/src/otap.rs#L135-L149
[builder]: https://github.com/jmacd/sprintr/blob/9fd5b7d6ce66d1cc70a570fdf81cd7173f26741f/crates/sprintr-otap/src/lib.rs
[process]: https://github.com/jmacd/sprintr/blob/9fd5b7d6ce66d1cc70a570fdf81cd7173f26741f/crates/sprintr-prototype/src/otap/process.rs
[parquet]: https://github.com/jmacd/sprintr/blob/9fd5b7d6ce66d1cc70a570fdf81cd7173f26741f/crates/sprintr-otap/src/recording.rs
[stack]: https://github.com/jmacd/sprintr/blob/9fd5b7d6ce66d1cc70a570fdf81cd7173f26741f/crates/sprintr-prototype/src/stack.rs
[allocations]: https://github.com/jmacd/sprintr/blob/9fd5b7d6ce66d1cc70a570fdf81cd7173f26741f/crates/sprintr-prototype/tests/allocations.rs
[scopes]: https://github.com/jmacd/sprintr/blob/008f2cdcfd8f843f6dd6e5e9ce8ba1533ef09568/crates/sprintr-prototype/README.md#scoped-entity-context
[reader]: https://github.com/jmacd/sprintr/blob/9fd5b7d6ce66d1cc70a570fdf81cd7173f26741f/crates/sprintr-otap/src/browser/recording.rs
[dfe-example]: https://github.com/jmacd/sprintr/blob/9fd5b7d6ce66d1cc70a570fdf81cd7173f26741f/README.md#an-rpc-exchange-as-otap-parquet
[dfe-sets]: https://github.com/open-telemetry/otel-arrow/blob/92c9008f740ad1c89a7a342d1706d157c0923186/rust/otap-dataflow/crates/telemetry/README.md#metric-macros
[dfe-registry]: https://github.com/open-telemetry/otel-arrow/blob/b28ac084d866d361e5fa2d8aa90499811ff3af63/rust/otap-dataflow/semconv/README.md#validation
[dfe-map]: https://open-telemetry.github.io/otel-arrow/semconv/entity-map.svg
[linked-sites]: https://github.com/jmacd/sprintr/blob/9fd5b7d6ce66d1cc70a570fdf81cd7173f26741f/crates/sprintr-prototype/src/lib.rs#L562-L566
[catalog]: https://github.com/jmacd/sprintr/blob/9fd5b7d6ce66d1cc70a570fdf81cd7173f26741f/ARCHITECTURE.md#compiled-catalog
[schema-diff]: https://github.com/jmacd/sprintr/blob/9fd5b7d6ce66d1cc70a570fdf81cd7173f26741f/README.md#compare-the-compiled-telemetry-schema
[propagation]: https://github.com/jmacd/sprintr/blob/9fd5b7d6ce66d1cc70a570fdf81cd7173f26741f/crates/sprintr-prototype/README.md#L408-L416
[recorded-span]: https://github.com/jmacd/sprintr/blob/9fd5b7d6ce66d1cc70a570fdf81cd7173f26741f/crates/sprintr-prototype/src/context.rs#L174-L190
[dfe-sampler]: https://github.com/open-telemetry/otel-arrow/blob/92c9008f740ad1c89a7a342d1706d157c0923186/rust/otap-dataflow/crates/telemetry/README.md#logging-suppression-and-sampling
[opl]: https://github.com/open-telemetry/otel-arrow/blob/92c9008f740ad1c89a7a342d1706d157c0923186/rust/otap-dataflow/crates/query-engine-languages/docs/opl-user-guide/src/introduction.md
[dfe-query]: https://github.com/open-telemetry/otel-arrow/blob/92c9008f740ad1c89a7a342d1706d157c0923186/rust/otap-dataflow/crates/query-engine/README.md#pipeline-definition
[first-use]: https://github.com/jmacd/sprintr/blob/9fd5b7d6ce66d1cc70a570fdf81cd7173f26741f/ARCHITECTURE.md#L425-L439
[wire-registry]: https://github.com/jmacd/sprintr/blob/9fd5b7d6ce66d1cc70a570fdf81cd7173f26741f/crates/sprintr-otap/examples/scalar.rs#L91-L144
[append-plan]: https://github.com/jmacd/sprintr/blob/9fd5b7d6ce66d1cc70a570fdf81cd7173f26741f/ARCHITECTURE.md#L566-L581
[log-row]: https://github.com/jmacd/sprintr/blob/9fd5b7d6ce66d1cc70a570fdf81cd7173f26741f/crates/sprintr-prototype/src/otap.rs#L215-L230
[dfe-its]: https://github.com/open-telemetry/otel-arrow/blob/92c9008f740ad1c89a7a342d1706d157c0923186/rust/otap-dataflow/docs/self_tracing_architecture.md#internal-telemetry-receiver-itr
[dfe-channel]: https://github.com/open-telemetry/otel-arrow/blob/92c9008f740ad1c89a7a342d1706d157c0923186/rust/otap-dataflow/crates/state/src/store.rs#L111-L145
[dfe-receiver]: https://github.com/open-telemetry/otel-arrow/blob/92c9008f740ad1c89a7a342d1706d157c0923186/rust/otap-dataflow/crates/core-nodes/src/receivers/internal_telemetry_receiver/README.md#L75-L86
[dfe-logs]: https://github.com/open-telemetry/otel-arrow/blob/92c9008f740ad1c89a7a342d1706d157c0923186/rust/otap-dataflow/crates/pdata/src/otap.rs#L220-L225
[dfe-parquet]: https://github.com/open-telemetry/otel-arrow/blob/92c9008f740ad1c89a7a342d1706d157c0923186/rust/otap-dataflow/crates/core-nodes/src/exporters/parquet_exporter/README.md#configuration
[dfe-export]: https://github.com/open-telemetry/otel-arrow/blob/92c9008f740ad1c89a7a342d1706d157c0923186/rust/otap-dataflow/crates/core-nodes/src/exporters/parquet_exporter/mod.rs#L228-L231
[dfe-writers]: https://github.com/open-telemetry/otel-arrow/blob/92c9008f740ad1c89a7a342d1706d157c0923186/rust/otap-dataflow/crates/core-nodes/src/exporters/parquet_exporter/writer.rs#L215-L251
[dfe-ids]: https://github.com/open-telemetry/otel-arrow/blob/92c9008f740ad1c89a7a342d1706d157c0923186/rust/otap-dataflow/crates/core-nodes/src/exporters/parquet_exporter/idgen.rs#L103-L147
[dfe-drain]: https://github.com/open-telemetry/otel-arrow/blob/92c9008f740ad1c89a7a342d1706d157c0923186/rust/otap-dataflow/crates/core-nodes/src/receivers/internal_telemetry_receiver/logs.rs#L390-L444
[runner]: https://github.com/jmacd/caspar.water/blob/f1bb9dfd88239bc8d336234501f9b4f431148e1f/config/scripts/run.sh
[deployment]: https://github.com/jmacd/caspar.water/blob/f1bb9dfd88239bc8d336234501f9b4f431148e1f/terraform/station/watershop/watershop.tf#L388-L392
[selfmon]: https://github.com/jmacd/caspar.water/blob/f1bb9dfd88239bc8d336234501f9b4f431148e1f/config/scripts/run-selfmon.sh
[podman]: https://github.com/jmacd/caspar.water/blob/f1bb9dfd88239bc8d336234501f9b4f431148e1f/config/scripts/pond.sh#L35-L99
[native]: https://github.com/jmacd/caspar.water/blob/f1bb9dfd88239bc8d336234501f9b4f431148e1f/config/scripts/pond-native.sh
[deb-update]: https://github.com/jmacd/caspar.water/blob/f1bb9dfd88239bc8d336234501f9b4f431148e1f/config/scripts/update-selfmon.sh
[water-rollup]: https://github.com/jmacd/caspar.water/blob/f1bb9dfd88239bc8d336234501f9b4f431148e1f/config/water.yaml#L764-L765
[viewer]: https://github.com/jmacd/sprintr/blob/a09a0fbedb16d0cb25719c4a15f20560d66b3847/crates/sprintr-otap/src/browser/main.rs#L28-L48
[caddy]: https://github.com/jmacd/caspar.water/blob/f1bb9dfd88239bc8d336234501f9b4f431148e1f/terraform/station/watershop/Caddyfile#L1-L29
[run-report]: https://github.com/jmacd/caspar.water/blob/f1bb9dfd88239bc8d336234501f9b4f431148e1f/config/scripts/record-run.py
[selfmon-remote]: https://github.com/jmacd/caspar.water/blob/f1bb9dfd88239bc8d336234501f9b4f431148e1f/terraform/station/watershop/watershop.tf#L118-L138
[minio-producer]: https://github.com/jmacd/caspar.water/blob/f1bb9dfd88239bc8d336234501f9b4f431148e1f/config/remotes/producer.yaml
[selfmon-reset]: https://github.com/jmacd/caspar.water/blob/f1bb9dfd88239bc8d336234501f9b4f431148e1f/terraform/station/watershop/watershop.tf#L613-L643
[perf-step]: https://github.com/jmacd/caspar.water/blob/f1bb9dfd88239bc8d336234501f9b4f431148e1f/config/scripts/run-selfmon.sh#L410
[counters]: https://github.com/jmacd/caspar.water/blob/f1bb9dfd88239bc8d336234501f9b4f431148e1f/README.operations.md#selfmon-io-diagnostics
