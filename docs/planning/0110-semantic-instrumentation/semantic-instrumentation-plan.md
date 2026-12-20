# What does it cost to explain a Watertown run?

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
| Enabled, append to reusable OTAP builders with no rollover during the measured loop | Cost paid at the call site | ns/call, p50/p95/p99 latency, allocations and allocated bytes per accepted event, bytes appended |
| Same stream through seal and a consuming in-memory sink | Batching and contention, independent of storage | events/s, CPU/event, lock wait and hold time, records/batch, peak and retained memory per worker |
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
  worker direct access to the prepared sites. An enabled call supplies
  changing values and actual entity references to the OTAP builders. Keep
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
  eight full batches, just as for consecutive emission. Verify every
  thread and sequence after decoding. Also exercise partial tails and a
  long-lived, low-rate producer that must flush on time.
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
Keep reusable OTAP builders and sealed-batch handoff independent of the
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

### Continuous recording: use the DFE as an embedded SDK

Treat the engine as a way to build a high-throughput SDK as well as a
collector. Follow its [share-nothing execution model][dfe-workers] and
[Internal Telemetry System (ITS)][dfe-its]. The closest precedent is the
[metrics path][dfe-metrics]: mutate local state, hand off a snapshot, then
aggregate and export elsewhere. **Cross the worker boundary once per
sealed batch, not once per log statement.**

```text
worker A: local definitions + OTAP builders ──┐
worker B: local definitions + OTAP builders ──┴─> bounded batch channel
                                                     │
                                           recording worker
                                                     ├─ DFE: native Arrow pipeline input
                                                     └─ Watertown: closed Parquet recording
```

**What to reuse.** Sprintr already uses DFE's Arrow builders. At the
[pinned DFE revision][dfe-channel], the cross-thread log channel carries
`ObservedEvent` values. The [internal receiver][dfe-receiver] batches
individual logs as OTLP. Keep that path as a comparison. For Sprintr,
use the same channel pattern with an owned `Logs` batch and adapt it to
[`OtapArrowRecords`][dfe-logs] at the DFE boundary. The [pipeline payload][dfe-payload]
already supports Arrow; the missing piece is native batch input to the
observability pipeline. Watertown can use the same producer
with a Parquet consumer without running a collector or converting through
OTLP. Keep the engine adapter out of the SDK's dependency graph.

**Worker ownership.** Give each emitting worker its own mutable encoder,
definition bookkeeping and reusable builders. Keep local handles local;
only the sealed payload needs to be `Send` for transport. In Watertown,
use the worker doing the current poll, not a permanent assignment of a
future to a core. Carry logical context across migration. Seal on row,
byte or age limits and worker exit, never because another worker logged.
Arrange a flush for idle workers too. Compare against the current process
writer using the alternating-worker fixture above. Count channel sends,
buffer copies and retained bytes, including idle builders and queued data.
Force B's reference to arrive before A's definition. Resolve by the exact
recorded address once A arrives, never by queue order or display name.

**Handoff and failure.** The current [sink callback][builder] borrows
`&Logs`. Evaluate an ownership-taking handoff that returns the batch on
failed admission. Limit both queued batches and retained bytes. Follow
the [reporter's deferred-send pattern][dfe-reporter] under pressure: keep
an unaccepted batch for retry within the memory limit, and report rejected
new work independently of the congested channel. Never silently discard a
definition while continuing to publish references to it. Exercise a stopped
consumer, full channel, failed export and a worker exiting with a partial
batch. Keep compression and disk I/O off the emitting worker.

**Shutdown.** Stop producers, collect each worker's last batch and wait for
an ordered flush acknowledgement while the recording worker is still
running. As with the [ITS drain][dfe-drain], use a deadline. Distinguish
queue admission from delivery and, for Watertown, from closing all four
files and publishing the recording. A timeout or failed flush must leave
visible evidence of an incomplete run. Report recorder failures outside
its own input channel to avoid feeding the recorder back into itself.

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

1. **Publish the producer first.** The [image](../../../Dockerfile) currently
   builds without the optional feature. Qualify both the image and native
   package with recording disabled by default. Staging and production share
   [one runner][runner] and a [configuration upload][deployment]. Feed only
   explicitly selected instances and commands into a private spool. Start
   with one staging workload; production needs a separate decision.
2. **Publish complete runs.** A tick can launch many `pond` processes. Give
   each a unique execution ID and directory under its instance and tick.
   Record the build, [compiled catalog](#compile-the-entity-model-with-the-callsites)
   identifier, recording policy, command outcome, completeness and counts
   in a manifest published last. Keep incomplete or crashed attempts
   distinguishable from empty runs. Enforce size, age and disk limits. Report
   write failures and gaps through an independent service signal.
3. **Protect the data.** Replace diagnostic capture of verbatim arguments
   with allowlisted fields for continuous use. Exclude credentials, raw SQL,
   URL parameters, expanded configuration and arbitrary exception or bridge
   text by default. Audit file paths, stack data and module maps separately.
   Keep raw evidence private and outside the published site. Verify the
   policy with recognizable synthetic secrets before staging.
4. **Ingest incrementally.** The existing [logfile ingest](../../../crates/provider/src/factory/logfile_ingest/documentation.md)
   tracks an append-only file. Here the unit is a closed recording. Have
   Selfmon validate the manifest and all four tables, then commit the data
   and receipt together. Key retries by producer and execution ID; identical
   replays add no rows, conflicting content raises an error. Preserve the
   source recording until acknowledged and through the agreed recovery
   window. Test interrupted ingestion and late arrivals. Expire evidence in
   complete units; report references to expired targets as unresolved.
5. **Check the cost of observing ourselves.** Exclude the ingestion and
   recording pipeline from its own feed initially. Measure its health using
   the [existing journal and tick counters][selfmon]. Keep the full-history
   count, cadence, feed transactions, retention and maintenance settings
   intact. Separate catch-up from warm runs. Compare at least five comparable
   warm ticks and then matched 24-hour windows. Hold new input fixed and
   increase retained history: incremental ingestion must not reread all old
   payloads. Track files, backlog age, CPU, RSS, bytes and missed ticks.

Stop collection for the affected instance on unacceptable impact, privacy
failure or unreliable attribution. Keep the ordinary runner and monitoring
working, preserve evidence for diagnosis, and reconcile the backlog before
resuming. No pond reset or change in workload to make the numbers look better.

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

A z-page is one possible result. For example, an operator could ask:

> Show every pending operation with its age, task and last observed wait.
> As operations finish, keep a sample of spans in memory for each operation
> name and latency bucket. Let me follow the same links in both views.

Track matching starts independently of the completed-span sample. On
close or cancellation, remove the pending entry exactly once and apply
the history policy. Show when coverage began and any gaps or overflow.
An absent end in a [closed recording][span-pairs] alone cannot establish
that a task is still running.

Try [Sprintr's lock example][lock-example] with B still waiting. Follow B
to the contested lock and its observed holder A, even if B's worker never
polls again or seals another batch. This requires making the wait visible
before the worker blocks. Price that separately from ordinary batch delivery.
A long wait alone cannot establish a deadlock. An agent should be able to
navigate the same result without rendering a page.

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
[span-pairs]: https://github.com/jmacd/sprintr/blob/9fd5b7d6ce66d1cc70a570fdf81cd7173f26741f/README.md#L408-L416
[lock-example]: https://github.com/jmacd/sprintr/blob/9fd5b7d6ce66d1cc70a570fdf81cd7173f26741f/crates/sprintr-otap/examples/recording.rs#L161-L199
[first-use]: https://github.com/jmacd/sprintr/blob/9fd5b7d6ce66d1cc70a570fdf81cd7173f26741f/ARCHITECTURE.md#L425-L439
[wire-registry]: https://github.com/jmacd/sprintr/blob/9fd5b7d6ce66d1cc70a570fdf81cd7173f26741f/crates/sprintr-otap/examples/scalar.rs#L91-L144
[append-plan]: https://github.com/jmacd/sprintr/blob/9fd5b7d6ce66d1cc70a570fdf81cd7173f26741f/ARCHITECTURE.md#L566-L581
[dfe-workers]: https://github.com/open-telemetry/otel-arrow/blob/92c9008f740ad1c89a7a342d1706d157c0923186/rust/otap-dataflow/crates/engine/README.md#architecture
[dfe-its]: https://github.com/open-telemetry/otel-arrow/blob/92c9008f740ad1c89a7a342d1706d157c0923186/rust/otap-dataflow/docs/self_tracing_architecture.md#internal-telemetry-receiver-itr
[dfe-metrics]: https://github.com/open-telemetry/otel-arrow/blob/92c9008f740ad1c89a7a342d1706d157c0923186/rust/otap-dataflow/crates/telemetry/README.md#architectural-highlights
[dfe-channel]: https://github.com/open-telemetry/otel-arrow/blob/92c9008f740ad1c89a7a342d1706d157c0923186/rust/otap-dataflow/crates/state/src/store.rs#L111-L145
[dfe-receiver]: https://github.com/open-telemetry/otel-arrow/blob/92c9008f740ad1c89a7a342d1706d157c0923186/rust/otap-dataflow/crates/core-nodes/src/receivers/internal_telemetry_receiver/README.md#L75-L86
[dfe-logs]: https://github.com/open-telemetry/otel-arrow/blob/92c9008f740ad1c89a7a342d1706d157c0923186/rust/otap-dataflow/crates/pdata/src/otap.rs#L220-L225
[dfe-payload]: https://github.com/open-telemetry/otel-arrow/blob/92c9008f740ad1c89a7a342d1706d157c0923186/rust/otap-dataflow/crates/engine/README.md#otappdata
[dfe-reporter]: https://github.com/open-telemetry/otel-arrow/blob/92c9008f740ad1c89a7a342d1706d157c0923186/rust/otap-dataflow/crates/telemetry/src/reporter.rs#L122-L166
[dfe-drain]: https://github.com/open-telemetry/otel-arrow/blob/92c9008f740ad1c89a7a342d1706d157c0923186/rust/otap-dataflow/crates/core-nodes/src/receivers/internal_telemetry_receiver/logs.rs#L390-L444
[runner]: https://github.com/jmacd/caspar.water/blob/f1bb9dfd88239bc8d336234501f9b4f431148e1f/config/scripts/run.sh
[deployment]: https://github.com/jmacd/caspar.water/blob/f1bb9dfd88239bc8d336234501f9b4f431148e1f/terraform/station/watershop/watershop.tf#L388-L392
[selfmon]: https://github.com/jmacd/caspar.water/blob/f1bb9dfd88239bc8d336234501f9b4f431148e1f/config/scripts/run-selfmon.sh
