<img src="logo/watertown-banner.svg" alt="Watertown" width="640">

[![OpenSSF Scorecard](https://api.scorecard.dev/projects/github.com/jmacd/watertown/badge)](https://scorecard.dev/viewer/?uri=github.com/jmacd/watertown)
[![SLSA 3](https://slsa.dev/images/gh-badge-level3.svg)](https://slsa.dev)

Watertown is an **all-in-one file processing tool** for people who build
and run their own systems. Use one command-line program, `pond`, to collect
files, query them with SQL, run your own programs, and publish reports and
websites.

Start with files on your computer. When a one-off task becomes a routine,
give it a path in a **pond**. A pond is a transactional filesystem where a
path can name a stored file or a computation. A report can read the result
of a query the same way it reads a file, without a script to keep an
intermediate copy up to date.

## Try it on a CSV file

Build from a checkout with the Rust toolchain, then run the complete
[CSV example](testsuite/examples/csv-query/run.sh):

```bash
bash scripts/init-sprintr.sh
make build
export PATH="$PWD/target/debug:$PATH"
bash testsuite/examples/csv-query/run.sh
```

The script queries three readings, prints the two with temperatures at or
above 25, and calculates the mean humidity (`45`). It writes the results to
a fresh directory and prints its path. No pond, server, or credentials are
needed.

See [build/package instructions](docs/README.md#obtaining-a-compatible-binary)
and [releases](https://github.com/jmacd/watertown/releases).

## What can you build?

- **A benchmark report.** Read CSV results from successive builds, compare
  timings by revision, and chart the changes.
- **A field notebook.** Combine instrument logs with observations in Markdown
  and publish a page for each station.
- **A cost analysis.** Join meter readings with accounting entries to find
  [what it costs to pump 1,000 gallons](docs/manual/guides/timeseries-site.md#electricity-cost-per-1000-gallons).

In each case, a **format provider** reads files as typed rows. A **factory**
defines a reusable operation at a path, such as a SQL query that runs when
you read its result. **Sitegen** turns selected results and Markdown into a
static site. On Linux, the [exec factory](crates/exec-factory/src/factory/documentation.md)
can run an existing program in a sandbox and commit its declared outputs
together.

Watertown is written in Rust and uses Apache DataFusion for SQL and Delta
Lake for transactional storage. The [architecture guide](docs/manual/guides/architecture.md#before-extending-the-platform)
explains how to compose these tools and where to extend them.

## Record a Sprintr log

Every `pond` build includes Sprintr. Recording is off by default.
Set `POND_SPRINTR_DIR` to a **new** directory for one explicit recording.
Query output stays on stdout. The recording
contains the command's spans, rollup decisions and DataFusion tasks using its
`JoinSetTracer` hook; existing diagnostics still use `RUST_LOG`.

For a series of commands on Unix, set `POND_SPRINTR_ROOT` to an existing
directory with mode `0700`. Each invocation writes a unique directory
with `manifest.json` and `capture/`. This is how the [test runner](testsuite/README.md#inspect-sprintr-recordings)
keeps recordings. The manifest includes the command line. The caller
manages retention. `POND_SPRINTR_DIR` takes precedence over this setting;
both take precedence over automatic service recording.

`POND_SPRINTR_ROOT` always uses threaded Parquet with stacks disabled.
For a single `POND_SPRINTR_DIR` recording, `POND_SPRINTR_WRITER` selects:

| Writer | Output |
|---|---|
| `threaded` (default) | Per-thread encoders feed one OTAP batcher and the DFE Parquet writer. Use `sprintr-serve` to browse the tables. |
| `legible` | `sprintr.jsonl` contains Sprintr's original human-readable JSON Lines. Use `sprintr replay` to render the messages. |

For debugging, `threaded` waits for queue space instead of dropping
events. A slow exporter can stall the emitting worker and change timings.
If the exporter exits, waiting producers wake up.

**The command and its recording have separate outcomes.** A recording
error leaves the command's output and exit status alone. When possible,
`pond` keeps partial files with an `INCOMPLETE` marker at the recording
root. The marker includes the command outcome. If the destination is
unavailable or already exists, `pond` reports the problem without
overwriting anything. If publication fails, the diagnostic names the
hidden staging directory that still holds the recording. Never retry
a mutation just to recover its log.

The root `pond` span records the command's `span.outcome`. On `err`, follow
`span.outcome.error` and then `exception.cause`. Look for
`watertown.command.operation` and `watertown.command.failure` on command
rejections, or `watertown.command.usage_error` for a rejected invocation.
For `pond run`, `watertown.run.outcome.error` and the root can refer to the
same factory failure, even after a transaction abort. Count that occurrence
once. A rejected Sitegen link carries its check, source and target.
An operation alone identifies where a failure surfaced; an unknown foreign
cause can still be opaque.

For a Steward transaction, follow `watertown.transaction` back to the
begin record with its pond ID, transaction ID and snapshot or proposed
sequence. An aborted write can reuse a sequence. The prepare event reports
the pending records and modified directories used to decide whether to
write reserved nodes. `watertown.transaction.outcome` describes the local
data result: `read`, `unchanged`, `committed`, `aborted`, `failed` or
`dropped`. A committed Delta version is durable even if later bookkeeping
or publication fails.

To attribute work to a factory, follow the event's span and its parents
to the nearest span start with `watertown.run.factory`. Follow
`watertown.transaction` **on that start** to the owning attempt. The
factory's events inherit the scope through their span IDs; a reference
on an individual event describes a separate relationship. A host-only
run has no pond transaction.

Read `watertown.post_commit.factories` and `watertown.post_commit.remotes`
on the same dispatch record. A no-change write can retry publication
without running factories. An automatic factory's child write links to
the parent's begin record through `watertown.transaction.parent`; match
`watertown.post_commit.execution_sequence` within that parent to see the
factory result separately from the child's data result. A read-only
post-commit factory uses the dispatching commit's snapshot and links to
that parent directly. A pre-commit hook uses the producer's open write.

For repeated work, start with the decision and check the resulting work:

| Question | Sprintr fields |
|---|---|
| Which `apply` document failed? | Match `watertown.apply.source` and the zero-based `watertown.apply.document` across `watertown.apply.phase` and `watertown.apply.outcome`. A validated document can still belong to a rejected batch. |
| Did `exec` write anything back? | `watertown.exec.decision` explains rejection, no change or staging. Each `watertown.exec.write` names an output and the bytes written. Check `watertown.transaction.outcome` for the commit. |
| Did `pond cat` look up a node twice? | Group `watertown.oplog.phase` by `watertown.requested_by`. Compare the file, transaction and snapshot on distinct requests under `inspect cat input` and `resolve table provider`. |
| How many query rows reached `pond cat`? | Read `watertown.cat.rows` and `watertown.cat.batches` on the final formatter event. `watertown.cat.outcome` distinguishes `complete` from `failed`; a failed count describes rows consumed before the error. |
| Why did ingestion stop at this byte? | `watertown.ingest.decision` gives the selected range and `watertown.ingest.deferred_bytes`. Match the range to `watertown.ingest.versions_staged`, then check the transaction outcome. |
| How much work did verification do? | Join the span start's `watertown.ingest.verify.purpose` and `watertown.ingest.source` to its end's `watertown.ingest.verify.method`, `.outcome`, `.bytes_read` and `.bytes_hashed`. Count each end once, including unsuccessful comparisons. |
| Which rollup level rebuilt? | `watertown.rollup.decision`, `watertown.rollup.resolution_seconds` and `watertown.rollup.reason` on the same event |
| Why did an export scan earlier rows? | Compare `watertown.export.changed_since` with `watertown.export.rewrite_from` in Unix seconds. |
| Did materialization skip the scan or just produce no rows? | `watertown.materialize.decision` and `watertown.materialize.outcome` describe source work. `watertown.materialize.watermark_plan` describes the separate target read: empty, metadata, tail or full scan. |
| Which series did maintenance select? | `watertown.pack.decision` and `watertown.pack.reason` by `watertown.file.id`; a published pack has `watertown.pack.index`. |
| Did compaction change any files? | Read `watertown.maintenance.compaction` by table with `watertown.maintenance.compact_files_added` and `watertown.maintenance.compact_files_removed`. |
| What did replication transfer? | Match `watertown.push.object` to `watertown.pull.object` by content address. `watertown.push.effect` distinguishes created and existing payloads. For blobs, `watertown.pull.stream_outcome` distinguishes EOF, read error and early drop. `watertown.pull.bytes_returned` measures bytes delivered to the reader, independent of network traffic. |
| Which remote failed? | Follow each `watertown.replication.failure.error` to its attachment and cause. The command links the first failure when several remotes fail. |

Verification measures host bytes delivered to the check and payload bytes
hashed, separately from disk traffic and bytes ingested. A growing log can
have two `frontier` checks: `active` detects rotation and `append` rechecks
the prefix before writing. A block-aligned frontier can need zero host bytes.
`legacy_prefix` reads the tracked prefix without a saved frontier. `full`
checks a same-size active log or a known archive. `rotation_prefix` reads
an entire candidate archive but hashes only the tracked prefix.

The legible form uses Sprintr's own schema, independent of
OpenTelemetry. Each line is a JSON object you can embed as a field in
another log. Keep the objects in stream order so readers see definitions
before later references.

**Automatic service recordings.** On Unix, a private directory at
`/var/log/watertown-sprintr/$POND_INSTANCE` (mode `0700`) enables recording
for pond-backed `run` and `maintain` only. The instance name must contain
only ASCII letters, digits, underscores and hyphens. The service user needs
write access. Mount that instance's directory at the same path in Podman
so recordings survive container exit. `pond` never creates the opt-in
directory. Without it or `POND_INSTANCE`, commands run as before.

Each completed recording appears as `<execution-guid>/manifest.json`
and `<execution-guid>/capture/` under that directory. Open `capture/` in
`sprintr-serve`. The manifest lists the command outcome, resolved factory
when known, version, timing, event count and file sizes and BLAKE3 digests.
A failed command can still have a complete recording. Collect only
manifests with `complete: true`. Skip hidden staging directories and
directories containing `INCOMPLETE`. Treat all recordings as private.

Automatic and `POND_SPRINTR_ROOT` captures use the same threaded Parquet
recorder without native stacks or imported `log` messages. Both include
argv, provider URLs, column descriptions, filters, paths and failure causes.
Explicit `POND_SPRINTR_DIR` takes precedence and supports the additional
settings below.

At 256 directories or 1 GiB of files per instance, `pond` warns and skips
new automatic captures. It counts unfinished directories and never removes
older recordings. These are start thresholds, not a hard disk quota:
in-flight recordings can still grow. Setup and publication errors are
reported separately; `pond` never retries the command to recover a log.

```bash
POND_SPRINTR_DIR="$PWD/target/legible-0001" POND_SPRINTR_WRITER=legible \
  target/debug/pond cat -d "$PWD/testsuite/examples/csv-query" \
  'host+csv:///readings.csv' --format=csv
cargo run --locked --manifest-path sprintr/Cargo.toml -p sprintr-cli -- \
  replay target/legible-0001/sprintr.jsonl
```

`POND_SPRINTR_STACK_DEPTH` controls native caller capture for either writer.
The default is ten frames on macOS and glibc Linux. Set it to `0` to skip
unwinding and module-map publication while retaining statement source
locations, spans and entity links. The maximum is 64; platforms without
native unwinding support only `0`. Omit `--symbols` when browsing a
recording made without caller capture.

For a small waterfall, sum the three temperatures in the checked-in CSV.
From the Watertown root, with `pond` built as above:

```bash
POND_SPRINTR_DIR="$PWD/target/csv-sum-0001" target/debug/pond cat \
  -d "$PWD/testsuite/examples/csv-query" 'host+csv:///readings.csv' \
  --format=csv --sql 'SELECT SUM(temperature) AS total FROM source'
cargo run --locked --manifest-path sprintr/crates/sprintr-otap/Cargo.toml \
  --features browser --bin sprintr-serve -- target/csv-sum-0001 --symbols target/debug/pond
```

The sum is `75.0`. In **Trace waterfall**, choose `AggregateExec [partition 0]`
to zoom from the whole query to one operator and its recorded metrics.
Hover a span to see the named attributes on its ancestor chain; **A** pins
the overlay. `pond cat` records argv (including the executable) as
`process.command_args: [string]`. The recorder masks credential options
such as `--secret-access-key`, URL user information and common token and
signature parameters. Keep secrets out of SQL, positional arguments and
free-form log messages. Protect the recordings as private data.
TinyFS file operations carry `watertown.file.path`, `watertown.file.id`, and
`watertown.file.entry_type` for the node actually resolved. Direct host opens
have a path but no fabricated TinyFS identity.

In the **Entity graph** (**G**), choose a `datafusion.table_provider` under
**Application entities**. Its column names, data types and nullability are
stored once. **Related records** shows where that instance was resolved, which
inputs were identified, which name was registered, and which scans it handled.
To see one provider used twice, run the CSV example into a fresh recording
directory with `--sql 'SELECT a.temperature, b.humidity FROM source a JOIN source b ON a.timestamp = b.timestamp'`.
Follow either `scan table provider` span's `datafusion.provider` link from the
pinned scope panel. Projections and pushed filters belong to each scan, not
to the shared provider.

An optimizer may use a view's logical plan directly instead of calling
`scan`. The recording distinguishes exposing a logical plan from asking for
a physical scan. A physical plan node gets an explicit provider link when
the actual plan object returned by a scan survives optimization with a unique
provider; an operator name or a nearby TinyFS read is not proof of that link.
During recording, URL resolution returns a delegating `TableProvider` wrapper;
outside recording it returns the original provider unchanged.

For a small graph with several provider instances, run
`PATH="$PWD/target/debug:$PATH" bash scripts/record-providers.sh target/providers-0001`
and open `target/providers-0001/trace` in the viewer. This joins east and west
CSV readings through a single `source` alias. A **combined input** record
connects the composite provider to a specific member via `datafusion.input_provider`.

From the Watertown root, this example uses the DuckDB CLI to create two small
input files, then runs the same query before and after a pond-native append:

```bash
bash scripts/init-sprintr.sh
cargo build --locked --bin pond
PATH="$PWD/target/debug:$PATH" bash scripts/record-rollup.sh target/rollup-0001
cargo run --locked --manifest-path sprintr/crates/sprintr-otap/Cargo.toml \
  --features browser --bin sprintr-serve -- \
  --input cold=target/rollup-0001/cold --input append=target/rollup-0001/append \
  --symbols target/debug/pond
```

For caller names, keep the exact `pond` binary and its debug information with
the capture. When native stacks are enabled, `pond` saves the originating process's
module map before publishing the recording. `--symbols FILE` matches the
Mach-O UUID or ELF build ID before translating addresses. Repeat it for
libraries, or supply the matching dSYM's DWARF file. For a macOS development
build, `dsymutil --flat target/debug/pond -o pond.dwarf` collects the available
line information while the matching build objects still exist; pass
`--symbols pond.dwarf` instead of `--symbols target/debug/pond`. Frame zero comes from
the statement itself. Older captures without a map still display raw PCs.

Open the printed loopback address. In **Log**, click the record count beside
**sprintr** and choose **Group by → Source**. Click the count again and choose
**Lane-relative** to align the cold and append runs at their first records.
Select a traced row and choose **Trace waterfall** in **Record details**.
Time runs left to right; parents sit above their children in start order.
The overview keeps the same span positions and ancestry colors as the close-up.
The translucent color key shows which depths and example spans are in view.
Click a band of spans or scroll to zoom, drag to pan, or press **Home** to fit the trace.

Press **G** on the waterfall to open the **Entity graph** and follow references from an event.
Shared entities occupy type columns on the right, aligned to their recorded
timestamps; definitions published before the trace root appear above it.
Opening from an event centers it at detail scale. **Selection details** shows
the message and its context; **Show stack** reveals every captured frame in
one click. Scroll to zoom at the pointer or drag to pan. Use **Whole trace**
for the overview and **Zoom to selection** to find that event again.
The query goes from two buckets/two samples
to four/four. The **roll up source** span records the decision and the file
version selection; a retained version is a scan input, not a physical read counter.
Select a DataFusion task spawned by a committed version lookup and follow
**watertown.requested_by** in its start record to the exact lookup, including
the file ID and version. Tasks spawned outside that lookup carry no such link.

In the append trace, choose **Application entities → object_store.object**
and select `2.parquet`. Its chart shows request time left to right and byte
offsets from top to bottom. Teal rectangles cover the whole object; amber
rectangles cover part of it. Click a rectangle or a listed half-open interval
to open its exact return event in the waterfall. Hover and press **A** to
compare the original `get_ranges` list with the coalesced range GET. Only
returned ranges and streamed body chunks count toward logical bytes; HEAD,
LIST and the batch itself add none. These counts describe the TinyFS API,
not disk traffic.

`watertown.io.request` connects nested work to the request that started it.
The store, file, version and object roles distinguish the registered store,
the full pond/partition/node identity, the resolved record (including the
occurrence of a repeated version number), and its versioned address. A
provider's **rows** and **schema** records show which inputs it actually uses;
pruning a version's rows can still leave it as a schema representative.

A `datafusion.file_metadata_cache` entity represents one shared runtime
cache. **Related records** shows path lookups and insertions. **Present**
means the cache returned an entry for DataFusion to validate. **Previous
stale** means the entry returned by a put fails DataFusion's size and
modification-time check against the incoming metadata. TinyFS uses the
selected version's persisted timestamp for HEAD, GET and LIST, so repeated
reads of an unchanged version can reuse its Parquet footer.

In **Span lanes**, use **Label rows by** to switch between the recorded name,
`watertown.operation` (for example **Find bucket bounds**, **Write sealed
segment**, or **Recompute hot window**) and `datafusion.operator_context`.
The latter names the physical operator and output partition active when work
was spawned. A task outside an observed operator keeps its recorded name.
Each partition's timeline also links to its node in the optimized plan.

To include DataFusion's own diagnostics in the recording, add
`POND_SPRINTR_LOG=datafusion_physical_plan=debug` to the example environment.
`RUST_LOG` still controls stderr independently. Add
`,datafusion_optimizer::optimizer=debug` for optimizer decisions; this can
produce thousands of records, including plan or query text. In **Frequency →
callsite**, select a source location to read its individual messages. These
are `log` facade events, not Tokio scheduler events. A polled DataFusion task
also records its Tokio task ID when available.

On a partition timeline, the span end reports `datafusion.stream.outcome`
(`complete`, `partial` for an early drop, or `failed` for an error) and the
available measurements together. Choose `datafusion.output_rows` or
`datafusion.elapsed_compute` (nanoseconds) to compare partitions. Operators
can also report `datafusion.spill_count`, `datafusion.spilled_bytes`,
`datafusion.bytes_scanned` and `datafusion.row_groups_pruned_` counters
for statistics, Bloom filters and dynamic filters.

Each reading is a cumulative snapshot across labels in that operator
partition. A reported zero is distinct from a counter the operator omitted.
Elapsed compute measures work in the operator, not query wall time. Reusing a
plan can expose the same counters again; avoid summing successive snapshots.

## Guides and reference

The [development manual](https://jmacd.github.io/watertown/) describes the
current interfaces and their verification limits, not a stable-release
compatibility promise. Keep original data independently recoverable.

| Task | Tested entry point / reference |
|---|---|
| Create and query timeseries | [Guide](docs/manual/guides/timeseries.md) |
| Export typed data | [Export semantics](docs/manual/reference/export.md) |
| Build a timeseries site | [Complete package and guide](docs/manual/guides/timeseries-site.md) |
| Publish a blog/RSS feed | [Host-mode guide](docs/manual/guides/blog.md) |
| Back up, restore, and maintain ponds | [Operations guide](docs/manual/guides/operations.md) |
| Find flags and configuration fields | [CLI](docs/manual/reference/cli/commands.md), [sitegen](docs/manual/reference/sitegen/configuration.md), [shared concepts](docs/manual/reference/concepts.md) |

The manual is built by `pond` itself. [Authoring instructions](docs/README.md)
explain cached-binary previews, schema-derived reference, executable fixtures,
and production-image GitHub Pages publishing.

## Who is building Watertown?

Watertown grew out of the work of running the [Caspar Water System](https://casparwater.us).
Its owner-operator is also the developer. The same person who needs to
understand a change in water use builds the tools to investigate it.

The author is [Joshua MacDonald](https://github.com/jmacd), an
open-source lead and software engineer at Microsoft, working in
telemetry systems. Joshua is a member of the OpenTelemetry technical
committee and co-founder of the OpenTelemetry-Arrow project, which is
bringing a high-performance telemetry pipeline in Rust to
OpenTelemetry.

## Who is using Watertown?

Caspar Water uses Watertown for telemetry, monitoring, its public
portal, and more.

The [Noyo Center for Marine Sciences](https://www.noyocenter.org/) in
Fort Bragg, CA was Watertown's first user, where Watertown gathers water
quality data for its public portal.

![Caspar Duck Pond](./caspar_watertown.jpg)

## Integration Tests

Tests live in `testsuite/tests/` as numbered shell scripts.  Each test
runs in a fresh Docker container with the `pond` binary:

```bash
make test-image                     # Build the test Docker image
make integration                    # Run all tests (skips browser tests)
make integration-all                # Run all tests including browser

# Run a single test
cd testsuite && ./run-test.sh 201

# Run interactively (explore in container)
cd testsuite && ./run-test.sh --interactive
```

## License

Apache-2.0 — see [LICENSES/](LICENSES/) for details.
