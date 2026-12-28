---
title: Architecture for developers
doc_id: guide:architecture
---

# Architecture for developers

Start here before adding a factory, derived dataset, cache, or publication
workflow. Watertown is a transactional, query-native filesystem: it stores
source material, names computations as filesystem objects, and constructs
reports through shared query services. It is not just an ingestion archive
behind an application's separate storage system.

This guide describes current architectural responsibilities and boundaries.
Use [shared concepts](../reference/concepts.md) for URL and path semantics
and individual component references for configuration and behavior.
Design proposals and historical implementation notes outside the manual
provide background, not evidence that a capability has shipped.

## Authority and ownership

The pond's `data/` directory contains one Delta Lake table and its associated
content. Durable shared state belongs in the pond. Local operational state,
query caches, and published exports have different responsibilities:

| Kind of state | Responsibility |
|---|---|
| Ingested source material | Pond content with provenance; retain independently recoverable original sources. |
| Factory configurations | Pond nodes that name computations and their inputs; environment references resolve in the executing replica. |
| Durable derived results and publication metadata | Pond content when these facts must survive, replicate, or be consumed by another pond. |
| Parsed formats and partial aggregates | Reconstructable caches owned by the shared query services. |
| Transaction diagnostics and remote acknowledgements | Local control/operator state, not automatically replicated application data. |
| Static sites and exported Parquet | Published artifacts derived from pond content, not a backup or an independent source of truth. |

Do not introduce a host-side JSON file or database as the sole record of a
shared application fact merely because it is convenient for a renderer.
Conversely, an external collector's original journal is source material:
keeping original observations recoverable is not the same as maintaining a
second authoritative derived-report store.

Choose the owning pond explicitly. An importing pond consumes another pond's
content; it does not thereby own that content or acquire permission to mutate
it. A site-building pond may be only a consumer. Use the factory's effective
root when resolving imported or nested content, not an assumed global root.
See [patterns and roots](../reference/concepts.md#patterns-and-effective-roots)
and [operations](operations.md).

## Directories are a storage-locality decision

The Delta table is partitioned by `pond_id` and `part_id`. Each physical
directory is self-partitioned: its node identity determines its partition.
Ordinary files in that directory share the directory's partition; a physical
child directory owns another partition. Pond identity namespaces imported
content.

For example, files directly under `/observations/station-a/` share a
partition, while `/observations/station-b/` has a different one. Adding a
hundred filenames under one directory does not create a hundred Delta
partitions. A dynamic directory is a computed namespace and does not
automatically create physical storage partitions.

Node reads constrain pond, partition, and node identity, allowing Delta
partition pruning. Directory layout therefore controls locality of filesystem
records. It is not a promise that every query reads only one partition:
wildcards may select many directories, and a selected series may span many
versions.

Keep three layers distinct:

- **Namespace locality:** which directory partition holds a node's records.
- **Logical query membership:** which nodes and immutable versions contribute.
- **Physical packing:** how content is encoded in Parquet, external blobs,
  or maintenance packs.

On an ordinary write, TLogFS groups records by pond, partition and node.
Updating six files in one directory in one transaction writes six Delta
Parquet objects for those files. Node and version statistics help Delta
skip unrelated objects. Small payloads sit inside the records; large
payloads can live in external objects. For an inline table, the outer
statistics describe filesystem records. The inner Parquet footer describes
the table rows. A query must locate the record before it can use that footer.

## Choose a node before inventing a store

| Need | Existing mechanism | Boundary |
|---|---|---|
| A replaceable file or table | Physical versioned node | Read the selected version, not a concatenation of historical replacements. |
| An immutable sequence of observations | Physical file/table series | Appends accumulate; timestamps alone do not define row identity or deduplication. |
| A query over existing inputs | SQL-derived table or series | A dynamic node computes a view; it does not imply persisted result rows. |
| Time-bucket aggregation | Temporal reduction | Shared partial state and late-data invalidation; not a general arbitrary-dimension SQL cache. |
| Persisting a strictly newer suffix | Series materialization | Append-only, not replacement of corrected historical results. |
| A static site or external dataset | Sitegen and export | Publication is separate from durable pond state and replication. |

The references for [SQL-derived series](../reference/factories/sql-derived-series.md),
[temporal reduction](../reference/factories/temporal-reduce.md),
[direct temporal reduction](../reference/factories/temporal-reduce-series.md),
and [materialization](../reference/factories/materialize-series.md) describe
their public interfaces.

`materialize-series` appends rows strictly beyond the target event-time
watermark. It can also read earlier rows to verify that the published prefix
still agrees with the source. A new contribution exactly at the watermark
can change that prefix. The append-only sink rejects such a change rather
than repairing a historical aggregate. The query foundation models
replacement publication separately; this sink implements append only.

## What one append costs

Suppose a station appends one row after a year of readings. Steward can
compute the new series identity from the previous identity and that
append. A query for the last reading can still list a year of versions.
To find the growing cost, separate **discovering what changed** from
**processing the change**.

### How a commit reuses history

When reopening a byte series, TLogFS needs both the last live bytes and
the greatest physical version. An empty version 7 after data at version 3
means resume the bytes from 3 and reserve 8. The writer shares one
set of metadata between these decisions. An allocator without evidence
of the committed maxima queries them separately.

To resume an append after reopening the pond, the writer needs at most
one partial 16 KiB Bao block. Delta file statistics suggest where to
start reading version metadata. The writer keeps every merge, applies
pending writes and checks that the suffix still contains a full block
of live bytes in stream order. Without enough evidence it reads the
full metadata history. In either case it reads payloads backwards from
the end of the stream until it has the partial block.

1. **Identify the append.** TLogFS records a logical leaf for each
   nonempty native series append. A file leaf counts bytes; a table
   leaf counts rows and records its schema fingerprint. A metadata-only
   touch contributes no leaf. Repacking preserves the leaves in order.
2. **Find the previous series.** The committed manifest root names a
   persistent map from node ID to node metadata. A series entry points
   to its `SeriesManifest`. Steward checks the local root cursor against
   the parent commit and can recover the pointer from `.pond-node-index`.
3. **Extend the series.** The manifest retains a compact summary of the
   ordered leaf hashes (the Merkle frontier). Steward extends it with the
   new leaves and builds a pack index describing just that suffix. It
   reuses unchanged map branches and recomputes affected directory trees.
   Directory width still matters: hashing a changed directory visits its
   children.
4. **Commit the result.** Steward writes the new root pointer and a
   `.pond-commit-log` entry in the same Delta transaction as the data.
   The commit identifies the new pack indexes. The local cursor can be
   refreshed afterwards; a cursor alone cannot establish which commit
   a reader sees.

An incremental pull uses this same map to look up changed nodes and their
parents. The destination compares its existing series with the prefix
the incoming segment extends. It can accept the suffix without enumerating
the old leaves. On a backup remote, a lookup by series hash locates the
ordinary append segment. A separate [consolidated pack](operations.md#housekeeping)
can shorten a fresh clone without changing what an incremental pull reads.

For the commit log and reserved index, Steward asks TLogFS for a lower
limit on the latest version. A nonempty Delta file known to contain only
that node can supply one from its minimum version. The reader keeps the
latest-row query so newer files with missing statistics can still win.
This works for the highest version, not the highest sensor timestamp.

### Reopening the data table

Steward opens the data table once and uses that snapshot for both pond
identity and transaction sequence recovery. A [periodic Delta checkpoint](operations.md#housekeeping)
describes the active files. A fresh reader reconstructs the snapshot
from the checkpoint and newer commits. The checkpoint itself grows
with the file inventory.

If all active files belong to one pond, that pond supplies the identity.
When several ponds share the table, the oldest named local transaction
identifies the pond. Finding one active file for that writer settles
both cases. Steward tries a small sample of the loaded file descriptions
first and checks the full inventory if the sample is inconclusive.

Transaction sequences belong to individual ponds. When a writer knows
the preceding history has a single sequence owner, it records the
previous Delta version alongside its new transaction. If the commit
lands immediately after that version, the reader can recover the
sequence from one JSON file. Otherwise it works backwards, retaining
the highest sequence for each pond until it reaches such a record or
exhausts the retained history. A maintenance commit can advance the
Delta version without advancing a transaction sequence.

### How the transparency log follows a commit

Each version of `.pond-commit-log` holds one commit object. After the
write is durable, Steward publishes a Merkle tree over those objects in
`{POND}/tlog/`. A checkpoint identifies the pond, the number of commits
and the tree root. A reader can verify that a commit belongs to the tree
and that an earlier checkpoint describes a prefix of the current history.
`pond tlog verify` checks the local export. Checkpoints are unsigned.

Steward saves a small receipt in `{POND}/cache/tlog-export` after
publication. When the checkpoint, parent commit and previous Delta
version match, a writer that added exactly one log entry can publish
the bytes it just committed. Losing the receipt costs a lookup in the
committed log. Losing the export costs a replay. Neither changes the
committed data.

To append a checkpoint, the writer reads `{POND}/tlog/checkpoints`
backwards to the last complete line. A larger checkpoint replaces any
unfinished line at the end. A malformed last complete line stops the
history append. Use `pond tlog verify` during periodic maintenance to
check the entire history, including older records.

### What the reader still has to find

The manifest identifies the **ordered contents of one series**. Its
minimum and maximum summarize the leaves that supplied those endpoints.
If one leaf lacks a maximum, it could contain a later observation. Even
complete ranges tell us where the values fall, not their order within
each leaf. The leaf count tells us how many appends contributed data,
not which local record holds the last row.

For an exact record, TinyFS uses a `FileID` and `RecordName` (version and
occurrence). TLogFS can fetch that version directly. When the record is
unknown, the work depends on the reader:

| Reader | Work it avoids | Work it still does |
|---|---|---|
| Batched version listing | A separate query for each file in a partition | Returns the requested files' version histories and resolves live membership. |
| Native table provider with `LatestVersion` | Reading every version's table rows | Lists versions before selecting the highest nonempty version. |
| TinyFS snapshot adapter for the query foundation | Decoding table rows during capture | Lists versions and reads Parquet footers to establish membership, schemas and ranges. |
| Provider `table_summary` with an exact cache hit | Listing table versions and reading their rows | Resolves the committed series identity and checks the computation's recipe and saved result. |
| Sitegen journal status | Folding old messages again on a warm update | Lists versions to discover the maximum, then requests versions beyond its saved position. |
| Series materialization | Executing an unchanged source with a matching checkpoint | Checks target versions, source lineage and recipe before deciding to reuse the result. |

For example, a late journal message arrives in a **new version** with an
**old event time**. The status grid uses the version to decide what to
process and event time to decide which message to display. Its initial
seed covers a recent window. A reader that must recover a long-standing
condition after losing its cache needs a complete history or an exact
checkpoint for the missing prefix.

Use `provider::version_cache::table_summary` for a small, deterministic
result over one local physical table series. Get the provider context
from the Steward transaction guard. Include every other input and the
interpretation of the rows in the recipe. Keep time-dependent decisions
outside the fold. An append or cache miss runs the full fold; pending
content bypasses the checkpoint so an abort cannot publish it.

Use `incremental_table_summary` when a saved result and the new rows
can produce the same answer as a full read. TLogFS requests version
metadata after the saved position. Steward verifies that those leaves
extend the saved series to the current manifest. For a verified append
with one unchanged schema, the callback receives `Some(previous)` and a
DataFrame of just the additional records. Otherwise it receives `None`
and the full table. An exact hit skips the callback.

Return `Fold::Replay` if the split is unsafe for the computation, for
example when a new observation belongs to a group the fold has already
closed. The callback can run again on the full table, so keep side
effects outside it. Propagate errors rather than requesting replay on a
failed read.

### Check the work as well as the result

Hold the change fixed and vary prior versions, unrelated commits and
directory width independently. Compare a cold open, an unchanged read and
one append. Count metadata entries examined, objects opened, bytes read
and rows decoded separately. `LIMIT 1` describes the result size; one
Delta scan can still visit many files.

For a correctness comparison, `POND_VERIFY_FOLD=1` makes Steward recompute
the tree and manifest roots from the full live state and compare them with
the incremental result during commit preparation. Leave it unset when
measuring ordinary work. For queries, compare the same snapshot with a
full read, including ties, late arrivals and missing time ranges.

## Reuse the query services

### Parsing and exact membership

Format providers decode source files into Arrow batches. The shared format
cache stores parsed versions as Parquet so repeated reads need not parse
unchanged bytes. Pond-native Parquet already supplies columnar inputs.

Version-cache readers use explicitly selected live versions, not arbitrary
cache-directory listings. Reconciliation and query-bound pruning have
different jobs: reconciliation considers the complete live set; pruning
selects the subset needed for this query. A query's narrow window must not
be mistaken for deletion of the rest of the source.

The query foundation models snapshots with exact immutable chunk membership.
Logical series leaf identity is independent of Parquet compression and packing.
Arrival sequence, event time, row identity, and physical object identity are
not interchangeable.

### Incremental reduction

Temporal reduction owns the existing partial-aggregate cache. It tracks
source identity, recipe/configuration identity, and event-time ranges;
stores sealed segments plus an active window; and can derive coarser
resolutions from finer partials. Compatible unchanged inputs reuse existing
aggregates without executing the raw source again.

Changes invalidate affected output according to the available bounds.
Late arrivals can require reopening previously sealed ranges. Missing bounds
must be treated conservatively, not interpreted as absence of data. Recipe
changes or unsupported locality can require broader work; caching is not
proof that every execution is bounded independently of retained history.

These caches are reconstructable platform state under the pond's local cache
directory, not application-owned report stores. A missing required cache
member must not silently turn into an incomplete count. Do not copy the cache
manifest, invalidation, or compaction machinery into a feature-specific layer.

### Locality is an explicit contract

Arbitrary user SQL is conservatively global. The `timestamp-local`
SQL-derived declaration is a validated, restricted projection/filter contract,
not a way to label an arbitrary join or aggregate incremental.

Local SQL must preserve its declared `event_time` value, including through CTEs.
When the source column has a different name, set `locality.input_event_time`
(otherwise it defaults to `event_time`). Renaming, identity casts, RFC3339 text
parsing with `CAST(... AS TIMESTAMP)`, and integer epoch-microsecond parsing with
`to_timestamp_micros(...)` are supported. Journal text may use
`to_timestamp_micros(CAST("__REALTIME_TIMESTAMP" AS BIGINT))`. Arithmetic,
replacement timestamps, and precision-reducing casts require `type: global`;
declaring an input column does not authorize changing its value.

`timestamp-grouped` additionally permits aggregation over complete groups of the
exact, typed event time, not time buckets. It supports the same input mapping.
Source-read bounds use the input column; the derived node advertises the output
column. Missing or mismatched source time-axis metadata still causes a visible,
unbounded event-time read.

Rows within one timestamp group arrive in no guaranteed order, and bounded and
full reads may order them differently. So `first_value`, `last_value`,
`nth_value`, `array_agg`, and `string_agg` need an `ORDER BY` inside the
aggregate. `any_value`, `approx_median`, and `approx_percentile_cont` are
rejected; use `MEDIAN` or `PERCENTILE_CONT`. Order-insensitive aggregates such as
`MAX`, `MIN`, `SUM`, `COUNT`, and `AVG` are unrestricted. Choose an ordering
that is unique within the group, because ties keep their scan order.

Eligible derived nodes expose recursive source lineage so downstream
reductions can identify unchanged physical inputs without executing the entire
derived query. When a node cannot supply that contract, do not manufacture a
freshness key from a filename, wall clock, or maximum observed timestamp.

Read bounds are also specific contracts. `SeriesReadBounds` currently carries
an event-time lower bound and an exclusive version watermark; it is not an
arbitrary two-sided interval. Version pruning retains inputs with unknown
time bounds. Exact row filtering remains the query's responsibility.

## Transactions and execution context

`tinyfs` supplies filesystem and persistence interfaces; `tlogfs` implements
them over Delta; `provider` supplies formats, factories, and query services;
`query-foundation` defines storage-independent query contracts and typed plans;
`steward` coordinates transactions, content identity, and publication.

Pond-backed factories operate within the caller's transaction and supplied
`ProviderContext`. Reuse its persistence, DataFusion session, and effective
filesystem root. Opening another persistence instance or unrelated session
inside a factory can lose pending writes, coherence, and shared services.

Completed mutations advance the transaction generation. Provider-cache entries
are generation-aware, stale providers cannot simply be reused, and closed
transaction contexts are not reusable. Writers and query streams must finish
before commit. In-memory provider reuse is distinct from cross-process,
content-keyed cache reuse.

Related durable outputs and progress must become visible in the same pond
transaction. Streaming materialization should use the existing sink contracts,
not collect an unbounded result just to write it. Failed writes must fail the
transaction rather than publish progress describing absent output.

For content-changing commits, Steward records content identity and the
pond-resident commit log together with the data. Local diagnostics, exports,
and remote publication follow the authoritative commit. A failed remote push
does not undo a successful local commit; it must remain visible and retryable.
Likewise, a local failed-attempt record is not automatically report metadata
that another pond will receive.

## A source-to-publication example

Consider timestamped station measurements, not a new storage subsystem:

1. **Ingest observations.** An existing ingestion factory writes source
   versions and its ingestion progress transactionally. Choose directories
   for the station locality you need and record event-time bounds.
2. **Name the computation.** A SQL-derived node can project or filter the
   source. Declare timestamp locality only when the query satisfies it.
   The computation's configuration is durable; evaluating it need not create
   another physical series.
3. **Reduce through shared services.** Temporal reduction supplies hourly and
   daily views and manages reusable partials. An unchanged eligible source
   reuses the aggregates; changed input drives invalidation.
4. **Publish through the existing exporter.** Reduction providers expose output
   change hints. Export can verify and reuse unchanged partitions rather than
   rewrite them, and Sitegen can publish the resulting site.
5. **Distinguish publication from persistence.** If the application requires a
   durable approved snapshot or publication fact, give that fact pond ownership
   and transactional semantics. Neither a query cache nor an exported website
   automatically supplies that contract.

This is a responsibility map, not an executable fixture or a claim that every
combination has end-to-end coverage. The runnable
[timeseries](timeseries.md) and [timeseries-site](timeseries-site.md) guides
provide concrete examples without duplicating their configurations here.

## Before extending the platform

Start with the [question the report must answer](timeseries-site.md#electricity-cost-per-1000-gallons),
even if the immediate request is for a local preview. Decide what each
source row means, which dates and units must agree, and what the reader
may see. Then find the owner of each operation:

| Responsibility | Where it belongs |
|---|---|
| Decode a file into typed rows | A [format provider](../reference/formats/providers.md), whether the file holds instrument readings or journal postings. |
| Decide which accounts are billable, which meter serves a pump, or which periods are approved | Application policy. Supply those decisions as inputs to the query. |
| Join, aggregate, compare periods, or calculate a rolling average | A SQL-derived node or an existing reduction factory. |
| Present a result with links, subtotals, or a chart | Sitegen configuration, Markdown and reusable [shortcodes](../reference/sitegen/shortcodes.md). |

For example, if a report needs signed bars for credits and debits, the
meaning of a credit belongs to the application. Drawing values on both
sides of zero is useful for any series. Extend the shared renderer rather
than generating finished charts in a script that runs before Sitegen.
The preview launcher can still stage approved inputs and serve the result.

Keep Watertown small. Compose existing infrastructure before adding a service:
for example, an existing web server can record beacon requests for periodic
log ingestion without a dedicated analytics server. A new component needs a
demonstrated responsibility that existing services cannot reasonably provide.

For each new responsibility, identify the existing service and its limits
first. State which facts are authoritative, their owning pond, the transaction
boundary, the exact source identity, and the behavior under late data or
failed publication. Explain locality and no-change work separately from
retention and physical compaction.

If an existing interface lacks a required semantic capability, document the
gap explicitly. Prefer a focused shared extension over another feature-owned
cache or persistence protocol. Tests should establish observable correctness
and work bounds, not merely preserve an incidental storage layout.

## Implementation map

These links point to the default branch; use the corresponding paths in your
checkout when working on another revision.

| Responsibility | Implementation entry points |
|---|---|
| Directory partitions and exact node reads | [tlogfs directory](https://github.com/jmacd/watertown/blob/main/crates/tlogfs/src/directory.rs), [persistence](https://github.com/jmacd/watertown/blob/main/crates/tlogfs/src/persistence.rs) |
| Version discovery and table selection | [TLogFS metadata](https://github.com/jmacd/watertown/blob/main/crates/tlogfs/src/persistence/metadata.rs), [table provider](https://github.com/jmacd/watertown/blob/main/crates/provider/src/table_creation.rs) |
| Commit roots and series appends | [reserved nodes](https://github.com/jmacd/watertown/blob/main/crates/steward/src/guard/reserved_nodes.rs), [incremental update](https://github.com/jmacd/watertown/blob/main/crates/steward/src/content_tree/incremental.rs), [series manifests and segments](https://github.com/jmacd/watertown/blob/main/crates/steward/src/content_tree/series.rs) |
| Incremental pull and its cost checks | [destination lookups](https://github.com/jmacd/watertown/blob/main/crates/steward/src/content_pull/plan/target.rs), [remote pack locators](https://github.com/jmacd/watertown/blob/main/crates/sync-store/src/content_remote/packs.rs), [publication costs](https://github.com/jmacd/watertown/blob/main/crates/steward/tests/publication_cost_test.rs) |
| Folding new journal messages | [status grid](https://github.com/jmacd/watertown/blob/main/crates/sitegen/src/factory/mod.rs), [unit summary](https://github.com/jmacd/watertown/blob/main/crates/sitegen/src/status_summary.rs) |
| Transaction context and coherence | [ProviderContext](https://github.com/jmacd/watertown/blob/main/crates/tinyfs/src/context.rs), [coherence](https://github.com/jmacd/watertown/blob/main/crates/tinyfs/src/coherence.rs) |
| Parsed-version caching and membership | [format cache](https://github.com/jmacd/watertown/blob/main/crates/provider/src/format_cache.rs), [version cache](https://github.com/jmacd/watertown/blob/main/crates/provider/src/version_cache.rs) |
| Partial aggregates and incremental reduction | [partial cache](https://github.com/jmacd/watertown/blob/main/crates/provider/src/partial_aggregate_cache.rs), [temporal reduction](https://github.com/jmacd/watertown/blob/main/crates/provider/src/factory/temporal_reduce/mod.rs) |
| Query and materialization contracts | [query foundation](https://github.com/jmacd/watertown/tree/main/crates/query-foundation/src), [pond adapters](https://github.com/jmacd/watertown/blob/main/crates/provider/src/query_foundation_adapter.rs) |
| Export reuse and post-commit publication | [export](https://github.com/jmacd/watertown/blob/main/crates/provider/src/export.rs), [Steward guard](https://github.com/jmacd/watertown/blob/main/crates/steward/src/guard.rs) |
