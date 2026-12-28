# Ordered appends and latest-row reads

**2026-12-27 UTC · Proposal.** A writer can promise that each new row
follows the preceding row in a declared order. Watertown checks the
promise when it has the rows in hand. A reader can then use that proof
to skip old data. A source with no such promise can still record every
valid observation, including late arrivals.

## Start with six files

Give each water check its own `table:series` under `/alerts/`. Append
one row when either the condition or monitor health changes. Include
both resulting states, what changed, why, the evaluation time and the
observation time when available. A failure and a recovery in different
checks still share one transaction and one notification group.
Read each pond independently. Septic currently has one check. Noyo
combines station freshness and two battery levels in one decision;
giving them independent alarms would be a separate monitoring decision.

Suppose the well alarm opened a month ago. Pressure has opened and
cleared twelve times since then. A fresh process needs the latest row
of each file, including the month-old well row. Neither the latest pond
commit nor a lookback of any fixed duration gives that answer.

This is a proposed comparison with the [current per-report ledger](../../../crates/sitegen/src/monitor/alerts.rs).
[Case 065](../../../testsuite/tests/065-monitor-cost.sh) put all 24 changes
in pressure. Splitting the files alone would still leave pressure with
24 versions. Keep the full replay as the correctness reference, including
the distinction between an unreadable ledger and first use.

## Which row is latest?

| Question | Order that answers it |
|---|---|
| What did the producer decide last? | Logical append order in that producer's stream |
| What is the most recent observation? | Event time, with an explicit tie rule if one row is required |
| Which change should we deliver next? | The originating report's committed sequence after its acknowledgment |

A single writer can serialize appends. It cannot make a sensor clock
monotonic. Even locally, [TLogFS](../../../crates/tlogfs/src/file.rs)
can adopt an mtime, the clock can step backwards and two evaluations
can have the same timestamp. [061](../../../testsuite/tests/061-monitor-transitions.sh)
deliberately repeats an evaluation time. Use a producer sequence for
local decisions. Preserve the originating key on replay; a replica's
local sequence and a physical Parquet filename are not that key.

For a series ordered by `(timestamp, source_sequence)`, the last row
has the greatest timestamp, and the second column resolves ties. For
a series ordered by `transaction_sequence` alone, the last row may
refer to a much older observation. Keep both clocks in the data.

## What the acceptance window means today

There is no common pond-wide arrival deadline. These decisions have
different owners and different consequences:

| Owner | Existing behavior |
|---|---|
| [Native table writes](../../../crates/tinyfs/src/arrow/parquet.rs) and [Parquet copy](../../../crates/cmd/src/commands/copy.rs) | Record temporal ranges from batches or footers. A range describes where values fall, not their row order. |
| [Log ingestion](../../../crates/provider/src/factory/logfile_ingest/documentation.md) | Preserve source bytes in arrival order. Validate declared timestamps and record conservative ranges. A valid zero-point OTLP envelope advances the byte offset without a timed observation. |
| [HydroVu](../../../crates/hydrovu/src/lib.rs) | Resume collection one second beyond the youngest recorded timestamp for a device. A resume cursor relies on source behavior; it does not verify the order or completeness of a returned page. |
| [Temporal reduction](../../../crates/provider/src/factory/temporal_reduce/documentation.md) | `allowed_lateness` determines which buckets are eligible for sealing. The default is one day. Size and backlog also affect sealing. Older changes can reopen affected segments, as in [051](../../../testsuite/tests/051-temporal-reduce-unseal-late-data.sh). |
| [Series materialization](../../../crates/provider/src/factory/materialize_series/documentation.md) | Verify a potentially changed prefix. Reject a change to previously published rows, even an additional row at the watermark. Keep the old target and progress intact. |
| [Monitoring](../0108-five-minute-water-monitoring/five-minute-water-monitoring-plan.md#what-five-minutes-means) | The five-minute pressure mean, a proposed fifteen-minute late-arrival experiment and telemetry freshness answer different questions. None establishes source order. |

The [water](https://github.com/jmacd/caspar.water/blob/f9a8b24af4dcda91ebc2b9c8bb5c9a321ba2e001/config/water.yaml#L172-L202)
and [septic](https://github.com/jmacd/caspar.water/blob/f9a8b24af4dcda91ebc2b9c8bb5c9a321ba2e001/config/septic.yaml#L82-L100)
rollups use `14d`. Both configurations flag the original rationale as
stale. Treat this as a cache cost setting, not permission to drop an
older reading or proof that the next append will be ordered.

## Declare two independent properties

**Append order belongs to the series.** Start with a typed declaration
at creation of a physical table series. Illustrative factory output
metadata, not accepted configuration today:

```yaml
event_time: timestamp
append_order:
  key: [timestamp, source_sequence]
  mode: strict
```

Start with ascending, non-null timestamp and integer keys, compared
lexicographically. Resolve the fields, exact types, timestamp unit and
timezone against the schema. Persist the
versioned contract with the logical series identity. A later writer
must honor it even if it supplies no options. Reject incompatible
reconfiguration. A reader cannot confer a guarantee by asking for it.

Omission preserves today's semantics. An inventory can report observed
order without promising it. Opt an existing series in only after explicit
full verification or by writing a new target. An older writer that cannot
enforce the contract must be prevented from appending before enabling it.
Decide the format compatibility gate before persisting any declaration.

For a monitor use `key: [transaction_sequence]` and one resulting state
per check per transaction. For a sensor with unique times use `[timestamp]`.
If equal times are legitimate, require a stable producer-supplied tie key
for strict order or retain the ordinary series. Never invent a tie breaker
from the current batch, execution order or object name.

**Late repair belongs to a source and its consumer.** Reuse the
[settled frontier](../../../crates/query-foundation/src/frontier.rs).
The source declares how far it has settled. The consumer chooses
`RepairPolicy::reject()` or `RepairPolicy::within(distance)` in the
source's event-time units. Neither option claims sorted physical rows.
Given the previous observed maximum `H` and inclusive settled position
`F`, classify an exact change before moving either position:

- Entirely after `H`: new event-time range. Still check row order.
- After `F` but at or before `H`: ordinary disorder in the unsettled
  region. Without `F`, no history has been declared settled.
- At or before `F`: repair the affected output under its explicit policy
  or return an error. A batch spanning `F` must account for both parts.

For example, with `H = 10:30`, `F = 10:15` and five minutes of permitted
repair behind `F`, 10:16 is unsettled, 10:15 and 10:10 require repair,
and 10:09 exceeds the policy. This is an example, not a default. Advance
the frontier only from a declared source rule, together with successful
output. A quiet wall clock alone proves nothing about missing input.

An unsettled input can feed a strictly ordered output by buffering and
sorting until settlement. A later correction to an already emitted key
requires explicit repair or a new output, not an out-of-order append to
the strict series. Preserve the raw input independently when the product
must tolerate derived-output failure. A single atomic transaction rolls
back all its writes on a contract violation.

## Verify once at the write boundary

1. Give TinyFS one verifier for batch and streaming writes. Check the
   first key against the last nonempty committed append and earlier
   pending appends in this transaction.
   Check every adjacent pair within and across batches and row groups.
   Require `previous < next`. Empty or metadata-only writes leave the last
   key unchanged. Compare native values; two nanoseconds can occupy the
   same microsecond in the pruning metadata.
2. For imported Parquet, verify the key columns or reuse a trusted proof
   tied to those exact logical rows and contract. `[1, 3, 2]` has plausible
   min/max statistics and violates the contract. An external sorted flag
   or footer alone cannot certify it.
3. Persist a proof for the verified prefix and its last nonempty row
   atomically with the data. Include contract version, schema identity,
   logical prefix identity, row count and exact first/last keys. Keep
   physical locations replaceable. Only apply a proof to the matching
   snapshot; include closed pending writes in same-transaction reads.
4. Cover batch and stream writers, `pond copy`, factory output, replay,
   import, restore and packing. Preserve logical order and multiplicity
   across repacking. Revalidate a changed mapping before using it. A
   rejected append must not advance a cursor, proof or committed sequence.

Reject invalid declarations at configuration time. On a strict append
violation return a typed error to the writer and fail the transaction
even if a caller ignores a failed writer shutdown. Report series, key,
prior and offending values, version and row position. For example:

```text
AppendOrderViolation /alerts/pressure.series: transaction_sequence must increase;
previous=418, incoming=418, pending version=25, row=0
```

Count violations, missing proofs, conservative reads, repairs and rows
reverified. Missing optional statistics keep candidates in the scan.
Legacy data without proof uses the ordinary plan. A stale disposable
index may be rebuilt from authoritative data with a diagnostic. Corrupt
required metadata, unreadable prior state and failed verification are
errors, never an empty series or a silently weakened contract.

## Make the proof useful

For `ORDER BY timestamp DESC, source_sequence DESC LIMIT 1` on the
matching strict key, find the last nonempty logical chunk first. Read
only the necessary final row group and columns. A filter can disqualify
the newest row; keep searching until the query is satisfied or the
remaining candidates are proven irrelevant. Return no row for an empty
series. Preserve the full logical schema, including fields absent from
the newest chunk.

The [TinyFS adapter](../../../crates/provider/src/query_foundation_adapter.rs)
already reads Parquet bounds. The [DataFusion provider](../../../crates/query-foundation/src/provider.rs)
can advertise compatible [chunk ordering](../../../crates/query-foundation/src/snapshot.rs)
but currently issues a HEAD for each selected object. Supply verified
ordering alongside row-group statistics and select the tail before those
requests. Ascending file order alone does not supply a descending scan.

The [ordinary provider](../../../crates/provider/src/table_creation.rs)
currently lists versions even for `LatestVersion`. Selecting a single
version after listing the history misses the cost goal. Check the physical
plan and actual reads; implement explicit selection before file discovery
if DataFusion cannot do it.

For unordered input, a trusted upper key can still exclude a chunk that
cannot beat the current winner. Keep ties unless the full tie rule is
proven. Require no chronological claim for this optimization. Preserve
the ordinary scan for unproven order, missing ranges and unsupported plans.

## First experiment: count the work

Start with a read-only inventory of producers: declared time column,
actual key, ties, reversals within and across appends, missing statistics,
and backfill policy. Include alert decisions, limiter usage, HydroVu,
materialized tables and copied Parquet. Distinguish physical table series
from raw logs and virtual query results. Report anomalies; do not rewrite
data or promote an observed pattern to a contract.

Use six independently changing series in one physical directory. Hold
the final rows fixed at 10, 100 and 1,000 versions. Include an untouched
old alarm and compare simultaneous changes with staggered changes.
Vary row count, version count and unrelated commit count independently.
Put unrelated writes first in the same partition, then in a different
one. Include a plain transaction control and separate cold open from
steady reads.

Target one batched lookup for the directory, then only the objects
needed for the six results. [TLogFS currently writes](../../../crates/tlogfs/src/persistence/commit.rs)
one object per changed node within `(pond_id, part_id)`, with Delta
statistics on node and version. Small payloads are inline in their own
oplog rows. The outer Delta scan sees those bytes as content; the inner
table's Parquet statistics become useful only after locating that content.
One partition and one commit do not imply one object read.
Compare a batched head lookup with a compact directory-level index before
changing layout. Preserve pruning for unrelated nodes.

Compare every result against a full scan and explicit sort. Count
versions enumerated, Delta queries and files examined, object HEADs,
footer and range reads, payload bytes and decoded rows. A warm strict
latest-row read must do work proportional to the requested series and
their tail row groups, independent of historical versions. Charge index
maintenance and cold recovery separately. A faster stopwatch alone does
not pass.

Exercise repeated timestamps, equal full keys, internal inversions,
overlap with pending data, precision loss, late repair boundaries,
rollback, restart, schema evolution, repacking and replica reads. Compare
ordered and ordinary plans on the same rows. Keep the existing late-log
and rollup cases passing. Decide the persistent format and any changes to
monitor storage only after this comparison.
