# 0112 - Ordered appends and latest-row reads

**Partial** · First record: 2026-12-27 (UTC)

Can Watertown read the last observation from each of six independently
updated table series without visiting their histories? When does that
also answer "which observation has the greatest timestamp?"

## Starting point and outcome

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

**Current direction:** [index version ranges and order at read time](#incremental-range-index).
The prototype runs only in query-foundation tests. The strict writer
contract, persistent index and production read path remain proposals.
Existing ponds keep their current semantics.

**2026-12-28 UTC.** [Series metadata and instrument deployment windows](metadata-and-deployment-windows.md)
develops the distinction between facts about an append, obligations of
future writers and an operator's choice of site readings. It follows
[0014](../0014-typed-metadata/README.md), the removal of
[0030](../0030-temporal-overrides/README.md) and the [HydroVu archive](../0057-hydrovu-archive/README.md).
[Case 105](../../../testsuite/tests/105-instrument-deployment.sh)
[passed in CI](https://github.com/jmacd/watertown/actions/runs/52205459570/job/161436813593)
with today's inclusive joins. Exclusive handoffs and contract inheritance
remain proposals.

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

The [test-only index](../../../crates/query-foundation/src/statistics/range_index.rs)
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

### Next storage experiment

The prototype starts with descriptors in memory. Rebuilding them on
every open would pay the cost we want to remove. Persist or reuse the
roots for an exact verified logical prefix, extend only from the new
suffix and overlay pending writes without publishing them on abort.
Never reuse a prefix across replacement, removal or a change of time
axis without proving agreement. Treat a physical repack separately
from a logical change.

Run the [six-file comparison](ordered-appends-plan.md#first-experiment-count-the-work)
on a reopened pond. Count the work of locating the roots as well as
descending them. Compare a direct last-key lookup for proven strict
series with range search for disordered data. Keep the result of an
explicit full sort as the oracle and measure index maintenance separately.

## Original documents

| Document | First record (UTC) | Merged into main |
|---|---|---|
| [Ordered appends and latest-row reads](ordered-appends-plan.md) | 2026-12-27 | Pending |
| [Series metadata and instrument deployment windows](metadata-and-deployment-windows.md) | 2026-12-28 | Pending |

Related: [0048 Repeated record queries](../0048-repeated-record-queries/README.md) · [0094 Rollup storage](../0094-rollup-storage/README.md) · [0097 Logical series identity](../0097-logical-series/README.md) · [0103 Typed incremental queries](../0103-typed-queries/README.md) · [0108 Water monitoring](../0108-five-minute-water-monitoring/README.md)

Previous: [0111 Steward pre-commit hooks](../0111-pre-commit-hooks/README.md) · [Planning history](../README.md#ordered-appends-and-latest-row-reads) · Next: none yet
