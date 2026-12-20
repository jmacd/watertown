# 0110 - Semantic instrumentation and agent-assisted observability

**Proposed** · First record: 2026-12-20 (UTC)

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
A SQL or OPL query could select the Sprintr events needed to maintain a
view. A z-page could show observed starts with no matching end yet, while
sampling completed spans by latency bucket. Deferring starts until close
forgoes that live view.

**Continuous recording proposal (2026-12-20).** Use the [DFE as an
embedded SDK](semantic-instrumentation-plan.md#continuous-recording-use-the-dfe-as-an-embedded-sdk).
Each worker builds OTAP locally and sends sealed batches to a separate
consumer. The existing internal telemetry log receiver takes individual
OTLP events; a native OTAP handoff remains proposed. Measure the existing
producer first so the comparison includes the cost of crossing the channel.

## Evidence at proposal time

- [Watertown's recording draft](https://github.com/jmacd/watertown/pull/245)
  adds opt-in OTAP Parquet capture and a [cold/append example](../../../scripts/record-rollup.sh).
  A local append produced 2,749 records in **4,376 Parquet files**. The
  [measurements](semantic-instrumentation-plan.md#what-we-know) describe the
  workload and file layout. They establish no production latency result.
- [jmacd/sprintr#3](https://github.com/jmacd/sprintr/pull/3) shipped an
  explorer for closed recordings. Watertown [pins that merge](https://github.com/jmacd/watertown/commit/722c131a1b9667b9ee015273f3bd79c9c89b74a3).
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

**Next evidence:** compare the direct OTAP statement path with recording off,
then account for sealing, delivery and the cost to the running application.
Record the revisions, workload, budgets, measurements and decision here.
Producer qualification, adoption in the DFE, Watershop collection, Selfmon
ingestion and independent agent evaluation all remain open. No rollout is
authorized by this proposal.

## Original documents

| Document | Earliest revision | Merged into main |
|---|---|---|
| [semantic-instrumentation-plan.md](semantic-instrumentation-plan.md) | 2026-12-20 · [`fa63ea8f`](https://github.com/jmacd/watertown/commit/fa63ea8f18d6a94c5cef1a320c2744dd8370f430) | Pending in [jmacd/watertown#245](https://github.com/jmacd/watertown/pull/245) |

Previous: [0109 Incremental pack maintenance](../0109-selfmon-incremental-packing/README.md) · [Planning history](../README.md#semantic-instrumentation)
