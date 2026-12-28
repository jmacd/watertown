# Series metadata and instrument deployment windows

**2026-12-28 UTC · Design proposal for [0112](README.md).** An instrument
can send a perfectly ordered reading from the workbench. It belongs in
the instrument archive. It tells us nothing about the water at the site.

## Three questions, three owners

| Question | Authority | What can change it? |
|---|---|---|
| What did this append contain? | The validated rows and their logical attributes | A different append |
| What must every append to this series satisfy? | A typed contract accepted by the storage writer | An explicit change of series identity |
| Which readings represent this site? | The operator's versioned view of instrument deployments | A change to the view recipe |

The first two support pruning. The third defines the answer. A correction
to a deployment date must work even when no instrument data has changed.

## What survived the original overrides

[0014](../0014-typed-metadata/README.md) consolidated node metadata.
[0030](../0030-temporal-overrides/README.md) added manual time limits,
including a metadata-only version to change the effective range of a
file. [jmacd/watertown#126](https://github.com/jmacd/watertown/pull/126)
removed the commands and scan wrapper. Units disagreed, one-sided limits
could disappear, and a glob could see different rows from a direct read.
[jmacd/watertown#127](https://github.com/jmacd/watertown/pull/127) retained
the distinct job of recording and replicating actual event-time ranges.

There is useful infrastructure here:

- TinyFS [LogicalAttributes](../../../crates/tinyfs/src/version_metadata.rs)
  checks a canonical JSON object. Timestamp column and unit, OTLP point
  validation and [materialization progress](../../../crates/provider/src/query_foundation_adapter.rs)
  already have typed producers. Absence and an empty object are distinct.
- The [writer](../../../crates/tinyfs/src/file.rs) accepts a complete
  object for a version. [TLogFS](../../../crates/tlogfs/src/persistence.rs)
  can replace attributes on a pending write and recompute its logical
  identity. This is not a patch API for committed files.
- A [nonempty append](../../../crates/tlogfs/src/series_identity.rs)
  contributes a logical leaf. The [Steward fold](../../../crates/steward/src/content_tree/series.rs)
  takes the latest leaf's attributes for the series manifest. An empty
  write creates no leaf. A promise made only on the first leaf could
  disappear on the next append.

## Reuse the encoding, specify inheritance

Use `LogicalAttributes` for checked, portable facts about individual
appends. Give the series one authoritative declaration. Do **not** copy
all the preceding attributes onto a new version: yesterday's OTLP column
list, time range or materialization progress would describe today's data.

For the first strict `table:series` prototype:

1. Resolve the [declared key](ordered-appends-plan.md#declare-two-independent-properties)
   to exact fields, types and comparison rules at creation. Keep that
   declaration with the logical series, including before the first row.
   Prototype a required, versioned field in the [series manifest](../../../crates/sync-store/src/content/series_manifest.rs).
   An ordinary optional JSON key alone cannot keep an old writer from
   ignoring the declaration. Prove the compatibility gate at every write
   entry point before choosing a persistent format.
2. On every append the writer obtains the effective contract from the
   prior snapshot plus pending changes. Omission by the caller inherits
   the contract; restating it must agree exactly. Reject a conflict, a
   clear request or an unsupported required version. Existing undeclared
   series stay undeclared. Start a new target or verify the complete
   history explicitly before adoption.
3. Verify the rows using the [same comparison](ordered-appends-plan.md#verify-once-at-the-write-boundary)
   for batch, stream and copy. Reserve a typed namespace in the new
   leaf's attributes for the contract identifier and exact first and last
   keys. Derive these from the verified rows. Neither a caller-supplied
   flag nor `set_extended_attributes` may manufacture or remove evidence.
   Preserve unrelated attributes supplied for **this** version. Keep
   existing leaf counts, schema fingerprints and temporal ranges in their
   current fields.
4. Commit the data, evidence and new series head together. An empty
   append cannot install or clear a contract, or advance the last key.
   Keep physical file paths and row-group locations in a rebuildable
   lookup keyed by the committed series identity. Repacking can change
   those locations without changing the contract.

For example, a monitor declares `transaction_sequence` as its strict key.
An append containing decision 418 records first and last key 418. The
next writer supplies no attributes and writes 419. The contract persists,
the new key evidence is 419, and the evaluation timestamps may be equal.
Another 419 fails the write. A conflicting declaration must fail even
before there are rows to compare.

Native writes generate evidence. [Replica application](../../../crates/steward/src/content_pull/apply/table_series.rs)
must reproduce the source's exact attributes and verify their agreement
with the rows, not regenerate evidence using local transaction numbers.
Check full and incremental folds, pack and capsule round trips, and a
failed append followed by reopen. Unsupported backends must reject strict
writes explicitly. A legacy reader may scan without a proof only when it
can still interpret the data correctly.

## Select deployments at the view

[Noyo's configuration](https://github.com/jmacd/caspar.water/blob/f9a8b24af4dcda91ebc2b9c8bb5c9a321ba2e001/config/noyo.yaml#L168-L299)
maps device histories to sites. Both live and [archived](../0057-hydrovu-archive/README.md)
readings participate. At the October 2025 handoff, B-Dock ends and Field
Station begins at `2025-10-16T21:00:00Z`. Today
[`timeseries-join`](../../../crates/provider/src/factory/timeseries_join/mod.rs)
includes both endpoints. A sample exactly there qualifies for both views.
Within a single scope, the join preserves all qualifying rows. This is a
boundary case, not evidence that a duplicate was actually recorded.

Keep existing `range.begin` and `range.end` inclusive. For new deployment
recipes propose `range.before` as an exclusive upper limit. The two upper
limits are mutually exclusive. For a probe removed at 10:00, brought back
at 10:30 and removed again at 11:00, the proposed input list is:

```yaml
inputs:
  - pattern: "series:///devices/probe-*.series"
    scope: Probe
    range: { before: "2026-01-01T10:00:00Z" }
  - pattern: "series:///devices/probe-*.series"
    scope: Probe
    range: { begin: "2026-01-01T10:30:00Z", before: "2026-01-01T11:00:00Z" }
```

This is proposed syntax. Interpret each interval as `begin <= t < before`
in **observation time**, even for a delayed upload. Missing endpoints are
open. Reject an empty or reversed interval and endpoints the source time
type cannot represent exactly. Never subtract a guessed millisecond from
a handoff. Two adjoining half-open intervals give the boundary row to the
later deployment. A gap deliberately gives it to neither. Explicitly
overlapping inputs still follow the join's overlap policy.

Apply one exact predicate per input after time-column normalization and
before combining scopes. For a trusted inclusive chunk range `[lo, hi]`,
skip it only if `hi < begin` or `lo >= before`. Missing statistics retain
the chunk. The newest raw row can be a bench reading; a latest-row query
must continue to the newest **eligible** row. A sorted input does not
establish a unique order for a joined view.

The join recipe already participates in [query lineage](../../../crates/provider/src/factory/timeseries_join/mod.rs).
Include endpoint semantics in that identity. Editing a deployment window
must invalidate affected derived results even with unchanged source bytes.
If the affected interval cannot be proved, verify the whole derived result.
Keep raw observations and their metadata unchanged. Whether an intentional
outage should silence a stale-data alarm is a separate monitoring decision.

## Development sequence

1. **Characterize current behavior.** [Case 105](../../../testsuite/tests/105-instrument-deployment.sh)
   exercises a millisecond probe across archive and live inputs. Check
   the raw rows, the deployed view, the last eligible reading and the
   two copies at a shared inclusive endpoint. Keep this compatibility
   case when an exclusive endpoint is introduced.
2. **Inspect before enforcing.** Extend the read-only inventory in
   [0112](ordered-appends-plan.md#first-experiment-count-the-work) to
   show declared versus observed order, leaf evidence and its origin,
   the effective series contract and the separate view predicate. Report
   missing metadata and contradictions. Never repair on inspection.
3. **Prototype the strict writer on disposable series.** Exercise the
   inheritance and rollback cases above, including an attempted bypass
   through an untyped writer. Compare the last-row plan with full replay
   and count reads before committing to a storage format.
4. **Qualify exclusive ranges separately.** Test both sides of a handoff,
   open ends, gaps, fractional timestamps, offsets and late arrivals.
   Compare direct, globbed, archived and replicated inputs. Change only
   the recipe and compare warm and cold results. Review site assignments
   with the operator before migrating any configuration.
