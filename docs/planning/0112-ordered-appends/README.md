# 0112 - Ordered appends and latest-row reads

**Proposed** · First record: 2026-12-27 (UTC)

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

This effort proposes a series-level contract and an experiment, starting
with a declared, verified append key. Existing ponds keep their current
semantics. No new order declaration, read optimization, physical layout
or deployment has shipped.

**2026-12-28 UTC.** [Series metadata and instrument deployment windows](metadata-and-deployment-windows.md)
develops the distinction between facts about an append, obligations of
future writers and an operator's choice of site readings. It follows
[0014](../0014-typed-metadata/README.md), the removal of
[0030](../0030-temporal-overrides/README.md) and the [HydroVu archive](../0057-hydrovu-archive/README.md).
[Case 105](../../../testsuite/tests/105-instrument-deployment.sh) records
the compatibility expectations for today's inclusive joins. Exclusive
handoffs and contract inheritance remain proposals.

## Original documents

| Document | First record (UTC) | Merged into main |
|---|---|---|
| [Ordered appends and latest-row reads](ordered-appends-plan.md) | 2026-12-27 | Pending |
| [Series metadata and instrument deployment windows](metadata-and-deployment-windows.md) | 2026-12-28 | Pending |

Related: [0048 Repeated record queries](../0048-repeated-record-queries/README.md) · [0094 Rollup storage](../0094-rollup-storage/README.md) · [0097 Logical series identity](../0097-logical-series/README.md) · [0103 Typed incremental queries](../0103-typed-queries/README.md) · [0108 Water monitoring](../0108-five-minute-water-monitoring/README.md)

Previous: [0111 Steward pre-commit hooks](../0111-pre-commit-hooks/README.md) · [Planning history](../README.md#ordered-appends-and-latest-row-reads) · Next: none yet
