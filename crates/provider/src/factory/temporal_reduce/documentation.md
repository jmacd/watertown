---
title: Temporal reduction directory
doc_id: factory:temporal-reduce
---

# Temporal reduction directory

## Overview

`temporal-reduce` creates a dynamic directory containing one reduced series per configured resolution and output pattern.

## Example configuration

{{ source path="default.yaml" language="yaml" /}}

Use `columns: [temperature]` to restrict the aggregation and, for example,
`output_aliases: {temperature.avg: temperature}` to rename its output.
Omitted or null cache settings resolve to the explicit defaults shown above.

## Use and behavior

Install with `pond mknod temporal-reduce /derived/reduced --config-path reduce.yaml`, then list and query its children. Buckets are aligned time windows; a sample on the next boundary belongs to that next bucket. Reduction is aggregation, not interpolation.

Incremental caches use source versions and event-time metadata. Missing bounds can force full-history invalidation. Late backfill unseals and recomputes affected segments rather than silently dropping data.

### Sealing policy

Older eligible buckets move from the recomputed hot file into reusable segment
files when the byte target is reached or one day of sealable backlog has
accumulated. The byte target defaults to 1 MiB. The backlog is measured up to
the lateness-adjusted watermark, so it is additional to the recent
`allowed_lateness` window, not a replacement for it.

With the default one-day lateness, regularly updated sparse series generally
keep roughly one to two days hot, subject to bucket granularity and build
cadence. This limits excess event-time duration, not absolute input work.
Segment compaction still controls file count.

Changing this policy does not invalidate existing caches. A changed build may
need to process an older oversized hot window once before advancing its sealed
frontier. No source history is deleted, and late corrections remain supported.

For format-backed inputs such as `csv://` and `jsonlogs://`, replacement files
(`FilePhysicalVersion`) contribute only their current content. Replacing a file
invalidates its previous aggregates; stored revisions are not extra observations.
Append-only file series continue to contribute all live chunks.

For rotating `oteljson` inputs, a replacement file containing only verified
zero-point batches cannot supply metric names. When the same output partition
also matches an archive with readings, schema discovery uses that archive
until the active file has a metric-bearing version. If all matches are
verified empty, an ungrouped reduction with explicit metric columns returns
the same typed empty result as it does before the first file arrives.
For example, with `in_pattern: oteljson:///logs/*/*.json` and
`out_pattern: $0`, each site's files supply only that site's rollup. An
empty-only rotation leaves its cached buckets unchanged.

### Grouping dimensions

Set `group_by: [site_id, page_uri]` to produce one row per time bucket and
distinct combination of those source columns. Keys retain their names and
types, including null values; null keys group together as in SQL. With an
empty or omitted `group_by`, existing time-only reduction is unchanged.

Grouping columns are exact names, not patterns or SQL expressions. They are
carried through shared cached partials, coarser resolutions, and late-data
recomputation. Changing the grouping selects a separate cache identity.
Default aggregation-column discovery excludes the grouping keys.

The input table schema must contain the keys. Missing keys are errors, not an
implicit null group; an unmatched source cannot supply their types. Keys must
be unique and cannot conflict with the timestamp or aggregate outputs.
`time_bucket` and names beginning `__p_` are reserved internal names.

For daily event counts, combine `group_by` with `resolutions: [1d]`,
`aggregations: [{type: count, columns: ["*"]}]`, and
`output_aliases: {timestamp.count: views}`. Group cardinality determines the
number of aggregate rows; grouping does not impose a cardinality limit.

<!-- docs:reference factory:temporal-reduce -->
<!-- docs:end-reference -->
