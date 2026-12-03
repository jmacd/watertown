---
title: OpenTelemetry JSON
doc_id: format:oteljson
---

# OpenTelemetry JSON

`oteljson` turns newline-delimited OTLP metrics into a wide queryable table.
It reads gauge points, not arbitrary JSON, OTLP logs, or traces.

## URL example

```bash
# Replace the example host path with an OTLP metrics JSON Lines file.
# No provider-specific options are required or supported.
pond cat 'host+oteljson:///tmp/metrics.jsonl' --format=table
```

For pond input use `oteljson:///metrics.jsonl`. For compressed input, select
the decoder explicitly, for example `host+oteljson+gzip:///tmp/metrics.jsonl.gz`.
Quote URLs; see the [shared URL rules](../concepts.md) for roots and layering.

## Full reference

Each line must be an OTLP `ExportMetricsServiceRequest`. Only gauge points
are extracted; attributes and other metric kinds are not retained. Output is
`timestamp` (nanoseconds, no Arrow timezone) plus nullable Float64 metric-name
columns. Points sharing a timestamp in **one file** form a wide row, even across
appended versions. Each metric keeps its last observed value in file order.
Different files matched by a glob contribute separate rows at the same timestamp.
Cached reads and temporal reductions use these same rules.

There is no typed provider-specific option object or YAML configuration.
Provider query options are ignored. Supported reader layers are `+gzip`,
`+zstd`, and `+bzip2`; filename extensions do not select a decoder.

## Behavior and limitations

The implementation buffers observations and schema before emitting a batch.
For pond versions that `logfile-ingest` verified contain zero metric points,
the OTLP cache needs no Parquet file. If all selected versions have that
marker, the result has zero rows and the usual nanosecond `timestamp` column.
The raw bytes and other format views, such as `jsonlogs`, are unchanged.
Corrupt lines are skipped with a warning; a completed query does not certify
that every source record was accepted. Unit tests cover parser cases, but the
example above is usage guidance, not a runnable documentation fixture.
