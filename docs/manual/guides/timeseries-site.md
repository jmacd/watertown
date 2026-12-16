---
title: A timeseries site
doc_id: guide:timeseries-site
---

# A timeseries site

This complete package installs the shared deterministic synthetic source,
exports its typed data, and renders a homepage plus a captured sensor route.
Prerequisites: Bash, `pond` on PATH, and matching sitegen vendor assets
(bundled in production images; `make vendor` for source builds).
No API or live sensor is contacted.

{{ source path="/testsuite/examples/timeseries-site/site.yaml" language="yaml" /}}

{{ source path="/testsuite/examples/timeseries-site/run.sh" language="bash" /}}

Run `bash testsuite/examples/timeseries-site/run.sh` from a checkout.
The [download package](/downloads/timeseries-site.tar) also includes the
shared `synthetic-timeseries` directory it references. Each invocation creates
a fresh output/pond; set `EXAMPLE_OUTPUT` to an absent directory to retain it.

Test `214` asserts the homepage and `temperature.html`, base-prefixed chart
assets/manifest, readable Parquet, four rows, and temperature sum `101.6`.
This is offline artifact/data coverage, not a headless browser interaction test.
Serve the generated directory under `/sensor-example/` using an HTTP server
to use the chart; do not open it as a `file://` document.

See [export](../reference/export.md), [configuration](../reference/sitegen/configuration.md),
and [browser behavior](../reference/sitegen/browser.md). Rebuilding regenerates
exports/pages; it does not watch sources, ingest live measurements, or publish.

## Choose the pipeline before the chart

These are deployment patterns, not additional steps in the offline example.

- **One station, many metrics.** A septic station's rotating OTLP log already
  describes one wide table. [Logfile ingestion](../reference/factories/logfile-ingest.md)
  preserves the bytes. Read them through [OpenTelemetry JSON](../reference/formats/oteljson.md),
  then [reduce](../reference/factories/temporal-reduce.md) the selected columns.
  Different sampling times leave nulls; SQL averages ignore nulls rather than
  treating missing readings as zero.
- **Several sites, several instruments.** For a harbor deployment, start with
  [HydroVu](../reference/factories/hydrovu.md) device series. [Join](../reference/factories/timeseries-join.md)
  instruments by time to compare measurements at one site. [Pivot](../reference/factories/timeseries-pivot.md)
  by measurement to compare temperature across sites. Reduce the views the
  site needs, then match their paths in the export configuration.

Sitegen reads the dynamic outputs during a build. There is no separate
reduction update job. If a dedicated site pond consumes the measurements,
[pull the imports](operations.md#backup-versus-import) before building.

## Preview with local data

For a self-contained site, restore its published backup into a fresh preview
directory. For a composite site, initialize a separate consumer with
`pond init --birthplace preview`, install its site configuration and attach
each producer under the path the site expects. For a single chart, a small
Parquet sample copied with `host+series` can replace a full import in a
scratch pond. Use a path matching the export pattern.

For example, if the preview pond has Git content at `/content`, an import
named `station` and a Sitegen node at `/system/etc/90-sitegen`:

```bash
export POND="$PREVIEW_POND"
pond run /content pull
pond pull station
pond run /system/etc/90-sitegen build ./preview-output
```

Pull only changed inputs on subsequent iterations. Git ingestion sees commits,
not uncommitted edits. Rebuild the site after changing its inputs. Serve the
output under the configured base URL; for `/`, use
`python3 -m http.server 8080 --bind 127.0.0.1 --directory ./preview-output`.
Changes to embedded JavaScript or CSS require rebuilding `pond` first.
Refresh the separate vendor bundles with `make vendor` if their inputs change.

## Diagnose a stale or empty chart

1. Inspect the latest observation in the producer. A successful site build
   says nothing about whether collection succeeded. If the consumer is behind,
   inspect the latest producer push and consumer pull.
2. Check `pond list '/reduced/**'` against the export pattern, adjusting the
   path for an imported source. Count directory levels and check captures
   against an actual resolution file. Use the [CLI troubleshooting table](../reference/cli/commands.md#troubleshooting-reads)
   for schema and display problems.
3. Check the rendered page's manifest, exported partitions and base URL.
   For an unknown shortcode, check the [registered names and arguments](../reference/sitegen/shortcodes.md#registered-interfaces).
   Publish a fresh completed directory rather than the partial output of a
   failed build.
