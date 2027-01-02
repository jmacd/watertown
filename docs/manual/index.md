---
title: Watertown manual
---

# Watertown development manual

Watertown is an **all-in-one file processing tool**. Use `pond` to
[query a local file](guides/timeseries.md#query-a-host-file) or
[name a process in a pond](reference/concepts.md#factory-paths-and-execution)
so other processes can use its output.

For example, meter readings tell you how much water moved. Journal postings
tell you what the electricity cost. [One report can use both](guides/timeseries-site.md#electricity-cost-per-1000-gallons).

This is the **current development manual**, not a
versioned stable-release contract. Public interfaces have compiled reference
coverage, but cloud/API workflows and full browser interactions are not all
end-to-end verified.

## Start here

**Designing a report?** Start with [how to choose the pipeline](guides/timeseries-site.md#choose-the-pipeline-before-the-chart)
and [where to extend Watertown](guides/architecture.md#before-extending-the-platform).
The same tools work with [CSV readings](reference/formats/csv.md),
[OpenTelemetry logs](reference/formats/oteljson.md), and
[hledger postings](reference/formats/hledger.md).

[Create and query a timeseries](guides/timeseries.md) with a deterministic,
offline example. Learn the exact interfaces in the
[synthetic-timeseries factory](reference/factories/synthetic-timeseries.md) and
[CSV format](reference/formats/csv.md) references.

Build a [timeseries site](guides/timeseries-site.md), publish a
[blog/RSS feed](guides/blog.md), or practice [backup/recovery](guides/operations.md).
These packages create fresh workspaces and assert results in numbered tests.

For an existing pond, [diagnose a failed job](guides/operations.md#if-a-job-fails),
check [retention and memory settings](reference/settings.md), or follow the
[capsule recovery runbook](guides/capsule-recovery.md) for a new identity.

## Reference

[CLI commands](reference/cli/commands.md) and [global options](reference/cli/global-options.md)
come from the production Clap definitions. Read [shared concepts](reference/concepts.md)
before combining URLs, credentials, imports, and temporal operations.
[Export](reference/export.md) is not replication.
[Factory transforms](reference/factories/timeseries.md),
[ingestion](reference/factories/ingestion.md), [storage](reference/factories/storage.md),
and [format providers](reference/formats/providers.md) state their prerequisites
and evidence boundaries.

## Site generation

Choose between [build-time tables and charts](reference/sitegen/shortcodes.md#build-time-tables-and-charts)
and [interactive browser charts](reference/sitegen/browser.md). The [configuration reference](reference/sitegen/configuration.md)
covers YAML, routes, reports, feeds, and nested settings. The manual itself is a
host-mode sitegen build: no pond, live services, external fonts, or
visualization downloads are needed.

## Contributing

Begin with [architecture for developers](guides/architecture.md): storage
authority, directory locality, query/cache services, transaction boundaries,
and how to extend the platform without duplicating its infrastructure.
Follow one append through local reads, writes and replication in
[incremental storage architecture](guides/incremental-storage.md).

See the [authoring workflow](https://github.com/jmacd/watertown/blob/main/docs/README.md)
and [documentation inventory](https://github.com/jmacd/watertown/blob/main/docs/documentation-inventory.json).
The build combines manual pages with component references from the crates.
[Planning history](https://github.com/jmacd/watertown/tree/main/docs/planning)
and generated fragments are not standalone manual pages.

[Download compiled metadata](/docs/manual/_generated/inventory.json).
The footer records the renderer/documentation version and publication source
revision; local previews are explicitly labeled `working-tree`.
