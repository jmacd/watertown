<img src="logo/watertown-banner.svg" alt="Watertown" width="640">

[![OpenSSF Scorecard](https://api.scorecard.dev/projects/github.com/jmacd/watertown/badge)](https://scorecard.dev/viewer/?uri=github.com/jmacd/watertown)
[![SLSA 3](https://slsa.dev/images/gh-badge-level3.svg)](https://slsa.dev)

Watertown is an **all-in-one file processing tool** for people who build
and run their own systems. Use one command-line program, `pond`, to collect
files, query them with SQL, run your own programs, and publish reports and
websites.

Start with files on your computer. When a one-off task becomes a routine,
give it a path in a **pond**. A pond is a transactional filesystem where a
path can name a stored file or a computation. A report can read the result
of a query the same way it reads a file, without a script to keep an
intermediate copy up to date.

## Try it on a CSV file

Build from a checkout with the Rust toolchain, then run the complete
[CSV example](testsuite/examples/csv-query/run.sh):

```bash
make build
export PATH="$PWD/target/debug:$PATH"
bash testsuite/examples/csv-query/run.sh
```

The script queries three readings, prints the two with temperatures at or
above 25, and calculates the mean humidity (`45`). It writes the results to
a fresh directory and prints its path. No pond, server, or credentials are
needed.

See [build/package instructions](docs/README.md#obtaining-a-compatible-binary)
and [releases](https://github.com/jmacd/watertown/releases).

## What can you build?

- **A benchmark report.** Read CSV results from successive builds, compare
  timings by revision, and chart the changes.
- **A field notebook.** Combine instrument logs with observations in Markdown
  and publish a page for each station.
- **A cost analysis.** Join meter readings with accounting entries to find
  [what it costs to pump 1,000 gallons](docs/manual/guides/timeseries-site.md#electricity-cost-per-1000-gallons).

In each case, a **format provider** reads files as typed rows. A **factory**
defines a reusable operation at a path, such as a SQL query that runs when
you read its result. **Sitegen** turns selected results and Markdown into a
static site. On Linux, the [exec factory](crates/exec-factory/src/factory/documentation.md)
can run an existing program in a sandbox and commit its declared outputs
together.

Watertown is written in Rust and uses Apache DataFusion for SQL and Delta
Lake for transactional storage. The [architecture guide](docs/manual/guides/architecture.md#before-extending-the-platform)
explains how to compose these tools and where to extend them.

## Guides and reference

The [development manual](https://jmacd.github.io/watertown/) describes the
current interfaces and their verification limits, not a stable-release
compatibility promise. Keep original data independently recoverable.

| Task | Tested entry point / reference |
|---|---|
| Create and query timeseries | [Guide](docs/manual/guides/timeseries.md) |
| Export typed data | [Export semantics](docs/manual/reference/export.md) |
| Build a timeseries site | [Complete package and guide](docs/manual/guides/timeseries-site.md) |
| Publish a blog/RSS feed | [Host-mode guide](docs/manual/guides/blog.md) |
| Back up, restore, and maintain ponds | [Operations guide](docs/manual/guides/operations.md) |
| Find flags and configuration fields | [CLI](docs/manual/reference/cli/commands.md), [sitegen](docs/manual/reference/sitegen/configuration.md), [shared concepts](docs/manual/reference/concepts.md) |

The manual is built by `pond` itself. [Authoring instructions](docs/README.md)
explain cached-binary previews, schema-derived reference, executable fixtures,
and production-image GitHub Pages publishing.

## Who is building Watertown?

Watertown grew out of the work of running the [Caspar Water System](https://casparwater.us).
Its owner-operator is also the developer. The same person who needs to
understand a change in water use builds the tools to investigate it.

The author is [Joshua MacDonald](https://github.com/jmacd), an
open-source lead and software engineer at Microsoft, working in
telemetry systems. Joshua is a member of the OpenTelemetry technical
committee and co-founder of the OpenTelemetry-Arrow project, which is
bringing a high-performance telemetry pipeline in Rust to
OpenTelemetry.

## Who is using Watertown?

Caspar Water uses Watertown for telemetry, monitoring, its public
portal, and more.

The [Noyo Center for Marine Sciences](https://www.noyocenter.org/) in
Fort Bragg, CA was Watertown's first user, where Watertown gathers water
quality data for its public portal.

![Caspar Duck Pond](./caspar_watertown.jpg)

## Integration Tests

Tests live in `testsuite/tests/` as numbered shell scripts.  Each test
runs in a fresh Docker container with the `pond` binary:

```bash
make test-image                     # Build the test Docker image
make integration                    # Run all tests (skips browser tests)
make integration-all                # Run all tests including browser

# Run a single test
cd testsuite && ./run-test.sh 201

# Run interactively (explore in container)
cd testsuite && ./run-test.sh --interactive
```

## License

Apache-2.0 — see [LICENSES/](LICENSES/) for details.
