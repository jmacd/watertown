# Watertown in one example

Watertown is an **all-in-one file processing tool**. Its command, `pond`,
can work directly on local files or organize a recurring process in a
**pond**. A pond is a directory on the host. Inside it, Watertown provides
a transactional filesystem where paths name both files and computations.

Suppose a water station writes a rotating log. An operator wants to see the
latest pressure reading, compare this week with last week, and recover the
history if the collection machine fails. Those tasks use the same source
bytes, but they need different outputs and can run at different times.

## Follow a reading

1. **Collect the bytes.** A [logfile ingestion factory](../crates/provider/src/factory/logfile_ingest/documentation.md)
   tracks the active log and its rotations. It saves complete records and
   advances its position. Keep the original archive independently recoverable.
2. **Read a table.** A [format provider](../crates/provider/src/format/oteljson/documentation.md)
   interprets the stored log as timestamped rows. For example, a valid OTLP
   message with no measurement is still in the archive but contributes no
   reading. A SQL query can select just the pressure column.
3. **Name a computation.** A factory is a configured operation installed at
   a path. An executable factory runs a job; a dynamic factory can expose a
   table or directory when read. A reduction can supply hourly averages
   without replacing the original readings.
4. **Report and publish.** A monitor can evaluate the committed data and
   write a small status report. A site build reads selected series, exports
   Parquet and renders static pages. A new report need not wait for a chart
   rebuild. Its evaluation time is distinct from the last sample time.
5. **Recover.** A backup publishes pond content and history to another
   location. A site pond can import the producer's snapshot read-only.
   A chart export alone cannot restore the pond or its factory definitions.

## Follow a cost

Now ask what the station spent on electricity per 1,000 gallons pumped.
The meter and the accounting journal describe the same operation in
different units. The [hledger format provider](../crates/provider/src/format/hledger/documentation.md)
reads postings just as the telemetry provider reads measurements. A SQL
view can bring the two monthly totals together. Sitegen only needs the
approved result, not the bank records behind it.

The [worked example](manual/guides/timeseries-site.md#electricity-cost-per-1000-gallons)
shows why the order of those calculations matters. For a runnable example without a sensor or
cloud account, [query a CSV and create a synthetic series](manual/guides/timeseries.md),
then [build a site](manual/guides/timeseries-site.md).

## Which result can I rely on?

| Question | Look at |
|---|---|
| What arrived? | The source archive and committed file versions. |
| What does a check say now? | Its observation window and evaluation time, separately from the scheduled job's exit status. |
| What can a visitor see? | The published pages and the data those pages load. |
| What can I restore? | The verified backup or capsule and the result of a recovery rehearsal. |

A successful local commit can be followed by a failed monitor or backup.
[Inspect the transaction and publication separately](manual/guides/operations.md#if-a-job-fails)
before retrying. A mirror restore keeps the source identity; a
[capsule import](manual/guides/capsule-recovery.md) creates a new one.

## Where to look next

- [Shared concepts](manual/reference/concepts.md) explains host and pond
  paths, factory execution, credentials and time windows.
- [Architecture for developers](manual/guides/architecture.md) follows the
  Rust crates from TinyFS and Delta Lake storage through Arrow and DataFusion
  queries to publication. Use it to find the owner of a behavior.
- [Planning history](planning/README.md) explains how Duckpond became
  Watertown, which designs shipped and which were replaced.
- [Documentation guide](README.md) maps the manual to the files you edit.
