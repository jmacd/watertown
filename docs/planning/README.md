# Watertown planning history

Read the history of Watertown, originally DuckPond, in the order the work first appeared. Each numbered folder introduces an effort, explains what shipped or changed direction, and links to the original documents and related efforts. For instructions on using Watertown today, see the [manual](../manual/index.md).

**Find a document:** [Look up its old path](inventory.md) or [find the seven current references](#current-references).

| Period | What changed |
|---|---|
| [June and July 2025](#the-delta-rewrite) | The filesystem acquired a persistent backend and typed series. |
| [July to October 2025](#queries-and-transactions) | Queries began to compose and Steward took responsibility for transactions. |
| [October to December 2025](#pipelines-and-replication) | Factories ran after commit and ponds acquired backups. |
| [January to April 2026](#from-experiments-to-sites) | Instrument data, logs and several ponds came together in static sites. |
| [May to July 2026](#the-remote-rewrite) | Transfer costs and Selfmon measurements drove changes to replication and caching. |
| [August to November 2026](#cost-recovery-and-operations) | The project added budgets, portable recovery, monitoring, a manual and analytics. |
| [December 2026](#december-cleanup-and-a-new-proposal) | An ingest failure prompted a broader cleanup. Separate efforts addressed alert evidence, [Selfmon maintenance costs](#revisiting-selfmon), [the cost of recording diagnostic evidence](#semantic-instrumentation), [pre-commit hooks](#pre-commit-hooks) and [ordered appends](#ordered-appends-and-latest-row-reads). |

## Reading the dates and outcomes

The [original inventory](https://github.com/jmacd/watertown/blob/7c9ba7b1/docs/planning/inventory.md) covered 214 Markdown files at [revision `ad2a76ae`](https://github.com/jmacd/watertown/tree/ad2a76ae). Of these, 207 form the first 108 entries below. The other seven were reviewed as current references. The [HydroVu shell script](0057-hydrovu-archive/README.md) accompanies the archive and resume work.

The tables use the earliest **surviving source** in each group, not an inferred project start. For the HydroVu archive, the surviving script predates the later resume note. A plan, a prototype and a deployment can have three different dates. Read the evidence entry for that order. Work overlapped; same-day rows do not imply precedence.

The source dates come from Git author timestamps in UTC, following renames back through `docs/`, `crates/docs/`, `memory-bank/` and earlier locations, then looking inside the original PR heads. The landing date is the first integration on the mainline, not the later archive move. For example, [jmacd/watertown#10](https://github.com/jmacd/watertown/pull/10) brought 62 memory-bank files onto main together. The original commits separate weeks of work. Document headings, file timestamps and PR titles alone are unreliable.

Some entries need more care than a rename search. The [dynamic file](0020-dynamic-files/README.md) and [table provider](0018-table-providers/README.md) plans changed substantially while moving to `crates/docs/`, so Git reported new files. Both existed in `memory-bank/` in the preceding PR. Conversely, the [old operator guide](0072-operator-interface/README.md) really is a copy: the inventory dates its preservation separately from the guide it copied.

**Implemented** means there is evidence for the core capability, not every sentence in a plan or proof of deployment. **Partial** identifies a narrower implementation or an unverified part. **Proposed** means no matching delivery was established at the baseline. **Superseded** and **reverted** distinguish replacement from explicit withdrawal. **Record** marks a review, investigation or snapshot rather than a feature promise. The notes call out explicit deferrals and later changes.

## The Delta rewrite

The [first commit](https://github.com/jmacd/watertown/commit/dd7c2fdf) was in April 2024. The original program could already [reduce a collection](https://github.com/jmacd/watertown/commit/5b45cb64) before [TinyFS split out](https://github.com/jmacd/watertown/commit/88eb16e5) in May 2025. The surviving briefs start with the rewrite: first make a directory survive reopening, then let the same bytes be a file, a table and a time series.

| No. | First record | Effort | Outcome |
|---|---|---|---|
| 0001 | 2025-06-05 | [The rewrite brief](0001-rewrite-brief/README.md) | Partial |
| 0002 | 2025-06-09 | [TinyLogFS and persistent directory entries](0002-tinylogfs-persistence/README.md) | Implemented, later revised |
| 0003 | 2025-06-18 | [TinyFS layers and virtual directories](0003-tinyfs-layers/README.md) | Implemented |
| 0004 | 2025-06-22 | [June architecture cleanup](0004-cleanup-jun-2025/README.md) | Implemented |
| 0005 | 2025-06-25 | [Reusing Delta table state](0005-delta-table-reuse/README.md) | Superseded |
| 0006 | 2025-06-27 | [The first CLI cleanup](0006-cli-cleanup/README.md) | Implemented, later revised |
| 0007 | 2025-06-29 | [Extracting TinyLogFS from OpLog](0007-tinylogfs-extraction/README.md) | Superseded |
| 0008 | 2025-07-03 | [Root paths and glob traversal](0008-glob-traversal/README.md) | Implemented |
| 0009 | 2025-07-05 | [Allocating transaction numbers](0009-transaction-allocation/README.md) | Superseded |
| 0010 | 2025-07-08 | [Node identity and directory placement](0010-node-identity/README.md) | Implemented |
| 0011 | 2025-07-13 | [Arrow batches and streaming Parquet](0011-arrow-parquet/README.md) | Partial |
| 0012 | 2025-07-17 | [Consolidating OpLog and TLogFS](0012-oplog-tlogfs-merge/README.md) | Implemented |
| 0013 | 2025-07-18 | [External large files](0013-external-large-files/README.md) | Implemented, later revised |
| 0014 | 2025-07-19 | [Typed node metadata](0014-typed-metadata/README.md) | Partial |
| 0015 | 2025-07-21 | [July readiness snapshot](0015-readiness-jul-2025/README.md) | Record |
| 0016 | 2025-07-21 | [Series tables and the first DataFusion readers](0016-series-and-tables/README.md) | Implemented, later revised |
| 0017 | 2025-07-22 | [July streaming cleanup](0017-streaming-cleanup/README.md) | Implemented |
| 0018 | 2025-07-25 | [Consolidating table providers](0018-table-providers/README.md) | Implemented |
| 0019 | 2025-07-26 | [July duplication cleanup](0019-duplication-cleanup/README.md) | Partial |
| 0020 | 2025-07-26 | [Dynamic files](0020-dynamic-files/README.md) | Implemented |

## Queries and transactions

The separation between the filesystem and its backends kept breaking down in concrete operations: copy, query, derive another file and read it back. The response was to give transactions a single owner and to let the query layer ask a file for a table instead of assuming each file had the same storage.

| No. | First record | Effort | Outcome |
|---|---|---|---|
| 0021 | 2025-07-30 | [The two storage paths](0021-storage-paths/README.md) | Partial |
| 0022 | 2025-08-03 | [Streaming copy and the writer contract](0022-streaming-copy/README.md) | Implemented |
| 0023 | 2025-08-06 | [HydroVu collection and the long-run experiment](0023-hydrovu-collection/README.md) | Partial |
| 0024 | 2025-08-07 | [The fallback audit](0024-fallback-audit/README.md) | Partial |
| 0025 | 2025-08-07 | [Steward and the transaction guard](0025-transaction-guard/README.md) | Implemented |
| 0026 | 2025-08-30 | [Duplication review and guidance](0026-duplication-review/README.md) | Partial |
| 0027 | 2025-09-02 | [SQL-derived tables and series](0027-sql-derived/README.md) | Implemented |
| 0028 | 2025-09-03 | [Inspecting transactions with show](0028-show-transactions/README.md) | Partial |
| 0029 | 2025-09-05 | [File and table duality](0029-file-table-duality/README.md) | Implemented, later revised |
| 0030 | 2025-09-07 | [Time overlap detection and manual bounds](0030-temporal-overrides/README.md) | Superseded |
| 0031 | 2025-09-12 | [September development and debugging notes](0031-development-notes-sep-2025/README.md) | Record |
| 0032 | 2025-09-14 | [Partition-aware metadata lookup](0032-partition-pruning/README.md) | Implemented, later revised |
| 0033 | 2025-09-16 | [Time-bucketed reductions](0033-temporal-reduce/README.md) | Implemented |
| 0034 | 2025-09-19 | [Logging migration](0034-logging-migration/README.md) | Implemented |
| 0035 | 2025-09-19 | [Parallel test isolation](0035-test-isolation/README.md) | Record |
| 0036 | 2025-09-19 | [A single file identity](0036-file-identity/README.md) | Partial |
| 0037 | 2025-09-19 | [Partitioned export and templates](0037-export-and-templates/README.md) | Implemented, later revised |
| 0038 | 2025-10-02 | [Measuring derived-query cost](0038-query-cost/README.md) | Partial |

## Pipelines and replication

Executing a factory after commit made durable history useful to other processes. It also made ordering and recovery visible problems. The initial backup documents capture a protocol that changed twice; the format-provider and directory work explains what the remote had to preserve.

| No. | First record | Effort | Outcome |
|---|---|---|---|
| 0039 | 2025-10-06 | [Real and dynamic directories](0039-directory-handling/README.md) | Implemented |
| 0040 | 2025-10-08 | [Non-null series timestamps](0040-series-timestamps/README.md) | Implemented |
| 0041 | 2025-10-12 | [Transaction sequences and Delta versions](0041-transaction-versions/README.md) | Implemented, later revised |
| 0042 | 2025-10-16 | [Executable factories and post-commit work](0042-executable-factories/README.md) | Implemented |
| 0043 | 2025-10-19 | [Control-table lifecycle](0043-control-table/README.md) | Implemented, later revised |
| 0044 | 2025-10-20 | [First backup and replica protocol](0044-first-backup/README.md) | Superseded |
| 0045 | 2025-11-13 | [Joining time series](0045-timeseries-join/README.md) | Implemented |
| 0046 | 2025-11-16 | [The provider crate](0046-provider-crate/README.md) | Implemented |
| 0047 | 2025-11-18 | [Missing columns in time-series pivots](0047-pivot-null-padding/README.md) | Implemented with a different approach |
| 0048 | 2025-11-19 | [Repeated record queries](0048-repeated-record-queries/README.md) | Partial |
| 0049 | 2025-11-21 | [Directory snapshots and pending state](0049-directory-snapshots/README.md) | Implemented |
| 0050 | 2025-12-21 | [Remote backup in chunked Parquet](0050-remote-parquet/README.md) | Superseded |
| 0051 | 2025-12-27 | [TinyFS Parquet interface](0051-tinyfs-parquet/README.md) | Record |

## From experiments to sites

The same path now had to handle a growing logfile, an instrument archive, a chart and a journal. Cross-pond imports let one site read another pond's data. Many of the questions about cost and correctness first show up here as reports from Watershop, not as architectural proposals.

| No. | First record | Effort | Outcome |
|---|---|---|---|
| 0052 | 2026-01-02 | [Chunked local files](0052-chunked-files/README.md) | Implemented |
| 0053 | 2026-01-02 | [Ingesting rotating logs](0053-logfile-ingest/README.md) | Implemented |
| 0054 | 2026-01-03 | [Streaming integrity with Bao](0054-bao-integrity/README.md) | Implemented |
| 0055 | 2026-02-03 | [CLI usability experiments](0055-cli-usability/README.md) | Partial |
| 0056 | 2026-02-06 | [Sitegen and the Caspar site](0056-sitegen/README.md) | Implemented |
| 0057 | 2026-02-08 | [HydroVu archive and resume](0057-hydrovu-archive/README.md) | Partial |
| 0058 | 2026-02-14 | [URL-based copy](0058-copy-urls/README.md) | Partial |
| 0059 | 2026-02-15 | [Lazy chart loading](0059-lazy-charts/README.md) | Implemented |
| 0060 | 2026-02-18 | [Host files and factory overlays](0060-hostmount/README.md) | Implemented |
| 0061 | 2026-02-25 | [Format caching for site builds](0061-format-cache/README.md) | Implemented, later revised |
| 0062 | 2026-03-02 | [Partition-cloning CLI](0062-partition-cloning/README.md) | Superseded |
| 0063 | 2026-03-02 | [Cross-pond imports](0063-cross-pond-import/README.md) | Implemented, later revised |
| 0064 | 2026-03-04 | [Collecting system journals](0064-journal-ingest/README.md) | Implemented |
| 0065 | 2026-03-13 | [Attesting and publishing pond data](0065-attestation/README.md) | Partial |
| 0066 | 2026-03-14 | [Credential handling and trust](0066-credentials/README.md) | Partial |
| 0067 | 2026-03-14 | [Web log ingestion](0067-weblog-ingest/README.md) | Partial |
| 0068 | 2026-03-15 | [Pump cycles and Horner plots](0068-pump-analysis/README.md) | Implemented |
| 0069 | 2026-03-27 | [Log viewer](0069-log-viewer/README.md) | Implemented |
| 0070 | 2026-04-04 | [Delta history and the journal memory experiment](0070-journal-memory/README.md) | Partial |
| 0071 | 2026-04-06 | [Coordinating maintenance](0071-maintenance/README.md) | Partial |
| 0072 | 2026-04-06 | [The first operator interface](0072-operator-interface/README.md) | Superseded |
| 0073 | 2026-04-25 | [Packaging pump analysis](0073-pump-packaging/README.md) | Proposed |

## The remote rewrite

A stuck import watermark made the cost of repeatedly reading history concrete. The sandbox explored a replacement; the D-series handoffs describe bringing it back into the product. Selfmon exposed a related problem: incremental processing could still cost more on every run if it accumulated one file per change. That finding helps explain the second rollup design.

| No. | First record | Effort | Outcome |
|---|---|---|---|
| 0074 | 2026-05-03 | [Import bandwidth incident](0074-import-bandwidth/README.md) | Fixed |
| 0075 | 2026-05-03 | [Redesigning the cost of sync](0075-sync-cost/README.md) | Partial |
| 0076 | 2026-05-03 | [Remote sync sandbox](0076-sync-sandbox/README.md) | Implemented, then absorbed |
| 0077 | 2026-05-06 | [Remote redesign and operator cutover](0077-remote-redesign/README.md) | Implemented with deferrals |
| 0078 | 2026-06-17 | [Incremental rollups](0078-incremental-rollups/README.md) | Implemented, then superseded in part |
| 0079 | 2026-06-19 | [Duckpond logo](0079-duckpond-logo/README.md) | Implemented, later revised |
| 0080 | 2026-06-20 | [End-to-end data path costs](0080-data-path-costs/README.md) | Record |
| 0081 | 2026-06-25 | [Content-addressed ponds](0081-content-addressing/README.md) | Implemented, later revised |
| 0082 | 2026-06-25 | [The browser data explorer](0082-data-explorer/README.md) | Implemented |
| 0083 | 2026-07-02 | [Site export memory](0083-site-export-memory/README.md) | Partial |
| 0084 | 2026-07-04 | [Incremental content trees and unified storage](0084-incremental-content-tree/README.md) | Implemented |
| 0085 | 2026-07-07 | [Incremental log prefix verification](0085-logfile-prefix/README.md) | Implemented |
| 0086 | 2026-07-08 | [Duckpond becomes Watertown](0086-watertown-rename/README.md) | Implemented |
| 0087 | 2026-07-08 | [Selfmon Debian updates](0087-selfmon-deb/README.md) | Implemented |
| 0088 | 2026-07-15 | [Selfmon as a workload](0088-selfmon/README.md) | Record |
| 0089 | 2026-07-15 | [Sealed runs and the hot window](0089-sealed-rollups/README.md) | Implemented, later revised |
| 0090 | 2026-07-16 | [Journal status with bounded reads](0090-journal-status/README.md) | Implemented |
| 0091 | 2026-07-18 | [Previewing a remote pond](0091-remote-preview/README.md) | Reverted |
| 0092 | 2026-07-20 | [Scriptable pond analysis](0092-analysis-cli/README.md) | Partial |
| 0093 | 2026-07-27 | [Selfmon storage investigation](0093-selfmon-findings/README.md) | Partial |
| 0094 | 2026-07-27 | [Rollup storage redesign](0094-rollup-storage/README.md) | Implemented |

## Cost, recovery and operations

Measuring requests, separating logical records from their physical packs, and trying independent recovery changed the definition of a correct backup. Monitoring, the manual and analytics then exercised the same query and publication mechanisms in different ways.

The [analytics follow-up](0106-site-analytics/README.md) distinguishes an empty 30-day window from a failed query. The optional export setting awaits release.

| No. | First record | Effort | Outcome |
|---|---|---|---|
| 0095 | 2026-08-04 | [Remote resource limits](0095-rate-limits/README.md) | Implemented |
| 0096 | 2026-08-05 | [Named storage profiles](0096-storage-profiles/README.md) | Implemented |
| 0097 | 2026-08-16 | [Logical series identity and packs](0097-logical-series/README.md) | Implemented |
| 0098 | 2026-08-19 | [Portable recovery capsules](0098-recovery-capsules/README.md) | Implemented, later revised |
| 0099 | 2026-09-08 | [Reusable sessions for multiple operations](0099-session-reuse/README.md) | Proposed |
| 0100 | 2026-09-10 | [Low-cost publication and recovery](0100-low-cost-publication/README.md) | Implemented |
| 0101 | 2026-09-15 | [TinyFS conformance review](0101-tinyfs-review/README.md) | Partial |
| 0102 | 2026-09-16 | [Post-commit monitoring](0102-post-commit-monitoring/README.md) | Implemented with deferrals |
| 0103 | 2026-09-27 | [Typed incremental queries](0103-typed-queries/README.md) | Implemented |
| 0104 | 2026-10-04 | [External programs as factories](0104-exec-factory/README.md) | Implemented |
| 0105 | 2026-10-29 | [Building the documentation system](0105-documentation-system/README.md) | Implemented with follow-up |
| 0106 | 2026-11-02 | [First-party site analytics](0106-site-analytics/README.md) | Implemented with a change of design |

## December cleanup and a new proposal

The OTLP retrospective and debt ledger describe one investigation, its repairs and the work still outstanding at the time. The ledger is a December snapshot, not a running list of new work.

The [first monitoring effort](0102-post-commit-monitoring/README.md) evaluated a committed snapshot. [Part two](0108-five-minute-water-monitoring/README.md) shipped status evidence and the `monitor_status` shortcode in Watertown 0.325.248. Caspar's Monitoring page reads live reports delivered over SSH. The [five-minute staging trial](0108-five-minute-water-monitoring/README.md#watershop-staging-trial) started December 24. Production ingestion remains hourly.

The [December 26 revision of 0108](0108-five-minute-water-monitoring/five-minute-water-monitoring-plan.md#current-direction-local-monitoring-and-sms) proposes local detection and SMS with a link to a replaceable status report. Alarm and recovery update the report independently of scheduled site builds. Operators can review the timeseries later. A future on-site display could read the local pond directly.

[Experiment 216](0108-five-minute-water-monitoring/README.md#status-report-to-simulated-sms) checks that the operator can fetch the uploaded report before a simulated SMS goes out and see recovery through the same link. Late arrivals, restart safety and real SMS remain open.

The [first delivery proposal](0108-five-minute-water-monitoring/README.md#email-alerts-and-recovery) now uses email for all eight checks. One message groups the changes in a report. A monitor that cannot evaluate raises its own alert, independently of the condition it watches. [Experiment 064](0108-five-minute-water-monitoring/README.md#eight-card-experiment) covers all eight cards across three disposable ponds, including a new pressure alarm while five other conditions remain open.

| No. | First record | Effort | Outcome |
|---|---|---|---|
| 0107 | 2026-12-03 | [December 2026 cleanup](0107-cleanup-dec-2026/README.md) | Implemented with deferrals |
| 0108 | 2026-12-15 | [Five-minute water monitoring](0108-five-minute-water-monitoring/README.md) | Partial |

## Revisiting Selfmon

November's work made it cheaper to find series that needed packing. December's measurements showed that a small append still caused maintenance to read and rebuild much of the series. Watershop enabled incremental file packing on December 19 after a successful baseline audit. Median maintenance fell from 317 to 209 seconds in the first warm comparison. Full verification is scheduled separately each day. Longer comparisons as history grows are pending.

| No. | First record | Effort | Outcome |
|---|---|---|---|
| 0109 | 2026-12-18 | [Incremental pack maintenance](0109-selfmon-incremental-packing/README.md) | Partial |

## Semantic instrumentation

**[0110 progress and next steps](0110-semantic-instrumentation/README.md#progress-and-next-steps) · 2026-12-28 UTC.** The [Watertown producer](https://github.com/jmacd/watertown/pull/245) shipped in [v0.326.245](https://github.com/jmacd/watertown/releases/tag/v0.326.245). Next, verify the installed builds and compare two supervised reads on `water-staging`.

[Diagnostic coverage](0110-semantic-instrumentation/README.md#diagnostic-coverage) · Steward records showed that creating a factory ingested the file before the first manual run. Service and suite recordings now share the same detail. Logfile ingestion records selected byte ranges, deferred lines and rotation. Other observations explain command outcomes, factory failures, rollups, exports, materialization, maintenance and replication.

**2026-12-29 UTC · [Following command failures](0110-semantic-instrumentation/README.md#following-command-failures).** Across the same 77 failed commands, opaque root causes fell from 74 to one. All 17 failed factory runs linked the same exception from the command and run. The remaining `apply` copy refusal has a follow-up awaiting fresh recordings.

For [`pond cat` lookups](https://github.com/jmacd/watertown/issues/253), the revision and payload scans now share a request reference. This lets a reader distinguish the two steps of one lookup from a second request for the same node in the same snapshot.

At the other end of `pond cat`, the formatter records how many rows and batches it consumed and whether it finished. The [CSV fixtures](https://github.com/jmacd/watertown/issues/264) check the returned values independently.

The [`exec` failure fixture](https://github.com/jmacd/watertown/issues/254) now requires a verified write before the child deliberately exits. Recordings distinguish the sandbox result, the factory's output decision and the enclosing transaction's outcome.

The [`apply` validation fixture](https://github.com/jmacd/watertown/issues/260) now reaches the SQL factory validator. Each document keeps its source and index so a reader can tell which check rejected a batch before the write transaction began.

Selfmon's counters exposed repeated work. The Sprintr proposal asks whether a recording can also explain which operations requested that work. It puts the cost to Watertown and the OpenTelemetry Arrow dataflow engine first, the legibility of the instrumentation second, and human and agent diagnostics third. The proposed [entity handles](0110-semantic-instrumentation/semantic-instrumentation-plan.md#who-owns-an-entity) have typed, infallible constructors, explicit [identity scopes](0110-semantic-instrumentation/semantic-instrumentation-plan.md#which-bank-issued-the-account-number), first-use definitions and explicit sharing.

Watertown would start with statements. The [compiled entity model](0110-semantic-instrumentation/semantic-instrumentation-plan.md#compile-the-entity-model-with-the-callsites) would support an interactive map and optional change controls for monitored events. [Context-specific sampling](0110-semantic-instrumentation/semantic-instrumentation-plan.md#choose-detail-in-context) would let operators follow selected work and defer retention decisions until an operation finishes.

The [opt-in recorder](0110-semantic-instrumentation/semantic-instrumentation-plan.md#continuous-recording-batch-once-in-the-telemetry-pipeline) sends events from all threads through one channel, batches once and appends to open files through DFE's Parquet writer manager. A future [live diagnostic query](0110-semantic-instrumentation/semantic-instrumentation-plan.md#compile-a-query-into-a-live-diagnostic) could specify which events to capture and how to sample them.

The first [direct OTAP baseline](0110-semantic-instrumentation/README.md#direct-otap-baseline) found no warmed SDK allocations for scalar statements or prepared context. [Preparing entity references at publication](0110-semantic-instrumentation/README.md#published-entity-references) reduced repeated use from eight SDK allocations per call to zero. Bare record references still allocate four times per call.

The [first rollup comparison](0110-semantic-instrumentation/README.md#watertown-rollup-baseline) identified the cost of closing thousands of small files. In the [matched pipeline comparison](0110-semantic-instrumentation/README.md#mixed-thread-parquet-recording), the append took a median 157 ms off, 181 ms with the pipeline and 794 ms with synchronous recording. The pipeline published four files for 2,749 events.

The [caller stack comparison](0110-semantic-instrumentation/README.md#caller-stacks-and-event-handoff) measured the added cost of ten frames separately. The pipeline kept the same event and file counts at both depths. Native caller capture remains configurable independently of the writer.

The [contention comparison](0110-semantic-instrumentation/README.md#producer-contention) found that four workers copying through the shared writer took 720 ns/event versus 173 ns/event with independent writers. A scheduled one-row append recorded 3,998 events with 1.64 ms of summed lock wait and no rejected events.

With [independent producers](0110-semantic-instrumentation/README.md#independent-producers), threads log an entity once and share its accepted reference. Four-worker burst throughput through one queue rose 3.4 times. Small rollup and materialization timings were similar with either encoder.

`pond` retains [two recording forms](0110-semantic-instrumentation/README.md#two-recording-forms): threaded OTAP Parquet by default when recording is requested, and legible Sprintr JSON Lines for replay or embedding in another log. Both captured 2,749 append events. At ten frames the JSON file used 3,253,440 bytes versus 471,732 bytes across the four Parquet files.

The [queue pressure probe](0110-semantic-instrumentation/README.md#queue-pressure) exposed rejections even with a running consumer. [Debug recordings](0110-semantic-instrumentation/README.md#blocking-debug-recordings) now wait for row and payload capacity. All six local pressure cases drained every event. Sampling and nonblocking drops remain separate future work.

[Recorder failures](0110-semantic-instrumentation/README.md#recording-failures) leave the command result intact. Partial output carries an `INCOMPLETE` marker when storage permits, independently of whether the command succeeded.

The [`pond run` lifecycle](0110-semantic-instrumentation/README.md#following-a-pond-run) is the first scheduled command under readability review. The run links factory work to the transaction and distinguishes an abort from failure after local completion. Runtime comparison is pending.

On the development branch, [every `pond` build includes Sprintr](0110-semantic-instrumentation/README.md#runtime-recording). Recording remains opt-in at runtime. Watertown keeps the recording examples and leaves producer benchmarks to Sprintr.

[Testsuite recordings](0110-semantic-instrumentation/README.md#testsuite-recordings) keep one OTAP capture per `pond` process for post-run inspection. Three local fixtures produced ten captures with 5,730 events.

[Steward transaction links](0110-semantic-instrumentation/README.md#which-command-did-the-work) show why both manual runs in fixtures 030–032 made no changes: the automatic child of `mknod` had already committed the ingestion.

The [image and Debian builds](0110-semantic-instrumentation/README.md#watershop-recording-and-access) include Sprintr. A private per-instance directory enables automatic `run` and `maintain` recordings. [Host provisioning](https://github.com/jmacd/caspar.water/issues/89) and [Selfmon access](0110-semantic-instrumentation/semantic-instrumentation-plan.md#watershop-and-selfmon) follow separately. Selfmon would ingest complete recordings, index executions and push its own pond to Watershop MinIO only, with no Azure mirror.

| No. | First record | Effort | Outcome |
|---|---|---|---|
| 0110 | 2026-12-20 | [Semantic instrumentation and agent-assisted observability](0110-semantic-instrumentation/README.md) | Partial |

## Pre-commit hooks

[0111](0111-pre-commit-hooks/README.md) added opt-in hooks to local Steward writes in [jmacd/watertown#255](https://github.com/jmacd/watertown/pull/255). Testsuite cases [058](../../testsuite/tests/058-pre-commit-freshness.sh) and [059](../../testsuite/tests/059-pre-commit-rollback.sh) cover freshness transitions on idle ticks and rollback across restarts. [060](../../testsuite/tests/060-pre-commit-monitor.sh) compares monitor decisions and evidence before and after commit over OTLP and SQL-derived data.

The [0108 transition experiment](0108-five-minute-water-monitoring/README.md#transition-experiment) distinguishes [a failed check alongside a recovery](../../testsuite/tests/061-monitor-transitions.sh) from [a ledger error that aborts the write](../../testsuite/tests/062-monitor-ledger-error.sh). [063](../../testsuite/tests/063-monitor-email.sh) exercises grouped email, restart and lost replies with a [simulated mailbox](0108-five-minute-water-monitoring/README.md#simulated-email-delivery). Production integration remains open.

[065](0108-five-minute-water-monitoring/README.md#quiet-tick-cost) compares quiet writes with and without a hook. With three days of readings and 24 committed transitions, reading the ledger took 1.78 seconds of a 2.64-second hook in the debug image. The plain write also slowed down.

The [late pressure fixture](0111-pre-commit-hooks/README.md#a-late-pressure-reading) confirmed that a pending reading superseded a saved answer and committed with its decision. A repeat tick left all six series unchanged.

**[Disk-backed decisions](0111-pre-commit-hooks/README.md#committed-answers-across-a-rejected-write) · 2026-12-29 UTC.** After commit the hook read one new pressure decision file. After a second hook rejected the pending alarm, all six original answers remained usable without replay.

| No. | First record | Effort | Outcome |
|---|---|---|---|
| 0111 | 2026-12-27 | [Steward pre-commit hooks](0111-pre-commit-hooks/README.md) | Partial |

## Ordered appends and latest-row reads

**[0112: SQL time windows](0112-ordered-appends/README.md#sql-time-windows) · 2027-01-02 UTC.** Native SQL time filters can prune pages and leaves before resolving records. The development branch also saves the inferred SQL schema for unchanged-series reads across reopen.

**[0112: Shared series structures](0112-ordered-appends/README.md#shared-series-structures) · 2027-01-02 UTC.** The development branch shares the leaf and append frontier across local and remote operations. SQL and event-time queries share complete listings while preserving their selection rules.

**[0112: Selecting logical leaves](0112-ordered-appends/README.md#selecting-logical-leaves) · 2027-01-01 UTC.** The development branch distinguishes identical appends by position and resolves selected records in the open transaction. The [paged index](0112-ordered-appends/README.md#reading-the-range-index-after-reopen) lets a direct latest read skip older ranges across unrelated commits.

**[0112: One commit after capture](0112-ordered-appends/README.md#one-commit-after-capture) · 2026-12-31 UTC.** TLogFS checks whether one intervening Delta commit preserved local records. The adapter also requires an unchanged series or a verified logical extension before reusing event-time ranges.

**[0112: Reusing footer evidence after reopen](0112-ordered-appends/README.md#reusing-footer-evidence-after-reopen) · 2026-12-31 UTC.** Capture opened four pressure files on first use and zero on an unchanged reopen. Both reads checked one commit-log file and returned the same answers as a full sort.

**[0112: Latest by event time on a captured snapshot](0112-ordered-appends/README.md#latest-by-event-time-on-a-captured-snapshot) · 2026-12-31 UTC.** After [jmacd/watertown#274](https://github.com/jmacd/watertown/pull/274) merged latest-version reads, the event-time comparison opened four files for capture. Subsequent queries opened two for a tie, one for a late observation and zero for an empty window. All matched a full sort.

**[0112: Explaining a cold read](0112-ordered-appends/README.md#explaining-a-cold-read) · 2026-12-29 UTC.** Sprintr records the version floor, distinguishes a missing hint from a full retry, and identifies pending reads that skip the committed lookup.

**[0112: Six wells outside the sample](0112-ordered-appends/README.md#six-wells-outside-the-sample) · 2026-12-29 UTC.** Cold discovery opened the 12 files belonging to six unsampled wells and none from their 64 neighbors. Fetching the decisions opened six files and matched replay.

**[0112: Reading a native table by path](0112-ordered-appends/README.md#reading-a-native-table-by-path) · 2026-12-29 UTC.** The path-based read opened one pressure file at all three history sizes. The hook opened one sample file and one decision file after reopen, then neither on a repeat tick.

**[0112: Explicit latest-version reads](0112-ordered-appends/README.md#explicit-latest-version-reads) · 2026-12-29 UTC.** The table provider opened one pressure file for `LatestVersion` at 10, 100 and 1,000 prior versions. All-versions queries retain their existing schema and event-time behavior.

**[0112: Cold discovery from six file IDs](0112-ordered-appends/README.md#cold-discovery-from-six-file-ids) · 2026-12-29 UTC.** The follow-up to [jmacd/watertown#267](https://github.com/jmacd/watertown/pull/267) sampled Delta file statistics once for all six series. Discovery opened the same six files that supplied the decisions. A separate check found the old well alarm without its version hint.

**[0112: Six decisions and their observation times](0112-ordered-appends/README.md#six-decisions-and-their-observation-times) · 2026-12-28 UTC.** Saved answers needed one new pressure file at 10, 100 and 1,000 prior versions. Grouped discovery opened the same 8, 10 and 12 series files as full replay. A late decision changed the alarm while an earlier append still had the greatest timestamp.

**[0112: Quiet-tick milestone](0112-ordered-appends/README.md#quiet-tick-milestone) · 2026-12-28 UTC.** Keep one ledger per report for the alert experiment. Case 065 recovered the same six decisions with zero ledger files opened on reuse and 24 on replay.

**2026-12-28 UTC · [0112: End-to-end incremental query planning](0112-ordered-appends/README.md#end-to-end-incremental-query-planning).** The agreed direction connects Parquet statistics, TLogFS version metadata and Delta Lake pruning with Steward's existing manifest lookups. Ordered appends and latest-row reads are the first use case. Start by recovering unchanged alert state without enumerating ledger history or reading ledger payloads.

The [December 28 design](0112-ordered-appends/metadata-and-deployment-windows.md) proposes inheriting the series contract while generating fresh evidence for each append. [Case 105](../../testsuite/tests/105-instrument-deployment.sh) distinguishes raw instrument history from the readings that belong to a deployment.

The [single-writer clarification](0112-ordered-appends/README.md#reestablishing-a-single-writer) contrasts HydroVu's assumed complete prefix with a collector log whose points can arrive out of order. A change of writer and the arrival of a delayed point are separate events.

The [range-index experiment](0112-ordered-appends/README.md#incremental-range-index) keeps append order and uses recorded ranges to find the latest eligible observation, select a time window and group overlapping versions. Grouping remains experimental; persistent lookup costs remain open.

The [six-series control](0112-ordered-appends/README.md#six-heads-after-reopen) separates finding the last append from fetching its bytes after reopening a pond. The [architecture review](0112-ordered-appends/README.md#reuse-the-incremental-paths) traces what Steward already does for incremental pulls. Compare a verified summary of the existing ledger with six independent series before choosing a new index.

The [quiet-tick implementation](0112-ordered-appends/README.md#reuse-on-a-quiet-tick) reuses the result of folding an unchanged ledger while reevaluating every check. Case 065 now reports rows replayed separately from the size of the history.

The [verified append path](0112-ordered-appends/README.md#extending-a-saved-result) uses the local version to select candidate records and the series manifest to verify them. A six-series experiment compares manifest reads across reopen after 10, 100 and 1,000 versions.

[Case 065 measured Delta reads](0112-ordered-appends/README.md#measuring-delta-reads) after 2, 8 and 24 separately committed transitions. Before tip pruning, finding the series opened 7, 13 and 29 commit-log files. Suffix metadata and the exact payload each reached one ledger file at every size.

[Finding the commit tip](0112-ordered-appends/README.md#finding-the-commit-tip) now uses the pinned Delta snapshot's minimum versions to exclude older files. The same case 065 probe opened one commit-log file at each size, reducing 116 GETs to 3 at 24 transitions.

[Reopening Delta](0112-ordered-appends/README.md#reopening-delta) opened 9, 6 and 2 log files after periodic checkpoints, down from 9, 15 and 31. The last sample landed on a checkpoint boundary. Recovering transaction sequences remains separate from snapshot loading.

[Pond startup](0112-ordered-appends/README.md#recovering-transaction-sequences) shares one data snapshot between identity and sequence recovery. A single-owner marker can stop the backward read at the latest transaction while preserving each pond's own sequence.

[Confirming pond identity](0112-ordered-appends/README.md#confirming-pond-identity) can stop at one active file matching the oldest named local writer. An inconclusive sample still requires the full inventory.

[Reserving the next version](0112-ordered-appends/README.md#reserving-the-next-version) used to scan the same files again after the byte writer had read every version. The allocator now reuses those records, keeping the physical version distinct from the last live bytes.

[Resuming a byte stream](0112-ordered-appends/README.md#resuming-a-byte-stream) uses Delta statistics on logical sizes and merges to seek one Bao block. The writer verifies live coverage after merges and pending writes, reading full metadata when needed.

[Publishing one commit](0112-ordered-appends/README.md#publishing-one-commit) reuses the committed bytes when the transparency-log checkpoint, parent and Delta snapshot match the previous export receipt. Recovery still reads the authoritative commit log.

[Appending a checkpoint](0112-ordered-appends/README.md#appending-a-checkpoint) reads only the last complete record and any torn suffix. `pond tlog verify` checks the entire history.

| No. | First record | Effort | Outcome |
|---|---|---|---|
| 0112 | 2026-12-27 | [Ordered appends and latest-row reads](0112-ordered-appends/README.md) | Partial |

## Current references

The overview and authoring guide are the two entry points in `docs/`. The table links each historical record to its current home. The logo palette, Selfmon investigation and documentation-system plan belong to the history above.

| First record | Document | Current home |
|---|---|---|
| 2025-06-05 | [Repository overview](inventory.md#repository-overview) | [Overview](../watertown-overview.md) |
| 2025-08-08 | [Storage and catalog review rule](inventory.md#storage-and-catalog-review-rule) | [Contributor rules](../../AGENTS.md#reviewing-storage-and-catalog-reads) |
| 2026-02-03 | [CLI compatibility index](inventory.md#cli-compatibility-index) | [Command reference](../manual/reference/cli/commands.md) |
| 2026-04-06 | [Operator guide](inventory.md#operator-guide) | [Operations](../manual/guides/operations.md) |
| 2026-06-21 | [Configurable settings](inventory.md#configurable-settings) | [Instance settings](../manual/reference/settings.md) |
| 2026-08-27 | [Capsule recovery runbook](inventory.md#capsule-recovery-runbook) | [Capsule recovery](../manual/guides/capsule-recovery.md) |
| 2026-10-29 | [Manual authoring](inventory.md#manual-authoring) | [Documentation guide](../README.md) |

## Adding to the history

Keep each number stable. Add a related note to its effort; give a new decision or a later redesign its own `NNNN-description/` folder and link the two efforts in both directions. Use the next free number, even for a newly discovered older document, and place the entry by date in this index.

In the folder's `README.md`, distinguish the proposal from what actually happened. Cite the original revision, the merge and any later implementation, reversal or deployment evidence. Preserve dated claims and literal paths in the source documents. Record corrections and later outcomes in the introduction instead. Planning material is outside the published manual.
