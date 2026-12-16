# Watertown planning history

This is a **proposed chronology**, not a list of active work. It groups 207 documents into 108 candidate efforts and historical records. [Seven reference documents](#current-references) were reviewed separately. The historical groups have not been moved or numbered. Follow an effort to its [evidence and original documents](inventory.md).

**Three ways in:** [How the filesystem took shape](#the-delta-rewrite) · [Why replication changed](#the-remote-rewrite) · [What led to five-minute monitoring](#december-cleanup-and-a-new-proposal)

## Reading the dates and outcomes

The baseline is [Watertown at `ad2a76ae`](https://github.com/jmacd/watertown/tree/ad2a76ae). The inventory covers the 36 Markdown files then directly under `docs/`, all 175 Markdown files under `docs/archive/` including its nested phase reports, and `SELFMON-FINDINGS.md`, `logo/PALETTE.md` and `watertown/documentation-system.md`. The [HydroVu shell script](inventory.md#hydrovu-archive-and-resume) is a companion, not a 215th document. The manual, templates and component documentation have their own publishing workflow.

The tables use the earliest **surviving source** in each group, not an inferred project start. For the HydroVu archive, the surviving script predates the later resume note. A plan, a prototype and a deployment can have three different dates. Read the evidence entry for that order. Work overlapped; same-day rows do not imply precedence.

The source dates come from Git author timestamps in UTC, following renames back through `docs/`, `crates/docs/`, `memory-bank/` and earlier locations, then looking inside the original PR heads. The landing date is the first integration on the mainline, not the later archive move. For example, [jmacd/watertown#10](https://github.com/jmacd/watertown/pull/10) brought 62 memory-bank files onto main together. The original commits separate weeks of work. Document headings, file timestamps and PR titles alone are unreliable.

Some entries need more care than a rename search. The [dynamic file](inventory.md#dynamic-files) and [table provider](inventory.md#consolidating-table-providers) plans changed substantially while moving to `crates/docs/`, so Git reported new files. Both existed in `memory-bank/` in the preceding PR. Conversely, the [old operator guide](inventory.md#the-first-operator-interface) really is a copy: the inventory dates its preservation separately from the guide it copied.

**Implemented** means there is evidence for the core capability, not every sentence in a plan or proof of deployment. **Partial** identifies a narrower implementation or an unverified part. **Proposed** means no matching delivery was established at the baseline. **Superseded** and **reverted** distinguish replacement from explicit withdrawal. **Record** marks a review, investigation or snapshot rather than a feature promise. The notes call out explicit deferrals and later changes.

## The Delta rewrite

The [first commit](https://github.com/jmacd/watertown/commit/dd7c2fdf) was in April 2024. The original program could already [reduce a collection](https://github.com/jmacd/watertown/commit/5b45cb64) before [TinyFS split out](https://github.com/jmacd/watertown/commit/88eb16e5) in May 2025. The surviving briefs start with the rewrite: first make a directory survive reopening, then let the same bytes be a file, a table and a time series.

| First record | Effort | Outcome |
|---|---|---|
| 2025-06-05 | [The rewrite brief](inventory.md#the-rewrite-brief) | Partial |
| 2025-06-09 | [TinyLogFS and persistent directory entries](inventory.md#tinylogfs-and-persistent-directory-entries) | Implemented, later revised |
| 2025-06-18 | [TinyFS layers and virtual directories](inventory.md#tinyfs-layers-and-virtual-directories) | Implemented |
| 2025-06-22 | [June architecture cleanup](inventory.md#june-architecture-cleanup) | Implemented |
| 2025-06-25 | [Reusing Delta table state](inventory.md#reusing-delta-table-state) | Superseded |
| 2025-06-27 | [The first CLI cleanup](inventory.md#the-first-cli-cleanup) | Implemented, later revised |
| 2025-06-29 | [Extracting TinyLogFS from OpLog](inventory.md#extracting-tinylogfs-from-oplog) | Superseded |
| 2025-07-03 | [Root paths and glob traversal](inventory.md#root-paths-and-glob-traversal) | Implemented |
| 2025-07-05 | [Allocating transaction numbers](inventory.md#allocating-transaction-numbers) | Superseded |
| 2025-07-08 | [Node identity and directory placement](inventory.md#node-identity-and-directory-placement) | Implemented |
| 2025-07-13 | [Arrow batches and streaming Parquet](inventory.md#arrow-batches-and-streaming-parquet) | Partial |
| 2025-07-17 | [Consolidating OpLog and TLogFS](inventory.md#consolidating-oplog-and-tlogfs) | Implemented |
| 2025-07-18 | [External large files](inventory.md#external-large-files) | Implemented, later revised |
| 2025-07-19 | [Typed node metadata](inventory.md#typed-node-metadata) | Partial |
| 2025-07-21 | [July readiness snapshot](inventory.md#july-readiness-snapshot) | Record |
| 2025-07-21 | [Series tables and the first DataFusion readers](inventory.md#series-tables-and-the-first-datafusion-readers) | Implemented, later revised |
| 2025-07-22 | [July streaming cleanup](inventory.md#july-streaming-cleanup) | Implemented |
| 2025-07-25 | [Consolidating table providers](inventory.md#consolidating-table-providers) | Implemented |
| 2025-07-26 | [July duplication cleanup](inventory.md#july-duplication-cleanup) | Partial |
| 2025-07-26 | [Dynamic files](inventory.md#dynamic-files) | Implemented |

## Queries and transactions

The separation between the filesystem and its backends kept breaking down in concrete operations: copy, query, derive another file and read it back. The response was to give transactions a single owner and to let the query layer ask a file for a table instead of assuming each file had the same storage.

| First record | Effort | Outcome |
|---|---|---|
| 2025-07-30 | [The two storage paths](inventory.md#the-two-storage-paths) | Partial |
| 2025-08-03 | [Streaming copy and the writer contract](inventory.md#streaming-copy-and-the-writer-contract) | Implemented |
| 2025-08-06 | [HydroVu collection and the long-run experiment](inventory.md#hydrovu-collection-and-the-long-run-experiment) | Partial |
| 2025-08-07 | [The fallback audit](inventory.md#the-fallback-audit) | Partial |
| 2025-08-07 | [Steward and the transaction guard](inventory.md#steward-and-the-transaction-guard) | Implemented |
| 2025-08-30 | [Duplication review and guidance](inventory.md#duplication-review-and-guidance) | Partial |
| 2025-09-02 | [SQL-derived tables and series](inventory.md#sql-derived-tables-and-series) | Implemented |
| 2025-09-03 | [Inspecting transactions with show](inventory.md#inspecting-transactions-with-show) | Partial |
| 2025-09-05 | [File and table duality](inventory.md#file-and-table-duality) | Implemented, later revised |
| 2025-09-07 | [Time overlap detection and manual bounds](inventory.md#time-overlap-detection-and-manual-bounds) | Superseded |
| 2025-09-12 | [September development and debugging notes](inventory.md#september-development-and-debugging-notes) | Record |
| 2025-09-14 | [Partition-aware metadata lookup](inventory.md#partition-aware-metadata-lookup) | Implemented, later revised |
| 2025-09-16 | [Time-bucketed reductions](inventory.md#time-bucketed-reductions) | Implemented |
| 2025-09-19 | [Logging migration](inventory.md#logging-migration) | Implemented |
| 2025-09-19 | [Parallel test isolation](inventory.md#parallel-test-isolation) | Record |
| 2025-09-19 | [A single file identity](inventory.md#a-single-file-identity) | Partial |
| 2025-09-19 | [Partitioned export and templates](inventory.md#partitioned-export-and-templates) | Implemented, later revised |
| 2025-10-02 | [Measuring derived-query cost](inventory.md#measuring-derived-query-cost) | Partial |

## Pipelines and replication

Executing a factory after commit made durable history useful to other processes. It also made ordering and recovery visible problems. The initial backup documents capture a protocol that changed twice; the format-provider and directory work explains what the remote had to preserve.

| First record | Effort | Outcome |
|---|---|---|
| 2025-10-06 | [Real and dynamic directories](inventory.md#real-and-dynamic-directories) | Implemented |
| 2025-10-08 | [Non-null series timestamps](inventory.md#non-null-series-timestamps) | Implemented |
| 2025-10-12 | [Transaction sequences and Delta versions](inventory.md#transaction-sequences-and-delta-versions) | Implemented, later revised |
| 2025-10-16 | [Executable factories and post-commit work](inventory.md#executable-factories-and-post-commit-work) | Implemented |
| 2025-10-19 | [Control-table lifecycle](inventory.md#control-table-lifecycle) | Implemented, later revised |
| 2025-10-20 | [First backup and replica protocol](inventory.md#first-backup-and-replica-protocol) | Superseded |
| 2025-11-13 | [Joining time series](inventory.md#joining-time-series) | Implemented |
| 2025-11-16 | [The provider crate](inventory.md#the-provider-crate) | Implemented |
| 2025-11-18 | [Missing columns in time-series pivots](inventory.md#missing-columns-in-time-series-pivots) | Implemented with a different approach |
| 2025-11-19 | [Repeated record queries](inventory.md#repeated-record-queries) | Partial |
| 2025-11-21 | [Directory snapshots and pending state](inventory.md#directory-snapshots-and-pending-state) | Implemented |
| 2025-12-21 | [Remote backup in chunked Parquet](inventory.md#remote-backup-in-chunked-parquet) | Superseded |
| 2025-12-27 | [TinyFS Parquet interface](inventory.md#tinyfs-parquet-interface) | Record |

## From experiments to sites

The same path now had to handle a growing logfile, an instrument archive, a chart and a journal. Cross-pond imports let one site read another pond's data. Many of the questions about cost and correctness first show up here as reports from Watershop, not as architectural proposals.

| First record | Effort | Outcome |
|---|---|---|
| 2026-01-02 | [Chunked local files](inventory.md#chunked-local-files) | Implemented |
| 2026-01-02 | [Ingesting rotating logs](inventory.md#ingesting-rotating-logs) | Implemented |
| 2026-01-03 | [Streaming integrity with Bao](inventory.md#streaming-integrity-with-bao) | Implemented |
| 2026-02-03 | [CLI usability experiments](inventory.md#cli-usability-experiments) | Partial |
| 2026-02-06 | [Sitegen and the Caspar site](inventory.md#sitegen-and-the-caspar-site) | Implemented |
| 2026-02-08 | [HydroVu archive and resume](inventory.md#hydrovu-archive-and-resume) | Partial |
| 2026-02-14 | [URL-based copy](inventory.md#url-based-copy) | Partial |
| 2026-02-15 | [Lazy chart loading](inventory.md#lazy-chart-loading) | Implemented |
| 2026-02-18 | [Host files and factory overlays](inventory.md#host-files-and-factory-overlays) | Implemented |
| 2026-02-25 | [Format caching for site builds](inventory.md#format-caching-for-site-builds) | Implemented, later revised |
| 2026-03-02 | [Partition-cloning CLI](inventory.md#partition-cloning-cli) | Superseded |
| 2026-03-02 | [Cross-pond imports](inventory.md#cross-pond-imports) | Implemented, later revised |
| 2026-03-04 | [Collecting system journals](inventory.md#collecting-system-journals) | Implemented |
| 2026-03-13 | [Attesting and publishing pond data](inventory.md#attesting-and-publishing-pond-data) | Partial |
| 2026-03-14 | [Credential handling and trust](inventory.md#credential-handling-and-trust) | Partial |
| 2026-03-14 | [Web log ingestion](inventory.md#web-log-ingestion) | Partial |
| 2026-03-15 | [Pump cycles and Horner plots](inventory.md#pump-cycles-and-horner-plots) | Implemented |
| 2026-03-27 | [Log viewer](inventory.md#log-viewer) | Implemented |
| 2026-04-04 | [Delta history and the journal memory experiment](inventory.md#delta-history-and-the-journal-memory-experiment) | Partial |
| 2026-04-06 | [Coordinating maintenance](inventory.md#coordinating-maintenance) | Partial |
| 2026-04-06 | [The first operator interface](inventory.md#the-first-operator-interface) | Superseded |
| 2026-04-25 | [Packaging pump analysis](inventory.md#packaging-pump-analysis) | Proposed |

## The remote rewrite

A stuck import watermark made the cost of repeatedly reading history concrete. The sandbox explored a replacement; the D-series handoffs describe bringing it back into the product. Selfmon exposed a related problem: incremental processing could still cost more on every run if it accumulated one file per change. That finding helps explain the second rollup design.

| First record | Effort | Outcome |
|---|---|---|
| 2026-05-03 | [Import bandwidth incident](inventory.md#import-bandwidth-incident) | Fixed |
| 2026-05-03 | [Redesigning the cost of sync](inventory.md#redesigning-the-cost-of-sync) | Partial |
| 2026-05-03 | [Remote sync sandbox](inventory.md#remote-sync-sandbox) | Implemented, then absorbed |
| 2026-05-06 | [Remote redesign and operator cutover](inventory.md#remote-redesign-and-operator-cutover) | Implemented with deferrals |
| 2026-06-17 | [Incremental rollups](inventory.md#incremental-rollups) | Implemented, then superseded in part |
| 2026-06-19 | [Duckpond logo](inventory.md#duckpond-logo) | Implemented, later revised |
| 2026-06-20 | [End-to-end data path costs](inventory.md#end-to-end-data-path-costs) | Record |
| 2026-06-25 | [Content-addressed ponds](inventory.md#content-addressed-ponds) | Implemented, later revised |
| 2026-06-25 | [The browser data explorer](inventory.md#the-browser-data-explorer) | Implemented |
| 2026-07-02 | [Site export memory](inventory.md#site-export-memory) | Partial |
| 2026-07-04 | [Incremental content trees and unified storage](inventory.md#incremental-content-trees-and-unified-storage) | Implemented |
| 2026-07-07 | [Incremental log prefix verification](inventory.md#incremental-log-prefix-verification) | Implemented |
| 2026-07-08 | [Duckpond becomes Watertown](inventory.md#duckpond-becomes-watertown) | Implemented |
| 2026-07-08 | [Selfmon Debian updates](inventory.md#selfmon-debian-updates) | Implemented |
| 2026-07-15 | [Selfmon as a workload](inventory.md#selfmon-as-a-workload) | Record |
| 2026-07-15 | [Sealed runs and the hot window](inventory.md#sealed-runs-and-the-hot-window) | Implemented, later revised |
| 2026-07-16 | [Journal status with bounded reads](inventory.md#journal-status-with-bounded-reads) | Implemented |
| 2026-07-18 | [Previewing a remote pond](inventory.md#previewing-a-remote-pond) | Reverted |
| 2026-07-20 | [Scriptable pond analysis](inventory.md#scriptable-pond-analysis) | Partial |
| 2026-07-27 | [Selfmon storage investigation](inventory.md#selfmon-storage-investigation) | Partial |
| 2026-07-27 | [Rollup storage redesign](inventory.md#rollup-storage-redesign) | Implemented |

## Cost, recovery and operations

Measuring requests, separating logical records from their physical packs, and trying independent recovery changed the definition of a correct backup. Monitoring, the manual and analytics then exercised the same query and publication mechanisms in different ways.

| First record | Effort | Outcome |
|---|---|---|
| 2026-08-04 | [Remote resource limits](inventory.md#remote-resource-limits) | Implemented |
| 2026-08-05 | [Named storage profiles](inventory.md#named-storage-profiles) | Implemented |
| 2026-08-16 | [Logical series identity and packs](inventory.md#logical-series-identity-and-packs) | Implemented |
| 2026-08-19 | [Portable recovery capsules](inventory.md#portable-recovery-capsules) | Implemented, later revised |
| 2026-09-08 | [Reusable sessions for multiple operations](inventory.md#reusable-sessions-for-multiple-operations) | Proposed |
| 2026-09-10 | [Low-cost publication and recovery](inventory.md#low-cost-publication-and-recovery) | Implemented |
| 2026-09-15 | [TinyFS conformance review](inventory.md#tinyfs-conformance-review) | Partial |
| 2026-09-16 | [Post-commit monitoring](inventory.md#post-commit-monitoring) | Implemented with deferrals |
| 2026-09-27 | [Typed incremental queries](inventory.md#typed-incremental-queries) | Implemented |
| 2026-10-04 | [External programs as factories](inventory.md#external-programs-as-factories) | Implemented |
| 2026-10-29 | [Building the documentation system](inventory.md#building-the-documentation-system) | Implemented with follow-up |
| 2026-11-02 | [First-party site analytics](inventory.md#first-party-site-analytics) | Implemented with a change of design |

## December cleanup and a new proposal

Keep the OTLP retrospective and debt ledger together in `NNNN-cleanup-dec-2026/`. They explain one investigation, its repairs and the work still outstanding at the time. There is no separate living debt register.

The newest proposal is a **second monitoring effort**. [The first](inventory.md#post-commit-monitoring) evaluated a committed snapshot. [Part two](inventory.md#five-minute-water-monitoring) would ingest new observations every five minutes and keep the readings behind an alert even after recovery. A faster refresh of yesterday's data cannot do that.

| First record | Effort | Outcome |
|---|---|---|
| 2026-12-03 | [December 2026 cleanup](inventory.md#december-2026-cleanup) | Implemented with deferrals |
| 2026-12-15 | [Five-minute water monitoring](inventory.md#five-minute-water-monitoring) | Proposed |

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

## Before moving files

Review the proposed boundaries first, especially the early cleanup sessions, overlapping performance work and guide snapshots. Assign stable numbers only after that review. When moving the originals, preserve their claims as historical evidence, update relative links and external entry points such as `AGENTS.md`, and keep the planning history outside the published manual. If later evidence changes a conclusion, cite it in the introduction to the effort rather than rewriting the original plan.
