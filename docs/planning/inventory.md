# Document origins and outcomes

[Chronological index and reading guide](README.md)

Each entry describes one proposed grouping. Follow a filename to read the surviving document, the first date to see its earliest traced revision, or the PR to see what reached `main`. Dates are UTC. The first path is shown when it differs from the current one. Commit links in the commentary point to evidence of implementation, revision or removal; a document's appearance in a PR alone does not establish that its proposal shipped.

## Rebuilding DuckPond on Delta Lake

[Back to the index](README.md#the-delta-rewrite)

### The rewrite brief

**Partial.** The requirements describe replacing the original pond in stages. TinyFS had already split out in [`88eb16e5`][88eb16e5]; [`70b522bc`][70b522bc] brought the Delta-backed foundation onto main. Query engines, replication and publishing followed separately. The [overview](#repository-overview) started alongside the brief.

- [docs/archive/duckpond-prd.md](../archive/duckpond-prd.md) · [2025-06-05 · `48099456`](https://github.com/jmacd/watertown/blob/4809945649974f074c9e3ef264a2a38934fe4d97/PRD.md) from `PRD.md` · [jmacd/watertown#10][pr10] on 2025-07-27

### TinyLogFS and persistent directory entries

**Implemented, later revised.** The first backend exposed two different problems: confusing a node with its partition, and losing directory state on reopen. See the initial split in [`4fc5268d`][4fc5268d], the backend in [`2eaf2c3f`][2eaf2c3f] and the directory persistence repair in [`698b942b`][698b942b]. The early ID policy gave way to [UUIDs](#node-identity-and-directory-placement).

- [docs/archive/recent-work-summary.md](../archive/recent-work-summary.md) · [2025-06-09 · `4fc5268d`](https://github.com/jmacd/watertown/blob/4fc5268d4cbb020b7e043dc059e365f52c73b699/memory-bank/recent-work-summary.md) from `memory-bank/` · [jmacd/watertown#10][pr10] on 2025-07-27
- [docs/archive/synchronization-issue.md](../archive/synchronization-issue.md) · [2025-06-09 · `4fc5268d`](https://github.com/jmacd/watertown/blob/4fc5268d4cbb020b7e043dc059e365f52c73b699/memory-bank/synchronization-issue.md) from `memory-bank/` · [jmacd/watertown#10][pr10] on 2025-07-27
- [docs/archive/implementation-complete.md](../archive/implementation-complete.md) · [2025-06-12 · `2eaf2c3f`](https://github.com/jmacd/watertown/blob/2eaf2c3f6a0a0fe9093721aa5f06370d3c3f04cb/memory-bank/implementation-complete.md) from `memory-bank/` · [jmacd/watertown#10][pr10] on 2025-07-27
- [docs/archive/tinyfs-extension-plan.md](../archive/tinyfs-extension-plan.md) · [2025-06-16 · `06cef7e3`](https://github.com/jmacd/watertown/blob/06cef7e3ccc531a35a3c974c8d1607155624e99e/memory-bank/tinyfs-extension-plan.md) from `memory-bank/` · [jmacd/watertown#10][pr10] on 2025-07-27

### TinyFS layers and virtual directories

**Implemented.** Virtual traversal was a test of whether an implementation could supply a directory without the filesystem owning its contents. [`7cae67c9`][7cae67c9] reorganized the layers, but the two phase-four completion reports predate the persistence follow-up [`7a6af696`][7a6af696]. Keep the reports together as accounts of one milestone.

- [docs/archive/fs_architecture_analysis.md](../archive/fs_architecture_analysis.md) · [2025-06-18 · `67700b3e`](https://github.com/jmacd/watertown/blob/67700b3e6e4e78f4fee28710f61ac609f79c40dd/fs_architecture_analysis.md) from `./` · [jmacd/watertown#10][pr10] on 2025-07-27
- [docs/archive/tinyfs_refactoring_plan.md](../archive/tinyfs_refactoring_plan.md) · [2025-06-18 · `67700b3e`](https://github.com/jmacd/watertown/blob/67700b3e6e4e78f4fee28710f61ac609f79c40dd/tinyfs_refactoring_plan.md) from `./` · [jmacd/watertown#10][pr10] on 2025-07-27
- [docs/archive/virtual-directory-milestone.md](../archive/virtual-directory-milestone.md) · [2025-06-20 · `01a49c1e`](https://github.com/jmacd/watertown/blob/01a49c1e21a1b9136637002140b32cb805723e05/memory-bank/virtual-directory-milestone.md) from `memory-bank/` · [jmacd/watertown#10][pr10] on 2025-07-27
- [docs/archive/tinyfs_refactoring_plan/phase4/PHASE4_COMPLETE.md](../archive/tinyfs_refactoring_plan/phase4/PHASE4_COMPLETE.md) · [2025-06-21 · `7cae67c9`](https://github.com/jmacd/watertown/blob/7cae67c995bc59222e2f11a2e09671d2c077ee74/crates/docs/tinyfs_refactoring_plan/phase4/PHASE4_COMPLETE.md) from `crates/docs/tinyfs_refactoring_plan/phase4/` · [jmacd/watertown#10][pr10] on 2025-07-27
- [docs/archive/tinyfs_refactoring_plan/phase4/PHASE4_SUCCESS_SUMMARY.md](../archive/tinyfs_refactoring_plan/phase4/PHASE4_SUCCESS_SUMMARY.md) · [2025-06-21 · `7cae67c9`](https://github.com/jmacd/watertown/blob/7cae67c995bc59222e2f11a2e09671d2c077ee74/crates/docs/tinyfs_refactoring_plan/phase4/PHASE4_SUCCESS_SUMMARY.md) from `crates/docs/tinyfs_refactoring_plan/phase4/` · [jmacd/watertown#10][pr10] on 2025-07-27
- [docs/archive/bug-fix-session-june21.md](../archive/bug-fix-session-june21.md) · [2025-06-22 · `84e0cad8`](https://github.com/jmacd/watertown/blob/84e0cad8a690e87a079b4f67c1bfc3d25a98ef80/memory-bank/bug-fix-session-june21.md) from `memory-bank/` · [jmacd/watertown#10][pr10] on 2025-07-27

### June architecture cleanup

**Implemented.** The clean-architecture plan revision in [`72088739`][72088739] and the changes in [`8ca47b3f`][8ca47b3f] and [`13e9b839`][13e9b839] separated filesystem handles from backend state. The on-demand design replaced the derived-file manager. [Later diagnostics](#the-two-storage-paths) show why the completion claim needs a date.

- [docs/archive/architecture-cleanup-session-june22.md](../archive/architecture-cleanup-session-june22.md) · [2025-06-22 · `bd8ca353`](https://github.com/jmacd/watertown/blob/bd8ca35318de886a80f412a27451288482ff4136/memory-bank/architecture-cleanup-session-june22.md) from `memory-bank/` · [jmacd/watertown#10][pr10] on 2025-07-27
- [docs/archive/tinyfs_clean_architecture_plan.md](../archive/tinyfs_clean_architecture_plan.md) · [2025-06-22 · `72088739`](https://github.com/jmacd/watertown/blob/720887398e8b78b09e3687343c03cecbd10e821f/crates/docs/tinyfs_clean_architecture_plan.md) from `crates/docs/` · [jmacd/watertown#10][pr10] on 2025-07-27

### Reusing Delta table state

**Superseded.** [`3ba11be4`][3ba11be4] introduced a table manager to reduce repeated opens; [`2b04d29d`][2b04d29d] moved it into OpLog. The later [transaction guard](#steward-and-the-transaction-guard) changed ownership again. This was reuse inside the storage layer, not a multi-command session.

- [docs/archive/delta-optimization-plan.md](../archive/delta-optimization-plan.md) · [2025-06-25 · `3ba11be4`](https://github.com/jmacd/watertown/blob/3ba11be4722f33d8e7956b8ac7ee806f4e98a39f/memory-bank/delta-optimization-plan.md) from `memory-bank/` · [jmacd/watertown#10][pr10] on 2025-07-27

### The first CLI cleanup

**Implemented, later revised.** The command work uncovered storage problems as well as CLI complexity. [`fb1da7b7`][fb1da7b7] simplified dispatch and [`8aef492e`][8aef492e] revised copy behavior. The readiness report describes this point in the rewrite, not a deployment. See [streaming copy](#streaming-copy-and-the-writer-contract) and [URL-based copy](#url-based-copy).

- [docs/archive/cli-enhancement-complete.md](../archive/cli-enhancement-complete.md) · [2025-06-27 · `b3689692`](https://github.com/jmacd/watertown/blob/b3689692f82f9bf2c995deab8f967f44bc8b2945/memory-bank/cli-enhancement-complete.md) from `memory-bank/` · [jmacd/watertown#10][pr10] on 2025-07-27
- [docs/archive/cli-simplification-complete.md](../archive/cli-simplification-complete.md) · [2025-06-29 · `c451718d`](https://github.com/jmacd/watertown/blob/c451718d892a74713f6943d854a33be431aab0ef/memory-bank/cli-simplification-complete.md) from `memory-bank/` · [jmacd/watertown#10][pr10] on 2025-07-27
- [docs/archive/production-ready-status.md](../archive/production-ready-status.md) · [2025-06-29 · `c451718d`](https://github.com/jmacd/watertown/blob/c451718d892a74713f6943d854a33be431aab0ef/memory-bank/production-ready-status.md) from `memory-bank/` · [jmacd/watertown#10][pr10] on 2025-07-27
- [docs/archive/codebase-modernization-complete.md](../archive/codebase-modernization-complete.md) · [2025-06-29 · `d2437438`](https://github.com/jmacd/watertown/blob/d243743898fe4c874e874e59614e342765d26f0d/memory-bank/codebase-modernization-complete.md) from `memory-bank/` · [jmacd/watertown#10][pr10] on 2025-07-27
- [docs/archive/cli-copy-enhancement-complete.md](../archive/cli-copy-enhancement-complete.md) · [2025-06-30 · `8aef492e`](https://github.com/jmacd/watertown/blob/8aef492ef2c5e99ad9fd74f9ca8af5fe4d9c09e7/memory-bank/cli-copy-enhancement-complete.md) from `memory-bank/` · [jmacd/watertown#10][pr10] on 2025-07-27

### Extracting TinyLogFS from OpLog

**Superseded.** The dead-code survey and proposal led to query changes in [`a5670411`][a5670411] and a separate TinyLogFS crate in [`6bea8dba`][6bea8dba]. Within weeks the project went the other way: [consolidating the persistence layer](#consolidating-oplog-and-tlogfs).

- [docs/archive/oplog_dead_code_analysis.md](../archive/oplog_dead_code_analysis.md) · [2025-06-29 · `a5670411`](https://github.com/jmacd/watertown/blob/a5670411e7bd72133b3a0ebbd596f42f7bff4fe8/crates/docs/oplog_dead_code_analysis.md) from `crates/docs/` · [jmacd/watertown#10][pr10] on 2025-07-27
- [docs/archive/oplog_restructure_proposal.md](../archive/oplog_restructure_proposal.md) · [2025-06-29 · `a5670411`](https://github.com/jmacd/watertown/blob/a5670411e7bd72133b3a0ebbd596f42f7bff4fe8/crates/docs/oplog_restructure_proposal.md) from `crates/docs/` · [jmacd/watertown#10][pr10] on 2025-07-27
- [docs/archive/module-restructuring-june29.md](../archive/module-restructuring-june29.md) · [2025-06-29 · `6bea8dba`](https://github.com/jmacd/watertown/blob/6bea8dbaac665513c4478946b677191d087f9084/memory-bank/module-restructuring-june29.md) from `memory-bank/` · [jmacd/watertown#10][pr10] on 2025-07-27

### Root paths and glob traversal

**Implemented.** The empty result for `pond list /` led to traversal cases in [`f964be51`][f964be51]. The [glob regression fixture](../../crates/tinyfs/src/tests/glob_bug.rs) is better evidence of the lasting behavior than the original debugging recipe. Loop state came up again in the [September review](#tinyfs-conformance-review).

- [docs/archive/glob-traversal-bug-knowledge-base.md](../archive/glob-traversal-bug-knowledge-base.md) · [2025-07-03 · `f964be51`](https://github.com/jmacd/watertown/blob/f964be51f5d9764679e2da48ae1b3a831b22568f/memory-bank/glob-traversal-bug-knowledge-base.md) from `memory-bank/` · [jmacd/watertown#10][pr10] on 2025-07-27
- [docs/archive/glob-traversal-knowledge-base.md](../archive/glob-traversal-knowledge-base.md) · [2025-07-03 · `f964be51`](https://github.com/jmacd/watertown/blob/f964be51f5d9764679e2da48ae1b3a831b22568f/memory-bank/glob-traversal-knowledge-base.md) from `memory-bank/` · [jmacd/watertown#10][pr10] on 2025-07-27

### Allocating transaction numbers

**Superseded.** The early proposal was to avoid scanning history by using the Delta version. [Explicit sequence tracking](#transaction-sequences-and-delta-versions) and later the per-pond allocator in [`209cc6e1`][209cc6e1] separated the two identities. The proposal is evidence of the problem, not the current algorithm.

- [docs/archive/transaction_sequence_analysis.md](../archive/transaction_sequence_analysis.md) · [2025-07-05 · `a1917eac`](https://github.com/jmacd/watertown/blob/a1917eac3a4d72232f505b22df80262303b74613/crates/docs/transaction_sequence_analysis.md) from `crates/docs/` · [jmacd/watertown#10][pr10] on 2025-07-27

### Node identity and directory placement

**Implemented.** [`ea68cd7c`][ea68cd7c] changed node IDs, [`c776cd20`][c776cd20] addressed empty-directory placement and [`7fd6cc91`][7fd6cc91] carried entry types in directories. UUIDs removed the need to search for the highest ID. [File identity](#a-single-file-identity) later combined IDs explicitly.

- [docs/archive/uuid7-migration-plan.md](../archive/uuid7-migration-plan.md) · [2025-07-08 · `6f5b70e4`](https://github.com/jmacd/watertown/blob/6f5b70e46386dd69c1a5c18f2ce5019c8c2f9713/memory-bank/uuid7-migration-plan.md) from `memory-bank/` · [jmacd/watertown#10][pr10] on 2025-07-27
- [docs/archive/empty-directory-partition-issue.md](../archive/empty-directory-partition-issue.md) · [2025-07-10 · `c776cd20`](https://github.com/jmacd/watertown/blob/c776cd207be4611eb92c39821d68fa2ad701bf88/memory-bank/empty-directory-partition-issue.md) from `memory-bank/` · [jmacd/watertown#10][pr10] on 2025-07-27
- [docs/archive/directory-entry-node-type-enhancement.md](../archive/directory-entry-node-type-enhancement.md) · [2025-07-11 · `7fd6cc91`](https://github.com/jmacd/watertown/blob/7fd6cc9148a9f4124dd3f4362051ae11dc15ed42/memory-bank/directory-entry-node-type-enhancement.md) from `memory-bank/` · [jmacd/watertown#10][pr10] on 2025-07-27

Related: [TinyLogFS and persistent directory entries](#tinylogfs-and-persistent-directory-entries)

### Arrow batches and streaming Parquet

**Partial.** Record batches, large Parquet fixtures ([`bcde8d31`][bcde8d31]) and seekable reads ([`d37727d2`][d37727d2]) landed. The proposed experimental `copy --format=parquet` interface is distinct from the [URL-based copy](#url-based-copy) that survived. Do not infer that every proposed flag shipped.

- [docs/archive/arrow-parquet-implementation-plan.md](../archive/arrow-parquet-implementation-plan.md) · [2025-07-13 · `1e111b7d`](https://github.com/jmacd/watertown/blob/1e111b7d9d0ccabf874e0cdb745a2f381ed4bdb6/memory-bank/arrow-parquet-implementation-plan.md) from `memory-bank/` · [jmacd/watertown#10][pr10] on 2025-07-27
- [docs/archive/arrow-parquet-integration-complete.md](../archive/arrow-parquet-integration-complete.md) · [2025-07-19 · `bcde8d31`](https://github.com/jmacd/watertown/blob/bcde8d31bb4a7fb6ecbd0b79af90e25da5ea7330/memory-bank/arrow-parquet-integration-complete.md) from `memory-bank/` · [jmacd/watertown#10][pr10] on 2025-07-27
- [docs/archive/parquet-cli-integration-plan.md](../archive/parquet-cli-integration-plan.md) · [2025-07-19 · `c59f1c80`](https://github.com/jmacd/watertown/blob/c59f1c805a92fa670c8aad4e7ebc13ea7f38351e/memory-bank/parquet-cli-integration-plan.md) from `memory-bank/` · [jmacd/watertown#10][pr10] on 2025-07-27
- [docs/archive/seek-support-streaming-parquet-complete.md](../archive/seek-support-streaming-parquet-complete.md) · [2025-07-20 · `d37727d2`](https://github.com/jmacd/watertown/blob/d37727d2e47e1873a7952d0d332133e49b5fec99/memory-bank/seek-support-streaming-parquet-complete.md) from `memory-bank/` · [jmacd/watertown#10][pr10] on 2025-07-27

Related: [TinyFS Parquet interface](#tinyfs-parquet-interface)

### Consolidating OpLog and TLogFS

**Implemented.** [`12878781`][12878781] began folding the separate OpLog layer into TLogFS. The phase-two report and [`510452ba`][510452ba] document the move toward one persistence path. Compare the [earlier extraction](#extracting-tinylogfs-from-oplog) with the later [directory snapshots](#directory-snapshots-and-pending-state).

- [docs/archive/oplog-tlogfs-merge-plan.md](../archive/oplog-tlogfs-merge-plan.md) · [2025-07-17 · `12878781`](https://github.com/jmacd/watertown/blob/128787816d8ed2cfc0704f896b6f79c166597f62/memory-bank/oplog-tlogfs-merge-plan.md) from `memory-bank/` · [jmacd/watertown#10][pr10] on 2025-07-27
- [docs/archive/phase2-consolidation-complete.md](../archive/phase2-consolidation-complete.md) · [2025-07-18 · `cd5f9353`](https://github.com/jmacd/watertown/blob/cd5f9353caa835a169d5daae67d2b8cbd36e11c7/memory-bank/phase2-consolidation-complete.md) from `memory-bank/` · [jmacd/watertown#10][pr10] on 2025-07-27

### External large files

**Implemented, later revised.** [`f5a10aa1`][f5a10aa1] and [`b6ac8cb1`][b6ac8cb1] added external storage and binary-data checks. The distinction between inline and external data survived, but the external file encoding changed again with [chunked Parquet](#chunked-local-files).

- [docs/archive/large-file-storage-plan.md](../archive/large-file-storage-plan.md) · [2025-07-18 · `6d1ea9b9`](https://github.com/jmacd/watertown/blob/6d1ea9b9aaa789456c4c076ab79ca36d4c608c23/memory-bank/large-file-storage-plan.md) from `memory-bank/` · [jmacd/watertown#10][pr10] on 2025-07-27
- [docs/archive/large-file-storage-implementation.md](../archive/large-file-storage-implementation.md) · [2025-07-19 · `f5a10aa1`](https://github.com/jmacd/watertown/blob/f5a10aa1e291e0ee09dc6403e5df65a90d8b79ae/memory-bank/large-file-storage-implementation.md) from `memory-bank/` · [jmacd/watertown#10][pr10] on 2025-07-27
- [docs/archive/binary-data-testing.md](../archive/binary-data-testing.md) · [2025-07-19 · `b6ac8cb1`](https://github.com/jmacd/watertown/blob/b6ac8cb1648539a436d022461ce9560e1481bc70/memory-bank/binary-data-testing.md) from `memory-bank/` · [jmacd/watertown#10][pr10] on 2025-07-27

### Typed node metadata

**Partial.** The note stops at a visitor returning the wrong metadata. [`cdfc12b1`][cdfc12b1] added shared metadata and fixtures across TinyFS and TLogFS; [`b739c623`][b739c623] simplified the model again. The [December cleanup](#december-2026-cleanup) later addressed logical attributes and the identity of individual records.

- [docs/archive/metadata-consolidation-plan.md](../archive/metadata-consolidation-plan.md) · [2025-07-19 · `7436afea`](https://github.com/jmacd/watertown/blob/7436afeab35781e154eab4f4e7cd82d9d10b6e39/memory-bank/metadata-consolidation-plan.md) from `memory-bank/` · [jmacd/watertown#10][pr10] on 2025-07-27

### July readiness snapshot

**Record.** The memory-bank refresh and readiness statement arrived together in [`510452ba`][510452ba]. They capture the author's understanding just before the series work, not an independent release or deployment. Read alongside [the series milestones](#series-tables-and-the-first-datafusion-readers).

- [docs/archive/memory-bank-update-july20-summary.md](../archive/memory-bank-update-july20-summary.md) · [2025-07-21 · `510452ba`](https://github.com/jmacd/watertown/blob/510452bac98b7a07fc6b78cc8ab8eeb83433f9d7/memory-bank/memory-bank-update-july20-summary.md) from `memory-bank/` · [jmacd/watertown#10][pr10] on 2025-07-27
- [docs/archive/production-ready-status-july20.md](../archive/production-ready-status-july20.md) · [2025-07-21 · `510452ba`](https://github.com/jmacd/watertown/blob/510452bac98b7a07fc6b78cc8ab8eeb83433f9d7/memory-bank/production-ready-status-july20.md) from `memory-bank/` · [jmacd/watertown#10][pr10] on 2025-07-27

### Series tables and the first DataFusion readers

**Implemented, later revised.** FileSeries went from plan through basic storage ([`e4542de9`][e4542de9]) to a query path ([`199dcb00`][199dcb00]). FileTable followed in [`7304fe5f`][7304fe5f]. The three phase-two reports describe different aspects of the same change. [Provider consolidation](#consolidating-table-providers) later removed the dedicated readers.

- [docs/archive/file-series-implementation-plan.md](../archive/file-series-implementation-plan.md) · [2025-07-21 · `de4feebd`](https://github.com/jmacd/watertown/blob/de4feebd07f488c3916d6dff099fab11c2b6dd9e/memory-bank/file-series-implementation-plan.md) from `memory-bank/` · [jmacd/watertown#10][pr10] on 2025-07-27
- [docs/archive/file-series-phase0-complete.md](../archive/file-series-phase0-complete.md) · [2025-07-22 · `765d428d`](https://github.com/jmacd/watertown/blob/765d428d89fade66b5a1b865104dd6005fa0e8d9/memory-bank/file-series-phase0-complete.md) from `memory-bank/` · [jmacd/watertown#10][pr10] on 2025-07-27
- [docs/archive/file-series-phase1-complete.md](../archive/file-series-phase1-complete.md) · [2025-07-22 · `e4542de9`](https://github.com/jmacd/watertown/blob/e4542de9d3a714732893f80a05537ebbe749f4e2/memory-bank/file-series-phase1-complete.md) from `memory-bank/` · [jmacd/watertown#10][pr10] on 2025-07-27
- [docs/archive/datafusion-integration-complete.md](../archive/datafusion-integration-complete.md) · [2025-07-23 · `199dcb00`](https://github.com/jmacd/watertown/blob/199dcb00453e78b2777e9460d17ccb941a93ada9/memory-bank/datafusion-integration-complete.md) from `memory-bank/` · [jmacd/watertown#10][pr10] on 2025-07-27
- [docs/archive/legacy-cleanup-complete.md](../archive/legacy-cleanup-complete.md) · [2025-07-23 · `199dcb00`](https://github.com/jmacd/watertown/blob/199dcb00453e78b2777e9460d17ccb941a93ada9/memory-bank/legacy-cleanup-complete.md) from `memory-bank/` · [jmacd/watertown#10][pr10] on 2025-07-27
- [docs/archive/phase2-datafusion-integration-complete.md](../archive/phase2-datafusion-integration-complete.md) · [2025-07-23 · `199dcb00`](https://github.com/jmacd/watertown/blob/199dcb00453e78b2777e9460d17ccb941a93ada9/memory-bank/phase2-datafusion-integration-complete.md) from `memory-bank/` · [jmacd/watertown#10][pr10] on 2025-07-27
- [docs/archive/filetable-implementation-complete.md](../archive/filetable-implementation-complete.md) · [2025-07-26 · `7304fe5f`](https://github.com/jmacd/watertown/blob/7304fe5fccadab25bf9fc1c5044dc3d5cfac517e/memory-bank/filetable-implementation-complete.md) from `memory-bank/` · [jmacd/watertown#10][pr10] on 2025-07-27

Related: [July readiness snapshot](#july-readiness-snapshot)

### July streaming cleanup

**Implemented.** [`674cfd5d`][674cfd5d] and [`8710c49a`][8710c49a] moved write callers toward streaming interfaces. The document's sweeping memory-safety claim is broader than those changes: [copy and writer work](#streaming-copy-and-the-writer-contract) and later export memory work were still necessary.

- [docs/archive/cleanup-plan.md](../archive/cleanup-plan.md) · [2025-07-22 · `ae1bba08`](https://github.com/jmacd/watertown/blob/ae1bba08d6f9a64eb7a70a8bcbdc2a9c3b1837dc/memory-bank/cleanup-plan.md) from `memory-bank/` · [jmacd/watertown#10][pr10] on 2025-07-27

### Consolidating table providers

**Implemented.** The plan began in July, moved between documentation trees, and was still being revised in September. [`a141ce05`][a141ce05] removed `TableTable` and [`9a8b438f`][9a8b438f] removed `NodeVersionTable`. Group the migration investigation with the original plan, rather than treating its inconclusive intermediate result as the outcome.

- [docs/archive/table-provider-architecture-plan.md](../archive/table-provider-architecture-plan.md) · [2025-07-25 · `3feb8f3b`](https://github.com/jmacd/watertown/blob/3feb8f3bc9a9a31659acd64e6a4445ad8ea78ba8/memory-bank/table-provider-architecture-plan.md) from `memory-bank/` · [jmacd/watertown#10][pr10] on 2025-07-27
- [docs/archive/nodeversion-table-migration-summary.md](../archive/nodeversion-table-migration-summary.md) · [2025-09-13 · `e0c9740b`](https://github.com/jmacd/watertown/blob/e0c9740be6e04c4c8b655ec38b0a69d595c61823/crates/docs/nodeversion-table-migration-summary.md) from `crates/docs/` · [jmacd/watertown#11][pr11] on 2025-09-15

Related: [Series tables and the first DataFusion readers](#series-tables-and-the-first-datafusion-readers) · [File and table duality](#file-and-table-duality)

### July duplication cleanup

**Partial.** [`7523cf88`][7523cf88] introduced shared command, error and test helpers. The report and initiative landed together. The [later duplication review](#duplication-review-and-guidance) found additional work, so this was a specific consolidation, not elimination of duplication across the project.

- [docs/archive/dry-migration-initiative.md](../archive/dry-migration-initiative.md) · [2025-07-26 · `7523cf88`](https://github.com/jmacd/watertown/blob/7523cf88d1bcbd9c41901026a207d378ee761916/memory-bank/dry-migration-initiative.md) from `memory-bank/` · [jmacd/watertown#10][pr10] on 2025-07-27
- [docs/archive/july25-refactor.md](../archive/july25-refactor.md) · [2025-07-26 · `057960d0`](https://github.com/jmacd/watertown/blob/057960d03dd17880ebb973e6e21f2597052b38b2/memory-bank/july25-refactor.md) from `memory-bank/` · [jmacd/watertown#10][pr10] on 2025-07-27

### Dynamic files

**Implemented.** A July plan in the foundation PR led to SQL-derived files ([`70883097`][70883097]) and the CSV factory ([`729cd4ff`][729cd4ff]) in the next PR. Separate the initial factory mechanism from [composing SQL-derived sources](#sql-derived-tables-and-series).

- [docs/archive/dynamic-file-plan.md](../archive/dynamic-file-plan.md) · [2025-07-26 · `c477d50d`](https://github.com/jmacd/watertown/blob/c477d50dccb42195479dca092162189a310d2f4e/memory-bank/dynamic-file-plan.md) from `memory-bank/` · [jmacd/watertown#10][pr10] on 2025-07-27

## Queries and transaction ownership

[Back to the index](README.md#queries-and-transactions)

### The two storage paths

**Partial.** The async-trait note was an initial diagnosis. Its companion traced the failing file reads to parallel memory and persistence paths. [`4dba5b6f`][4dba5b6f] changed both memory persistence and node handling; [backend conformance](#tinyfs-conformance-review) remained an issue the following year.

- [docs/archive/tinyfs-architecture-violation-diagnosis.md](../archive/tinyfs-architecture-violation-diagnosis.md) · [2025-07-30 · `96627403`](https://github.com/jmacd/watertown/blob/96627403859e9d741dd5813d1b34fe21dd70c834/memory-bank/tinyfs-architecture-violation-diagnosis.md) from `memory-bank/` · [jmacd/watertown#11][pr11] on 2025-09-15
- [docs/archive/tinyfs-async-trait-compilation-issue.md](../archive/tinyfs-async-trait-compilation-issue.md) · [2025-07-30 · `96627403`](https://github.com/jmacd/watertown/blob/96627403859e9d741dd5813d1b34fe21dd70c834/memory-bank/tinyfs-async-trait-compilation-issue.md) from `memory-bank/` · [jmacd/watertown#11][pr11] on 2025-09-15

Related: [June architecture cleanup](#june-architecture-cleanup)

### Streaming copy and the writer contract

**Implemented.** [`7b0e9b09`][7b0e9b09] revised copy and post-write time extraction; [`1013a81b`][1013a81b] changed the copy and cat paths again. The writer plan says January on its face, but the traced revision and the surrounding rewrite are in August. See the later streaming work in [`c6a549ec`][c6a549ec].

- [docs/archive/copy-command-memory-efficient-refactoring.md](../archive/copy-command-memory-efficient-refactoring.md) · [2025-08-03 · `4477e606`](https://github.com/jmacd/watertown/blob/4477e606ac42977086a7baa1bba815bd2fb5d0af/memory-bank/copy-command-memory-efficient-refactoring.md) from `memory-bank/` · [jmacd/watertown#11][pr11] on 2025-09-15
- [docs/archive/file-writer-redesign-plan.md](../archive/file-writer-redesign-plan.md) · [2025-08-10 · `26452e08`](https://github.com/jmacd/watertown/blob/26452e0850c05862c1e1a737ebafc6268e7ed01d/memory-bank/file-writer-redesign-plan.md) from `memory-bank/` · [jmacd/watertown#11][pr11] on 2025-09-15

Related: [The first CLI cleanup](#the-first-cli-cleanup) · [July streaming cleanup](#july-streaming-cleanup)

### HydroVu collection and the long-run experiment

**Partial.** The collector landed ([`33ad2990`][33ad2990]). Despite the test plan's "unstarted" heading, [`d7f84a26`][d7f84a26] added a collection runner. [`b37f536f`][b37f536f] later deleted that runner. This does not establish that every instrument completed a full historical replay. See [archive and resume](#hydrovu-archive-and-resume).

- [docs/archive/hydrovu-design.md](../archive/hydrovu-design.md) · [2025-08-06 · `3931bc6f`](https://github.com/jmacd/watertown/blob/3931bc6fe3bf31e6aec2ca23ca2f0173f9c2a3a6/memory-bank/hydrovu-design.md) from `memory-bank/` · [jmacd/watertown#11][pr11] on 2025-09-15
- [docs/archive/hydrovu-test-plan.md](../archive/hydrovu-test-plan.md) · [2025-08-17 · `ebe1f935`](https://github.com/jmacd/watertown/blob/ebe1f9357adf7a012436725f3c7985a98d426d1a/memory-bank/hydrovu-test-plan.md) from `memory-bank/` · [jmacd/watertown#11][pr11] on 2025-09-15

### The fallback audit

**Partial.** The scan instructions and first findings were revised as callers changed ([`fe838e32`][fe838e32], [`32649656`][32649656]). This was an early version of the distinction between missing data and failed reads that resurfaced in the [December cleanup](#december-2026-cleanup). Keep the [review rule](#storage-and-catalog-review-rule) available separately.

- [docs/archive/fallback-audit-findings.md](../archive/fallback-audit-findings.md) · [2025-08-07 · `649abbec`](https://github.com/jmacd/watertown/blob/649abbec155723db31858b3acaf533ffa3e3bc82/memory-bank/fallback-audit-findings.md) from `memory-bank/` · [jmacd/watertown#11][pr11] on 2025-09-15
- [docs/archive/fallback-scan-instructions.md](../archive/fallback-scan-instructions.md) · [2025-08-07 · `649abbec`](https://github.com/jmacd/watertown/blob/649abbec155723db31858b3acaf533ffa3e3bc82/memory-bank/fallback-scan-instructions.md) from `memory-bank/` · [jmacd/watertown#11][pr11] on 2025-09-15
- [docs/archive/fallback-audit-findings-updated.md](../archive/fallback-audit-findings-updated.md) · [2025-08-08 · `fe838e32`](https://github.com/jmacd/watertown/blob/fe838e325f48406b9d69b3318d5c49cf406b055a/memory-bank/fallback-audit-findings-updated.md) from `memory-bank/` · [jmacd/watertown#11][pr11] on 2025-09-15

### Steward and the transaction guard

**Implemented.** [`715c1b7d`][715c1b7d] introduced the guard; [`2956c04f`][2956c04f] migrated Ship, command and HydroVu callers. [`1b664185`][1b664185] reworked Steward again. This is the predecessor of [post-commit execution](#executable-factories-and-post-commit-work), not the later remote redesign.

- [docs/archive/steward-design.md](../archive/steward-design.md) · [2025-08-07 · `649abbec`](https://github.com/jmacd/watertown/blob/649abbec155723db31858b3acaf533ffa3e3bc82/crates/docs/steward-design.md) from `crates/docs/` · [jmacd/watertown#11][pr11] on 2025-09-15
- [docs/archive/transaction-guard-implementation-plan.md](../archive/transaction-guard-implementation-plan.md) · [2025-08-08 · `a39a1172`](https://github.com/jmacd/watertown/blob/a39a117204a54e498dcb3cbdbb2acb4a35cbc4fc/crates/docs/transaction-guard-implementation-plan.md) from `crates/docs/` · [jmacd/watertown#11][pr11] on 2025-09-15
- [docs/archive/legacy-transaction-removal-plan.md](../archive/legacy-transaction-removal-plan.md) · [2025-08-12 · `8748cebe`](https://github.com/jmacd/watertown/blob/8748cebe0fdba516186aa76e3ffbd94207eb94f8/crates/docs/legacy-transaction-removal-plan.md) from `crates/docs/` · [jmacd/watertown#11][pr11] on 2025-09-15
- [docs/archive/tlogfs-overview.md](../archive/tlogfs-overview.md) · [2025-08-31 · `d966286b`](https://github.com/jmacd/watertown/blob/d966286b17ea4e467a8708036d29956ae13a5c7a/crates/docs/tlogfs-overview.md) from `crates/docs/` · [jmacd/watertown#11][pr11] on 2025-09-15

Related: [Reusing Delta table state](#reusing-delta-table-state)

### Duplication review and guidance

**Partial.** Originally assistant instructions and a concrete TLogFS review. [`84ba6dfe`][84ba6dfe] consolidated some of the parallel APIs; the [December cleanup](#december-2026-cleanup) later formalized the shared-owner rule in [`46e4c299`][46e4c299]. Keep these as evidence of earlier attempts rather than another source of active instructions.

- [docs/anti-duplication.md](../anti-duplication.md) · [2025-08-30 · `35918b26`](https://github.com/jmacd/watertown/blob/35918b2643184224faf4c68183b89ba140d49da6/.github/instructions/anti-duplication.md) from `.github/instructions/` · [jmacd/watertown#11][pr11] on 2025-09-15
- [docs/archive/current-duplication-items.md](../archive/current-duplication-items.md) · [2025-09-14 · `7dea51bc`](https://github.com/jmacd/watertown/blob/7dea51bc3c234fb01606b3e5c3838d427f12b4be/crates/docs/anti-duplication-analysis.md) from `crates/docs/anti-duplication-analysis.md` · [jmacd/watertown#11][pr11] on 2025-09-15

Related: [July duplication cleanup](#july-duplication-cleanup)

### SQL-derived tables and series

**Implemented.** [`d75eff3d`][d75eff3d] split table and series outputs. Chaining required dynamic inputs to be queryable too; [`bef7eaf1`][bef7eaf1] exercised column assembly and [`b6c9de65`][b6c9de65] later moved the implementation into the [provider crate](#the-provider-crate).

- [docs/archive/sql-derived-design.md](../archive/sql-derived-design.md) · [2025-09-02 · `dd13ec4a`](https://github.com/jmacd/watertown/blob/dd13ec4aae86fc466aecb20512f6963f65a9c812/crates/docs/sql-derived-design.md) from `crates/docs/` · [jmacd/watertown#11][pr11] on 2025-09-15
- [docs/archive/sql-derived-chaining-problem.md](../archive/sql-derived-chaining-problem.md) · [2025-09-14 · `885880fe`](https://github.com/jmacd/watertown/blob/885880fe2b3d4b5edb28a068a1bf15ae9d63256a/crates/docs/sql-derived-chaining-problem.md) from `crates/docs/` · [jmacd/watertown#11][pr11] on 2025-09-15

Related: [Dynamic files](#dynamic-files)

### Inspecting transactions with show

**Partial.** [`6038b510`][6038b510] reworked `show` after the readability and identification review. [`55cd6e10`][55cd6e10] added brief output. The later log and identity changes in [`c14d3547`][c14d3547] are follow-ups, not proof of every item in the original list.

- [docs/archive/show-command-improvements.md](../archive/show-command-improvements.md) · [2025-09-03 · `02430214`](https://github.com/jmacd/watertown/blob/024302143b21cb8469f7947f4cd636d61b8d723e/crates/docs/show-command-improvements.md) from `crates/docs/` · [jmacd/watertown#11][pr11] on 2025-09-15

### File and table duality

**Implemented, later revised.** [`8966a307`][8966a307] changed file-table integration while the redundant providers were being removed. [`139bb586`][139bb586] later moved the query provider down a layer. Compare [table providers](#consolidating-table-providers) and [the provider crate](#the-provider-crate).

- [docs/archive/tinyfs-datafusion-integration.md](../archive/tinyfs-datafusion-integration.md) · [2025-09-05 · `f6ca184e`](https://github.com/jmacd/watertown/blob/f6ca184e38667b60f63a606ad45bf3546955b59f/crates/docs/tinyfs-datafusion-integration.md) from `crates/docs/` · [jmacd/watertown#11][pr11] on 2025-09-15

### Time overlap detection and manual bounds

**Superseded.** [`e15cae8d`][e15cae8d] and [`9a8b438f`][9a8b438f] show the override and overlap work. [`e404217a`][e404217a] explicitly removed the manual bounds feature; [`3bdb08ec`][3bdb08ec] recorded and replicated event-time metadata instead. This was a shipped mechanism subsequently withdrawn, not an unimplemented draft.

- [docs/archive/temporal-overlap-detection.md](../archive/temporal-overlap-detection.md) · [2025-09-07 · `97b5312c`](https://github.com/jmacd/watertown/blob/97b5312c66371f8a65149ea6ee57d39d571bce0d/crates/docs/temporal-overlap-detection.md) from `crates/docs/` · [jmacd/watertown#11][pr11] on 2025-09-15
- [docs/archive/temporal-filter-debug.md](../archive/temporal-filter-debug.md) · [2025-09-12 · `8e45301c`](https://github.com/jmacd/watertown/blob/8e45301c7276edd80d9e923cbad857b5b5c2c889/crates/docs/temporal-filter-debug.md) from `crates/docs/` · [jmacd/watertown#11][pr11] on 2025-09-15

Related: [Partition-aware metadata lookup](#partition-aware-metadata-lookup)

### September development and debugging notes

**Record.** A cluster of startup, component and troubleshooting guides accompanied the temporal-filter investigation ([`8e45301c`][8e45301c], [`e0c9740b`][e0c9740b]). The system-patterns note continued through the provider work. These are historical development practices, not current instructions; see [the architecture guide](../manual/guides/architecture.md).

- [docs/archive/ai-quick-start.md](../archive/ai-quick-start.md) · [2025-09-12 · `8e45301c`](https://github.com/jmacd/watertown/blob/8e45301c7276edd80d9e923cbad857b5b5c2c889/crates/docs/ai-quick-start.md) from `crates/docs/` · [jmacd/watertown#11][pr11] on 2025-09-15
- [docs/archive/complexity-management-guide.md](../archive/complexity-management-guide.md) · [2025-09-12 · `8e45301c`](https://github.com/jmacd/watertown/blob/8e45301c7276edd80d9e923cbad857b5b5c2c889/crates/docs/complexity-management-guide.md) from `crates/docs/` · [jmacd/watertown#11][pr11] on 2025-09-15
- [docs/archive/component-relationships.md](../archive/component-relationships.md) · [2025-09-12 · `8e45301c`](https://github.com/jmacd/watertown/blob/8e45301c7276edd80d9e923cbad857b5b5c2c889/crates/docs/component-relationships.md) from `crates/docs/` · [jmacd/watertown#11][pr11] on 2025-09-15
- [docs/archive/session-startup-instructions.md](../archive/session-startup-instructions.md) · [2025-09-12 · `8e45301c`](https://github.com/jmacd/watertown/blob/8e45301c7276edd80d9e923cbad857b5b5c2c889/crates/docs/session-startup-instructions.md) from `crates/docs/` · [jmacd/watertown#11][pr11] on 2025-09-15
- [docs/archive/troubleshooting-guide.md](../archive/troubleshooting-guide.md) · [2025-09-12 · `8e45301c`](https://github.com/jmacd/watertown/blob/8e45301c7276edd80d9e923cbad857b5b5c2c889/crates/docs/troubleshooting-guide.md) from `crates/docs/` · [jmacd/watertown#11][pr11] on 2025-09-15
- [docs/large-output-debugging.md](../large-output-debugging.md) · [2025-09-13 · `e0c9740b`](https://github.com/jmacd/watertown/blob/e0c9740be6e04c4c8b655ec38b0a69d595c61823/crates/docs/large-output-debugging.md) from `crates/docs/` · [jmacd/watertown#11][pr11] on 2025-09-15
- [docs/watertown-system-patterns.md](../watertown-system-patterns.md) · [2025-09-30 · `e0ea8fd2`](https://github.com/jmacd/watertown/blob/e0ea8fd2f77b30e37fb8e9fac77784d27cb3304d/docs/duckpond-system-patterns.md) from `docs/duckpond-system-patterns.md` · [jmacd/watertown#13][pr13] on 2025-10-03

### Partition-aware metadata lookup

**Implemented, later revised.** [`885880fe`][885880fe] addressed full scans in the period of temporal overrides. The specific override mechanism was later [removed](#time-overlap-detection-and-manual-bounds); [`7fbf1c29`][7fbf1c29] revisited how much metadata a latest-record lookup needs.

- [docs/archive/deltalake-partition-pruning-fix.md](../archive/deltalake-partition-pruning-fix.md) · [2025-09-14 · `7dea51bc`](https://github.com/jmacd/watertown/blob/7dea51bc3c234fb01606b3e5c3838d427f12b4be/crates/docs/deltalake-partition-pruning-fix.md) from `crates/docs/` · [jmacd/watertown#11][pr11] on 2025-09-15

### Time-bucketed reductions

**Implemented.** The first dynamic directory ([`f16a8b28`][f16a8b28]) exposed problems reading derived inputs. The implementation changed in [`adaa4c8c`][adaa4c8c], [`c029611a`][c029611a] and [`3a1b2b28`][3a1b2b28]. [Incremental rollups](#incremental-rollups) and their storage policy are separate, later efforts.

- [docs/archive/temporal-reduce-implementation-summary.md](../archive/temporal-reduce-implementation-summary.md) · [2025-09-16 · `f16a8b28`](https://github.com/jmacd/watertown/blob/f16a8b283e522e0d9ba5c4964f34719268165979/crates/docs/temporal-reduce-implementation-summary.md) from `crates/docs/` · [jmacd/watertown#12][pr12] on 2025-09-27
- [docs/archive/temporal-reduce-debugging-summary.md](../archive/temporal-reduce-debugging-summary.md) · [2025-09-17 · `ffabb52b`](https://github.com/jmacd/watertown/blob/ffabb52bfab19eaa19f5dc3968e2dc1de87ed3f4/crates/docs/temporal-reduce-debugging-summary.md) from `crates/docs/` · [jmacd/watertown#12][pr12] on 2025-09-27
- [docs/archive/temporal-reduce-pattern-project.md](../archive/temporal-reduce-pattern-project.md) · [2025-09-30 · `e0ea8fd2`](https://github.com/jmacd/watertown/blob/e0ea8fd2f77b30e37fb8e9fac77784d27cb3304d/docs/temporal-reduce-pattern-project.md) from `docs/` · [jmacd/watertown#13][pr13] on 2025-10-03

### Logging migration

**Implemented.** [`00d217b8`][00d217b8] replaced the earlier logging framework across the workspace. [`f13fcab0`][f13fcab0] and [`1e40b72a`][1e40b72a] followed with call-site cleanup. The audit is a migration record, not a current logging specification.

- [docs/archive/log-migration-audit.md](../archive/log-migration-audit.md) · [2025-09-19 · `00d217b8`](https://github.com/jmacd/watertown/blob/00d217b83f066b09a5441a0bd5f86b0a3aecd95a/crates/docs/log-migration-audit.md) from `crates/docs/` · [jmacd/watertown#12][pr12] on 2025-09-27

### Parallel test isolation

**Record.** The test-practices note records failures caused by hardcoded paths and recommends per-test directories. Its audit is historical; no claim that every test was converted. Compare the isolated directories in [the post-commit fixture](../../crates/cmd/tests/monitor_post_commit.rs).

- [docs/archive/testing-best-practices.md](../archive/testing-best-practices.md) · [2025-09-19 · `e57c1271`](https://github.com/jmacd/watertown/blob/e57c1271d2036c7a50b473381c0b3c3afb545836/crates/docs/testing-best-practices.md) from `crates/docs/` · [jmacd/watertown#12][pr12] on 2025-09-27

### A single file identity

**Partial.** The proposal catalogued repeated node and partition plumbing. [`d673ab02`][d673ab02] introduced `FileID`; [TinyFS node definitions](../../crates/tinyfs/src/node.rs) show what survived. This supports the identity goal, not every proposed builder or helper API.

- [docs/archive/api-simplification-analysis.md](../archive/api-simplification-analysis.md) · [2025-09-19 · `67db068a`](https://github.com/jmacd/watertown/blob/67db068aec3d9d43105f767b29b14be8cbd38f23/crates/docs/api-simplification-analysis.md) from `crates/docs/` · [jmacd/watertown#12][pr12] on 2025-09-27

Related: [Node identity and directory placement](#node-identity-and-directory-placement)

### Partitioned export and templates

**Implemented, later revised.** SQL export developed into a multi-stage pipeline ([`035abc38`][035abc38], [`8207f417`][8207f417]). Duplicate partitions and missing timestamps prompted [`bf489734`][bf489734] and [`cba29247`][cba29247]. The template retrospective was written at retirement, not inception: [Sitegen](#sitegen-and-the-caspar-site) took over page rendering while Parquet export survived.

- [docs/archive/pond-export-sql-copy-plan.md](../archive/pond-export-sql-copy-plan.md) · [2025-09-19 · `6152d0dc`](https://github.com/jmacd/watertown/blob/6152d0dcdc3a123323138142a76bdb429a9f8ea5/crates/docs/pond-export-implementation-plan.md) from `crates/docs/pond-export-implementation-plan.md` · [jmacd/watertown#12][pr12] on 2025-09-27
- [docs/archive/pond-export-multi-stage-plan.md](../archive/pond-export-multi-stage-plan.md) · [2025-09-19 · `0b049e47`](https://github.com/jmacd/watertown/blob/0b049e47225d163909bb8bf71b539144d101bdf8/crates/docs/pond-export-multi-stage-plan.md) from `crates/docs/` · [jmacd/watertown#12][pr12] on 2025-09-27
- [docs/archive/export-duplication-analysis.md](../archive/export-duplication-analysis.md) · [2025-09-23 · `ee3248db`](https://github.com/jmacd/watertown/blob/ee3248dba9be1d4a4137392aaf0a6d4252612ff0/crates/docs/export-duplication-analysis.md) from `crates/docs/` · [jmacd/watertown#12][pr12] on 2025-09-27
- [docs/archive/export-debug-progress-summary.md](../archive/export-debug-progress-summary.md) · [2025-09-24 · `3ad24c6d`](https://github.com/jmacd/watertown/blob/3ad24c6d0fce1adf3a8ff069ac6b4f639d1407a7/crates/docs/export-debug-progress-summary.md) from `crates/docs/` · [jmacd/watertown#12][pr12] on 2025-09-27
- [docs/archive/export-timestamp-regression-analysis.md](../archive/export-timestamp-regression-analysis.md) · [2025-10-03 · `20fce11f`](https://github.com/jmacd/watertown/blob/20fce11f45c85b00d24cb2f28fbcfec157dd0419/docs/export-timestamp-regression-analysis.md) from `docs/` · [jmacd/watertown#13][pr13] on 2025-10-03
- [docs/archive/template-variables-and-factory.md](../archive/template-variables-and-factory.md) · [2026-02-20 · `632557d5`](https://github.com/jmacd/watertown/blob/632557d5bee6114b054421a4e9ca3556a5d882d3/docs/archive/template-variables-and-factory.md) · [jmacd/watertown#52][pr52] on 2026-02-22

Related: [Non-null series timestamps](#non-null-series-timestamps)

### Measuring derived-query cost

**Partial.** [`b247a9d6`][b247a9d6] recorded the SQL-derived slowdown and [`1569ace1`][1569ace1] introduced caching work. The benchmark was a start, not evidence for every target in the proposal. [Repeated record queries](#repeated-record-queries) exposed further cost.

- [docs/archive/performance-optimization-plan.md](../archive/performance-optimization-plan.md) · [2025-10-02 · `64903251`](https://github.com/jmacd/watertown/blob/6490325156a1d12e1dc177a303f377516533d344/docs/performance-optimization-plan.md) from `docs/` · [jmacd/watertown#13][pr13] on 2025-10-03

## From individual queries to a working pond

[Back to the index](README.md#pipelines-and-replication)

### Real and dynamic directories

**Implemented.** The audit and repair report accompanied [`f3bda5d4`][f3bda5d4]. [`1a9c9034`][1a9c9034] separated real directory handling, and [`e74556bb`][e74556bb] added a regression case for duplicate entries. The [directory snapshot redesign](#directory-snapshots-and-pending-state) subsequently changed how edits were accumulated.

- [docs/archive/directory-contents-handling-audit.md](../archive/directory-contents-handling-audit.md) · [2025-10-06 · `f3bda5d4`](https://github.com/jmacd/watertown/blob/f3bda5d4b4eef45f9bc4b0c0c465f3ce65610bcf/docs/directory-contents-handling-audit.md) from `docs/` · [jmacd/watertown#14][pr14] on 2025-11-12
- [docs/archive/directory-contents-handling.md](../archive/directory-contents-handling.md) · [2025-10-06 · `f3bda5d4`](https://github.com/jmacd/watertown/blob/f3bda5d4b4eef45f9bc4b0c0c465f3ce65610bcf/docs/directory-contents-handling.md) from `docs/` · [jmacd/watertown#14][pr14] on 2025-11-12
- [docs/archive/directory-entry-duplicate-bug-fix.md](../archive/directory-entry-duplicate-bug-fix.md) · [2025-10-12 · `d79047ec`](https://github.com/jmacd/watertown/blob/d79047ec44554f33637a13af76514b9bb5f0a0f8/docs/directory-entry-duplicate-bug-fix.md) from `docs/` · [jmacd/watertown#14][pr14] on 2025-11-12

### Non-null series timestamps

**Implemented.** After the [export regression](#partitioned-export-and-templates), [`1387b645`][1387b645] tightened timestamps and [`6749aa26`][6749aa26] recorded the fix. This concerns the timestamp column, distinct from the later treatment of valid messages containing no samples.

- [docs/archive/nullable-timestamp-fix.md](../archive/nullable-timestamp-fix.md) · [2025-10-08 · `6749aa26`](https://github.com/jmacd/watertown/blob/6749aa263eb5bb223c0c48f698a1410d9f5c5bbc/docs/nullable-timestamp-fix.md) from `docs/` · [jmacd/watertown#14][pr14] on 2025-11-12

### Transaction sequences and Delta versions

**Implemented, later revised.** The source contains two overlapping drafts and contradictory dates. [`1b664185`][1b664185] and [`da4ba03d`][da4ba03d] anchor the Steward changes; [`fbc33b43`][fbc33b43] later threaded the actual finalized version through commit. Compare [the original allocation proposal](#allocating-transaction-numbers).

- [docs/archive/transaction-version-mapping.md](../archive/transaction-version-mapping.md) · [2025-10-12 · `d79047ec`](https://github.com/jmacd/watertown/blob/d79047ec44554f33637a13af76514b9bb5f0a0f8/docs/transaction-version-mapping.md) from `docs/` · [jmacd/watertown#14][pr14] on 2025-11-12

### Executable factories and post-commit work

**Implemented.** [`907c18d6`][907c18d6] introduced execution support, [`25120f5f`][25120f5f] connected HydroVu, and [`9292415c`][9292415c] began Steward dispatch. [`b487ea3f`][b487ea3f] added subcommands. The queue became the basis for [post-commit monitoring](#post-commit-monitoring).

- [docs/archive/run-config-factory-design.md](../archive/run-config-factory-design.md) · [2025-10-16 · `9b4e4421`](https://github.com/jmacd/watertown/blob/9b4e4421cddaa8a57cd3cb3581c794a2ba6064e5/docs/run-config-factory-design.md) from `docs/` · [jmacd/watertown#14][pr14] on 2025-11-12
- [docs/archive/steward-run-factory.md](../archive/steward-run-factory.md) · [2025-10-19 · `9292415c`](https://github.com/jmacd/watertown/blob/9292415c00feb101493c7d84d48926f49be62354/docs/steward-run-factory.md) from `docs/` · [jmacd/watertown#14][pr14] on 2025-11-12
- [docs/archive/factory-subcommands.md](../archive/factory-subcommands.md) · [2025-10-26 · `b487ea3f`](https://github.com/jmacd/watertown/blob/b487ea3fd52e182e8d9a60d00eaf8194e305ce8e/docs/factory-subcommands.md) from `docs/` · [jmacd/watertown#14][pr14] on 2025-11-12

Related: [Steward and the transaction guard](#steward-and-the-transaction-guard) · [External programs as factories](#external-programs-as-factories)

### Control-table lifecycle

**Implemented, later revised.** [`6028511f`][6028511f] added control-table and CLI work, followed by [`91fcb440`][91fcb440] and [`c310004a`][c310004a]. The November proposal raised pond isolation and initialization questions. The later [remote redesign](#remote-redesign-and-operator-cutover) replaced the implementation with [`85eba5c4`][85eba5c4] and per-pond partitioning.

- [docs/archive/control-table-redesign.md](../archive/control-table-redesign.md) · [2025-10-19 · `6028511f`](https://github.com/jmacd/watertown/blob/6028511fa860574c82e429463ccedc195ce8c453/docs/control-table-redesign.md) from `docs/` · [jmacd/watertown#14][pr14] on 2025-11-12
- [docs/archive/steward-pond-control.md](../archive/steward-pond-control.md) · [2025-10-19 · `6028511f`](https://github.com/jmacd/watertown/blob/6028511fa860574c82e429463ccedc195ce8c453/docs/steward-pond-control.md) from `docs/` · [jmacd/watertown#14][pr14] on 2025-11-12
- [docs/archive/control-table-refactoring-plan.md](../archive/control-table-refactoring-plan.md) · [2025-11-06 · `89a60040`](https://github.com/jmacd/watertown/blob/89a6004056db6927ed3384e353ee7dfcaeef505c/docs/control-table-refactoring-plan.md) from `docs/` · [jmacd/watertown#14][pr14] on 2025-11-12

### First backup and replica protocol

**Superseded.** [`29a24e5b`][29a24e5b] and [`e46bac2d`][e46bac2d] show restore and replication work; [`5a04458f`][5a04458f] changed remote configuration to URLs. The original tar-and-compression proposal is not the later [chunked Parquet protocol](#remote-backup-in-chunked-parquet).

- [docs/archive/remote-backup-design.md](../archive/remote-backup-design.md) · [2025-10-20 · `5f44817f`](https://github.com/jmacd/watertown/blob/5f44817f51d89a9a286be9a419d044dec69b460b/docs/remote-backup-design.md) from `docs/` · [jmacd/watertown#14][pr14] on 2025-11-12
- [docs/archive/remote-restore-replication-design.md](../archive/remote-restore-replication-design.md) · [2025-10-22 · `29a24e5b`](https://github.com/jmacd/watertown/blob/29a24e5b006a5dea65aa1fe8c2680b79f8b345d8/docs/remote-restore-replication-design.md) from `docs/` · [jmacd/watertown#14][pr14] on 2025-11-12
- [docs/archive/remote-config-url-migration.md](../archive/remote-config-url-migration.md) · [2025-10-28 · `5a04458f`](https://github.com/jmacd/watertown/blob/5a04458f911dbf58837b4aebf99540f9a9249046/docs/remote-config-url-migration.md) from `docs/` · [jmacd/watertown#14][pr14] on 2025-11-12

### Joining time series

**Implemented.** [`0b35178b`][0b35178b] introduced the join factory and [`36798b45`][36798b45] exercised it. Later, [`fb635d25`][fb635d25] and [`a069e67e`][a069e67e] handled empty matches and repeated registration. See [the current join contract](../../crates/provider/src/factory/timeseries_join/documentation.md).

- [docs/archive/timeseries-join-factory.md](../archive/timeseries-join-factory.md) · [2025-11-13 · `0b35178b`](https://github.com/jmacd/watertown/blob/0b35178b5d647f35588ccf9be5f543f6bacd7664/docs/timeseries-join-factory.md) from `docs/` · [jmacd/watertown#15][pr15] on 2025-12-19
- [docs/archive/timeseries-join-implementation.md](../archive/timeseries-join-implementation.md) · [2025-12-06 · `2ae64d56`](https://github.com/jmacd/watertown/blob/2ae64d56fe349ab766a181e9635771b0454f6d06/docs/timeseries-join-implementation.md) from `docs/` · [jmacd/watertown#15][pr15] on 2025-12-19

### The provider crate

**Implemented.** The original plan and architecture snapshot preceded much of the move. [`ea755072`][ea755072] moved dynamic directories, [`2125ef99`][2125ef99] moved queryable files and [`b9e70dd0`][b9e70dd0] moved more factories. [`7f944774`][7f944774] brought the format-provider work to main. The plan's January update stamp conflicts with the November origin.

- [docs/archive/duckpond-architecture.md](../archive/duckpond-architecture.md) · [2025-11-16 · `31ba2b3c`](https://github.com/jmacd/watertown/blob/31ba2b3c6b193c8d82151e1ad71ef7843ce8c868/docs/duckpond-architecture.md) from `docs/` · [jmacd/watertown#15][pr15] on 2025-12-19
- [docs/archive/provider-crate-plan.md](../archive/provider-crate-plan.md) · [2025-11-16 · `31ba2b3c`](https://github.com/jmacd/watertown/blob/31ba2b3c6b193c8d82151e1ad71ef7843ce8c868/docs/provider-crate-plan.md) from `docs/` · [jmacd/watertown#15][pr15] on 2025-12-19
- [docs/archive/dynamic-node-architecture.md](../archive/dynamic-node-architecture.md) · [2025-12-02 · `aae78374`](https://github.com/jmacd/watertown/blob/aae78374adaa8cdcc615caa3f924efe6750d6236/docs/dynamic-node-architecture.md) from `docs/` · [jmacd/watertown#15][pr15] on 2025-12-19
- [docs/archive/provider-crate-migration-report.md](../archive/provider-crate-migration-report.md) · [2025-12-07 · `2125ef99`](https://github.com/jmacd/watertown/blob/2125ef9984a3cd6d646ab315724ed6686a429bcc/docs/provider-crate-migration-report.md) from `docs/` · [jmacd/watertown#15][pr15] on 2025-12-19

Related: [SQL-derived tables and series](#sql-derived-tables-and-series) · [File and table duality](#file-and-table-duality)

### Missing columns in time-series pivots

**Implemented with a different approach.** The "dead end" was one approach, not the end of the feature. [`33cc47c1`][33cc47c1] added a null-padding provider, [the transform](../../crates/provider/src/transform/null_padding.rs) survives, and [`a135b315`][a135b315] later checked pivot behavior under the typed query foundation.

- [docs/archive/timeseries-pivot-null-padding-dead-end.md](../archive/timeseries-pivot-null-padding-dead-end.md) · [2025-11-18 · `575b8741`](https://github.com/jmacd/watertown/blob/575b8741a20c859243da2fd5a579d8cdcc2b2415/docs/timeseries-pivot-null-padding-dead-end.md) from `docs/` · [jmacd/watertown#15][pr15] on 2025-12-19
- [docs/archive/null-padding-integration-status.md](../archive/null-padding-integration-status.md) · [2025-11-19 · `12cc96c5`](https://github.com/jmacd/watertown/blob/12cc96c573d5d58ff733621be904ff0fd3af4fa6/docs/null-padding-integration-status.md) from `docs/` · [jmacd/watertown#15][pr15] on 2025-12-19

Related: [Typed incremental queries](#typed-incremental-queries)

### Repeated record queries

**Partial.** The two reports count different workloads. [`34511601`][34511601] removed a version listing, [`645e8234`][645e8234] added batch loading and [`7fbf1c29`][7fbf1c29] later narrowed metadata reads. Preserve the tracing recipe with these measurements, not as evidence that all proposed optimizations shipped.

- [docs/archive/query-records-optimization.md](../archive/query-records-optimization.md) · [2025-11-19 · `5bff5cff`](https://github.com/jmacd/watertown/blob/5bff5cffac94a0260a073efd2afbac24637bb00e/docs/query-records-optimization.md) from `docs/` · [jmacd/watertown#15][pr15] on 2025-12-19
- [docs/archive/query-repetition-analysis-session.md](../archive/query-repetition-analysis-session.md) · [2025-11-19 · `5bff5cff`](https://github.com/jmacd/watertown/blob/5bff5cffac94a0260a073efd2afbac24637bb00e/docs/query-repetition-analysis-session.md) from `docs/` · [jmacd/watertown#15][pr15] on 2025-12-19
- [docs/archive/perf-trace-quickstart.md](../archive/perf-trace-quickstart.md) · [2025-11-21 · `adf47db1`](https://github.com/jmacd/watertown/blob/adf47db1ac490b38c7749b982270b72fd98b165a/docs/perf-trace-quickstart.md) from `docs/` · [jmacd/watertown#15][pr15] on 2025-12-19
- [docs/archive/query-optimization-opportunities.md](../archive/query-optimization-opportunities.md) · [2025-12-02 · `aae78374`](https://github.com/jmacd/watertown/blob/aae78374adaa8cdcc615caa3f924efe6750d6236/docs/query-optimization-opportunities.md) from `docs/` · [jmacd/watertown#15][pr15] on 2025-12-19

Related: [Measuring derived-query cost](#measuring-derived-query-cost)

### Directory snapshots and pending state

**Implemented.** [`af023caa`][af023caa] moved toward one directory record instead of replaying every edit. [`86dc950d`][86dc950d] changed directory entries and [`aae78374`][aae78374] reworked state across TinyFS and TLogFS. The second plan addresses duplicate writes in the first design.

- [docs/archive/directory-storage-redesign-plan.md](../archive/directory-storage-redesign-plan.md) · [2025-11-21 · `4544125a`](https://github.com/jmacd/watertown/blob/4544125a5635255891112dd01eeecc511b23cf56/docs/directory-storage-redesign-plan.md) from `docs/` · [jmacd/watertown#15][pr15] on 2025-12-19
- [docs/archive/tlogfs-directory-state-redesign.md](../archive/tlogfs-directory-state-redesign.md) · [2025-12-02 · `aae78374`](https://github.com/jmacd/watertown/blob/aae78374adaa8cdcc615caa3f924efe6750d6236/docs/tlogfs-directory-state-redesign.md) from `docs/` · [jmacd/watertown#15][pr15] on 2025-12-19

Related: [Consolidating OpLog and TLogFS](#consolidating-oplog-and-tlogfs) · [Real and dynamic directories](#real-and-dynamic-directories)

### Remote backup in chunked Parquet

**Superseded.** [`19f9f574`][19f9f574], [`a9eff37c`][a9eff37c] and [`6df5847a`][6df5847a] put a remote factory and chunking on Delta. This followed [the first backup protocol](#first-backup-and-replica-protocol). [`e62083d8`][e62083d8] later removed the old remote crate, not the need to transfer large files.

- [docs/archive/remote-backup-chunked-parquet-design.md](../archive/remote-backup-chunked-parquet-design.md) · [2025-12-21 · `1c000293`](https://github.com/jmacd/watertown/blob/1c00029335968eaa116c5f95476467c599ec13b7/docs/remote-backup-chunked-parquet-design.md) from `docs/` · [jmacd/watertown#42][pr42] on 2025-12-28
- [docs/archive/remote-backup-architecture.md](../archive/remote-backup-architecture.md) · [2025-12-23 · `6df5847a`](https://github.com/jmacd/watertown/blob/6df5847a3c9fc004aeddf14bb78435f5f7485e70/docs/remote-backup-architecture.md) from `docs/` · [jmacd/watertown#42][pr42] on 2025-12-28

### TinyFS Parquet interface

**Record.** [`85e122ab`][85e122ab] describes the implementation after the [first Arrow work](#arrow-batches-and-streaming-parquet). It records the module's responsibilities; [`2d557429`][2d557429] later changed series writes to stream.

- [docs/archive/parquet-module-design.md](../archive/parquet-module-design.md) · [2025-12-27 · `85e122ab`](https://github.com/jmacd/watertown/blob/85e122ab3175ddc2be2b110dd94c52f2832e10e7/docs/parquet-module-design.md) from `docs/` · [jmacd/watertown#42][pr42] on 2025-12-28

## Running real workloads

[Back to the index](README.md#from-experiments-to-sites)

### Chunked local files

**Implemented.** The January note still says "Planning", but [`7c5b9a3f`][7c5b9a3f] wrote large files as Parquet. [The large-file writer](../../crates/tlogfs/src/large_files.rs) uses the [chunk writer](../../crates/utilities/src/chunked_files.rs). Later, [`fe614cfe`][fe614cfe] kept external blobs out of the main content push.

- [docs/archive/large-file-parquet-storage-design.md](../archive/large-file-parquet-storage-design.md) · [2026-01-02 · `92088660`](https://github.com/jmacd/watertown/blob/920886608b9fd6e940713659997a75d781a847a3/docs/large-file-parquet-storage-design.md) from `docs/` · [jmacd/watertown#45][pr45] on 2026-02-01

Related: [External large files](#external-large-files)

### Ingesting rotating logs

**Implemented.** [`8f380634`][8f380634] exercised the first ingestion path; [`3af0e302`][3af0e302] added rename handling. Prefix checks were [reworked in July](#incremental-log-prefix-verification); [`51622cb4`][51622cb4] fixed the accounting of a rotated tail. This is the writer the [five-minute proposal](#five-minute-water-monitoring) would schedule.

- [docs/archive/logfile-ingestion-factory-design.md](../archive/logfile-ingestion-factory-design.md) · [2026-01-02 · `bc6dbfa3`](https://github.com/jmacd/watertown/blob/bc6dbfa362318e60d3574cc93a0286427563490b/docs/logfile-ingestion-factory-design.md) from `docs/` · [jmacd/watertown#45][pr45] on 2026-02-01

### Streaming integrity with Bao

**Implemented.** The transition to BLAKE3 and Bao ([`346e1190`][346e1190], [`05087646`][05087646]) enabled verification without retaining the entire input. See the [validating reader](../../crates/tinyfs/src/bao_validating_reader.rs) and [incremental outboard](../../crates/utilities/src/bao_outboard.rs). This fed both large-file storage and rotating-log ingestion.

- [docs/archive/blake3-bao-tree-encoding-validation.md](../archive/blake3-bao-tree-encoding-validation.md) · [2026-01-03 · `8d4c18b5`](https://github.com/jmacd/watertown/blob/8d4c18b5b9952fa2fcee3edd296ed3703219fd73/docs/blake3-bao-tree-encoding-validation.md) from `docs/` · [jmacd/watertown#45][pr45] on 2026-02-01
- [docs/archive/bao-tree-design.md](../archive/bao-tree-design.md) · [2026-01-05 · `1dac8286`](https://github.com/jmacd/watertown/blob/1dac8286aa1c297e985f9c62b9b5a1b843cdd349/docs/bao-tree-design.md) from `docs/` · [jmacd/watertown#45][pr45] on 2026-02-01

Related: [Incremental log prefix verification](#incremental-log-prefix-verification)

### CLI usability experiments

**Partial.** The first [CLI reference](#cli-compatibility-index) and experiments appeared together. `pond cat --sql` survives with `--query` as an alias, and `copy` documents the host prefix in [the command definitions](../../crates/cmd/src/cli.rs). The proposed root-list diagnostic needs separate confirmation.

- [docs/archive/cli-improvements.md](../archive/cli-improvements.md) · [2026-02-03 · `9775becb`](https://github.com/jmacd/watertown/blob/9775becb2c9a22d4d19aa05c67dce7aa822d6f01/docs/cli-improvements.md) from `docs/` · [jmacd/watertown#46][pr46] on 2026-02-04

### Sitegen and the Caspar site

**Implemented.** [`25e10deb`][25e10deb] and [`e44b8019`][e44b8019] introduced the generator and fixtures, [`700302e5`][700302e5] followed with the site work, and [`1fa8d2d3`][1fa8d2d3] added nested sites. The original design's library choices describe a particular iteration. See [the earlier template path](#partitioned-export-and-templates) and [the actual site integration](https://github.com/jmacd/caspar.water/commit/3cc0422).

- [docs/sitegen-design.md](../sitegen-design.md) · [2026-02-06 · `19b6efcc`](https://github.com/jmacd/watertown/blob/19b6efccf7344ed08dc49d4c19408e18d5f553cb/docs/sitegen-design.md) · [jmacd/watertown#47][pr47] on 2026-02-09
- [docs/archive/caspar-water-site-design.md](../archive/caspar-water-site-design.md) · [2026-02-17 · `4bba9685`](https://github.com/jmacd/watertown/blob/4bba9685cbe47d65be442db77a11793c40389ab6/docs/caspar-water-site-design.md) from `docs/` · [jmacd/watertown#52][pr52] on 2026-02-22

### HydroVu archive and resume

**Partial.** [`859e03a5`][859e03a5] added archive, [`6cdaca33`][6cdaca33] coupled it to copy-out and [`66327ef2`][66327ef2] recorded a successful archive. [`b612fc43`][b612fc43] added read-time casts; [`8e11d561`][8e11d561] and [`ba79172b`][ba79172b] show how resume changed. The reverse cast was explicitly deferred. This follows [the original collection work](#hydrovu-collection-and-the-long-run-experiment).

Companion outside the Markdown inventory: [hydrovu-archive-sites.sh](../archive/hydrovu-archive-sites.sh), first added as [noyo/archive-sites.sh](https://github.com/jmacd/watertown/blob/859e03a507e676d477cb6b7bf5acba23b036f0ac/noyo/archive-sites.sh) on 2026-02-08, moved into the docs in [`66327ef2`][66327ef2] and archived in [`844bd63a`][844bd63a]. Keep it with this history as an example of the old workflow, not as a current operator command.

- [docs/archive/url-entry-type-casting.md](../archive/url-entry-type-casting.md) · [2026-06-12 · `9048c91a`](https://github.com/jmacd/watertown/blob/9048c91a2701c3ddf19ebac64fc44daaf7ac6f81/docs/url-entry-type-casting.md) from `docs/` · [jmacd/watertown#81][pr81] on 2026-06-12

### URL-based copy

**Partial.** The [copy command](../../crates/cmd/src/commands/copy.rs) accepts host URLs and type modifiers. This replaced a separate entry-type flag. The proposal explicitly cancelled the host-authority phase; the plan is not a complete description of today's parser.

- [docs/archive/copy-url-design.md](../archive/copy-url-design.md) · [2026-02-14 · `43b16be2`](https://github.com/jmacd/watertown/blob/43b16be2be672ff1dd529f4029ae1d9a339472f4/docs/copy-url-design.md) from `docs/` · [jmacd/watertown#51][pr51] on 2026-02-15

Related: [The first CLI cleanup](#the-first-cli-cleanup) · [Arrow batches and streaming Parquet](#arrow-batches-and-streaming-parquet)

### Lazy chart loading

**Implemented.** [`0d737f82`][0d737f82] tied chart resolution to temporal partitions. The [browser chart code](../../crates/sitegen/assets/chart.js) still selects the data needed for the visible interval. [The explorer](#the-browser-data-explorer) subsequently adopted on-demand loading.

- [docs/archive/lazy-loading-and-resolution-picker.md](../archive/lazy-loading-and-resolution-picker.md) · [2026-02-15 · `cec7cb8a`](https://github.com/jmacd/watertown/blob/cec7cb8a3380cf62e052ce9f0028abd95be72294/docs/lazy-loading-and-resolution-picker.md) from `docs/` · [jmacd/watertown#51][pr51] on 2026-02-15

### Host files and factory overlays

**Implemented.** The phase records belong together. [`1f3225a4`][1f3225a4] introduced host persistence, [`632557d5`][632557d5] added the host variant and [`c6997188`][c6997188] unified scheme handling and execution. [`728144d9`][728144d9] implemented the overlay; [the overlay fixture](../../testsuite/tests/304-hostmount-overlay-dyndir.sh) exercises dynamic directories. See the [later conformance review](#tinyfs-conformance-review).

- [docs/archive/hostmount-design.md](../archive/hostmount-design.md) · [2026-02-18 · `b2623679`](https://github.com/jmacd/watertown/blob/b2623679bd31e6b4eeed79be8fa50d162eaa7953/docs/hostmount-design.md) from `docs/` · [jmacd/watertown#52][pr52] on 2026-02-22
- [docs/archive/hostmount-phase1.md](../archive/hostmount-phase1.md) · [2026-02-20 · `632557d5`](https://github.com/jmacd/watertown/blob/632557d5bee6114b054421a4e9ca3556a5d882d3/docs/hostmount-phase1-implementation.md) from `docs/hostmount-phase1-implementation.md` · [jmacd/watertown#52][pr52] on 2026-02-22
- [docs/archive/hostmount-phase2.md](../archive/hostmount-phase2.md) · [2026-02-20 · `632557d5`](https://github.com/jmacd/watertown/blob/632557d5bee6114b054421a4e9ca3556a5d882d3/docs/hostmount-phase2-progress.md) from `docs/hostmount-phase2-progress.md` · [jmacd/watertown#52][pr52] on 2026-02-22
- [docs/archive/hostmount-phase3.md](../archive/hostmount-phase3.md) · [2026-02-20 · `51b020fb`](https://github.com/jmacd/watertown/blob/51b020fb84f3a1c9369b12e1856d334ead6d5673/docs/hostmount-phase3-questions.md) from `docs/hostmount-phase3-questions.md` · [jmacd/watertown#52][pr52] on 2026-02-22
- [docs/archive/hostmount-phase4+5.md](../archive/hostmount-phase4+5.md) · [2026-02-21 · `c6997188`](https://github.com/jmacd/watertown/blob/c699718858467444242949dc800dbfe6950280c0/docs/hostmount-phase4+5.md) from `docs/` · [jmacd/watertown#52][pr52] on 2026-02-22
- [docs/archive/hostmount-phase6.md](../archive/hostmount-phase6.md) · [2026-02-21 · `c4db6a08`](https://github.com/jmacd/watertown/blob/c4db6a08d20c159b1fc9606c19d391384b03c40f/docs/hostmount-phase6.md) from `docs/` · [jmacd/watertown#52][pr52] on 2026-02-22
- [docs/archive/hostmount-phase7.md](../archive/hostmount-phase7.md) · [2026-02-22 · `4f50bbec`](https://github.com/jmacd/watertown/blob/4f50bbeccf78c65790a21a6f6761c806faca0d83/docs/hostmount-overlay-design.md) from `docs/hostmount-overlay-design.md` · [jmacd/watertown#52][pr52] on 2026-02-22

### Format caching for site builds

**Implemented, later revised.** A full-site memory analysis motivated caching parsed files in Parquet ([`ddbd20cb`][ddbd20cb], [`0b98cb60`][0b98cb60]). This cache avoids repeated input conversion; [incremental rollups](#incremental-rollups) target aggregation. [`7beb8f87`][7beb8f87] later corrected duplicate rows after collapse.

- [docs/archive/format-cache-design.md](../archive/format-cache-design.md) · [2026-02-25 · `ddbd20cb`](https://github.com/jmacd/watertown/blob/ddbd20cb043014af0d6ecc96ae3c54f272aa6fa3/docs/format-cache-design.md) from `docs/` · [jmacd/watertown#53][pr53] on 2026-02-27
- [docs/archive/format-cache-implementation.md](../archive/format-cache-implementation.md) · [2026-02-25 · `ddbd20cb`](https://github.com/jmacd/watertown/blob/ddbd20cb043014af0d6ecc96ae3c54f272aa6fa3/docs/format-cache-implementation.md) from `docs/` · [jmacd/watertown#53][pr53] on 2026-02-27
- [docs/archive/memory-analysis-2026-02-23.md](../archive/memory-analysis-2026-02-23.md) · [2026-02-25 · `ddbd20cb`](https://github.com/jmacd/watertown/blob/ddbd20cb043014af0d6ecc96ae3c54f272aa6fa3/docs/memory-analysis-2026-02-23.md) from `docs/` · [jmacd/watertown#53][pr53] on 2026-02-27

### Partition-cloning CLI

**Superseded.** [`4e87a07a`][4e87a07a] restructured commands around partition cloning. The [remote redesign](#remote-redesign-and-operator-cutover) subsequently replaced much of that command vocabulary. Treat the examples as a dated CLI snapshot.

- [docs/archive/cli-command-structure.md](../archive/cli-command-structure.md) · [2026-03-02 · `52650097`](https://github.com/jmacd/watertown/blob/526500979c8c834edd1d2e9ea1bf9ed5195b4218/docs/cli-command-structure.md) from `docs/` · [jmacd/watertown#54][pr54] on 2026-03-02

### Cross-pond imports

**Implemented, later revised.** [`388beb53`][388beb53] introduced pond identity in records, [`9cdb5fca`][9cdb5fca] exercised import end to end and [`16fa2684`][16fa2684] added recursion. [`0102ebbf`][0102ebbf] and [`df4e791c`][df4e791c] addressed scoping and nested sites. The April field report shows why Noyo data mattered. Later [remote work](#remote-redesign-and-operator-cutover) and [grafts](#logical-series-identity-and-packs) replaced the original machinery.

- [docs/archive/design-cross-pond-import.md](../archive/design-cross-pond-import.md) · [2026-03-02 · `52650097`](https://github.com/jmacd/watertown/blob/526500979c8c834edd1d2e9ea1bf9ed5195b4218/docs/design-cross-pond-import.md) from `docs/` · [jmacd/watertown#54][pr54] on 2026-03-02
- [docs/archive/cross-pond-import-status.md](../archive/cross-pond-import-status.md) · [2026-03-21 · `e924b6d5`](https://github.com/jmacd/watertown/blob/e924b6d52c67318c9d0c1644d7273a0c58828d98/docs/cross-pond-import-status.md) from `docs/` · [jmacd/watertown#56][pr56] on 2026-03-23
- [docs/archive/cross-pond-success-apr8.md](../archive/cross-pond-success-apr8.md) · [2026-04-09 · `3dad059c`](https://github.com/jmacd/watertown/blob/3dad059c94de50ba9f65fa703dd4c666571e633b/cross-pond-success-apr8.md) from `./` · [jmacd/watertown#61][pr61] on 2026-04-10

### Collecting system journals

**Implemented.** [`49df3ea9`][49df3ea9] began journal ingestion and [`bdbaf699`][bdbaf699] added a Linux example. The Watershop report records a field exercise. [`894810a6`][894810a6] later separated user units. This led to [the log viewer](#log-viewer) and [Selfmon](#selfmon-as-a-workload).

- [docs/archive/journal-log-collection-design.md](../archive/journal-log-collection-design.md) · [2026-03-04 · `49df3ea9`](https://github.com/jmacd/watertown/blob/49df3ea956b2350205141964512fddd93b456265/docs/journal-log-collection-design.md) from `docs/` · [jmacd/watertown#55][pr55] on 2026-03-17
- [docs/archive/journal-watershop-test-report.md](../archive/journal-watershop-test-report.md) · [2026-03-20 · `c51f7e98`](https://github.com/jmacd/watertown/blob/c51f7e98b4db3f85e9e9bfdd477bcca3fc133d50/docs/journal-watershop-test-report.md) from `docs/` · [jmacd/watertown#56][pr56] on 2026-03-23

### Attesting and publishing pond data

**Partial.** The proposal combined signatures, distribution and verification. [`297fdbcb`][297fdbcb] implemented a transparency log, and [`bdc6daf2`][bdc6daf2] implemented key-free verification. Neither establishes the proposed device signing or a general signed publishing service. See [content addressing](#content-addressed-ponds).

- [docs/archive/design-attestation-and-publishing.md](../archive/design-attestation-and-publishing.md) · [2026-03-13 · `904cd7a7`](https://github.com/jmacd/watertown/blob/904cd7a70208c5c467d4a4ff3e86e19f37d90e5b/docs/design-attestation-and-publishing.md) from `docs/` · [jmacd/watertown#55][pr55] on 2026-03-17

### Credential handling and trust

**Partial.** [`65ef743f`][65ef743f] moved expansion to execution time and [`42c65540`][42c65540] required environment references for remote attachments. [Storage profiles](#named-storage-profiles) later isolated connection configuration. The design defers access control and describes a broader signing infrastructure than these changes deliver.

- [docs/archive/design-security-and-credentials.md](../archive/design-security-and-credentials.md) · [2026-03-14 · `8f01fa5f`](https://github.com/jmacd/watertown/blob/8f01fa5fec3d433d4a656976ac6d455102a2a332/docs/design-security-and-credentials.md) from `docs/` · [jmacd/watertown#55][pr55] on 2026-03-17

### Web log ingestion

**Partial.** The [weblog format](../../crates/provider/src/format/weblog/documentation.md) and [fixture](../../testsuite/tests/041-weblog-format-provider.sh) establish the reader. The eventual [analytics deployment](#first-party-site-analytics) used Caddy beacon logs, not the whole visitor-analysis design in this note.

- [docs/archive/weblog-ingestion-design.md](../archive/weblog-ingestion-design.md) · [2026-03-14 · `8f01fa5f`](https://github.com/jmacd/watertown/blob/8f01fa5fec3d433d4a656976ac6d455102a2a332/docs/weblog-ingestion-design.md) from `docs/` · [jmacd/watertown#55][pr55] on 2026-03-17

### Pump cycles and Horner plots

**Implemented.** [`893cfc7f`][893cfc7f] added the analysis and overlay chart pipeline. [`e216a1d4`][e216a1d4] later revised the visualizations. [Packaging the analysis](#packaging-pump-analysis) is a separate proposal; existence of the charts does not establish reusable packaging.

- [docs/archive/pump-cycle-analysis.md](../archive/pump-cycle-analysis.md) · [2026-03-15 · `90656d94`](https://github.com/jmacd/watertown/blob/90656d9449b02072ea80fbb238f931f1fe536093/docs/pump-cycle-analysis.md) from `docs/` · [jmacd/watertown#55][pr55] on 2026-03-17

### Log viewer

**Implemented.** [`f601937d`][f601937d] added the viewer before [`e33c456c`][e33c456c] documented it. [`9aaad0c0`][9aaad0c0] brought the browser asset and export support to main. The work connects [journal collection](#collecting-system-journals) with Sitegen.

- [docs/archive/log-viewer.md](../archive/log-viewer.md) · [2026-03-27 · `e33c456c`](https://github.com/jmacd/watertown/blob/e33c456c8b5a99657bc2186b32edd45d7613f91a/docs/log-viewer.md) from `docs/` · [jmacd/watertown#59][pr59] on 2026-04-03

### Delta history and the journal memory experiment

**Partial.** Long-running journal collection exposed growing read costs. [`571ef470`][571ef470] changed the experimental timer; [`82d886d6`][82d886d6] retired the Linux demo in favor of Selfmon in caspar.water. [The remote cost study](#redesigning-the-cost-of-sync) and [the journal status work](#journal-status-with-bounded-reads) address different parts of that original problem.

- [docs/archive/deltalake-efficiency.md](../archive/deltalake-efficiency.md) · [2026-04-04 · `45d45a5d`](https://github.com/jmacd/watertown/blob/45d45a5d7867e4ac619ff903e9a5da065e19e67e/docs/deltalake-efficiency.md) from `docs/` · [jmacd/watertown#61][pr61] on 2026-04-10
- [docs/archive/journal-memory-monitor-ingest.md](../archive/journal-memory-monitor-ingest.md) · [2026-04-04 · `45d45a5d`](https://github.com/jmacd/watertown/blob/45d45a5d7867e4ac619ff903e9a5da065e19e67e/docs/journal-memory-monitor-ingest.md) from `docs/` · [jmacd/watertown#61][pr61] on 2026-04-10

### Coordinating maintenance

**Partial.** Control-table pruning reached `pond maintain` in [`ea55b4c7`][ea55b4c7]; [`8bfb48c6`][8bfb48c6] limited control-log retention. The later remote design made producer compaction explicit ([`2df6ea7d`][2df6ea7d]). These changes do not establish the entire coordination protocol proposed here.

- [docs/archive/delta-cleanup-synchronization.md](../archive/delta-cleanup-synchronization.md) · [2026-04-06 · `3c0f7ea2`](https://github.com/jmacd/watertown/blob/3c0f7ea2c30eab7dbfaa81b3e3e9429c4c469d72/docs/delta-cleanup-synchronization.md) from `docs/` · [jmacd/watertown#61][pr61] on 2026-04-10

Related: [Redesigning the cost of sync](#redesigning-the-cost-of-sync) · [Configurable settings](#configurable-settings)

### The first operator interface

**Superseded.** The original guide and implementation proposal described contexts and remote factories. [`bfc77e32`][bfc77e32] replaced the remote interface and [`8a7b9de4`][8a7b9de4] saved an exact copy of the pre-D6 guide while rewriting [the operator guide](#operator-guide). The copy is a historical edition, not a second independent plan.

- [docs/archive/operator-interface-plan.md](../archive/operator-interface-plan.md) · [2026-04-06 · `6e5a1e2d`](https://github.com/jmacd/watertown/blob/6e5a1e2d1c6e72e8b5c76877679513f9cc088f64/docs/operator-interface-plan.md) from `docs/` · [jmacd/watertown#61][pr61] on 2026-04-10
- [docs/archive/operator-guide-pre-d6.md](../archive/operator-guide-pre-d6.md) · [2026-06-06 · `8a7b9de4`](https://github.com/jmacd/watertown/blob/8a7b9de486c084cfef198d456c8c40b69a37ff9e/docs/archive/operator-guide-pre-d6.md) · [jmacd/watertown#80][pr80] on 2026-06-10

### Packaging pump analysis

**Proposed.** The coupling note traced a chart across SQL, JavaScript and site configuration. The recommendation began with extraction, not code changes. [`e81da827`][e81da827] later unified visualization helpers; that is not evidence for a portable analysis module. Compare [the earlier plots](#pump-cycles-and-horner-plots).

- [docs/archive/pump-analysis-coupling.md](../archive/pump-analysis-coupling.md) · [2026-04-25 · `eb7f72d3`](https://github.com/jmacd/watertown/blob/eb7f72d3ac05faf8bb66e33b4b1892941dc84231/docs/pump-analysis-coupling.md) from `docs/` · [jmacd/watertown#77][pr77] on 2026-05-01

## Replacing the remote and scaling up

[Back to the index](README.md#the-remote-rewrite)

### Import bandwidth incident

**Fixed.** An April incident report entered Git after the fix. [`f4bb7b8b`][f4bb7b8b] repaired watermark loading, [`a637397a`][a637397a] stabilized the key and zero-match case, and [`c30a5130`][c30a5130] covered reconstruction on first pull. Its "active bug" heading is not the outcome. This informed [the redesign](#redesigning-the-cost-of-sync).

- [docs/archive/remote-bandwidth-bug.md](../archive/remote-bandwidth-bug.md) · [2026-05-03 · `21ec66ad`](https://github.com/jmacd/watertown/blob/21ec66adba06f06c3ae113e60047479ae047e30e/docs/remote-bandwidth-bug.md) from `docs/` · [jmacd/watertown#80][pr80] on 2026-06-10

### Redesigning the cost of sync

**Partial.** This was a program of work, not a single performance patch. It pulled together [Delta history](#delta-history-and-the-journal-memory-experiment), [maintenance](#coordinating-maintenance) and the [watermark incident](#import-bandwidth-incident). The [sandbox](#remote-sync-sandbox) and [operator cutover](#remote-redesign-and-operator-cutover) delivered the first replacement; [cost qualification](#low-cost-publication-and-recovery) came later.

- [docs/archive/efficiency-priorities.md](../archive/efficiency-priorities.md) · [2026-05-03 · `21ec66ad`](https://github.com/jmacd/watertown/blob/21ec66adba06f06c3ae113e60047479ae047e30e/docs/efficiency-priorities.md) from `docs/` · [jmacd/watertown#80][pr80] on 2026-06-10

### Remote sync sandbox

**Implemented, then absorbed.** The stand-alone workspace exercised storage and transaction lifecycles, compaction and remote verification. [`3da57249`][3da57249] added randomized operation sequences and [`d6b79e62`][d6b79e62] used MinIO. [`bd965792`][bd965792] moved the crates into the product and the three notes into the archive. That move predates their first appearance on main.

- [docs/archive/sandbox-readme.md](../archive/sandbox-readme.md) · [2026-05-03 · `ac769e77`](https://github.com/jmacd/watertown/blob/ac769e77825463d1fdf7e462a7e228772d5a3810/sandbox/README.md) from `sandbox/README.md` · [jmacd/watertown#80][pr80] on 2026-06-10
- [docs/archive/sandbox-design.md](../archive/sandbox-design.md) · [2026-05-03 · `e93504a0`](https://github.com/jmacd/watertown/blob/e93504a0922659c7036fa2774264d258c24e9e02/sandbox/DESIGN.md) from `sandbox/DESIGN.md` · [jmacd/watertown#80][pr80] on 2026-06-10
- [docs/archive/sandbox-impl-progress.md](../archive/sandbox-impl-progress.md) · [2026-05-03 · `ee09468a`](https://github.com/jmacd/watertown/blob/ee09468a28a32159fc49d526b1c6d26a89a0ab19/sandbox/IMPL-2.md) from `sandbox/IMPL-2.md` · [jmacd/watertown#80][pr80] on 2026-06-10

Related: [Redesigning the cost of sync](#redesigning-the-cost-of-sync)

### Remote redesign and operator cutover

**Implemented with deferrals.** The handoffs are checkpoints in one D1-D9 plan. The old factory went away in [`e62083d8`][e62083d8]; first-pull mounts ([`7e763a42`][7e763a42]) and restored integration coverage exposed the large-file issue fixed in [`d5bf4b68`][d5bf4b68]. [`8a7b9de4`][8a7b9de4] and [`2df6ea7d`][2df6ea7d] document the operator cutover and compaction. The design records remaining items separately. [Content addressing](#content-addressed-ponds) changed the representation again.

- [docs/archive/remote-redesign.md](../archive/remote-redesign.md) · [2026-05-06 · `c2b8cc68`](https://github.com/jmacd/watertown/blob/c2b8cc6826f92a74d572f88b27516a600c355db6/docs/remote-redesign.md) from `docs/` · [jmacd/watertown#80][pr80] on 2026-06-10
- [docs/archive/d4-resumption.md](../archive/d4-resumption.md) · [2026-05-24 · `abf0d5c0`](https://github.com/jmacd/watertown/blob/abf0d5c03e0714a5b76c083ab6ae60931945e284/docs/d4-resumption.md) from `docs/` · [jmacd/watertown#80][pr80] on 2026-06-10
- [docs/archive/d5-resume.md](../archive/d5-resume.md) · [2026-05-25 · `1137d81d`](https://github.com/jmacd/watertown/blob/1137d81d13f8a6f22d072124f0d5cfea4824d208/docs/d5-resume.md) from `docs/` · [jmacd/watertown#80][pr80] on 2026-06-10
- [docs/archive/d5.7-resume.md](../archive/d5.7-resume.md) · [2026-05-25 · `a1367d90`](https://github.com/jmacd/watertown/blob/a1367d90ac7b755424ecdb97012c2e137d0b3e7a/docs/d5.7-resume.md) from `docs/` · [jmacd/watertown#80][pr80] on 2026-06-10
- [docs/archive/d5.8-resume.md](../archive/d5.8-resume.md) · [2026-06-02 · `7e6b1a7b`](https://github.com/jmacd/watertown/blob/7e6b1a7ba2921aad4bcd626377691b602322f461/docs/d5.8-resume.md) from `docs/` · [jmacd/watertown#80][pr80] on 2026-06-10

Related: [Control-table lifecycle](#control-table-lifecycle) · [Partition-cloning CLI](#partition-cloning-cli) · [Cross-pond imports](#cross-pond-imports) · [Redesigning the cost of sync](#redesigning-the-cost-of-sync) · [Low-cost publication and recovery](#low-cost-publication-and-recovery)

### Incremental rollups

**Implemented, then superseded in part.** The design still says "not yet implemented", but [`672ed930`][672ed930] wired the cache and [`a0d7a2d2`][a0d7a2d2] added sequentiality checks and rebuild. [Sealing](#sealed-runs-and-the-hot-window) refined it; [the second storage design](#rollup-storage-redesign) kept aggregate state and replaced per-version storage.

- [docs/archive/incremental-timeseries-rollup.md](../archive/incremental-timeseries-rollup.md) · [2026-06-17 · `e0fd9328`](https://github.com/jmacd/watertown/blob/e0fd9328fa02d123b4f2b723409d3f2af52bce74/docs/incremental-timeseries-rollup.md) from `docs/` · [jmacd/watertown#85][pr85] on 2026-06-19
- [docs/archive/incremental-rollup-implementation.md](../archive/incremental-rollup-implementation.md) · [2026-06-20 · `21aa5347`](https://github.com/jmacd/watertown/blob/21aa5347c8774897271278fd832791d6b0dca11f/docs/incremental-rollup-implementation.md) from `docs/` · [jmacd/watertown#87][pr87] on 2026-06-21

Related: [Time-bucketed reductions](#time-bucketed-reductions) · [Format caching for site builds](#format-caching-for-site-builds)

### Duckpond logo

**Implemented, later revised.** The palette and the first badge and banner arrived together in [`faaaa7d0`][faaaa7d0]. The [Watertown rename](#duckpond-becomes-watertown) preceded the lowercase, transparent wordmark in [`009e5d36`][009e5d36]. The palette belongs with this history; the SVG assets remain in `logo/`.

- [logo/PALETTE.md](../../logo/PALETTE.md) · [2026-06-19 · `bada24f6`](https://github.com/jmacd/watertown/blob/bada24f6a0ee25e7852947427eb7dfddb3e7442e/logo/PALETTE.md) · [jmacd/watertown#86][pr86] on 2026-06-20

### End-to-end data path costs

**Record.** [`765cf7a5`][765cf7a5] surveyed write and read costs in the first rollup era. Its two lines of inquiry continued in [log prefix verification](#incremental-log-prefix-verification) and [incremental site export](#site-export-memory). These were different fixes with different evidence.

- [docs/archive/efficiency-dataflow.md](../archive/efficiency-dataflow.md) · [2026-06-20 · `765cf7a5`](https://github.com/jmacd/watertown/blob/765cf7a59dec741504485f0511033ab666d24577/docs/efficiency-dataflow.md) from `docs/` · [jmacd/watertown#87][pr87] on 2026-06-21

### Content-addressed ponds

**Implemented, later revised.** A [checksum proposal](https://github.com/jmacd/watertown/blob/2f14013a/docs/content-checksum-foundation.md) preceded the surviving design and was deleted by [`5e836080`][5e836080]. [`b77c956d`][b77c956d] persisted a commit spine and [`64f4371c`][64f4371c] introduced restore. [Incremental content trees](#incremental-content-trees-and-unified-storage) replaced the full-fold cost model, not the entire object design.

- [docs/archive/content-addressed-pond-design.md](../archive/content-addressed-pond-design.md) · [2026-06-25 · `5e836080`](https://github.com/jmacd/watertown/blob/5e8360808bb44599a2e098a65d3ef508de77d487/docs/content-addressed-pond-design.md) from `docs/` · [jmacd/watertown#94][pr94] on 2026-06-26

Related: [Attesting and publishing pond data](#attesting-and-publishing-pond-data) · [Remote redesign and operator cutover](#remote-redesign-and-operator-cutover)

### The browser data explorer

**Implemented.** [`f27ae3cb`][f27ae3cb] introduced the explorer, [`3072699c`][3072699c] made data loading lazy and [`514aa1af`][514aa1af] added shared Vega support. [`9df8aabb`][9df8aabb] connected the remaining charts. This work builds on [lazy loading](#lazy-chart-loading); [`ad2a76ae`][ad2a76ae] later changed the Vega version without changing the original project goal.

- [docs/archive/data-explorer-design.md](../archive/data-explorer-design.md) · [2026-06-25 · `03b277a2`](https://github.com/jmacd/watertown/blob/03b277a27dd029e01778e3fae5e55118b9a3cd76/docs/data-explorer-design.md) from `docs/` · [jmacd/watertown#93][pr93] on 2026-06-25

Related: [Scriptable pond analysis](#scriptable-pond-analysis)

### Site export memory

**Partial.** The profile predates incremental export in [`f83d061d`][f83d061d]. A full-rewrite regression required [`7ef4a037`][7ef4a037]; [`409e4fdb`][409e4fdb] later limited peak memory by chunking writers. Those fixes do not show that every downstream analysis became incremental, or that a five-minute full build would be cheap.

- [docs/archive/sitegen-export-memory.md](../archive/sitegen-export-memory.md) · [2026-07-02 · `9c98b832`](https://github.com/jmacd/watertown/blob/9c98b832c8dee3b6ea4b140b9f3f7f1e9eb0c1a1/docs/sitegen-export-memory.md) from `docs/` · [jmacd/watertown#97][pr97] on 2026-07-02

Related: [End-to-end data path costs](#end-to-end-data-path-costs) · [Five-minute water monitoring](#five-minute-water-monitoring)

### Incremental content trees and unified storage

**Implemented.** Two plans describe the same transition from [full content folds](#content-addressed-ponds). [`872925ad`][872925ad] added the manifest index, [`12638c4e`][12638c4e] relocated the commit spine, [`dab475d2`][dab475d2] folded changes incrementally and [`95da430d`][95da430d] completed D9 validation. [`7507e54a`][7507e54a] later separated full and incremental code paths and repaired their agreement.

- [docs/incremental-content-tree-design.md](../incremental-content-tree-design.md) · [2026-07-04 · `1495c98e`](https://github.com/jmacd/watertown/blob/1495c98e511f435616a811e80c432f291e613e07/docs/incremental-content-tree-design.md) · [jmacd/watertown#99][pr99] on 2026-07-05
- [docs/unified-pond-storage-architecture.md](../unified-pond-storage-architecture.md) · [2026-07-04 · `a23aa7f2`](https://github.com/jmacd/watertown/blob/a23aa7f245f3e74157a6a8a4d48324f1c97ec769/docs/unified-pond-storage-architecture.md) · [jmacd/watertown#99][pr99] on 2026-07-05

### Incremental log prefix verification

**Implemented.** [`9a37a674`][9a37a674] replaced rehashing the entire active file prefix with a check resumed from the [Bao frontier](#streaming-integrity-with-bao). [`51622cb4`][51622cb4] later fixed rotation accounting. This reduces one cost of [more frequent ingestion](#five-minute-water-monitoring), not the cost of every step in a producer job.

- [docs/logfile-ingest-prefix-rehash.md](../logfile-ingest-prefix-rehash.md) · [2026-07-07 · `d7fb01b6`](https://github.com/jmacd/watertown/blob/d7fb01b63483119de051b95deb1f69c27176c639/docs/logfile-ingest-prefix-rehash.md) · [jmacd/watertown#101][pr101] on 2026-07-07

Related: [Ingesting rotating logs](#ingesting-rotating-logs) · [End-to-end data path costs](#end-to-end-data-path-costs)

### Duckpond becomes Watertown

**Implemented.** The proposal still says "DRAFT". [`a937f4d2`][a937f4d2] renamed the product while retaining `pond` and DuckDB; [the companion change](https://github.com/jmacd/caspar.water/commit/aed688e) changed deployment paths. [The logo](#duckpond-logo) predates the rename. The [Debian update plan](#selfmon-debian-updates) was committed alongside it but depended on the rename.

- [docs/watertown-migration-plan.md](../watertown-migration-plan.md) · [2026-07-08 · `4a2f2668`](https://github.com/jmacd/watertown/blob/4a2f2668e31602c6af0311e0fdd3f08fd236b709/docs/watertown-migration-plan.md) · [jmacd/watertown#103][pr103] on 2026-07-08

### Selfmon Debian updates

**Implemented.** [`0f43d83e`][0f43d83e] published a Debian artifact, [`ec756e2d`][ec756e2d] unified versions and [`c4a2e438`][c4a2e438] addressed Bookworm compatibility. [The host timer](https://github.com/jmacd/caspar.water/commit/9faf629) updated the package separately from the frequent Selfmon workload.

- [docs/selfmon-deb-pipeline-design.md](../selfmon-deb-pipeline-design.md) · [2026-07-08 · `4a2f2668`](https://github.com/jmacd/watertown/blob/4a2f2668e31602c6af0311e0fdd3f08fd236b709/docs/selfmon-deb-pipeline-design.md) · [jmacd/watertown#103][pr103] on 2026-07-08

Related: [Duckpond becomes Watertown](#duckpond-becomes-watertown)

### Selfmon as a workload

**Record.** The long-lived workload predates this design summary: [`e147236e`][e147236e] and [`aa7a3d82`][aa7a3d82] document the earlier debugging and Sitegen work. Selfmon made [rollup](#sealed-runs-and-the-hot-window) and [journal](#journal-status-with-bounded-reads) costs measurable. The [July investigation](#selfmon-storage-investigation) is a distinct follow-up, not another version of the design.

- [docs/selfmon-design.md](../selfmon-design.md) · [2026-07-15 · `5abf80f2`](https://github.com/jmacd/watertown/blob/5abf80f2b4bae59058e46a2de8304c4d937f3fca/docs/selfmon-design.md) · [jmacd/watertown#114][pr114] on 2026-07-16

Related: [Collecting system journals](#collecting-system-journals)

### Sealed runs and the hot window

**Implemented, later revised.** [`09283ff8`][09283ff8] added the lateness watermark and [`e6473e37`][e6473e37] folded coarser resolutions from finer ones. [The later cache redesign](#rollup-storage-redesign) changed the storage unit. [`8f235c8a`][8f235c8a] revisited sparse workloads after the typed query work.

- [docs/temporal-reduce-bounded-memory-design.md](../temporal-reduce-bounded-memory-design.md) · [2026-07-15 · `5abf80f2`](https://github.com/jmacd/watertown/blob/5abf80f2b4bae59058e46a2de8304c4d937f3fca/docs/temporal-reduce-bounded-memory-design.md) · [jmacd/watertown#114][pr114] on 2026-07-16

Related: [Incremental rollups](#incremental-rollups) · [Selfmon as a workload](#selfmon-as-a-workload)

### Journal status with bounded reads

**Implemented.** The "unimplemented" label predates event-time pruning ([`9ce877ff`][9ce877ff]), the per-unit summary ([`ac0b3d4d`][ac0b3d4d]) and cache pruning ([`9cd34ffd`][9cd34ffd]). Later performance work narrowed enrichment ([`7fff9d93`][7fff9d93]) and discovery ([`692b9c4e`][692b9c4e]).

- [docs/journal-status-bounded-memory-design.md](../journal-status-bounded-memory-design.md) · [2026-07-16 · `68f7bbe8`](https://github.com/jmacd/watertown/blob/68f7bbe841a2dabe1271b663f13dad79726f5176/docs/journal-status-bounded-memory-design.md) · [jmacd/watertown#115][pr115] on 2026-07-16

Related: [Delta history and the journal memory experiment](#delta-history-and-the-journal-memory-experiment) · [Selfmon as a workload](#selfmon-as-a-workload)

### Previewing a remote pond

**Reverted.** The remote-read prototype [`1ca9c65d`][1ca9c65d] was explicitly reversed in [`22e99219`][22e99219]. A local `pond://` workflow landed instead ([`1d33dea4`][1d33dea4], [`b863afad`][b863afad]). The proposed partial and recursive clones are separate ideas without equivalent implementation evidence.

- [docs/remote-pond-preview-design.md](../remote-pond-preview-design.md) · [2026-07-18 · `d634473a`](https://github.com/jmacd/watertown/blob/d634473a518b5a937600fa3c47a97eed10d8102c/docs/remote-pond-preview-design.md) · [jmacd/watertown#116][pr116] on 2026-07-20

### Scriptable pond analysis

**Partial.** The design grew out of pump and leak queries. [The CLI](../../crates/cmd/src/cli.rs) has CSV output, `--sql` and `--explain`; the proposed multiple named inputs and richer output contract are not established by that surface. The interactive recommendation pointed to [the explorer](#the-browser-data-explorer).

- [docs/pond-analysis-cli-design.md](../pond-analysis-cli-design.md) · [2026-07-20 · `b9804a2c`](https://github.com/jmacd/watertown/blob/b9804a2c3348da8bad70c0da65ce9cfb601ca19e/docs/pond-analysis-cli-design.md) · [jmacd/watertown#117][pr117] on 2026-07-21

### Selfmon storage investigation

**Partial.** The July field findings produced reclamation work ([`d0764d01`][d0764d01]), a read-duplication fix ([`7beb8f87`][7beb8f87]) and the [rollup storage redesign](#rollup-storage-redesign). Further work on repeated reads landed in [`03a1d7fe`][03a1d7fe] and [`3cf700cb`][3cf700cb]. Those changes do not prove that every listed gap closed or that a one-minute schedule became sustainable.

- [SELFMON-FINDINGS.md](../../SELFMON-FINDINGS.md) · [2026-07-27 · `8e0cabe2`](https://github.com/jmacd/watertown/blob/8e0cabe2b6edb72e8095308ac25655336604ad3d/SELFMON-FINDINGS.md) · [jmacd/watertown#122][pr122] on 2026-07-27

Related: [Selfmon as a workload](#selfmon-as-a-workload)

### Rollup storage redesign

**Implemented.** [Selfmon measurements](#selfmon-storage-investigation) undermined the file-count assumptions behind [the first rollup implementation](#incremental-rollups). [`a300e048`][a300e048] replaced per-version partials with time-range segments. This is a new effort, not a correction to the first proposal's status line.

- [docs/rollup-storage-redesign.md](../rollup-storage-redesign.md) · [2026-07-27 · `7e8ef846`](https://github.com/jmacd/watertown/blob/7e8ef8464d4c54db7c1e273f8c8752defc867981/docs/rollup-storage-redesign.md) · [jmacd/watertown#123][pr123] on 2026-07-29

Related: [Sealed runs and the hot window](#sealed-runs-and-the-hot-window)

## Governing, recovering and observing ponds

[Back to the index](README.md#cost-recovery-and-operations)

### Remote resource limits

**Implemented.** [`db32ffc5`][db32ffc5] introduced the limiter factory; [`3952343d`][3952343d] applied it to pushes and [`f9303eef`][f9303eef] recorded usage. [`3ef9bb02`][3ef9bb02] and [`d1bdf905`][d1bdf905] addressed actual work and multipart uploads. The opening "unimplemented" label predates these commits. See [the deployment change](https://github.com/jmacd/caspar.water/commit/dce6cac).

- [docs/rate-limiter-design.md](../rate-limiter-design.md) · [2026-08-04 · `ed12ddad`](https://github.com/jmacd/watertown/blob/ed12ddad179190da8f19333908ac3c112f09c6ed/docs/rate-limiter-design.md) · [jmacd/watertown#130][pr130] on 2026-08-05

Related: [Named storage profiles](#named-storage-profiles)

### Named storage profiles

**Implemented.** [`583683e8`][583683e8] made remote attachments reference a MinIO profile; [`3199448c`][3199448c] added Azure. This complements [resource limits](#remote-resource-limits) and realizes part of the earlier [credentials study](#credential-handling-and-trust). It does not implement the proposed signing infrastructure.

- [docs/storage-profile-design.md](../storage-profile-design.md) · [2026-08-05 · `7b90a024`](https://github.com/jmacd/watertown/blob/7b90a0246ce374b62214bdd8f3e6981f9630eb6d/docs/storage-profile-design.md) · [jmacd/watertown#130][pr130] on 2026-08-05

### Logical series identity and packs

**Implemented.** [`58fd3cf3`][58fd3cf3] addressed atomic graft replication. [`8f3e232d`][8f3e232d] separated the identity of ordered logical leaves from their physical packs. This carried [cross-pond imports](#cross-pond-imports) into a new storage format and changed what a [recovery capsule](#portable-recovery-capsules) must preserve.

- [docs/logical-series-identity-design.md](../logical-series-identity-design.md) · [2026-08-16 · `cfb79fa0`](https://github.com/jmacd/watertown/blob/cfb79fa01302fcac85eadaaca3c5de742557072c/docs/logical-series-identity-design.md) · [jmacd/watertown#145][pr145] on 2026-08-16

### Portable recovery capsules

**Implemented, later revised.** [`636087fe`][636087fe] added the first manifest, extraction kit and staged import. [`314c47ae`][314c47ae] exercised packs and [`22dd5395`][22dd5395] preserved dynamic metadata. [`7e2d01a6`][7e2d01a6] removed the obsolete migration formats. The [recovery runbook](#capsule-recovery-runbook) is the operational entry point, not the original recipe.

- [docs/recovery-capsule-design.md](../recovery-capsule-design.md) · [2026-08-19 · `e8ad3617`](https://github.com/jmacd/watertown/blob/e8ad361714a828de7368ce749875b6ef7d2b1ac5/docs/recovery-capsule-design.md) · [jmacd/watertown#146][pr146] on 2026-08-27

Related: [Logical series identity and packs](#logical-series-identity-and-packs)

### Reusable sessions for multiple operations

**Proposed.** The design calls for one open pond across a sequence of factory runs and, separately, explicit groups of writes. [`3cf700cb`][3cf700cb] added timing and reduced repeated work, but [the run command](../../crates/cmd/src/commands/run.rs) still opens a pond for an invocation. That is different from reusing a DataFusion session within one command.

- [docs/session-reuse-design.md](../session-reuse-design.md) · [2026-09-08 · `32e14977`](https://github.com/jmacd/watertown/blob/32e149770149992e20565dd0847193f2eae45367/docs/session-reuse-design.md) · [jmacd/watertown#161][pr161] on 2026-09-11

### Low-cost publication and recovery

**Implemented.** An extended [remote redesign](#remote-redesign-and-operator-cutover) follow-up. [`91e9ebc6`][91e9ebc6] introduced incremental native publication, acknowledgements and crash recovery; [`164889bd`][164889bd] through [`7aecbc9e`][7aecbc9e] corrected Azure and external-commit behavior. The review records production qualification on September 12. Its cost criteria are evidence of intent, not a guarantee about every later workload.

- [docs/low-cost-correctness-review.md](../low-cost-correctness-review.md) · [2026-09-10 · `7fd7c630`](https://github.com/jmacd/watertown/blob/7fd7c6300f30ae163832432b021973f28a947369/docs/low-cost-correctness-review.md) · [jmacd/watertown#161][pr161] on 2026-09-11

Related: [Redesigning the cost of sync](#redesigning-the-cost-of-sync)

### TinyFS conformance review

**Partial.** The review led to typed and ranged access ([`82c2b634`][82c2b634]), traversal-local loop state ([`35dc843a`][35dc843a]), chained seeking ([`24ddb6dc`][24ddb6dc]) and memory-backend conformance ([`78755596`][78755596]). Its hostmount rename finding was still open in the September account; verify its later disposition separately. Compare [the early storage diagnoses](#the-two-storage-paths).

- [docs/sept-2026-review.md](../sept-2026-review.md) · [2026-09-15 · `82c2b634`](https://github.com/jmacd/watertown/blob/82c2b6343d017d568d8bbf7e7e93e8af647b74bb/docs/sept-2026-review.md) · [jmacd/watertown#167][pr167] on 2026-09-20

Related: [Root paths and glob traversal](#root-paths-and-glob-traversal) · [Host files and factory overlays](#host-files-and-factory-overlays)

### Post-commit monitoring

**Implemented with deferrals.** The design began on September 16 and changed twice before [`0d213240`][0d213240] added the monitor and committed-snapshot fixture on September 20. [`185133f4`][185133f4] made JSON authoritative. [`05db7f18`][05db7f18] and [the host configuration](https://github.com/jmacd/caspar.water/commit/849df6d) added read-only reevaluation and status delivery. That work did not increase ingestion frequency. See [the December cleanup](#december-2026-cleanup) for the rollout boundary and [part two](#five-minute-water-monitoring) for fresh readings and alert evidence.

- [docs/live-monitoring-projection-design.md](../live-monitoring-projection-design.md) · [2026-09-16 · `9f2d8de7`](https://github.com/jmacd/watertown/blob/9f2d8de7d969f0c1ac3c78d94db5005f9aefec9d/docs/live-monitoring-projection-design.md) · [jmacd/watertown#167][pr167] on 2026-09-20

Related: [Executable factories and post-commit work](#executable-factories-and-post-commit-work)

### Typed incremental queries

**Implemented.** [`e5825834`][e5825834] delivered the typed foundation, including the [pivot work](#missing-columns-in-time-series-pivots). Live qualification prompted [`51daac4e`][51daac4e], and further work on sparse inputs and repeated reads followed in [`03a1d7fe`][03a1d7fe]. [`1666047d`][1666047d] folded later Selfmon findings into this record; the October completion date does not date every section.

- [docs/timeseries-datafusion-correctness-plan.md](../timeseries-datafusion-correctness-plan.md) · [2026-09-27 · `4ce99e90`](https://github.com/jmacd/watertown/blob/4ce99e9099ef12933045a47c9491505c795159c2/docs/timeseries-datafusion-correctness-plan.md) · [jmacd/watertown#173][pr173] on 2026-10-03

Related: [December 2026 cleanup](#december-2026-cleanup)

### External programs as factories

**Implemented.** [`860b4028`][860b4028] added the Linux execution path. [`71974301`][71974301] retired the bespoke billing factory; [`84c4801a`][84c4801a] added explicit host inputs. [The journal fixture](../../testsuite/tests/744-exec-factory-hledger-journal.sh) shows how the general facility was used. This extends, rather than replaces, [executable factories](#executable-factories-and-post-commit-work).

- [docs/exec-factory-design.md](../exec-factory-design.md) · [2026-10-04 · `80ad7138`](https://github.com/jmacd/watertown/blob/80ad71382bc6eca29c37556be1063263d842f45a/docs/exec-factory-design.md) · [jmacd/watertown#182][pr182] on 2026-10-08

### Building the documentation system

**Implemented with follow-up.** [`60a06ff0`][60a06ff0] introduced the pilot, [`22a0302e`][22a0302e] implemented the export and publishing sequence, and [`1577bae4`][1577bae4] separated Pages from the dependency audit. Later work moved component pages beside their implementations ([`d3ee3a97`][d3ee3a97]). [Publishing subsequently succeeded](https://github.com/jmacd/watertown/actions/runs/49694575307). The remaining CLI recipes and operator procedures moved into the manual during the [reference cleanup](#current-references). Search remains deferred.

- [watertown/documentation-system.md](../../watertown/documentation-system.md) · [2026-10-29 · `e75a8a74`](https://github.com/jmacd/watertown/blob/e75a8a74c94cd3f0739a5d3d9d1f898e38651b92/watertown/documentation-system.md) · [jmacd/watertown#214][pr214] on 2026-10-29

### First-party site analytics

**Implemented with a change of design.** A dedicated collector ([`e03f2fe0`][e03f2fe0]) and custom rollups ([`41e726ac`][41e726ac]) gave way to Caddy beacons and ordinary pond queries ([`6f1fcb34`][6f1fcb34]). The [staging](https://github.com/jmacd/caspar.water/commit/0171370) and [cloud](https://github.com/jmacd/caspar.water/commit/107ceaa) configurations followed. [`ce28f06d`][ce28f06d] corrected how daily totals were displayed. See the earlier [web log design](#web-log-ingestion).

- [docs/site-analytics-design.md](../site-analytics-design.md) · [2026-11-02 · `11834146`](https://github.com/jmacd/watertown/blob/11834146e767e8be3c734cbe647ecd12d528c97f/docs/site-analytics-design.md) · [jmacd/watertown#221][pr221] on 2026-11-11

## December repairs and the next monitoring effort

[Back to the index](README.md#december-cleanup-and-a-new-proposal)

### December 2026 cleanup

**Implemented with deferrals.** Proposed folder suffix: `cleanup-dec-2026`. A valid empty OTLP message stalled ingestion ([`ad9f75e3`][ad9f75e3]); the first optimization then exhausted the staging memory pool ([`44019f6e`][44019f6e]). The retrospective ordered the repairs. The ledger widened the same investigation to storage, transactions and deployment scripts. Both changed together from [`e4c1dacd`][e4c1dacd] through [`36895162`][36895162].

The numbered repairs landed through [`5b187cb0`][5b187cb0]; [`7507e54a`][7507e54a] finished the seven module splits and [the companion change](https://github.com/jmacd/caspar.water/commit/59fa8a6) added script coverage. At handoff, live production status delivery, script promotion and retirement of old storage readers remained. Preserve that dated disposition here, not as a permanent debt register. Earlier related work: [fallback audit](#the-fallback-audit), [duplication review](#duplication-review-and-guidance), [typed queries](#typed-incremental-queries) and [post-commit monitoring](#post-commit-monitoring).

- [docs/watertown-otlp-retrospective.md](../watertown-otlp-retrospective.md) · [2026-12-03 · `6f53c190`](https://github.com/jmacd/watertown/blob/6f53c1901d6392bbaa674dc68d257cba8de423aa/docs/watertown-otlp-retrospective.md) · [jmacd/watertown#233][pr233] on 2026-12-05
- [docs/debt-ledger.md](../debt-ledger.md) · [2026-12-09 · `772d097a`](https://github.com/jmacd/watertown/blob/772d097a79ba985fc77c7d653dcbb2e122a61f25/docs/debt-ledger.md) · [jmacd/watertown#236][pr236] on 2026-12-10

Related: [Typed node metadata](#typed-node-metadata) · [Five-minute water monitoring](#five-minute-water-monitoring)

### Five-minute water monitoring

**Proposed.** [`d00c1aff`][d00c1aff] added only the plan. The next merge, [`ad2a76ae`][ad2a76ae], changed dependencies and chart assets. The [Watershop configuration at handoff](https://github.com/jmacd/caspar.water/blob/5b9bedd/terraform/station/watershop/watershop.tf#L51-L68) still gives water an hourly ingest. The existing five-minute job reevaluates an old or new snapshot; it does not collect new bytes.

This is part two of [post-commit monitoring](#post-commit-monitoring), not an unfinished step of the [December cleanup](#december-2026-cleanup). It would schedule [log ingestion](#ingesting-rotating-logs) more often and retain the readings that triggered an alert alongside later recovery, without accelerating [site export](#site-export-memory). Neither the new cadence nor that evidence view is implemented at this baseline.

- [docs/five-minute-water-monitoring-plan.md](../five-minute-water-monitoring-plan.md) · [2026-12-15 · `d00c1aff`](https://github.com/jmacd/watertown/blob/d00c1aff1a6b695f5ba6a6d4a4a6478ab4d5ec95/docs/five-minute-water-monitoring-plan.md) · [jmacd/watertown#240][pr240] on 2026-12-16

Related: [Incremental log prefix verification](#incremental-log-prefix-verification)

## Current references

These seven documents were reviewed separately from the plans. For retired files, the filename links to the last edition at the inventory baseline. Follow the links in the commentary for current guidance.

[Back to the index](README.md#current-references)

### Repository overview

**Rewritten.** Began as `OVERVIEW.md` alongside [the rewrite brief](#the-rewrite-brief). [`a937f4d2`][a937f4d2] changed the product name; [`33ce10d5`][33ce10d5] added a later format. The overview now follows a reading through the system and leaves command syntax to [the manual](../manual/index.md).

- [docs/watertown-overview.md](../watertown-overview.md) · [2025-06-05 · `48099456`](https://github.com/jmacd/watertown/blob/4809945649974f074c9e3ef264a2a38934fe4d97/OVERVIEW.md) from `OVERVIEW.md` · [jmacd/watertown#10][pr10] on 2025-07-27

### Storage and catalog review rule

**Consolidated.** The [fallback audit](#the-fallback-audit) led to a review rule revised in [`7507e54a`][7507e54a]. [AGENTS.md](../../AGENTS.md#reviewing-storage-and-catalog-reads) now owns the distinction between expected absence and failed reads, transaction requirements and cleanup.

- [docs/fallback-antipattern-philosophy.md](https://github.com/jmacd/watertown/blob/ad2a76ae/docs/fallback-antipattern-philosophy.md) · [2025-08-08 · `83addb6c`](https://github.com/jmacd/watertown/blob/83addb6c72905958acc0afcc952ea8c0083fc03a/crates/docs/fallback-antipattern-philosophy.md) from `crates/docs/` · [jmacd/watertown#11][pr11] on 2025-09-15

### CLI compatibility index

**Retired.** The [command reference](../manual/reference/cli/commands.md) owns CLI syntax and read troubleshooting. The remaining material moved to [factory paths](../manual/reference/concepts.md#factory-paths-and-execution) and [pipeline examples](../manual/guides/timeseries-site.md#choose-the-pipeline-before-the-chart). The baseline copy preserves the old heading anchors.

- [docs/cli-reference.md](https://github.com/jmacd/watertown/blob/ad2a76ae/docs/cli-reference.md) · [2026-02-03 · `9775becb`](https://github.com/jmacd/watertown/blob/9775becb2c9a22d4d19aa05c67dce7aa822d6f01/docs/cli-reference.md) · [jmacd/watertown#46][pr46] on 2026-02-04

Related: [CLI usability experiments](#cli-usability-experiments)

### Operator guide

**Consolidated.** [`8a7b9de4`][8a7b9de4] replaced the original text and archived [the pre-D6 edition](#the-first-operator-interface). The [operations guide](../manual/guides/operations.md) now covers attachment direction, maintenance and failures; [site previews](../manual/guides/timeseries-site.md#preview-with-local-data) live with site generation.

- [docs/operator-guide.md](https://github.com/jmacd/watertown/blob/ad2a76ae/docs/operator-guide.md) · [2026-04-06 · `3c0f7ea2`](https://github.com/jmacd/watertown/blob/3c0f7ea2c30eab7dbfaa81b3e3e9429c4c469d72/docs/operator-guide.md) · [jmacd/watertown#61][pr61] on 2026-04-10

### Configurable settings

**Consolidated.** [Instance settings](../manual/reference/settings.md) distinguishes persisted log retention from process memory limits. The original proposal grew out of [maintenance](#coordinating-maintenance).

- [docs/configurable-settings.md](https://github.com/jmacd/watertown/blob/ad2a76ae/docs/configurable-settings.md) · [2026-06-21 · `abb16a64`](https://github.com/jmacd/watertown/blob/abb16a6487a73e8c84606f4c39812a3960f5e684/docs/configurable-settings.md) · [jmacd/watertown#89][pr89] on 2026-06-22

### Capsule recovery runbook

**Migrated.** The [current runbook](../manual/guides/capsule-recovery.md) distinguishes portable import from same-identity restore and the legacy extraction recipe. See [the design](#portable-recovery-capsules) and the format retirement in [`7e2d01a6`][7e2d01a6].

- [docs/capsule-recovery-runbook.md](https://github.com/jmacd/watertown/blob/ad2a76ae/docs/capsule-recovery-runbook.md) · [2026-08-27 · `9cee4bb5`](https://github.com/jmacd/watertown/blob/9cee4bb559cff6f0214c8b8136019a6ad7d5dbfa/docs/capsule-recovery-runbook.md) · [jmacd/watertown#147][pr147] on 2026-08-29

### Manual authoring

**Revised.** The [documentation guide](../README.md) now directs readers to the manual, planning history and contributor workflow. The D01-D11 rationale remains in [the documentation plan](#building-the-documentation-system).

- [docs/README.md](../README.md) · [2026-10-29 · `60a06ff0`](https://github.com/jmacd/watertown/blob/60a06ff023af26c5cee20d643420e539d7a2e32f/docs/README.md) · [jmacd/watertown#214][pr214] on 2026-10-29

[009e5d36]: https://github.com/jmacd/watertown/commit/009e5d3653fa28f4147b8e80d4eadd9952148341 "2026-07-11"
[00d217b8]: https://github.com/jmacd/watertown/commit/00d217b83f066b09a5441a0bd5f86b0a3aecd95a "2025-09-19"
[0102ebbf]: https://github.com/jmacd/watertown/commit/0102ebbf619dc892ac05b5976d5001c6ad5cfb64 "2026-03-29"
[035abc38]: https://github.com/jmacd/watertown/commit/035abc389916cb6a1a50c99173ca81c7396693d4 "2025-09-19"
[03a1d7fe]: https://github.com/jmacd/watertown/commit/03a1d7fec4eb9d5153d8de677b8f97fe961ac2c4 "2026-11-19"
[05087646]: https://github.com/jmacd/watertown/commit/050876465795c43f56642ebb6ec9c751e47862a5 "2026-01-03"
[05db7f18]: https://github.com/jmacd/watertown/commit/05db7f1810fd1fdec782dcce5b0bfde458b129b4 "2026-12-06"
[09283ff8]: https://github.com/jmacd/watertown/commit/09283ff856f29edf1244958bbf76a39e9613274e "2026-07-15"
[0b35178b]: https://github.com/jmacd/watertown/commit/0b35178b5d647f35588ccf9be5f543f6bacd7664 "2025-11-13"
[0b98cb60]: https://github.com/jmacd/watertown/commit/0b98cb6050e8460ec52f17d9744bf3e2ba73a518 "2026-02-27"
[0d213240]: https://github.com/jmacd/watertown/commit/0d213240e0fb1419d065a932866dd406a84b8cb4 "2026-09-20"
[0d737f82]: https://github.com/jmacd/watertown/commit/0d737f820fe254d2e8db896110415742fed73dfb "2026-02-15"
[0f43d83e]: https://github.com/jmacd/watertown/commit/0f43d83e00062dd5dfa1fefc5b5169b3daff59bb "2026-07-09"
[1013a81b]: https://github.com/jmacd/watertown/commit/1013a81b5bfa9174cf7e8ab10054bd82218056ee "2025-08-23"
[12638c4e]: https://github.com/jmacd/watertown/commit/12638c4ea19f024d5d7c58c3a12e52be750a0ef1 "2026-07-04"
[12878781]: https://github.com/jmacd/watertown/commit/128787816d8ed2cfc0704f896b6f79c166597f62 "2025-07-17"
[1387b645]: https://github.com/jmacd/watertown/commit/1387b6455b10a17cf1ee89372ffe44474dab4439 "2025-10-07"
[139bb586]: https://github.com/jmacd/watertown/commit/139bb58606cce64f01dc0f9cfaeabcc3f9739ccb "2025-12-08"
[13e9b839]: https://github.com/jmacd/watertown/commit/13e9b839499883028bcd99bcc1c6326aee547001 "2025-06-24"
[1569ace1]: https://github.com/jmacd/watertown/commit/1569ace1ee4b3b6b38565300b8c2e6503829ec64 "2025-10-03"
[1577bae4]: https://github.com/jmacd/watertown/commit/1577bae4b3178602e5e30ead62116065a3039b73 "2026-10-30"
[164889bd]: https://github.com/jmacd/watertown/commit/164889bd1632a31f9e505bdc653d0c1e0c1b4414 "2026-09-11"
[1666047d]: https://github.com/jmacd/watertown/commit/1666047d079788c95d8c13eb3bc422d103fe05e0 "2026-11-17"
[16fa2684]: https://github.com/jmacd/watertown/commit/16fa2684372f125aff270ef6bff709e6dad1e6d8 "2026-03-21"
[185133f4]: https://github.com/jmacd/watertown/commit/185133f4bca7478f8501ba54ae761c36237072a2 "2026-09-24"
[199dcb00]: https://github.com/jmacd/watertown/commit/199dcb00453e78b2777e9460d17ccb941a93ada9 "2025-07-23"
[19f9f574]: https://github.com/jmacd/watertown/commit/19f9f574fa7e9139d3d0cd7c3e3d25f874eb1250 "2025-12-21"
[1a9c9034]: https://github.com/jmacd/watertown/commit/1a9c90349e97b595726313518d265853d85de9e9 "2025-10-15"
[1b664185]: https://github.com/jmacd/watertown/commit/1b664185ef3754208ff24b95a2a018a3566c1104 "2025-10-13"
[1ca9c65d]: https://github.com/jmacd/watertown/commit/1ca9c65d1d0b87bcfd976332570a5cfffc07eeee "2026-07-18"
[1d33dea4]: https://github.com/jmacd/watertown/commit/1d33dea42ecb5a7e545a7dcf63ac97a22745c810 "2026-07-19"
[1e40b72a]: https://github.com/jmacd/watertown/commit/1e40b72a9f94f3314a24be644cd931b60a0f62da "2025-10-18"
[1f3225a4]: https://github.com/jmacd/watertown/commit/1f3225a47ca4676b7afb74ae872298f74decbe23 "2026-02-18"
[1fa8d2d3]: https://github.com/jmacd/watertown/commit/1fa8d2d39e3561e002a416fe4e09681c705b3f0d "2026-04-23"
[209cc6e1]: https://github.com/jmacd/watertown/commit/209cc6e1bec41c11998e906c5898cb6c41cc30b2 "2026-06-10"
[2125ef99]: https://github.com/jmacd/watertown/commit/2125ef9984a3cd6d646ab315724ed6686a429bcc "2025-12-07"
[22a0302e]: https://github.com/jmacd/watertown/commit/22a0302ed429fe9c8923a924a38adb450cd44127 "2026-10-29"
[22dd5395]: https://github.com/jmacd/watertown/commit/22dd5395daa8e87df037a13088c466fda75c68ba "2026-08-31"
[22e99219]: https://github.com/jmacd/watertown/commit/22e9921968812627da4af53c30a5cfea923bb40b "2026-07-18"
[24ddb6dc]: https://github.com/jmacd/watertown/commit/24ddb6dc23b337c1cf62f576720c453f02589dbb "2026-09-15"
[25120f5f]: https://github.com/jmacd/watertown/commit/25120f5f9db1145eec001c998000ad371575e7c2 "2025-10-18"
[25e10deb]: https://github.com/jmacd/watertown/commit/25e10deb6e02adac3c0a821da3ccda82cc607a4e "2026-02-07"
[2956c04f]: https://github.com/jmacd/watertown/commit/2956c04f4b4ce72196157cc16e818149ea5d44f0 "2025-08-13"
[297fdbcb]: https://github.com/jmacd/watertown/commit/297fdbcb246a6df2a1567bfc3fa9217b7722b516 "2026-06-27"
[29a24e5b]: https://github.com/jmacd/watertown/commit/29a24e5b006a5dea65aa1fe8c2680b79f8b345d8 "2025-10-22"
[2b04d29d]: https://github.com/jmacd/watertown/commit/2b04d29d215c0ff028bf6b7e13db3051ad556644 "2025-07-06"
[2d557429]: https://github.com/jmacd/watertown/commit/2d557429d41efdb8c5145da5af09e7cab5ecf0fd "2026-09-30"
[2df6ea7d]: https://github.com/jmacd/watertown/commit/2df6ea7d256504f4785c01bd5079bd2c5cf5a3d1 "2026-06-06"
[2eaf2c3f]: https://github.com/jmacd/watertown/commit/2eaf2c3f6a0a0fe9093721aa5f06370d3c3f04cb "2025-06-12"
[3072699c]: https://github.com/jmacd/watertown/commit/3072699cd6aded7b5b0c54a07fdbff98cdb7c11b "2026-06-27"
[314c47ae]: https://github.com/jmacd/watertown/commit/314c47ae00ad20364d449e25c41f129c8e29c161 "2026-08-31"
[3199448c]: https://github.com/jmacd/watertown/commit/3199448c7cefccf7e22bee1d81efcdb4019038ec "2026-08-06"
[32649656]: https://github.com/jmacd/watertown/commit/326496569ba0c54cd32ffe7764c450b71f425f54 "2025-09-06"
[33ad2990]: https://github.com/jmacd/watertown/commit/33ad2990b3d1d91d89470d30173ca9b1e57133e0 "2025-08-07"
[33cc47c1]: https://github.com/jmacd/watertown/commit/33cc47c1fdf2352dd72dbef4844debf10eca8e03 "2025-11-18"
[33ce10d5]: https://github.com/jmacd/watertown/commit/33ce10d54ecd115162c3c4f73b45d809723351d4 "2026-10-12"
[34511601]: https://github.com/jmacd/watertown/commit/34511601ca5196e97194870d3b8cb47e3114415b "2025-11-21"
[346e1190]: https://github.com/jmacd/watertown/commit/346e1190ceefe0dc20e1f5f2890960a6a08f9c13 "2026-01-02"
[35dc843a]: https://github.com/jmacd/watertown/commit/35dc843ab3c9544b4f7d39f4ad935c1acd5a35a6 "2026-09-15"
[36798b45]: https://github.com/jmacd/watertown/commit/36798b45a0f5ef3c84971ab294f2c4869c06d2fa "2025-12-06"
[36895162]: https://github.com/jmacd/watertown/commit/368951628c340e44ae35c3903404ca4f2b0894fd "2026-12-16"
[388beb53]: https://github.com/jmacd/watertown/commit/388beb53dec9c4f345cd45fa1a22d1b51ace28f9 "2026-03-17"
[3952343d]: https://github.com/jmacd/watertown/commit/3952343d946fe03ea7d0a26ee5babc553ee09c46 "2026-08-04"
[3a1b2b28]: https://github.com/jmacd/watertown/commit/3a1b2b28d5453762d67970a6c1949d5b334d26df "2025-10-01"
[3af0e302]: https://github.com/jmacd/watertown/commit/3af0e302988720408f791f249f9c645ebf2a81d2 "2026-01-06"
[3ba11be4]: https://github.com/jmacd/watertown/commit/3ba11be4722f33d8e7956b8ac7ee806f4e98a39f "2025-06-25"
[3bdb08ec]: https://github.com/jmacd/watertown/commit/3bdb08ecfb0aec6d3228f7d1595f0b3e8d2b6687 "2026-08-02"
[3cf700cb]: https://github.com/jmacd/watertown/commit/3cf700cba789fe273421549e23e7e83449a6a515 "2026-11-24"
[3da57249]: https://github.com/jmacd/watertown/commit/3da57249439f3e52f7ffa601770d78f060dd33d6 "2026-05-04"
[3ef9bb02]: https://github.com/jmacd/watertown/commit/3ef9bb02163ff3902112726a9ffa6585179b1c6c "2026-08-07"
[409e4fdb]: https://github.com/jmacd/watertown/commit/409e4fdb92a8be38b509e160fce90e8e8e5b5118 "2026-08-03"
[41e726ac]: https://github.com/jmacd/watertown/commit/41e726acb25b9ec035c3654fecfda0c6900b59d2 "2026-11-03"
[42c65540]: https://github.com/jmacd/watertown/commit/42c6554074b519b32d8a99a51cfcbc6f904327b3 "2026-06-09"
[44019f6e]: https://github.com/jmacd/watertown/commit/44019f6e9644d3e1d0e9ff01d10de42dd1c5d7cd "2026-12-05"
[46e4c299]: https://github.com/jmacd/watertown/commit/46e4c299b019c290c801a571064a21d4bd09e53d "2026-12-09"
[49df3ea9]: https://github.com/jmacd/watertown/commit/49df3ea956b2350205141964512fddd93b456265 "2026-03-04"
[4dba5b6f]: https://github.com/jmacd/watertown/commit/4dba5b6f46011a7e17a46bbb79317eb7da3bc7c6 "2025-08-07"
[4e87a07a]: https://github.com/jmacd/watertown/commit/4e87a07ac525c06891ad624f096ef0422d8f95fb "2026-03-02"
[4fc5268d]: https://github.com/jmacd/watertown/commit/4fc5268d4cbb020b7e043dc059e365f52c73b699 "2025-06-09"
[510452ba]: https://github.com/jmacd/watertown/commit/510452bac98b7a07fc6b78cc8ab8eeb83433f9d7 "2025-07-21"
[514aa1af]: https://github.com/jmacd/watertown/commit/514aa1af7c7534ca7958118891a4c4d705268807 "2026-06-27"
[51622cb4]: https://github.com/jmacd/watertown/commit/51622cb43aacbc5f26abdb6008fc5f45a88623a6 "2026-11-22"
[51daac4e]: https://github.com/jmacd/watertown/commit/51daac4ec6461965ee7e5236757d2b375490405e "2026-10-03"
[55cd6e10]: https://github.com/jmacd/watertown/commit/55cd6e10ca01f5000986060932671f6bf7b44c64 "2025-10-12"
[571ef470]: https://github.com/jmacd/watertown/commit/571ef470f1db6340547fdf77372c201c0ba14793 "2026-04-04"
[583683e8]: https://github.com/jmacd/watertown/commit/583683e8af622a57fdc8ea1eeb03bd8e81482958 "2026-08-05"
[58fd3cf3]: https://github.com/jmacd/watertown/commit/58fd3cf39a6dc5032cd58dc064c51940f5faddf3 "2026-08-16"
[5a04458f]: https://github.com/jmacd/watertown/commit/5a04458f911dbf58837b4aebf99540f9a9249046 "2025-10-28"
[5b187cb0]: https://github.com/jmacd/watertown/commit/5b187cb0a04b94f53469a6d3a2c77abf69dd6b39 "2026-12-11"
[5e836080]: https://github.com/jmacd/watertown/commit/5e8360808bb44599a2e098a65d3ef508de77d487 "2026-06-25"
[6028511f]: https://github.com/jmacd/watertown/commit/6028511fa860574c82e429463ccedc195ce8c453 "2025-10-19"
[6038b510]: https://github.com/jmacd/watertown/commit/6038b510b30435a6d54ab33a83a92ae977932ba9 "2025-09-03"
[60a06ff0]: https://github.com/jmacd/watertown/commit/60a06ff023af26c5cee20d643420e539d7a2e32f "2026-10-29"
[632557d5]: https://github.com/jmacd/watertown/commit/632557d5bee6114b054421a4e9ca3556a5d882d3 "2026-02-20"
[636087fe]: https://github.com/jmacd/watertown/commit/636087fe35d71ecf0f10b0bec390d1c38e2712fb "2026-08-27"
[645e8234]: https://github.com/jmacd/watertown/commit/645e8234c4e8155e7639b7bb77f719742571c6f3 "2025-11-27"
[64f4371c]: https://github.com/jmacd/watertown/commit/64f4371c647ac0a097d0607ee139a5cce6446670 "2026-07-03"
[65ef743f]: https://github.com/jmacd/watertown/commit/65ef743fcc710c20485bd62f0187d65e1347a9c1 "2026-04-10"
[66327ef2]: https://github.com/jmacd/watertown/commit/66327ef28b6bd16f2f8eeb5fb7df4ed353175ad4 "2026-02-09"
[672ed930]: https://github.com/jmacd/watertown/commit/672ed93045f778650450171a78cf573a2a437260 "2026-06-20"
[6749aa26]: https://github.com/jmacd/watertown/commit/6749aa263eb5bb223c0c48f698a1410d9f5c5bbc "2025-10-08"
[674cfd5d]: https://github.com/jmacd/watertown/commit/674cfd5d875a1e47d1d3983d33fc47a6a243d0fe "2025-07-22"
[692b9c4e]: https://github.com/jmacd/watertown/commit/692b9c4ea38f0b5762c1dbe715a3a9b3a909e24c "2026-10-08"
[698b942b]: https://github.com/jmacd/watertown/commit/698b942bee0040ece0076ad15139d90cf0ca9b86 "2025-06-23"
[6bea8dba]: https://github.com/jmacd/watertown/commit/6bea8dbaac665513c4478946b677191d087f9084 "2025-06-29"
[6cdaca33]: https://github.com/jmacd/watertown/commit/6cdaca3331fb89d7c1563d2eedbc33e37314d9e9 "2026-02-08"
[6df5847a]: https://github.com/jmacd/watertown/commit/6df5847a3c9fc004aeddf14bb78435f5f7485e70 "2025-12-23"
[6f1fcb34]: https://github.com/jmacd/watertown/commit/6f1fcb340d947ff2d35c661b120665deb65184ac "2026-11-07"
[700302e5]: https://github.com/jmacd/watertown/commit/700302e59ce7a2eedc7684415c9f264fc0128c54 "2026-02-21"
[70883097]: https://github.com/jmacd/watertown/commit/70883097a0cb025598f4d8f02b55a3d039886ca2 "2025-08-03"
[70b522bc]: https://github.com/jmacd/watertown/commit/70b522bcbaa64fd033895c1ad59e62398e595416 "2025-07-27"
[715c1b7d]: https://github.com/jmacd/watertown/commit/715c1b7d30c783ecc993f4cedba93bf2e0520f24 "2025-08-08"
[71974301]: https://github.com/jmacd/watertown/commit/7197430160a460dd26ba5b4e6552fbe1dd727b62 "2026-10-09"
[72088739]: https://github.com/jmacd/watertown/commit/720887398e8b78b09e3687343c03cecbd10e821f "2025-06-22"
[728144d9]: https://github.com/jmacd/watertown/commit/728144d9025c7090593af57624c9103a9b059c80 "2026-02-22"
[729cd4ff]: https://github.com/jmacd/watertown/commit/729cd4ff8b474fbf3ad0ab2dc1193dfba7401cae "2025-08-03"
[7304fe5f]: https://github.com/jmacd/watertown/commit/7304fe5fccadab25bf9fc1c5044dc3d5cfac517e "2025-07-26"
[7507e54a]: https://github.com/jmacd/watertown/commit/7507e54a7df1e027ab51960ab1068a2ec36d3e75 "2026-12-13"
[7523cf88]: https://github.com/jmacd/watertown/commit/7523cf88d1bcbd9c41901026a207d378ee761916 "2025-07-26"
[765cf7a5]: https://github.com/jmacd/watertown/commit/765cf7a59dec741504485f0511033ab666d24577 "2026-06-20"
[78755596]: https://github.com/jmacd/watertown/commit/787555968322de9c2cdb9411ca317261ae74f320 "2026-09-16"
[7a6af696]: https://github.com/jmacd/watertown/commit/7a6af696a8c49ff2dd9b366fac1da4eea5aa911f "2025-06-22"
[7aecbc9e]: https://github.com/jmacd/watertown/commit/7aecbc9ea2c6de5dbbeb83f05fde6a13b18336f0 "2026-09-12"
[7b0e9b09]: https://github.com/jmacd/watertown/commit/7b0e9b09f61ca24d1aa3e2c1525c44b78339dfa9 "2025-08-04"
[7beb8f87]: https://github.com/jmacd/watertown/commit/7beb8f8788e6986fefaabcfd8e6df9a792a3cb78 "2026-07-26"
[7c5b9a3f]: https://github.com/jmacd/watertown/commit/7c5b9a3f4f9b91af29a87c8b7222b6aea519e19e "2026-02-01"
[7cae67c9]: https://github.com/jmacd/watertown/commit/7cae67c995bc59222e2f11a2e09671d2c077ee74 "2025-06-21"
[7e2d01a6]: https://github.com/jmacd/watertown/commit/7e2d01a6dfac0dfc68320d2d87e4f9485c92b6db "2026-09-05"
[7e763a42]: https://github.com/jmacd/watertown/commit/7e763a42fc7ba872b822255819e627974840392f "2026-06-01"
[7ef4a037]: https://github.com/jmacd/watertown/commit/7ef4a037afdcc6939ea7576ba683bc74a002afe8 "2026-07-08"
[7f944774]: https://github.com/jmacd/watertown/commit/7f944774df263ce5b61f202445adde4ba506dbc2 "2025-12-19"
[7fbf1c29]: https://github.com/jmacd/watertown/commit/7fbf1c290363d94363d82047816f6386365922c8 "2026-11-13"
[7fd6cc91]: https://github.com/jmacd/watertown/commit/7fd6cc9148a9f4124dd3f4362051ae11dc15ed42 "2025-07-11"
[7fff9d93]: https://github.com/jmacd/watertown/commit/7fff9d93a10368ce74abfa67f1592763ea1cbbaf "2026-10-07"
[8207f417]: https://github.com/jmacd/watertown/commit/8207f417b1da3ac759427057c07c433cb4e15297 "2025-09-27"
[82c2b634]: https://github.com/jmacd/watertown/commit/82c2b6343d017d568d8bbf7e7e93e8af647b74bb "2026-09-15"
[82d886d6]: https://github.com/jmacd/watertown/commit/82d886d69a25732d2c35830d03f871713c7fdba2 "2026-04-26"
[844bd63a]: https://github.com/jmacd/watertown/commit/844bd63aeab6e90ef7f101f73e6be9a6dedc5d29 "2026-02-21"
[84ba6dfe]: https://github.com/jmacd/watertown/commit/84ba6dfe09f18dc6bb6c013c5dcc3613e7a8028b "2025-09-29"
[84c4801a]: https://github.com/jmacd/watertown/commit/84c4801a9c032039b6512daa8e97a8f0c16adbe5 "2026-10-30"
[859e03a5]: https://github.com/jmacd/watertown/commit/859e03a507e676d477cb6b7bf5acba23b036f0ac "2026-02-08"
[85e122ab]: https://github.com/jmacd/watertown/commit/85e122ab3175ddc2be2b110dd94c52f2832e10e7 "2025-12-27"
[85eba5c4]: https://github.com/jmacd/watertown/commit/85eba5c4968489edf47f5144422054d90db4c1c2 "2026-05-24"
[860b4028]: https://github.com/jmacd/watertown/commit/860b40282a378af57e162df65ab9ba85ea64af9d "2026-10-08"
[86dc950d]: https://github.com/jmacd/watertown/commit/86dc950d2f83771a90076c559a94068067b578e0 "2025-11-23"
[8710c49a]: https://github.com/jmacd/watertown/commit/8710c49a52154ea36110c2fc5e005dbfa85d22d0 "2025-07-22"
[872925ad]: https://github.com/jmacd/watertown/commit/872925ad30033676b6a7f2a36315fc765d4e6c37 "2026-07-04"
[885880fe]: https://github.com/jmacd/watertown/commit/885880fe2b3d4b5edb28a068a1bf15ae9d63256a "2025-09-14"
[88eb16e5]: https://github.com/jmacd/watertown/commit/88eb16e5b287fd85831c73a7a3bc23b3804ce2a1 "2025-05-12"
[893cfc7f]: https://github.com/jmacd/watertown/commit/893cfc7fe1ee1e876241e2d7fbda6d42ead9d5e7 "2026-03-14"
[894810a6]: https://github.com/jmacd/watertown/commit/894810a683086454c80721d1cdf5259a9d2343e1 "2026-04-29"
[8966a307]: https://github.com/jmacd/watertown/commit/8966a307e583113973ba7b23ddd9d98c1a4b9383 "2025-09-13"
[8a7b9de4]: https://github.com/jmacd/watertown/commit/8a7b9de486c084cfef198d456c8c40b69a37ff9e "2026-06-06"
[8aef492e]: https://github.com/jmacd/watertown/commit/8aef492ef2c5e99ad9fd74f9ca8af5fe4d9c09e7 "2025-06-30"
[8bfb48c6]: https://github.com/jmacd/watertown/commit/8bfb48c621eb5a7a702de50c50acd714398e96f3 "2026-06-22"
[8ca47b3f]: https://github.com/jmacd/watertown/commit/8ca47b3f08ac3b4af14a8484fb0a74bb25b7f05c "2025-06-23"
[8e11d561]: https://github.com/jmacd/watertown/commit/8e11d561b9cf1fdf1fb033657a229ec49dc8ab81 "2026-06-12"
[8e45301c]: https://github.com/jmacd/watertown/commit/8e45301c7276edd80d9e923cbad857b5b5c2c889 "2025-09-12"
[8f235c8a]: https://github.com/jmacd/watertown/commit/8f235c8a48c4e18fac3a08634ef39d1f6fe374d5 "2026-11-15"
[8f380634]: https://github.com/jmacd/watertown/commit/8f380634f5166eee7f02c9385f764d2da1d3d515 "2026-01-04"
[8f3e232d]: https://github.com/jmacd/watertown/commit/8f3e232dff46e76bf894dab7ba6102f9dc966172 "2026-08-29"
[907c18d6]: https://github.com/jmacd/watertown/commit/907c18d6b6c7902d06f29eb23e6acaa26d802943 "2025-10-17"
[91e9ebc6]: https://github.com/jmacd/watertown/commit/91e9ebc6a096774d5ec013ac45582ebf67688126 "2026-09-11"
[91fcb440]: https://github.com/jmacd/watertown/commit/91fcb4405658b9297b6cd97f97a1b2fbfd2845af "2025-10-19"
[9292415c]: https://github.com/jmacd/watertown/commit/9292415c00feb101493c7d84d48926f49be62354 "2025-10-19"
[95da430d]: https://github.com/jmacd/watertown/commit/95da430df6797c8294c7affea681254ed4a63539 "2026-07-05"
[9a37a674]: https://github.com/jmacd/watertown/commit/9a37a6740d15e4dcbeecd7c14aa3484f7e39ad79 "2026-07-07"
[9a8b438f]: https://github.com/jmacd/watertown/commit/9a8b438f69f867752a9d2cd765a7b0e67c938bfe "2025-09-14"
[9aaad0c0]: https://github.com/jmacd/watertown/commit/9aaad0c0ec4162b413613a03f70b2ea69129a0da "2026-04-03"
[9cd34ffd]: https://github.com/jmacd/watertown/commit/9cd34ffda6fe81a8e57275197e19cd1169278bc0 "2026-07-16"
[9cdb5fca]: https://github.com/jmacd/watertown/commit/9cdb5fca2d701f5428b555a0effe5955a81b38ee "2026-03-19"
[9ce877ff]: https://github.com/jmacd/watertown/commit/9ce877ff4c5d15044c7c770944bfd3f68ca1adfd "2026-07-16"
[9df8aabb]: https://github.com/jmacd/watertown/commit/9df8aabb285b9cf197760a17d4b3611ebf437ae4 "2026-07-02"
[a069e67e]: https://github.com/jmacd/watertown/commit/a069e67e9c64b22c51cf41e2d8b59b8c50038321 "2026-06-13"
[a0d7a2d2]: https://github.com/jmacd/watertown/commit/a0d7a2d28b4bafe94931ef2a29dc4e91edf0934d "2026-06-20"
[a135b315]: https://github.com/jmacd/watertown/commit/a135b31550c1cf55ebe7ae1ff7ba5f3bcb30392a "2026-09-29"
[a141ce05]: https://github.com/jmacd/watertown/commit/a141ce05dd2b0d129c927b463c45cab0e0e9dfd9 "2025-09-13"
[a300e048]: https://github.com/jmacd/watertown/commit/a300e048da6001ac0b06935bae714db1cafe133d "2026-07-29"
[a5670411]: https://github.com/jmacd/watertown/commit/a5670411e7bd72133b3a0ebbd596f42f7bff4fe8 "2025-06-29"
[a637397a]: https://github.com/jmacd/watertown/commit/a637397a54a44ed9b0924f517ca077ffc79e254b "2026-04-30"
[a937f4d2]: https://github.com/jmacd/watertown/commit/a937f4d2376245650715541b0495aeb05b859dcd "2026-07-08"
[a9eff37c]: https://github.com/jmacd/watertown/commit/a9eff37cd61fe007b2d8879a6ba57f33e63a130f "2025-12-21"
[aa7a3d82]: https://github.com/jmacd/watertown/commit/aa7a3d820266370f106a21e7aeeb52135f62bc73 "2026-05-07"
[aae78374]: https://github.com/jmacd/watertown/commit/aae78374adaa8cdcc615caa3f924efe6750d6236 "2025-12-02"
[ac0b3d4d]: https://github.com/jmacd/watertown/commit/ac0b3d4d26e1bf97c12e5f5e2186d81c1702e561 "2026-07-16"
[ad2a76ae]: https://github.com/jmacd/watertown/commit/ad2a76ae3e032f8101d17d4219d797cfebba20d8 "2026-12-16"
[ad9f75e3]: https://github.com/jmacd/watertown/commit/ad9f75e33bc99df278b143db877dfc665034bb49 "2026-12-03"
[adaa4c8c]: https://github.com/jmacd/watertown/commit/adaa4c8c4abaac3ce1059827d68f1f5350e51202 "2025-09-17"
[af023caa]: https://github.com/jmacd/watertown/commit/af023caa4fa88bb026dc7e1625640c3325b00a6d "2025-11-21"
[b247a9d6]: https://github.com/jmacd/watertown/commit/b247a9d6958a315ec6ed00b57e6e06e5817bb17e "2025-10-02"
[b37f536f]: https://github.com/jmacd/watertown/commit/b37f536ff980c924ef439a29217fa3e75e135a0a "2025-10-03"
[b487ea3f]: https://github.com/jmacd/watertown/commit/b487ea3fd52e182e8d9a60d00eaf8194e305ce8e "2025-10-26"
[b612fc43]: https://github.com/jmacd/watertown/commit/b612fc43a2a5596a4086fa951b9c207e2fe0d340 "2026-06-12"
[b6ac8cb1]: https://github.com/jmacd/watertown/commit/b6ac8cb1648539a436d022461ce9560e1481bc70 "2025-07-19"
[b6c9de65]: https://github.com/jmacd/watertown/commit/b6c9de657d4af8cc9f7daf34ef0ec560e3e87306 "2025-12-10"
[b739c623]: https://github.com/jmacd/watertown/commit/b739c6236798c9b73d74b365722ad52b9e3233c9 "2025-07-22"
[b77c956d]: https://github.com/jmacd/watertown/commit/b77c956d28a4ae64d54801721035d30ceb5c5aa1 "2026-06-27"
[b863afad]: https://github.com/jmacd/watertown/commit/b863afadbea35fd5da80d00aa6441260b471853a "2026-07-19"
[b9e70dd0]: https://github.com/jmacd/watertown/commit/b9e70dd0cc37f7e30b9c613824ce6294d4151a60 "2025-12-10"
[ba79172b]: https://github.com/jmacd/watertown/commit/ba79172b6f1dea97aeb690eab161a78a12597c19 "2026-06-12"
[bcde8d31]: https://github.com/jmacd/watertown/commit/bcde8d31bb4a7fb6ecbd0b79af90e25da5ea7330 "2025-07-19"
[bd965792]: https://github.com/jmacd/watertown/commit/bd9657924a8efb1d48b5fac33fe9e743fa1ffc69 "2026-05-06"
[bdbaf699]: https://github.com/jmacd/watertown/commit/bdbaf6993557c327ac3db9bf951d5fee9adadde9 "2026-03-19"
[bdc6daf2]: https://github.com/jmacd/watertown/commit/bdc6daf21a9438d32c340d209565c9406707c1bb "2026-07-01"
[bef7eaf1]: https://github.com/jmacd/watertown/commit/bef7eaf1e213a02d2a141025ebb0edbf23b8e063 "2025-09-16"
[bf489734]: https://github.com/jmacd/watertown/commit/bf489734d2664db61d8bc9a090fd3d116ce82cd5 "2025-09-24"
[bfc77e32]: https://github.com/jmacd/watertown/commit/bfc77e3234977591fe4a9f858aa62154aa71b9c4 "2026-05-24"
[c029611a]: https://github.com/jmacd/watertown/commit/c029611a23cf8ca41b59b37ce897c2a23103512b "2025-09-30"
[c14d3547]: https://github.com/jmacd/watertown/commit/c14d35479a3e588a1594f52c86c26c7d7f14d26b "2026-06-23"
[c30a5130]: https://github.com/jmacd/watertown/commit/c30a5130719865f1e48a74e558bcce8acff48863 "2026-05-01"
[c310004a]: https://github.com/jmacd/watertown/commit/c310004ac31e8e424749599aef25ca0f4386c688 "2025-10-19"
[c4a2e438]: https://github.com/jmacd/watertown/commit/c4a2e43825bd1385f58c96cd4acc13789f2c3c63 "2026-07-11"
[c6997188]: https://github.com/jmacd/watertown/commit/c699718858467444242949dc800dbfe6950280c0 "2026-02-21"
[c6a549ec]: https://github.com/jmacd/watertown/commit/c6a549ecd67dbb20d83bd9865522016966556456 "2025-12-11"
[c776cd20]: https://github.com/jmacd/watertown/commit/c776cd207be4611eb92c39821d68fa2ad701bf88 "2025-07-10"
[cba29247]: https://github.com/jmacd/watertown/commit/cba292478f6c0d7f07d3839c9f0c465b9e1724b3 "2025-10-03"
[cdfc12b1]: https://github.com/jmacd/watertown/commit/cdfc12b1a8ee54a2d33dcde79bde5870ba6f8375 "2025-07-20"
[ce28f06d]: https://github.com/jmacd/watertown/commit/ce28f06d4482ca716a7a276537b2872bdb94411a "2026-11-27"
[d00c1aff]: https://github.com/jmacd/watertown/commit/d00c1aff1a6b695f5ba6a6d4a4a6478ab4d5ec95 "2026-12-15"
[d0764d01]: https://github.com/jmacd/watertown/commit/d0764d014ddf662961baf5194371591e12b20985 "2026-07-26"
[d1bdf905]: https://github.com/jmacd/watertown/commit/d1bdf9053ac90ca74bad4eb6c56cf038508841ad "2026-08-09"
[d37727d2]: https://github.com/jmacd/watertown/commit/d37727d2e47e1873a7952d0d332133e49b5fec99 "2025-07-20"
[d3ee3a97]: https://github.com/jmacd/watertown/commit/d3ee3a977d88c817fcffb3d1a7c44a1cba4c6b18 "2026-11-01"
[d5bf4b68]: https://github.com/jmacd/watertown/commit/d5bf4b68f399b6305b25b7cd175d7d6ea2a5f550 "2026-06-04"
[d673ab02]: https://github.com/jmacd/watertown/commit/d673ab02e21f60c3e9a0efa5de6b84750aa14d94 "2025-11-25"
[d6b79e62]: https://github.com/jmacd/watertown/commit/d6b79e620b7dfbde61389f63ac8b7eb2009176f3 "2026-05-04"
[d75eff3d]: https://github.com/jmacd/watertown/commit/d75eff3de6b832d3de83b1411ce158e153d5e054 "2025-09-02"
[d7f84a26]: https://github.com/jmacd/watertown/commit/d7f84a26b5b516e252a1d3b2b60fbcdfca0eb56a "2025-08-26"
[da4ba03d]: https://github.com/jmacd/watertown/commit/da4ba03d747d9de5957aff048ed795d7fc57cd8b "2025-10-27"
[dab475d2]: https://github.com/jmacd/watertown/commit/dab475d26709d4467540533f2b92c725384832d5 "2026-07-04"
[db32ffc5]: https://github.com/jmacd/watertown/commit/db32ffc5af9e1663f48dd6c2fbe965458fe744b1 "2026-08-04"
[ddbd20cb]: https://github.com/jmacd/watertown/commit/ddbd20cb043014af0d6ecc96ae3c54f272aa6fa3 "2026-02-25"
[df4e791c]: https://github.com/jmacd/watertown/commit/df4e791cf6ddfc1e6b8aa45fdf1ba6031cdd8fd2 "2026-03-30"
[e03f2fe0]: https://github.com/jmacd/watertown/commit/e03f2fe0c3e709b13e010860bca408a5893860d5 "2026-11-03"
[e0c9740b]: https://github.com/jmacd/watertown/commit/e0c9740be6e04c4c8b655ec38b0a69d595c61823 "2025-09-13"
[e147236e]: https://github.com/jmacd/watertown/commit/e147236e6e4cc3dc78d64495c4e6885493bc27e9 "2026-05-01"
[e15cae8d]: https://github.com/jmacd/watertown/commit/e15cae8d49df055e51f6fd0e7095c44caef55825 "2025-09-10"
[e216a1d4]: https://github.com/jmacd/watertown/commit/e216a1d4a6598012aca9dc39d2b349b872464ca5 "2026-07-21"
[e33c456c]: https://github.com/jmacd/watertown/commit/e33c456c8b5a99657bc2186b32edd45d7613f91a "2026-03-27"
[e404217a]: https://github.com/jmacd/watertown/commit/e404217a6a61d3b10f71da6dbe8cede73c4aed67 "2026-08-01"
[e44b8019]: https://github.com/jmacd/watertown/commit/e44b8019829dee05d1ceaa02b4aa9aa104bd13e6 "2026-02-08"
[e4542de9]: https://github.com/jmacd/watertown/commit/e4542de9d3a714732893f80a05537ebbe749f4e2 "2025-07-22"
[e46bac2d]: https://github.com/jmacd/watertown/commit/e46bac2d4c8b823522a2113effbd2d06e86089d5 "2025-10-26"
[e4c1dacd]: https://github.com/jmacd/watertown/commit/e4c1dacd2cf7d6830bcce7546c0ccfaa97b2995c "2026-12-10"
[e5825834]: https://github.com/jmacd/watertown/commit/e58258346d8d85984ca8c1d84b1e03a8685c9b6b "2026-10-03"
[e62083d8]: https://github.com/jmacd/watertown/commit/e62083d8462c537de2404c8bc029423d65ef2a5e "2026-05-25"
[e6473e37]: https://github.com/jmacd/watertown/commit/e6473e37a497a0a37e6d1f896bc88e79a522238e "2026-07-16"
[e74556bb]: https://github.com/jmacd/watertown/commit/e74556bbdf618d5a5d74ecff1fa84b3802a92a0e "2025-10-16"
[e81da827]: https://github.com/jmacd/watertown/commit/e81da827690227a508186c04acc84696acf17989 "2026-07-17"
[ea55b4c7]: https://github.com/jmacd/watertown/commit/ea55b4c73cdb2ea452b1a4087488b9cf022e6e45 "2026-06-21"
[ea68cd7c]: https://github.com/jmacd/watertown/commit/ea68cd7ca67a77c39297427202955be46e0a0c75 "2025-07-08"
[ea755072]: https://github.com/jmacd/watertown/commit/ea75507232f2f2f11ca1cce68b1e5121072ec87c "2025-12-07"
[ec756e2d]: https://github.com/jmacd/watertown/commit/ec756e2d361ae6fe0c5cdf8256d89f8812cca2ef "2026-07-11"
[f13fcab0]: https://github.com/jmacd/watertown/commit/f13fcab01698d47ae968a5dce37a7c473bdb2f2c "2025-10-14"
[f16a8b28]: https://github.com/jmacd/watertown/commit/f16a8b283e522e0d9ba5c4964f34719268165979 "2025-09-16"
[f27ae3cb]: https://github.com/jmacd/watertown/commit/f27ae3cb1b9716f21cafbdc77ea1804b29c0dc55 "2026-06-27"
[f3bda5d4]: https://github.com/jmacd/watertown/commit/f3bda5d4b4eef45f9bc4b0c0c465f3ce65610bcf "2025-10-06"
[f4bb7b8b]: https://github.com/jmacd/watertown/commit/f4bb7b8b1ccc5f14223fe8198857a25c7087fac9 "2026-04-30"
[f5a10aa1]: https://github.com/jmacd/watertown/commit/f5a10aa1e291e0ee09dc6403e5df65a90d8b79ae "2025-07-19"
[f601937d]: https://github.com/jmacd/watertown/commit/f601937d05bd4e36de9d5d6f5ee80a5827c921d6 "2026-03-27"
[f83d061d]: https://github.com/jmacd/watertown/commit/f83d061d8027e65f84263a17ef6d559c960cdc72 "2026-07-07"
[f9303eef]: https://github.com/jmacd/watertown/commit/f9303eef2373c8a5888d642859158fe45dafb778 "2026-08-04"
[f964be51]: https://github.com/jmacd/watertown/commit/f964be51f5d9764679e2da48ae1b3a831b22568f "2025-07-03"
[faaaa7d0]: https://github.com/jmacd/watertown/commit/faaaa7d08249e792fa97e49829bfb7ee72287996 "2026-06-20"
[fb1da7b7]: https://github.com/jmacd/watertown/commit/fb1da7b7d311e658c687f034327155f6cf4b2dbf "2025-06-29"
[fb635d25]: https://github.com/jmacd/watertown/commit/fb635d2515eac32646a5c404c5dbce716ff23316 "2026-06-13"
[fbc33b43]: https://github.com/jmacd/watertown/commit/fbc33b43947d3742aebfbcc05a9647405ca0ade6 "2026-05-27"
[fe614cfe]: https://github.com/jmacd/watertown/commit/fe614cfe027953890603403080381a4bd220c977 "2026-06-29"
[fe838e32]: https://github.com/jmacd/watertown/commit/fe838e325f48406b9d69b3318d5c49cf406b055a "2025-08-08"
[pr10]: https://github.com/jmacd/watertown/pull/10
[pr11]: https://github.com/jmacd/watertown/pull/11
[pr13]: https://github.com/jmacd/watertown/pull/13
[pr12]: https://github.com/jmacd/watertown/pull/12
[pr52]: https://github.com/jmacd/watertown/pull/52
[pr14]: https://github.com/jmacd/watertown/pull/14
[pr15]: https://github.com/jmacd/watertown/pull/15
[pr42]: https://github.com/jmacd/watertown/pull/42
[pr45]: https://github.com/jmacd/watertown/pull/45
[pr46]: https://github.com/jmacd/watertown/pull/46
[pr47]: https://github.com/jmacd/watertown/pull/47
[pr81]: https://github.com/jmacd/watertown/pull/81
[pr51]: https://github.com/jmacd/watertown/pull/51
[pr53]: https://github.com/jmacd/watertown/pull/53
[pr54]: https://github.com/jmacd/watertown/pull/54
[pr56]: https://github.com/jmacd/watertown/pull/56
[pr61]: https://github.com/jmacd/watertown/pull/61
[pr55]: https://github.com/jmacd/watertown/pull/55
[pr59]: https://github.com/jmacd/watertown/pull/59
[pr80]: https://github.com/jmacd/watertown/pull/80
[pr77]: https://github.com/jmacd/watertown/pull/77
[pr85]: https://github.com/jmacd/watertown/pull/85
[pr87]: https://github.com/jmacd/watertown/pull/87
[pr86]: https://github.com/jmacd/watertown/pull/86
[pr94]: https://github.com/jmacd/watertown/pull/94
[pr93]: https://github.com/jmacd/watertown/pull/93
[pr97]: https://github.com/jmacd/watertown/pull/97
[pr99]: https://github.com/jmacd/watertown/pull/99
[pr101]: https://github.com/jmacd/watertown/pull/101
[pr103]: https://github.com/jmacd/watertown/pull/103
[pr114]: https://github.com/jmacd/watertown/pull/114
[pr115]: https://github.com/jmacd/watertown/pull/115
[pr116]: https://github.com/jmacd/watertown/pull/116
[pr117]: https://github.com/jmacd/watertown/pull/117
[pr122]: https://github.com/jmacd/watertown/pull/122
[pr123]: https://github.com/jmacd/watertown/pull/123
[pr130]: https://github.com/jmacd/watertown/pull/130
[pr145]: https://github.com/jmacd/watertown/pull/145
[pr146]: https://github.com/jmacd/watertown/pull/146
[pr161]: https://github.com/jmacd/watertown/pull/161
[pr167]: https://github.com/jmacd/watertown/pull/167
[pr173]: https://github.com/jmacd/watertown/pull/173
[pr182]: https://github.com/jmacd/watertown/pull/182
[pr214]: https://github.com/jmacd/watertown/pull/214
[pr221]: https://github.com/jmacd/watertown/pull/221
[pr233]: https://github.com/jmacd/watertown/pull/233
[pr236]: https://github.com/jmacd/watertown/pull/236
[pr240]: https://github.com/jmacd/watertown/pull/240
[pr89]: https://github.com/jmacd/watertown/pull/89
[pr147]: https://github.com/jmacd/watertown/pull/147
