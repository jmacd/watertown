# Debt ledger

This ledger lists debt found outside the scope of the
[OTLP retrospective](watertown-otlp-retrospective.md) repair plan: in steward,
sync-store, tlogfs, sitegen, the provider pieces Step 5 left in place, and the
caspar.water deployment scripts. Each entry names its class, its evidence, the
failure it allows, and the resolution. Entries are grouped by class, because a
fix covers the whole class rather than the one copy.

Watertown line numbers are as of `fc19e338`; caspar.water paths are prefixed
`caspar.water:`.

## Where we stand

All numbered repairs in the [station ingest retrospective](watertown-otlp-retrospective.md#where-we-stand) are on `main`. The original error-reporting fixes landed in [jmacd/watertown#236](https://github.com/jmacd/watertown/pull/236) and [jmacd/caspar.water#83](https://github.com/jmacd/caspar.water/pull/83); shared source selection landed in [jmacd/watertown#237](https://github.com/jmacd/watertown/pull/237).

**Also merged:** [jmacd/watertown#238](https://github.com/jmacd/watertown/pull/238) finished the Watertown follow-ups in §§1–4 (error reporting, cache identity, storage compatibility fixtures, and rollup coverage) and all seven module splits in §6. [jmacd/caspar.water#84](https://github.com/jmacd/caspar.water/pull/84) added the missing deployment-script coverage in §7 and pinned Watertown to that merge (`7507e54a`).

| What remains | What clears it |
|---|---|
| **Live status reports (§§2, 7)** | Staging serves all seven live reports. The same image is promoted; confirm the production transfer and cloud route in [§7](#7-casparwater-deployment) before removing the build copies and duplicate monitor-state calculation. |
| **Script promotion (§7)** | Decide how to try a script change in staging before it reaches production. Images already promote separately; both tiers still run the same deployed scripts. |
| **Legacy storage compatibility (§5)** | Confirm the affected ponds and remotes have completed their migrations before retiring the compatibility paths listed below. |

## 1. Errors that become ordinary results

The eight sites first listed here are fixed: steward
post-commit discovery, tlogfs table opening and SQL source deregistration,
sync-store publication version and checkpoint history, sitegen's status grid,
and caspar.water's `measure-pond.sh`. Each now separates the one expected
absence from every other error and propagates the rest.

**Post-commit discovery.** A missing or empty `/system/run` means there is no factory work. If every entry fails discovery, the caller now gets those errors. Remote pushes still run, and the caller sees failures from both dispatches after the local commit. The [cross-pond fixture](../../../crates/cmd/tests/test_remote_cli.rs) puts a valid producer hook on the consumer's discovery path and checks that only its owner queues it.

**Content-tree errors.** A malformed stored blob hash now fails the fold with the node and field name. Previously the answer could depend on whether the scan included payload bytes. Older rows with no stored hash still use their inline bytes.

The incremental fold also reports a failed parent lookup when ordering changed directories. It skips deleted directories and hashes surviving children before their parents; a missing or cyclic ancestor cannot supply a made-up depth.

**Pond initialization.** Both initialization APIs and control-table rebuild record the Delta version that wrote the root directory. Version zero creates the empty table. The legacy initializer creates `/data` in its own transaction and now leaves the next write at the same sequence a reopen would use.

**Compaction.** A failed pre-compaction scan records the failure and leaves the sequence available for retry. A no-op consumes no sequence. Once Delta reports a real merge, both in-memory counters advance before the post-compaction content check.

**Prevention.** [TemporaryTable](../../../crates/provider/src/temporary_table.rs) owns temporary SQL bindings for CLI queries, exports, rollups, status grids, reports, monitors, and HydroVu compaction. Normal cleanup returns catalog errors; early returns and cancelled operations also clean up, logging any removal failure. An already-removed binding is harmless. Registration reports an occupied name instead of first evicting another query's binding.

The required Clippy check rejects direct `SessionContext::deregister_table` calls outside the guard in production code. Other storage and catalog operations are covered by the [review rule](../../../AGENTS.md#reviewing-storage-and-catalog-reads), not a blanket lint: check what a discarded `Result` or `.ok()` would hide, and distinguish a missing record from a read failure.

## 2. Rules with more than one owner

| Where | Rule | Resolution |
|---|---|---|
| `provider::sources`; sitegen exports, reports, status-grid journals, content and static assets; monitor inputs | A glob over `north.csv` and `south.csv` can name two outputs even if both are links to the same file. A table union should read the target once. | [jmacd/watertown#237](https://github.com/jmacd/watertown/pull/237) shares file resolution while preserving matched names and captures for named outputs. Missing exact sources, dangling file links and wrong table types are errors. Both `pond show` scans map directory IDs to paths; they and the node-list/copy visitors stay on TinyFS. |
| `caspar.water:config/scripts/run.sh:85-95` | Inline Python re-derives the monitor's overall-state rule (alarm over unknown over healthy) and rewrites `generated_at`. | Blocked with the status copies (section 7); both leave together. |
| [`partial_aggregate_cache::cfg_hash`](../../../crates/provider/src/partial_aggregate_cache.rs) | Rust's `DefaultHasher` could change the directory name for an unchanged reduction, forcing a rebuild. | New reads use the full BLAKE3 hash of the same configuration bytes. The [upgrade fixture](../../../crates/tlogfs/src/tests/dynamic_lineage.rs) starts with the released 16-digit layout: the first read rebuilds from source and matches the cold result, and a reopened pond reuses the new segments. The old files stay untouched. |

## 3. Persisted formats versioned by hand

Step 5 made every derived cache identity a `provider::cache_identity::Recipe`
whose version is the hash of its golden output. Persisted formats are a
different contract: old data must still be read or migrated, so their versions
change only with a migration.

- **Local acknowledgements.**
  [Steward](../../../crates/steward/src/publication_ack.rs) declares the v2 control-table keys and JSON marker together. A compatibility fixture reads a producer acknowledgement saved under its released key, then writes the same JSON and pond ID under the released consumer keys. No migration is needed.
- **Native remote keys.** [ContentRemote](../../../crates/sync-store/src/content_remote.rs) owns the `_content/v2/` layout. Its key fixture pins the paths for objects, receipts, publication records, packs and both series-pack locators. The [meter](../../../crates/sync-store/src/metered_store.rs) classifies requests using those same path prefixes. Names such as `content_v2_objects` are counters in access reports, not storage keys; their existing spelling is also pinned.

## 4. Coverage left by Step 5

The previous golden read only ordinary files. The [extended fixture](../../../crates/provider/src/factory/temporal_reduce/tests.rs) also reads two measurements through a timestamp-preserving SQL projection, then reduces its `adjusted` column. It includes the emitted lineage-schema record in the recipe hash: both projected column names, the input record and nested recipes, and their event-time bounds. A missing record fails the fixture. The existing warm-read and append-repair scenario remains in [the persistence suite](../../../crates/tlogfs/src/tests/dynamic_lineage.rs).

## 5. Compatibility to retire after migrations

The owner plans to remove older storage, capsule and series formats once the
migrations complete. These are the paths that removal deletes:

- [`InnerState::query_directory_entries`](../../../crates/tlogfs/src/persistence.rs) still reads directories in the Inline format.
- `crates/sync-store/src/store.rs:256-273`: remotes written before commits
  carried the app transaction fall back to a `SELECT MAX(txn_seq)` scan.
- `crates/steward/src/content_tree.rs`: series records are keyed by version
  number. The fold refuses live records sharing a number and `pond fsck` lists
  them; carrying `tinyfs::RecordName` through the fold replaces both.
- [`persistence/collapse.rs`](../../../crates/tlogfs/src/persistence/collapse.rs): `collapse_file_series` returns
  `CollapseUnsupported` in production, while `collapse_file_series_for_test`
  synthesizes the retired merged-row shape for tests. File-series
  collapse needs a representation that preserves logical-leaf identity, or the
  test path goes.

## 6. Modules too large to change safely

| File at the baseline revision | Lines | Largest functions |
|---|---|---|
| `crates/steward/src/content_pull.rs` | 5,821 | |
| `crates/tlogfs/src/persistence.rs` | 5,775 | `commit_impl` 3448-3689 (242) |
| `crates/steward/src/content_tree.rs` | 4,146 | |
| `crates/sync-store/src/content_remote.rs` | 4,232 | |
| `crates/steward/src/ship.rs` | 3,004 | |
| `crates/steward/src/guard.rs` | 1,895 | `execute_post_commit_factory` 1353-1575 (223) |
| `crates/steward/src/capsule.rs` | 821 | `build_physical_node` 345-644 (300) |

The `temporal_reduce` split is [Step 6 of the retrospective](watertown-otlp-retrospective.md#step-6-factory-naming-and-the-production-split). All seven follow-up splits below merged in [jmacd/watertown#238](https://github.com/jmacd/watertown/pull/238).

**TLogFS:** the three boundaries identified above have been separated. In this split `persistence.rs` went from 5,790 to 4,291 lines; it still handles transaction setup and file I/O.

- [Metadata reads](../../../crates/tlogfs/src/persistence/metadata.rs) select node metadata and file versions, including which live bytes supply the tail of an append. The [query tests](../../../crates/tlogfs/src/persistence/metadata_query_tests.rs) cover committed and pending records.
- [Series collapse](../../../crates/tlogfs/src/persistence/collapse.rs) owns the read-only survey, the production refusal to rewrite logical leaves, and the test-only merged-row fixture.
- [Transaction commit](../../../crates/tlogfs/src/persistence/commit.rs) flushes modified directories, publishes pending rows and external Parquet files together, and uses the snapshot and version Delta actually committed. These moves change neither the stored format nor the public API.

**Sync-store:** `content_remote.rs` went from 4,263 to 714 lines. It still owns the public `ContentRemote` API, the shared remote key layout, and the Delta publication step that makes a push visible.

- [Objects and receipts](../../../crates/sync-store/src/content_remote/objects.rs) own verified uploads, retries, and reads. [Pack publication](../../../crates/sync-store/src/content_remote/packs.rs) checks payloads before publishing the index and keeps incremental and whole-series lookups distinct.
- [Capsule publication](../../../crates/sync-store/src/content_remote/recovery.rs) writes payloads and recovery files before making a generation current. [Garbage collection](../../../crates/sync-store/src/content_remote/recovery/gc.rs) rechecks the reviewed plan under the publication lock before deleting anything. [Bootstrap installation](../../../crates/sync-store/src/content_remote/recovery/bootstrap.rs) verifies the discoverable script against its immutable copy.

**Steward capsule builder:** the [builder](../../../crates/steward/src/capsule.rs) assembles the manifest; [payload staging](../../../crates/steward/src/capsule/payloads.rs) owns the temporary files and verifies streamed bytes. [Physical nodes](../../../crates/steward/src/capsule/physical.rs) select ordered versions and match reusable leaves; [leaf hashing](../../../crates/steward/src/capsule/physical/leaves.rs) handles file bytes and Parquet rows. Full and incremental builds give a table a common schema fingerprint only when all its schemas agree. Appending a different schema removes that summary; [incremental publication](../../../crates/sync-store/src/content/capsule.rs) still requires each unstaged object and its entire leaf descriptor, including its own schema, to match the prior capsule at the same path.

**Steward transaction guard:** the [guard](../../../crates/steward/src/guard.rs) owns the local transaction and its audit record. Primary and factory writes use the same [reserved-node writer](../../../crates/steward/src/guard/reserved_nodes.rs) for the manifest and commit log. After a changed write is durable, [dispatch](../../../crates/steward/src/guard/post_commit.rs) runs [factories](../../../crates/steward/src/guard/post_commit/factories.rs) and then attempts [remote pushes](../../../crates/steward/src/guard/post_commit/remotes.rs), even if a factory failed. A no-op write retries only publication; reads and writes with dispatch suppressed run neither.

**Steward content pull:** the [fetcher](../../../crates/steward/src/content_pull/fetch.rs) reads the tip and full manifest for a clone, or the publication changes since a known tip for an incremental pull. Both use the same [series-pack reader](../../../crates/steward/src/content_pull/fetch/series.rs) to verify each segment and its link to its parent.

- The [destination planner](../../../crates/steward/src/content_pull/plan.rs) decides which nodes to create, rename, delete, or append before opening a write transaction. Mirrors and foreign imports share this rule. [Destination reads](../../../crates/steward/src/content_pull/plan/target.rs) use a full inventory for clones and point lookups for incremental pulls.
- The [apply step](../../../crates/steward/src/content_pull/apply.rs) requests just the pack spans that overlap the missing series leaves. The [file](../../../crates/steward/src/content_pull/apply/file_series.rs) and [table](../../../crates/steward/src/content_pull/apply/table_series.rs) writers use that same selection and verify each reconstructed leaf before writing. The [pull fixtures](../../../crates/steward/tests/content_pull_test.rs) cover both paths; the [cost fixtures](../../../crates/steward/tests/publication_cost_test.rs) check how much a pull reads.

**Steward content tree:** the [full fold](../../../crates/steward/src/content_tree.rs) rebuilds the two content roots from live rows. The [incremental updater](../../../crates/steward/src/content_tree/incremental.rs) reads the changed records and their ancestors instead. Both exclude foreign mounts and reserved nodes. The [comparison fixture](../../../crates/steward/tests/content_tree_test.rs) checks the stored tree and manifest roots against a fresh fold after creates, an overwrite, a rename, and a deletion.

- [Series manifests and pack indexes](../../../crates/steward/src/content_tree/series.rs) use the declared file or table type. Previously a new table series without a leaf schema could be hashed as a file series. Until the first logical leaf, both folds use the latest empty version's timestamp. These corrections apply to newly computed commits; published history is unchanged.
- [Pack maintenance](../../../crates/steward/src/content_tree/series/rows.rs) reads metadata separately from selected payloads. The [commit-log reader](../../../crates/steward/src/content_tree/commit_log.rs) reads the reserved index pointer, reconstructs commit spines, and exports only the tiles missing from the checkpoint.

**Steward `Ship`:** [transaction coordination](../../../crates/steward/src/ship.rs) gives local writes and replay one path for acquiring the lock, recording the start, and opening the data transaction. Reads use the current sequence without a lock or audit row. Replay takes the source's next sequence and leaves locally queued limiter usage alone.

- [Pond startup](../../../crates/steward/src/ship/bootstrap.rs) distinguishes a fresh or mirror pond (a committed root) from a restoration scaffold (its first bundle supplies the root). [Recovery](../../../crates/steward/src/ship/recovery.rs) detects and closes unfinished control records.
- [Maintenance](../../../crates/steward/src/ship/maintenance.rs) owns compaction, pack surveys and repacks, and index reclamation. A real compaction records the Delta version and checks the content root; a no-op leaves the next write sequence available.

## 7. caspar.water deployment

**Staging serves live reports.** With image `7507e54a`, all three read-only monitors succeeded, and the water, septic, noyo and site scheduled runs each published a successful outcome. All seven live URLs returned JSON with `Cache-Control: no-store`. The septic report advanced by five minutes while the published **Site build** report stayed unchanged.

**Production still needs the build copies.** [Image promotion](https://github.com/jmacd/watertown/actions/runs/49211727992) published the staged revision (`sha-7507e54`) as the production image and Debian package for both architectures. Watershop has all seven source reports, including the four scheduled-run outcomes written by the shared `pond@` recorder. The production monitor and transfer timers still await deployment; cloud Caddy serves the build snapshots.

Remaining [production rollout](https://github.com/jmacd/caspar.water/blob/59fa8a6/README.operations.md#status-freshness-and-failed-runs):

1. Let scheduled production work finish, then deploy the production monitor and transfer timers on Watershop without resetting any pond.
2. Before switching cloud Caddy, require a successful `pond-prod-status.service` run and all seven files at the destination: `status.json` for water, septic and noyo, and `run.json` for those three plus site.
3. Repeat the staging check on the public site: require all seven URLs to return JSON with `Cache-Control: no-store` and a producer's `generated_at` to advance while `/pond-status/site/status.json` still describes the same build. Only then remove the producer copies and the duplicate state rule in §2; keep the **Site build** outcome with the pages even when a failed build republishes the last successful pages.

**One `run.sh` for staging and production.**
`caspar.water:config/systemd/pond@.service:9` runs the same deployed script
for both, and any watershop apply pushes all of `config/`, so a script change
reaches production with its first deploy. Images already promote separately
(`prod-<arch>`); scripts have no equivalent gate.

**Script coverage merged in [jmacd/caspar.water#84](https://github.com/jmacd/caspar.water/pull/84).** The [deployment CI job](https://github.com/jmacd/caspar.water/blob/59fa8a6/.github/workflows/ci.yml) runs the scripts against temporary instance directories. The measurement and updater fixtures use a network-isolated container so `/usr/bin/pond` and package installation on the host are untouched.

| Script | What CI checks |
|---|---|
| `run-monitor.sh`, `pond.sh` | [Runtime fixture](https://github.com/jmacd/caspar.water/blob/59fa8a6/config/scripts/test-pond-runtime.py): native and container monitors run read-only; staging and production choose their respective image tags; arguments and mount paths survive spaces. |
| `measure-pond.sh` | [Measurement fixture](https://github.com/jmacd/caspar.water/blob/59fa8a6/config/scripts/test-measure-pond.py): an absent pond emits a baseline; an existing volume reports the packaged CLI's commit sequence. Failed list or log probes preserve the previous samples. A failed limiter probe leaves the performance row already written. |
| `update-selfmon.sh` | [Updater fixture](https://github.com/jmacd/caspar.water/blob/59fa8a6/config/scripts/test-selfmon-update.py): only a strictly newer Debian version is selected for installation; registry and install failures warn without failing the timer. |
| `cleanup-stale-pond-units.sh` | [Unit cleanup fixture](https://github.com/jmacd/caspar.water/blob/59fa8a6/config/scripts/test-unit-cleanup.py): retired instances are disabled and removed; configured instances in both tiers, templates, and unrelated units remain. |
| `sync-prod-status.sh` | Already on `main` in the [site publication fixture](https://github.com/jmacd/caspar.water/blob/57ec4a4/config/scripts/test-run-site.py): fresh public reports replace the old ones, missing reports disappear, and private files stay local. |
