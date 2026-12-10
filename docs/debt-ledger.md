# Debt ledger

This ledger lists debt found outside the scope of the
[OTLP retrospective](watertown-otlp-retrospective.md) repair plan: in steward,
sync-store, tlogfs, sitegen, the provider pieces Step 5 left in place, and the
caspar.water deployment scripts. Each entry names its class, its evidence, the
failure it allows, and the resolution. Entries are grouped by class, because a
fix covers the whole class rather than the one copy.

Watertown line numbers are as of `fc19e338`; caspar.water paths are prefixed
`caspar.water:`.

## 1. Errors that become ordinary results

The eight sites first listed here are fixed on `jmacd/more_stable`: steward
post-commit discovery, tlogfs table opening and SQL source deregistration,
sync-store publication version and checkpoint history, sitegen's status grid,
and caspar.water's `measure-pond.sh`. Each now separates the one expected
absence from every other error and propagates the rest.

What remains is keeping the class from returning. The workspace denies
`unused_results`, so discarding a `Result` is written `_ = ...` or
`let _ = ...` and passes review as ordinary code. A lint or review rule that
flags discarded `Result`s from storage and catalog calls, and `.ok()` on them,
would catch new copies.

## 2. Rules with more than one owner

| Where | Rule | Resolution |
|---|---|---|
| `crates/provider/src/url_pattern_matcher.rs:149,193`; `crates/sitegen/src/report.rs:237`; `crates/sitegen/src/factory/mod.rs:429,878,895,1663,1832`; `crates/cmd/src/commands/show.rs:240,480` | Source patterns expanded with raw `collect_matches`, outside `provider::sources`. Each copy has its own answers for links, directories, unreadable entry types and missing exact paths. | Route every expansion that selects data to read through `provider::sources::resolve_pattern`. Scans of system directories (`steward/src/capsule_import.rs:626,683`) and the `cmd` visitors that list or copy nodes select nodes rather than sources, and stay on TinyFS. |
| `caspar.water:config/scripts/run.sh:85-95` | Inline Python re-derives the monitor's overall-state rule (alarm over unknown over healthy) and rewrites `generated_at`. | Blocked with the status copies (section 6); both leave together. |
| `crates/provider/src/partial_aggregate_cache.rs:79-85` | `cfg_hash` uses `std::collections::hash_map::DefaultHasher`, whose algorithm Rust may change between releases. A change re-keys every segment namespace, recomputes all history once, and leaks the old directories, which is the failure `cfg_canonical_string_is_pinned` exists to prevent. | Hash with blake3, as every other cache key does. |

## 3. Persisted formats versioned by hand

Step 5 made every derived cache identity a `provider::cache_identity::Recipe`
whose version is the hash of its golden output. Persisted formats are a
different contract: old data must still be read or migrated, so their versions
change only with a migration. Two still carry their version as scattered string
literals:

- `crates/steward/src/publication_ack.rs:13-15`: `publication_ack:v2:`,
  `consumer_ack:v2:`, `consumer_identity:v2:`.
- `crates/sync-store/src/metered_store.rs:343-348`: `content_v2_objects`,
  `content_v2_receipts`, `content_v2_publications`, `content_v2_packs`.

**Resolution:** one format constant per crate, and a golden test of each
encoding, so a change to the bytes fails CI until the format version and its
migration change together.

## 4. Coverage left by Step 5

- The temporal-reduce golden (`reduction_matches_the_declared_recipe`) reads
  ordinary sources, so the lineage-schema cache (written only for derived
  sources) is absent from its rendering. A fixture with a timestamp-local
  derived source would cover it.

## 5. Compatibility to retire after migrations

The owner plans to remove older storage, capsule and series formats once the
migrations complete. These are the paths that removal deletes:

- `crates/tlogfs/src/persistence.rs:4130-4132`: directories in the Inline format
  are still read.
- `crates/sync-store/src/store.rs:256-273`: remotes written before commits
  carried the app transaction fall back to a `SELECT MAX(txn_seq)` scan.
- `crates/steward/src/content_tree.rs`: series records are keyed by version
  number. The fold refuses live records sharing a number and `pond fsck` lists
  them; carrying `tinyfs::RecordName` through the fold replaces both.
- `crates/tlogfs/src/persistence.rs:1506-1535`: `collapse_file_series` returns
  `CollapseUnsupported` in production, while `collapse_file_series_for_test`
  (`1540-1788`) synthesizes the retired merged-row shape for tests. File-series
  collapse needs a representation that preserves logical-leaf identity, or the
  test path goes.

## 6. Modules too large to change safely

| File | Lines | Largest functions |
|---|---|---|
| `crates/steward/src/content_pull.rs` | 5,821 | |
| `crates/tlogfs/src/persistence.rs` | 5,775 | `commit_impl` 3448-3689 (242) |
| `crates/steward/src/content_tree.rs` | 4,146 | |
| `crates/sync-store/src/content_remote.rs` | 4,232 | |
| `crates/steward/src/ship.rs` | 3,004 | |
| `crates/steward/src/guard.rs` | 1,895 | `execute_post_commit_factory` 1353-1575 (223) |
| `crates/steward/src/capsule.rs` | 821 | `build_physical_node` 345-644 (300) |

`temporal_reduce/mod.rs` is already Step 6 of the retrospective. Each split
follows a contract the module owns (commit, collapse, metadata queries in
`persistence.rs`) rather than size alone.

## 7. caspar.water deployment

- **Status copies.** Every site build copies the producer `status.json` files
  into `pond-status/`, where Caddy serves the live files over them, and a
  missing sibling fails the build. Removal waits for the
  `terraform/station/cloud` apply.
- **One `run.sh` for staging and production.**
  `caspar.water:config/systemd/pond@.service:9` runs the same deployed script
  for both, and any watershop apply pushes all of `config/`, so a script change
  reaches production with its first deploy. Images already promote separately
  (`prod-<arch>`); scripts have no equivalent gate.
- **Scripts without a CI step.** `run-monitor.sh`, `pond.sh`, `measure-pond.sh`,
  `update-selfmon.sh`, `cleanup-stale-pond-units.sh` and `sync-prod-status.sh`
  run in production with no `test-*.py` step in
  `caspar.water:.github/workflows/ci.yml`.
