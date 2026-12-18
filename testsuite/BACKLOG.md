# Test Backlog

> Priority: P0 (blocking) → P1 (high) → P2 (medium) → P3 (low)
> Status: 🔴 Open | 🟡 In Progress | 🟢 Done | ⚪ Deferred

---

## 🔴 Open Items

> **Priority (reviewed 2026-07-03):**
> 1. **CA-DELETE-RENAME-CLI** (P2) — highest value; *subsumes* CA-RENAME-CYCLE.
>    Blocked on a product decision (add `pond rm`/`pond mv`?). User has declined
>    to add the verbs for now, so this stays parked until that decision changes.
> 2. **CA-RENAME-CYCLE** (P2) — superseded by #1; no independent work. Becomes
>    the convergence test once `pond mv` exists.
> 3. **FLAKY-SITEGEN-OUTPUT** (P3) — monitor only; not a watertown regression,
>    mitigation already applied. Act only if it recurs in CI.

### CA-DELETE-RENAME-CLI: Delete/Rename apply-ops have no CLI-driven e2e path
- **Type**: PRODUCTION-READINESS / CLI GAP (P2)
- **Priority**: #1 (parked — user declined to add `pond rm`/`pond mv` for now, 2026-07-03)
- **Symptom**: `content_pull.rs::plan_node_diff` emits `ApplyOp::Delete` and
  `ApplyOp::Rename` (+ `emit_collision_safe_renames`), but there is NO CLI verb
  that deletes or renames an OWNED node -- the only CLI deletions are of
  foreign mount entries / graft pins (`pond remote remove --purge`,
  `pull.rs`), which are non-transitive and never in the content-tree fold, so
  they cannot drive a Delete diff for owned content. Verified: no `pond
  rm`/`mv`/`rename` verb exists (`crates/cmd/src/main.rs`).
- **Coverage status**: the diff-application logic IS covered end-to-end at the
  steward replication level (real produce -> push -> pull -> converge, not just
  `plan_node_diff` unit checks): `content_pull_test.rs::deletion_propagates`,
  `rename_preserves_node_identity`, `swapped_sibling_names_converge`,
  `rotated_sibling_names_converge` -- each asserts `root_hash(dst) ==
  root_hash(src)`. The ONLY missing layer is CLI-driven coverage, which needs a
  new verb.
- **Next step (user decision)**: decide whether to add a `pond rm` (and
  `pond mv`) CLI verb. If added, follow with a `testsuite/tests/NNN-*.sh` that
  deletes a file and swaps two sibling names upstream and asserts a mirror
  consumer converges. (Supersedes CA-RENAME-CYCLE.) Not adding a CLI verb
  unprompted, since it is a product-surface decision.

### CA-RENAME-CYCLE: emit_collision_safe_renames end-to-end (CLI) coverage
- **Type**: TEST COVERAGE (P2)
- **Priority**: #2 (superseded by CA-DELETE-RENAME-CLI; no independent work)
- **Symptom**: `content_pull.rs::emit_collision_safe_renames` (sibling swap
  a<->b, 3-node rotations, tmp-name cycle breaking) is covered by steward unit
  tests (`swapped_sibling_names_converge`, `rotated_sibling_names_converge`) but
  has no `testsuite/tests/NNN-*.sh` case, because there is no `pond mv` CLI verb
  to produce renames from the command line to drive a push/pull.
- **Next step**: add a rename primitive or a factory that renames, then a test
  that swaps two sibling names upstream and asserts the consumer converges.

### FLAKY-SITEGEN-OUTPUT: 209/210 sitegen-sidebar tests flake under heavy churn
- **Type**: TEST FLAKINESS (pre-existing; surfaced during the full
  testsuite run 2026-06-08)
- **Priority**: #3 (monitor only; not a watertown regression, mitigation applied)
- **Symptom**: Under rapid back-to-back container runs (`./run-all.sh`, or
  a tight `run-test.sh` loop), one of `209-sitegen-sidebar-theme.sh` /
  `210-sitegen-nested-sidebar.sh` intermittently fails with
  `write "/output/index.html": No such file or directory (os error 2)`.
  Non-deterministic: which test fails (if any) varies run to run; both
  PASS in isolation and in light back-to-back runs (21/21, 18/18).
- **Assessment**: transient ENOENT on the container `/output` path under
  heavy Docker-Desktop-on-macOS container churn (each test runs in its OWN
  fresh container, so it is not a cross-test collision).  NOT a watertown
  code regression -- sitegen is untouched by D7/D7b/D8.
- **Mitigation applied**: `sitegen build <dir>` now `create_dir_all`s its
  output root before writing (crates/sitegen/src/factory.rs), so the build
  is self-contained and the output dir is (re)created immediately before
  the first write.  This does not fully cure the Docker/macOS churn flake
  but removes any dependency on the dir pre-existing.
- **Next step (if it recurs in CI)**: add a retry around the sitegen
  `build` step in the two tests, or investigate Docker Desktop overlayfs
  sync under load.

---

## 🟢 Done

### ✅ CA-TLOG-COMPACT-LEAF: compaction is spine-bearing (720 corrected)
- **Completed**: 2026-07-03
- **Type**: STALE-TEST fix (P2) + doc-comment correction
- **Resolution**: Classified as STALE-TEST, not a code bug. `Ship::compact`
  (`steward/src/ship.rs:1033-1064`) deliberately stamps a `DataCommitted(Compact)`
  spine and materializes a transparency-log leaf so a post-compaction
  `pond push` can reach the rewrite via the content graph (without a spine,
  push fails "no commit spine recorded"). The transparency log is a log OVER
  the commit spine, so it correctly carries a leaf for the Compact commit.
- **What changed**: `720-tlog-history-maintain.sh` Step 3 now expects
  `Tree size: 5` and history `[1,2,3,4,5]` after `pond maintain --compact`
  (was asserting size stayed 4), plus a monotonic-sizes check; header/EXPECTED
  updated to state compaction IS spine-bearing. Fixed the stale doc comment in
  `steward/src/guard.rs::compute_commit_spine` that listed "compaction" as a
  non-spine-stamping gap.
- **Tests**: `720` now 14/14 in-container; 719/721 stay green; `verify` still
  passes clean after compaction (published leaves stay faithful).

### ✅ CA-TLOG-CRASH-SAFETY: crash-safe tile flush (write-before-delete)
- **Completed**: 2026-07-03
- **Type**: BUG FIX (P1, production-readiness) + unit coverage
- **What**: `sync-store/src/tlog/tiles.rs` -- the tile writer used to
  `remove_dir_all(<N>.p)` BEFORE writing the widened partial tile, and both ran
  before `checkpoint.write()`; a crash in that window stranded the committed
  prefix (log unreadable at its committed size and unappendable). Fixed by
  (1) making readers resolve the widest-sufficient on-disk representation
  (`read_tile_at_least`; tile entries are prefix-stable so truncation is
  correct) and (2) making writers WRITE the new tile first, then prune
  superseded partial variants (`prune_partial_variants`) -- so at every instant
  a tile of width >= committed_size exists on disk. `flush`, `write_tile`,
  `read_tile_hashes`, and `ensure_loaded` all updated.
- **Tests**: `crash_left_wider_partial_stays_readable_and_appendable` and
  `crash_left_full_tile_over_partial_checkpoint_stays_readable` splice the exact
  crash-window on-disk state and assert the committed prefix reads back and the
  log stays appendable to a root matching a clean materialization. All 28
  sync-store tlog tests green (incl. byte-identical-across-splits).

### ✅ CA-CONTENT-TREE-HEX: hard-fail on corrupt parent commit hash
- **Completed**: 2026-07-03
- **Type**: BUG FIX (P3) -- silent-fallback removal
- **What**: `steward/src/content_tree.rs` -- `compute_commit_spine` resolved
  `parent_commit_hash` with `.and_then(|hex| ObjectHash::from_hex(&hex).ok())`,
  so a present-but-malformed hash silently collapsed to `None` and the commit
  hash computed as genesis (breaking the chain invisibly). Extracted
  `parse_optional_parent_commit`: `None` stays a legitimate gap, a malformed
  hex is now a hard `StewardError::Content`.
- **Tests**: `content_tree::tests::parse_optional_parent_commit_{none_is_genesis,
  valid_hex_round_trips,malformed_hex_is_hard_error}`.

### ✅ CA-INCR-MIRROR: incremental mirror-mode pull e2e (727)
- **Completed**: 2026-07-03
- **Type**: TEST COVERAGE
- **What**: `727-incremental-mirror-pull.sh` (file://, 17 checks, green
  in-container). Covers `rebuild_pond`'s incremental node_id diff in MIRROR
  mode with real upstream changes, a gap left by 724 (no-op second pull) and
  726 (import mode, no tip convergence). A producer publishes a file + a series
  (v1); a consumer `pond restore`s the whole pond (adopting the source
  pond_id); the producer then makes a delta in one push -- a NEW file (Create
  diff) AND a new series version (Version diff) -- and the consumer runs a plain
  `pond pull`. Asserts the incremental diff applies BOTH ops to the existing
  mirror (new file present, series 14 rows / both versions, original file
  intact), the mirror still passes `pond fsck`, and its content TIP re-converges
  to the producer's pushed tip (full replica identity preserved across an
  incremental update, not just a from-scratch restore).

### ✅ CA-INCR-SERIES-VERSION: incremental series-version pull e2e (726)
- **Completed**: 2026-07-03
- **Type**: TEST COVERAGE
- **What**: `726-incremental-series-version-pull.sh` (file://, 13 checks, green
  in-container).  Closes the incremental series-VERSION gap left by 717/722
  (each pulls a series exactly once, as a fresh consumer) and 715 (incremental
  import of a new FILE, not a new version).  726 is the only case where a
  consumer already holds version N of a series and must extend it to N+1 on
  re-pull: a producer ingests version 1 (`host+series://`, 7 rows, day 1), a
  consumer cross-pond imports and pulls, then the producer appends version 2
  (day 2, distinct timestamps) to the SAME series path (create-or-append), and
  the consumer re-pulls.  Asserts the incremental diff applies (14 rows merged,
  both days present, version 1 neither lost nor doubled) and the consumer's
  recorded `last_pulled_tip` equals the producer's pushed tip.  This is the
  end-to-end regression guard for the CA-REVIEW-FIXES item 1 fix
  (`content_tree.rs::build_target_state_for_pond` per-pond series-map filter)
  feeding `content_pull.rs::plan_series_versions`.

### ✅ CA-MIRROR-RESTORE: `pond restore` verb + full-pond restore e2e (724)
- **Completed**: 2026-07-03
- **Type**: PRODUCTION-READINESS GAP + TEST COVERAGE (was P1)
- **What**: added the `pond restore <name> <url>` CLI verb
  (`crates/cmd/src/commands/restore.rs`, wired in `main.rs`) plus
  `Steward::create_replica` (`crates/steward/src/dispatch.rs`).  Restore
  discovers the SOURCE pond_id by opening the remote read-only, stamps a
  replica shell carrying that id via `create_replica`, attaches the remote as a
  pull-mode mirror at `/`, and pulls the full content graph (mirror rebuild via
  `rebuild_pond`).  It refuses to run over an existing pond and cleans up the
  shell on failure so a retry starts clean.  This is the operator entry point
  for disaster recovery -- previously `create_replica`/`pull_mirror` were
  reachable only from Rust tests.
- **Test**: `724-restore-full-pond.sh` (file://, 13 checks, green in-container).
  Producer builds inline files + a >64KB external blob, `backup add` auto-push;
  a FRESH consumer runs `pond restore origin file://...`; asserts the restored
  content TIP HASH equals the producer's pushed tip (the canonical
  cross-replica fingerprint per 718 -- NOT the version-sensitive fsck root),
  byte-level md5 equality of the inline file and the large blob, a clean
  restored-pond `pond fsck`, an incremental `pond pull` short-circuit, and that
  a second restore over the existing pond is refused.

### ✅ CA-VERIFY-STATES: `pond verify` RemoteBehind state e2e (725)
- **Completed**: 2026-07-03
- **Type**: TEST COVERAGE
- **What**: `725-verify-remote-states.sh` (file://, 8 checks, green
  in-container).  712 pushes a compaction and asserts verify is clean
  (UpToDate) but never observes RemoteBehind, which is awkward to reach because
  a normal write auto-pushes to backup remotes -- EXCEPT `pond maintain
  --compact`, which advances the local tip via a Compact commit WITHOUT
  triggering post-commit auto-push.  725 drives that window: after compaction
  `pond verify origin` reports RemoteBehind by exactly 1 commit (and exits 0,
  since RemoteBehind is a healthy `report.ok` state), then a follow-up `pond
  push` restores UpToDate.  Exercises `content_verify::find_in_local_history`
  and the `local_unpushed` count end-to-end.

### ✅ CA-LARGEBLOB-READBACK: large external blob (>64KB) readback on consumer (723)
- **Completed**: 2026-07-03
- **Type**: TEST COVERAGE
- **What**: `723-large-blob-replication-readback.sh` (file://, 7 checks, green
  in-container).  718 creates a 200KB external blob and proves producer and
  consumer converge on the same content TIP HASH and that producer-side fsck
  catches blob corruption, but it only reads the small INLINE file back on the
  consumer -- it never reads the LARGE BLOB bytes there.  Tip equality proves
  the recorded blob HASH matches; it does not prove the consumer's D7
  streaming rebuild (commit f90a5aa6) materialized the bytes so they are
  readable.  723 closes that gap: after a cross-pond pull it (a) confirms the
  blob landed in the consumer's own `_large_files/` store (external transfer,
  not inlined), (b) `pond cat`s the >64KB blob on the consumer and asserts an
  exact md5 match against the producer, and (c) runs consumer `pond fsck` to
  validate the materialized bytes hash to their recorded blake3.

### ✅ CA-REVIEW-FIXES: three content-addressed replication fixes (jmacd/65)
- **Completed**: 2026-07-03
- **Type**: BUG FIX (from production-readiness review)
- **What**: three findings from a code review of the CA replication branch,
  each fixed with a regression test:
  1. `content_tree.rs::build_target_state_for_pond` -- the series map was built
     from a whole-table fold and dropped the `pond_id` WITHOUT filtering to the
     target pond, unlike the manifest map.  Under D8 node_id adoption two ponds
     sharing a series node_id collided, letting a foreign pond's version list
     win nondeterministically and corrupt the incremental-pull append prefix.
     Now filtered to the target pond.
  2. `content_pull.rs` -- the read-side fold + manifest verification ran AFTER
     `write_transaction` committed, so a manifest inconsistent with the tree
     closure (reusing in-closure hashes in a different shape) committed durably
     before the fold caught it.  Added `verify_manifest_matches_tree`, a
     pre-mutation check that every physical directory's manifest children
     exactly match its tree object; run in both `rebuild_pond` and
     `import_pond` before the transaction.  Test:
     `tampered_manifest_is_rejected_before_commit`.
  3. `content_verify.rs` -- `pond verify` decoded the remote tip commit from an
     untrusted remote WITHOUT `blake3(bytes)==tip`, so a malicious remote could
     make verify report an attacker-chosen source seq.  Now hash-verified.
     Test: `pond_verify_rejects_tampered_remote_tip`.

### ✅ CA-QUERYABLE-REPL: queryable-entry replication (722)
- **Completed**: 2026-07-03
- **Type**: TEST COVERAGE
- **What**: `722-queryable-replication.sh` (file://, 10 checks, green
  in-container).  Covers the two queryable archetypes surviving a
  content-addressed push/pull, which 711 (raw data), 717 (data:series read as
  bytes), and 533 (dynamic-node non-execution, S3-only) all left uncovered:
  (a) a `synthetic-timeseries` DYNAMIC node recomputes on the consumer via the
  D4 recipe rebuild (7 rows, temperature=20); (b) a physical `TablePhysicalSeries`
  entry keeps its entry type and stays SQL-queryable on the consumer after the
  parquet blob transfers.  Asserts row counts AND a sentinel value match the
  producer on both.

### ✅ D9: file:// testsuite coverage for the D6/D7 remote CLI verbs
- **Completed**: 2026-06-08
- **Type**: TEST COVERAGE
- **What**: The new remote replica push/pull CLI (D4..D7) had several verbs
  with zero (or MinIO-only) testsuite coverage.  Added five self-contained
  tests that drive a local `file:///` remote (no docker-compose), so they
  run in the base container.  69 checks total, all green in-container.
  - `710-remote-backup-lifecycle.sh` -- `pond backup add/list/remove` (push
    side), auto-push on attach, `pond push` no-op, `pond verify`, `pond
    status`, `backup add --bidirectional`, and unknown-remote negative paths.
  - `711-cross-pond-file-import.sh` -- `pond remote add NAME URL /imports/X`,
    `pond pull`, md5 content match across the import boundary, watermark
    advance/idempotence (LAST_PULLED_SEQ), `remote remove` detach vs
    `--purge`, and self-mount-under-non-root refusal.
  - `712-maintain-compact-push.sh` -- `pond maintain --compact` (D7) records
    a Compact transaction; `pond push` emits the Compact bundle; `pond
    verify` clean post-compact; a fresh consumer reproduces content exactly.
  - `713-rebuild-control.sh` -- `pond rebuild-control` (D6.3): `--force`
    gating, reconstructs N txns, preserves pond_id, leaves control.bak.*,
    pond stays usable; warns that settings/watermarks need re-attach.
  - `714-restart-from-compact.sh` -- `pond restart-from-compact` (D6.4)
    cross-pond path: rebuild foreign footprint from the compact baseline,
    catch up, imported content intact, consumer's own data untouched.
- **Notes**: file:// remote dir must pre-exist; `pond copy` does not create
  parent dirs (tests `pond mkdir -p` first); backup remotes auto-push
  post-commit, so `pond verify` stays clean without an explicit push.
- **Files**: testsuite/tests/710..714.

### ✅ D8b: P3-001 Document factory configuration examples
- **Completed**: 2026-06-07
- **Type**: DOCS
- **What**: Audited the registered factories against the `cli-reference.md`
  Factory Types sections.  Every production factory now has a documented
  config example.  The one gap -- `journal-ingest` (registered via
  `register_executable_factory!`, no docs) -- is now documented with its
  YAML config (pond_path, journalctl_command, collect_kernel,
  timestamp_field, extra_args), the `pond mknod` / `pond run [status]`
  flow, per-unit `.jsonl` output, and the `.journal-cursor` incremental
  model.  Added it to the `/system/etc/` examples and the Factory Type
  Quick Reference table.  Config fields verified against
  `JournalIngestConfig` (`#[serde(deny_unknown_fields)]`); `pond mknod
  journal-ingest` verified to create the node.
- **Files**: docs/cli-reference.md.

### ✅ D8: Fix `host+table:///x.parquet` "not queryable"
- **Completed**: 2026-06-07
- **Type**: BUG FIX
- **Symptom (pre-fix)**: `pond cat host+table:///file.parquet` (and
  `host+series://`) errored `File '...' is not queryable (type:
  FilePhysicalVersion)`.
- **Root cause**: `host+table://` parses as builtin entry-type `table`, so
  `create_table_provider` routed to the tinyfs builtin path.  That resolves
  the host file through the filesystem, where a raw host file has entry
  type `FilePhysicalVersion` (not a table/series), so `as_queryable()`
  rejected it -- even though the bytes are valid Parquet.
- **Fix**: in `Provider::create_table_provider`, when `url.is_host()` and
  `entry_type` is `table`/`series`, read the host file directly as Parquet
  (`open_host_url` + `ParquetRecordBatchReaderBuilder` -> `MemTable`)
  instead of routing through tinyfs.  A non-Parquet file now yields a clear
  "not a valid Parquet file" error.
- **Files**: crates/provider/src/provider_api.rs
  (`create_host_parquet_table_provider` + routing).
- **Tests** (crates/provider/src/provider_api.rs):
  `test_host_table_reads_parquet_directly`,
  `test_host_table_rejects_non_parquet`.  Verified end-to-end via the
  `pond` binary (`host+table://` and `host+series://` query cleanly;
  `--format=table` and `--sql` both work).

### ✅ D7b: Fix P2-VERIFY-BOOTSTRAP-DRIFT (replicate the pond_init bundle)
- **Completed**: 2026-06-06
- **Type**: BUG / DESIGN GAP (discovered 2026-06-05 while wiring D6.1 `pond verify`)
- **Symptom (pre-fix)**: a replica bootstrapped from a remote reported a
  root-partition mismatch on `pond verify` even with no local writes.
- **True root cause** (confirmed at the Delta-log level): the producer's
  `pond_init` root-directory row lands at Delta **version 1** (version 0
  is the `CREATE TABLE`), but `Ship::create_pond` hard-coded
  `data_delta_version=0` (+ empty checksums) for seq=1.  `Remote::push`'s
  `data_delta_version==0` bootstrap-skip then never replicated the root
  row, so the replica was missing the producer's `root-dir` v1 leaf that
  the producer's recorded checksum includes -> root-partition Merkle
  differs -> mismatch.  (The earlier "create_replica synthesizes its own
  init rows" theory was wrong: `create_pond_for_restoration` makes an
  EMPTY table; the replica is simply missing the unreplicated row.)
- **Fix** (Option 1 - replicate the pond_init bundle):
  - `Ship::create_pond` records seq=1's REAL `data_delta_version`
    (`table.version()` after root init) and REAL partition checksums.
  - `Remote::push`'s `data_delta_version==0` skip stays only as a
    legacy/defensive guard; current ponds push seq=1 as a normal bundle.
  - `Remote::bootstrap_consumer` and `pond pull` seed `last_pulled_seq`
    to `oldest_available_seq - 1` (so new producers -> seed 0, pull seq=1+;
    legacy producers -> seed 1, unchanged) instead of hard-coding "1".
- **Result**: replicas are byte-identical to producers; `pond verify`
  passes symmetrically (producer AND replica).  Verified: remote carries
  txn_seq 1..N (pond_init replicated); producer verify `[OK]`.
- **Files**: crates/steward/src/ship.rs (create_pond);
  crates/sync-remote/src/remote.rs (push skip comment + bootstrap_consumer
  seed); crates/cmd/src/commands/pull.rs (first-pull seed).
- **Tests**: crates/steward/tests/remote_adapter_test.rs::
  `ship_replica_verify_matches_after_bootstrap` (the regression) and
  `ship_remote_push_replicates_pond_init` (rewritten from the old
  clean-skip test).

### ✅ D7: Fix P2-PRODUCER-COMPACT-BUNDLES (watertown producers emit Compact bundles)
- **Completed**: 2026-06-06
- **Type**: FEATURE / DESIGN GAP (discovered 2026-06-05 while wiring D6.4
  `pond restart-from-compact`)
- **Symptom (pre-fix)**: `pond restart-from-compact <mirror>` always
  reported "no compact bundle to restart from" for a pure watertown
  mirror, even after many writes + `pond maintain --compact`.
- **Root cause**: `pond maintain --compact` ran a best-effort Delta
  optimize that was NOT recorded in the control table, so
  `Remote::push` (which iterates `DataCommitted` records) never saw a
  `CommitKind::Compact` -- producers only ever pushed `Write` bundles.
  (Worse, the unrecorded optimize commit carried no `pond_txn` metadata,
  so reopening a pond after the old `maintain --compact` would reset
  `OpLogPersistence::last_txn_seq` to 0.)
- **Fix**: new `Ship::compact()` runs a RECORDED, pushable compaction
  (Begin / `DataCommitted(commit_kind=Compact)`), analogous to
  `sync_steward::Steward::compact`:
  1. allocate seq + write lock + Begin
  2. snapshot pre checksums
  3. Delta `optimize(Compact)` scoped to own `pond_id` partitions, with
     the compaction's `txn_seq` stamped into the commit's `pond_txn`
     metadata (so reopen recovers `last_txn_seq`)
  4. no-op -> Completed, `had_data=false`
  5. real -> snapshot post + assert checksum invariance (content
     unchanged) -> `DataCommitted(Compact)` at the new Delta version
  `pond maintain --compact` now routes data-table compaction through
  this path; checkpoint/vacuum stay best-effort; the control table
  (never pushed) keeps its best-effort optimize.
- **Result**: `Remote::push` emits a Compact bundle; `restart-from-compact`
  + `Remote::maintain` retention now close the mirror recovery loop
  end-to-end from watertown alone.
- **Files**: crates/steward/src/ship.rs (`Ship::compact`, `maintain`
  routing, `assert_compaction_invariant`); crates/steward/src/maintenance.rs
  (`compact_pond_partitions`, `CompactStats`); crates/steward/src/control_table.rs
  (`record_compact_committed`); crates/cmd/src/commands/maintain.rs.
- **Tests** (`crates/steward/tests/remote_adapter_test.rs`):
  `ship_compact_records_pushable_compact_transaction`,
  `ship_compact_bundle_drives_restart_from_compact` (full mirror
  recovery loop), `ship_compact_survives_reopen`.

### ✅ D5.9: Fix P1-BUG-LF-REPLICATION (large-file blobs replicate over push/pull)
- **Completed**: 2026-06-03
- **Type**: BUG FIX (discovered via D5.8.5 testsuite revival)
- **Symptom (pre-fix)**: After `pond push origin` + `pond pull` to a fresh
  pond, files >64KiB (i.e., those that took the externalization path on
  the source) could be `pond list`-ed (correct metadata, size, blake3)
  but `pond cat` failed hard on read with exit code 1 and the error:
  `Error: Transaction aborted: Failed to open file for reading: Other:
  Large file not found: <blake3> at path _large_files/blake3=<hash>`.
  The receive-side `pond pull` was silent about the missing blob (Delta
  apply succeeded; only the read-time lookup at
  `crates/tlogfs/src/persistence.rs:2089` fell through to
  `TLogFSError::LargeFileNotFound`).  Initial notes in commit
  `fcbbdbef` (D5.8.5) and earlier checkpoints described the symptom as
  "returns zero bytes" because the smoking-gun shell test piped
  `pond cat ... 2>/dev/null | md5sum`, which hid both the stderr
  message and the non-zero exit code -- only the empty-string md5
  (`d41d8cd9...`) on stdout was visible to the test.  Re-verified
  2026-06-04 with a direct repro against the parent of `d5bf4b68`.
- **Root cause**: `Steward::actions_at_version` enumerated only Delta `Add`
  paths of the form `pond_id=<u>/part_id=<v>/part-N-N.parquet` -- the
  partition parquet that contains the OpLog *row* describing the file.
  For a large file, that row carries a `blake3` reference into
  `_large_files/blake3=<hash>.parquet`, which lives outside the partition
  tree and was therefore never enumerated, read, chunked, or sent in the
  bundle.
- **Fix**: Added an `external_blobs_referenced_by(add_path, add_bytes)`
  hook to the `RemoteSteward` trait with an empty default; watertown's
  adapter overrides it to scan each partition parquet for rows where
  `content IS NULL` AND the entry is a file, then resolves each `blake3`
  to the on-disk hierarchical/flat path under `_large_files/`.  In
  `Remote::push`, blob paths are deduplicated across adds (a blob shared
  by two partition parquets is sent once) and emitted as additional
  `DataAdd` rows that reuse the existing schema.  In `apply_pulled_bundle`,
  incoming `adds` are split by `_large_files/` path prefix: partition
  parquets follow the existing Delta-write path, blobs are written to
  disk only (no Delta `Add` action, no `parse_pond_part_path` check,
  since they have no `pond_id` segment).  The trait's default
  `validate_local_data_path` was also broadened to allow the
  `_large_files/` prefix (content-addressed, cross-pond-safe by design).
- **Files changed**:
    - `crates/sync-remote/src/steward_trait.rs` -- new trait method,
      broadened path validator default.
    - `crates/sync-remote/src/remote.rs` -- push-side dedup loop emits
      DataAdd rows for partition parquets and external blobs.
    - `crates/steward/src/remote_adapter.rs` -- watertown override scans
      parquet for blake3 refs; `apply_pulled_bundle` splits adds by
      `_large_files/` prefix.
    - `crates/steward/Cargo.toml` -- added `bytes` and `parquet` deps.
- **Test coverage added**:
    - `crates/cmd/tests/test_remote_cli.rs::pond_remote_push_pull_large_file_roundtrip`
      -- focused Rust integration test that pushes an 80 KiB file with a
      non-trivial byte pattern, pulls into a fresh pond, and verifies
      `read_file_path_to_vec` returns matching bytes.
    - `testsuite/tests/530-cross-pond-import-minio.sh` -- reinstated the
      80 KiB `big.bin` case in cross-pond import; verifies md5 round-trip
      via the foreign mount.
    - `testsuite/tests/510-synth-logs-replication-cycle.sh` -- bumped
      `INITIAL_ROWS` from 500 to 6000 (~120 KB) so the synth-logs
      replication cycle also exercises large-file replication.

### ✅ D5.8.9: Revive `531-recursive-cross-pond-import.sh` + add 3-deep Rust integration test
- **Completed**: 2026-06-03
- **Type**: REVIVAL (one shell script) + new Rust integration test
- **Description**: Pinned the **non-transitive cross-pond replication
  invariant** in both the testsuite and the Rust unit suite.  The
  legacy `DISABLED-D4` 531 stub tested the deleted `remote` factory's
  flat-vs-`/data/**` `source_path` filter — that surface no longer
  exists in D5.7b (cross-pond mounts the whole foreign pond root).
  Rewrote as a 3-deep A→B→C chain instead, per
  `docs/planning/0077-remote-redesign/d5.8-resume.md` step 7 / § 291.
- **Test shape (shell, 14 checks)**: Three ponds against two MinIO
  buckets.  A writes `/data/a.txt`, pushes to bucket-A.  B mounts A
  at `/imports/A`, pulls, writes own `/data/b.txt`, pushes to
  bucket-B.  C mounts B at `/imports/B`, pulls.  Asserts:
    - C reads B's local content via `/imports/B/data/b.txt` (the
      replicated B-owned rows resolve correctly).
    - C's `/imports/B/imports/` IS present as a B-owned directory
      entry (B created it via `create_dir_all` when materializing
      its own `/imports/A` mount).
    - But **listing** `/imports/B/imports/` fails on C, and
      `pond cat /imports/B/imports/A/data/a.txt` fails — A's content
      is **not** transitively replicated.
    - A's pond_id tail never surfaces anywhere in C's `pond list /`.
    - A and B remain fully usable (B still reads A through its own
      mount after C pulled).
- **Test shape (Rust, `cross_pond_3deep_does_not_re_replicate_foreign_mount`)**:
  Same A→B→C topology against two `file://` remotes (no MinIO).
  Drives `init_command`, `add_remote_command`, `pull_command`,
  `push_command` directly via the library entrypoints.  Asserts:
    - 2-deep works (B reads A via `/imports/A/a.txt`).
    - 3-deep is blocked (C cannot read `/imports/B/imports/A/a.txt`).
    - `/imports/B` carries B's pond_id; `/imports/B/imports`
      carries B's pond_id (not A's).
    - The `A` child entry under `/imports/B/imports` is either
      absent, unlookable, or — if somehow present — does NOT carry
      A's pond_id (which would prove the push filter is broken).
    - B still reads A through its mount after C's pull.
- **Why this matters**: `steward::remote_adapter::actions_at_version`
  filters outbound Add/Remove actions to rows where
  `partition_values["pond_id"] == local pond's UUID`
  (`remote_adapter.rs:230-241`).  This is a deliberate contract: a
  pond pushes only its OWN rows, not foreign rows it has imported.
  Both new tests pin this — if anyone weakens the filter without a
  cross-pond-transitivity design change, both break loudly.
- **Observed corner**: listing `/imports/B/imports/` on C returns
  `"Partition not found: part_id=00000000-...-000000000000, node_id=00000000-...-000000000000"`.
  The directory entry exists but its body partition is empty
  (the only would-be child was the foreign-pond mount-entry row
  that got filtered).  Cosmetic — the read correctly fails; the
  error message could be friendlier in a future cleanup.
- **Pre-existing tests still green** (full 15-test sweep): 500, 501,
  510, 520, 521, 522, 523, 530, 531, 532, 533, 540, 541, 542, 550.
- **Workspace check**: `cargo fmt --all --check`, `cargo clippy
  --workspace --all-features -- -D warnings`, `cargo test
  --workspace` all clean.

### ✅ D5.8.8: Revive `550-recursive-sitegen.sh` (the renamed sitegen-over-mount test)
- **Completed**: 2026-06-03
- **Type**: REVIVAL (one script)
- **Description**: Replaced the `DISABLED-D4` stub (which drove the
  deleted `remote` factory with `import:` YAML) with a D5.7b version
  that exercises sitegen's `subsites:` directive over a cross-pond
  import: 22 checks.
- **Test shape**: Pond A creates synthetic timeseries (`dynamic-dir`
  + `synthetic-timeseries`), a `temporal-reduce` wrapper, page
  templates under `/site/`, and a `sitegen` factory at `/etc/site`.
  Producer's standalone build succeeds (3 sanity checks).  Pond A
  pushes via `pond backup add` + `pond push`.  Pond B attaches
  with `pond remote add upstream URL /sources/producer` + `pond pull`,
  then installs a top-level `sitegen` at `/system/etc/90-sitegen`
  whose YAML declares the producer as a `subsites:` entry pointing at
  `/sources/producer` with `config: /etc/site` and
  `base_url: /producer/`.
- **Verifies (in addition to the cross-pond plumbing)**:
    - The subsite reads its config from
      `/sources/producer/etc/site` via the mount (the consumer
      doesn't have a local copy; sitegen reads through the
      cross-pond mount at build time).
    - The subsite's `exports:` declaration pulls factory output
      (`/reduced/single_param/*/*.series`) from the producer's
      dynamic-dir + temporal-reduce chain through the cross-pond
      mount — confirms factories ARE executable when triggered
      explicitly from the consumer side (even though they are
      not auto-run, per invariant 2 in 533).
    - Output structure: top-level shared assets (`style.css`,
      `chart.js`, `overlay.js`) at root; per-site `theme.css` at
      both root and `/producer/`; subsite HTML pages
      (`producer/index.html`, `producer/temperature.html`,
      `producer/pressure.html`) and data exports
      (`producer/data/single_param/.../*.parquet`).
    - Theme isolation: top has consumer's `#1a365d`, subsite has
      producer's `#2d5016` -- subsite config really was read from
      the producer side, not the consumer's defaults.
- **No collisions, no new bugs**.  Test runs cleanly compose-mode in
  ~70 s (sitegen build + duckdb-wasm vendor copy dominate runtime).
- **Pre-existing tests still green**: 500, 501, 510, 520, 521, 522,
  523, 530, 532, 533, 540, 541, 542 (full sweep after this batch).

### ✅ D5.8.7: Revive the cross-pond import watermark group (540 + 541 + 542) and renumber 540-recursive-sitegen → 550
- **Completed**: 2026-06-03
- **Type**: REVIVAL (three scripts + one rename)
- **Description**: Replaced the three `DISABLED-D4` stubs that drove the
  deleted `remote` factory (`pond mknod remote /system/run/...` +
  `pond run ... pull` + `Watermark: N` log grep) with shell tests that
  exercise the D5.7b watermark surface: the persisted
  `last_pulled_seq:<url>` key in the steward control table, surfaced via
  `pond remote list`'s `LAST_PULLED_SEQ` column, and the
  `[OK] pull NAME: applied N bundle(s) from URL` log line emitted by
  `crates/cmd/src/commands/pull.rs:114`.
- **540 (incremental watermark — bandwidth-bug regression guard)**:
  10 checks.  Three pulls: initial (applied > 0, watermark advances
  above bootstrap), no-op (`applied 0 bundle(s)`, watermark unchanged
  — the regression guard against the production "re-walk 679 txns
  every tick" bug), and one-new-commit (applied >= 1, watermark
  advances by the delta, new file visible).  Captures
  `last_pulled_seq` between pulls and asserts monotonicity + zero
  reset to the bootstrap floor.
- **541 (watermark advances on ANY foreign txn shape)**:
  12 checks.  After initial pull, producer issues two mkdir-only
  commits (no file blobs) and a single file-content commit.  Asserts
  each produces a bundle, each advances the watermark by exactly one,
  the no-op pull between them still reports `applied 0 bundle(s)`,
  and the foreign directories are visible under the mount even
  though they carry no data payload.  Recast from the legacy
  filter-induced-skip bug (filter no longer exists in D5.7b) into a
  generic "bundle shape doesn't affect watermark persistence" guard.
- **542 (fresh-replica bootstrap reconstruction)**:
  11 checks.  Original consumer pulls and captures W_initial; pond
  directory is `rm -rf`'d entirely (the D5.7b analog of "terraform
  destroy + recreate" now that `pond init --from-backup` is removed,
  see `crates/cmd/src/commands/init.rs:15`); fresh consumer with same
  URL + mount path re-attaches and pulls.  Asserts: pre-pull
  `LAST_PULLED_SEQ` is "-" (unset); first pull reaches the SAME
  watermark and SAME applied count as the original; second pull is a
  no-op (regression guard that the rebuilt control table genuinely
  persisted the reconstructed watermark).
- **Numbering collision fix**: `git mv 540-recursive-sitegen.sh →
  550-recursive-sitegen.sh` (the sitegen-over-mount test was
  numerically colliding with the new watermark cluster; `run-test.sh`
  resolves numeric prefixes with `find -name 'N-*.sh' | head -1`,
  which would otherwise have aliased to the first alphabetical
  match).  550 still exits SKIP and is the next revival target.
- **Watermark values observed (for documentation)**: in a 3-file
  producer + 0-extra-history setup, pull #1 → watermark 4–7 (varies
  by mkdir count), pull #2 (no-op) → unchanged, pull #3 (one new
  commit) → watermark +1.  These numbers correspond directly to
  producer-side Delta versions; the bootstrap seed of "1" (`pull.rs:
  140-151`) skips the producer's pond_init txn at version 1.
- **Pre-existing tests still green**: 500, 501, 510, 520, 521, 522,
  523, 530, 532, 533 (full sweep run after this batch).

### ✅ D5.8.6: Revive `532-cross-pond-path-boundaries.sh` and `533-cross-pond-factory-resolution.sh`
- **Completed**: 2026-06-03
- **Type**: REVIVAL (both scripts)
- **Description**: Replaced the `DISABLED-D4` stubs (which mknod'd the
  long-removed `remote` factory with `import:` YAML blocks) with shell
  CLI versions of the two cross-pond invariants from `docs/planning/0077-remote-redesign/d5.8-resume.md`
  § 3 that already had Rust integration coverage in
  `crates/cmd/tests/test_remote_cli.rs`.
- **532 (invariant 1: foreign mount is strictly read-only)**: 15 checks.
  After a cross-pond pull, every writing CLI verb that targets a path
  inside `/imports/A/*` must exit non-zero with a "read-only"-flavored
  error.  Verbs exercised: `pond copy host://... /imports/A/x`,
  `pond mkdir /imports/A/newdir`, `pond mkdir /imports/A/data/newsub`,
  `pond mknod sql-derived-table /imports/A/factory ...`.  Coexistence:
  writes to local (non-mount) paths still succeed.  Path-namespace
  isolation: B's local `/data/foo.txt` and `/imports/A/data/foo.txt`
  coexist with distinct content.
- **533 (invariant 2: foreign factories are NOT auto-run on consumer)**:
  12 checks.  Producer installs both kinds of factory entries
  (`/system/run/scratch` via `pond mknod test-executor` and
  `/sys/remotes/origin` via `pond backup add`) and pushes.  Consumer
  cross-pond-imports, then performs a local write — bucket-A object
  count stays unchanged. The companion Rust fixture also puts the foreign
  hook on the consumer's `/system/run/*` discovery path and checks that
  only the producer queues it. Consumer then installs its own
  `/sys/remotes/origin-b` → bucket-B; next local write grows bucket-B,
  confirming local factories DO still auto-run.  Foreign entries
  remain visible by explicit traversal under the mount, decorated
  with A's pond_id tail — proof that filtering is per-entry skip at
  scan time, not entry deletion.
- **Findings during revival**:
    - There are TWO post-commit auto-exec mechanisms, with two distinct
      filter strategies for invariant 2:
        (a) `/sys/remotes/*` (D4+ `pond backup add` entries) is scanned
            with a root-anchored glob, so foreign mount entries simply
            do not match the pattern.
        (b) `/system/run/*` (legacy/manual `pond mknod` entries) is
            scanned with a glob that *can* cross mount boundaries, so
            an explicit `node.id().pond_id() != local_pond_id` filter
            skips foreign matches.
      The shell test exercises both by installing one of each on the
      producer side.
    - `pond list` does NOT truncate path components.  `/imports/A/sys`
      really is the directory name (the steward uses `/sys/` for
      its metadata; only the legacy/dynamic factory entries live under
      `/system/`).  These are two separate trees and both need to be
      consulted for cross-pond invariant testing.
    - `pond mkdir -p` is supported (long form `--parents`).

### ✅ D5.8.5: Revive `530-cross-pond-import-minio.sh` against the D5.7b cross-pond CLI
- **Completed**: 2026-06-03
- **Type**: REVIVAL (+ exposed P1-BUG-LF-REPLICATION above)
- **Description**: Replaced the `DISABLED-D4` stub — which mknod'd the
  long-removed `remote` factory with a YAML carrying an `import:` block —
  with a 13-check end-to-end test on top of the D5.7b CLI:
    1. Pond A: `init`, write a small tree under `/data` (csv, second csv,
       nested file), `pond backup add origin s3://BUCKET`, `pond push origin`.
    2. Pond B: `init` (distinct `pond_id`), seed a local `/local/note.txt`,
       `pond remote add upstream s3://BUCKET /imports/A`, `pond pull upstream`.
    3. Verify: every imported file is byte-faithful via the mount;
       Pond B's local data is unaffected; the `[<pond_id-tail>]` tag on
       the `/imports/A` entry shows Pond A's pond_id (provenance);
       a second pull is idempotent.
- **Findings during revival**:
    - `pond list PATH` returns the entry itself; `pond list PATH/` (trailing
      slash) returns its children.  Tests must use the trailing slash form
      to list directory contents.
    - `pond list` decorates every entry with `[<last-12-hex-of-pond_id>]`,
      which is the user-visible signal for cross-pond provenance.  No need
      to query the control table for this -- it shows up on the mount root.
    - `pond config` does not surface the foreign pond_id of an attached
      cross-pond remote in its human output (only the local pond_id).
      If a stable machine-readable view is wanted later, add it there.
    - Large-file replication is broken (see P1-BUG-LF-REPLICATION).  The
      80KiB `big.bin` case originally written into 530 was the smoking gun
      and has been removed from the green path; restore once the bug is
      fixed.
- **Regression**: 500 / 501 / 510 / 520 / 521 / 522 / 523 all clean.

### ✅ D5.8.4: Rewrite `crates/cmd/scripts/watertown-emergency` for current Delta schema + revive `522-emergency-recovery-tool.sh`
- **Completed**: 2026-06-03
- **Type**: BUG (out-of-date disaster-recovery tool) + REVIVAL
- **Root Cause**: `watertown-emergency` (v1.0.0) was written for the long-removed
  chunked-parquet remote schema (`bundle_id`, `path`, `root_hash`, `total_size`,
  `pond_txn_id`, `chunk_*` packed into a single parquet per bundle).  After
  D4.5 + D5.x replaced that with a Delta-Lake-native backup table
  (`partition_kind` in {manifest, checksum, data}, with explicit
  `file_path`/`file_action`/`file_blake3`/`chunk_data`/`chunk_blake3` columns
  and source-pond storage paths), the legacy script's SQL referenced
  non-existent columns and would have failed on every command.
- **Fix**: Rewrote the script (now v2.0.0) for the current schema:
  - `list` / `info` / `extract` / `verify` / `export-all` user-facing surface
    preserved.
  - All SQL targets `read_parquet('s3://BUCKET/partition_kind=*/*.parquet',
    hive_partitioning=true)` (works with configured `s3_*` settings, unlike
    `delta_scan()` which forces EC2 IMDS).
  - "Current snapshot" semantics implemented via a
    `ROW_NUMBER() OVER (PARTITION BY file_path ORDER BY txn_seq DESC)` CTE
    that picks the latest `add` per `file_path` (so removed files are
    excluded from list/extract/verify).
  - BLOB extraction via `hex(chunk_data)` + `xxd -r -p` (portable across
    DuckDB versions, same trick as 521).
- **Tests**: `522-emergency-recovery-tool.sh` (21/21 passes) covers info /
  list / extract / verify / export-all + a BLAKE3 round-trip and
  parquet-readability spot check.  500 / 501 / 510 / 520 / 521 / 523
  regression-clean.
- **Notes for future work**: The remote backup only replicates the
  source-pond's parquet files (`pond_id=<u>/part_id=<v>/part-*.parquet`)
  and `_large_files/<hash>` blobs.  The source pond's own `_delta_log/`
  is *not* replicated (it's regenerable from the parquet files); the
  S3 bucket has its own separate `_delta_log/` describing the remote
  table itself.  Document this somewhere user-facing if/when we write
  a public disaster-recovery guide.

### ✅ D5.8.3: Revive `520-remote-show-verification.sh` + `521-external-tool-verification.sh`
- **Completed**: 2026-06-04
- **Type**: REVIVAL
- **Description**: Replaced the disabled (`DISABLED-D4`) scripts — both of which
  drove the removed `pond run /system/run/10-remote show` flow against a long-gone
  chunked-parquet schema (`bundle_id`, `path`, `root_hash`, `total_size`,
  `pond_txn_id`) — with D5.7b-shaped tests built on top of `pond backup add`,
  `pond push`, `pond log`, `pond config`, `mc ls`, and DuckDB over the current
  Delta-Lake-native backup schema (`partition_kind`, `txn_seq`, `file_path`,
  `file_blake3`, `chunk_data`, …).
  - **520**: 14/14 — verifies pond setup, push, transaction log shape, pond id
    config, `mc ls` of bucket layout (`_delta_log/`, `partition_kind=manifest/`,
    `partition_kind=checksum/`, `partition_kind=data/`), and DuckDB queries over
    `read_parquet('s3://.../partition_kind=*/*.parquet', hive_partitioning=true)`
    against partition_kind/file_path/manifest. Confirms the storage-level layout
    — distinct source `pond_id`, manifest `txn_seq` count, data partition with
    `pond_id=<uuid>/part_id=<uuid>/part-*.parquet` references — i.e. the backup
    replicates the *underlying storage*, not just the logical filesystem.
  - **521**: 5/5 — end-to-end "extract using only standard tools": push a tiny
    `hello.txt`, DuckDB picks the single-chunk Add row, `hex(chunk_data)` →
    `xxd -r -p` extracts bytes verbatim, `b3sum` of the extracted bytes equals
    both the stored `chunk_blake3` and `file_blake3` (single-chunk identity).
- **Notes**:
  - DuckDB's `delta_scan()` ignores configured `s3_*` settings and tries EC2
    IMDS (`169.254.169.254`); switched to `read_parquet(..., hive_partitioning
    =true)` over `s3://BUCKET/partition_kind=*/*.parquet`. For freshly-pushed
    tables (no vacuum / no removes) the row set is equivalent to `delta_scan`.
  - DuckDB binary BLOB extraction: `hex(...)` + `xxd -r -p` is the portable
    cross-version path (avoids `COPY (...) TO ... (FORMAT BLOB)` quirks).
- **Tests**: 520 (14/14), 521 (5/5); 500/501/510/523 regression-clean.

### ✅ D5.8.2: Revive `523-emergency-erase-and-auto-bucket.sh`
- **Completed**: 2026-06-03
- **Type**: REVIVAL
- **Description**: Rewrote the disabled (`DISABLED-D4`) script on top of the
  D5.7b backup CLI (`pond backup add`, `pond push`, `pond emergency
  erase-bucket`) after the legacy `remote` factory + `pond apply`
  configuration flow was removed.  Test now exercises four phases:
  Pond1 attach + push (auto-inits bucket Delta table with Pond1 id) →
  `pond emergency erase-bucket --dangerous` (with safety-flag refusal
  check) → Pond2 reattach (empty bucket auto-inits with Pond2 id) +
  push → Pond3 attach to occupied bucket must be refused with a
  `does not match` / foreign-pond error.
- **Test**: `523-emergency-erase-and-auto-bucket.sh` (11/11 passes);
  500, 501, 510 regression-clean.

### ✅ D5.8.1: Revive `510-synth-logs-replication-cycle.sh` + fix post-commit factory replication
- **Completed**: 2026-06-02
- **Type**: BUG + REVIVAL
- **Root Cause**: `StewardTransactionGuard::execute_post_commit_factory` opened a
  fresh `OpLogPersistence::begin_write`, wrote a real parquet, and committed it,
  but discarded the returned Delta version with `_ =` and never wrote any
  `Begin`/`DataCommitted`/`Completed` rows on the control table for that
  factory-allocated `txn_seq`. Replication's `Remote::push` then saw
  `NoSuchCommit(seq)` for the factory's commit and silently skipped the bundle
  — so logfile-ingest (and any other post-commit factory) data never replicated.
- **Fix**: `crates/steward/src/guard.rs` — read `last_txn_seq + 1` from the
  freshly-opened persistence (handles multi-factory case correctly), record
  `Begin` before `begin_write`, and after `factory_tx.commit()` record
  `DataCommitted` (with partition checksums snapshot) + `Completed`, or
  `Completed` for write-no-op, or `Failed` on commit error.
- **Test**: `510-synth-logs-replication-cycle.sh` (10/10 passes); 030-033
  logfile-ingest tests and 500 baseline replication continue to pass.

### ✅ D-007: Improved `pond list /` behavior (P2-002)
- **Completed**: 2026-02-03
- **Resolution**: `/` now lists root entries, trailing slash lists directory contents, updated cli-reference.md
- **Test**: `003-list-patterns.sh` - comprehensive pattern behavior verification

### ✅ D-006: Add `--sql` alias for `--query`
- **Completed**: 2026-02-03
- **Resolution**: Added `--sql` as primary flag with `--query` as visible alias, updated cli-reference.md

### ✅ D-001: Document glob patterns for `pond list`
- **Completed**: 2026-02-02
- **Resolution**: Added to cli-reference.md

### ✅ D-002: Document `host://` prefix for `pond copy`  
- **Completed**: 2026-02-02
- **Resolution**: Added to cli-reference.md

### ✅ D-003: Fix `--sql` → `--query` in docs
- **Completed**: 2026-02-02
- **Resolution**: Updated cli-reference.md and tests

### ✅ D-004: `--format=table` corrupts CSV files (P0 BUG)
- **Completed**: 2026-02-02
- **Root Cause**: `--format=table` should only accept Parquet files, not convert
- **Resolution**: Added PAR1 magic byte validation in copy.rs, helpful error message

### ✅ D-005: Table name inconsistency (`series` vs `source`)
- **Completed**: 2026-02-02
- **Resolution**: Changed code to use `source` to match documentation

---

## ⚪ Deferred

(none yet)

---

## Test Queue

Tests waiting to be run:

1. [ ] `400-dual-pond-observability.sh` - Multi-pond with log ingestion
2. [ ] `500-s3-replication-minio.sh` - S3 backup/restore cycle
3. [ ] `510-synth-logs-replication-cycle.sh` - **NEW** Full pipeline: synth-logs → logfile-ingest → S3 → replicate → verify (multi-round)
4. [ ] Factory node creation (`sql-derived-table`)
5. [ ] Control table queries
6. [ ] Time-series operations

---

## Quick Commands

```bash
# Run next test
cd /Volumes/sourcecode/src/watertown/tests
./run-test.sh --save-result tests/XXX.sh

# Interactive exploration
./run-test.sh --interactive

# With S3/MinIO
docker-compose up -d minio
docker-compose run --rm watertown
```
