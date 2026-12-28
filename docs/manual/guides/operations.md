---
title: Backup, recovery, and maintenance
doc_id: guide:operations
---

# Backup, recovery, and maintenance

Original source systems remain authoritative. Keep independently recoverable
source exports and test restoration before relying on any backup. A copied
data export, a replicated pond, and a recovery capsule have different
contracts; none should be the only recoverable source.

| Goal | Start here |
|---|---|
| Create a new producer | `pond init --birthplace LABEL`, then [attach a backup](#backup-versus-import) |
| Recreate a producer with the same identity | `pond restore` into a fresh directory, then `pond pull` |
| Read another pond from an existing one | [Mount an import](#backup-versus-import) and pull it by name |
| Recover under a new identity | [Import a verified capsule](capsule-recovery.md) |
| Diagnose a failed write or a lagging backup | [Inspect local and remote state](#inspection-and-maintenance) before retrying |
| Change log retention or query memory | [Instance settings](../reference/settings.md) |

## Reproducible recovery

This offline package uses only fresh scratch directories and a `file://`
backup. Bash and `pond` are required. No cloud credentials are used.

{{ source path="/testsuite/examples/pond-recovery/run.sh" language="bash" /}}

Run `bash testsuite/examples/pond-recovery/run.sh`; the
[package](/downloads/pond-recovery.tar) includes its shared CSV inputs.
Test `214` asserts restored bytes, local `fsck`, matching content tips,
idempotent pull, a subsequent replicated update, and refusal to overwrite an
existing pond. Cross-replica `fsck` roots are **not** an identity invariant:
compare content tips and independently check each local structure.

## Backup versus import

Set `POND` explicitly for each job, or pass `--pond` to select the host
directory. Before changing attachments, check `pond config` for the pond ID
and birthplace, `pond remote list` for all attachments and `pond backup list`
for push destinations.

**Producer.** `pond backup add origin file:///backups/station` attaches a
whole-pond backup. Use a dedicated location. The default direction is push;
`--bidirectional` also permits pulls. Ordinary changed writes attempt
publication after the [post-commit factories](../reference/concepts.md#factory-paths-and-execution).
Use `pond push origin` to retry publication without repeating the write.

**Mirror.** Choose an absent `POND` target and run `pond restore origin
file:///backups/station` instead of initializing it. Restore adopts the
producer's ID and pulls the live snapshot. `pond pull origin` follows later
publications. A root mount (`/`) requires matching identities. Bootstrap
suppresses automatic dispatch for the restore itself; review restored jobs
and destinations before making ordinary writes to the replica.

**Import.** A site pond can read a different producer without changing its
own ID. For example, with an existing consumer selected, a published backup
and an available mount path:

```bash
pond remote add station file:///backups/station /imports/station
pond pull station
pond list '/imports/station/**'
```

The first pull materializes a read-only snapshot. Schedule subsequent pulls
on the consumer; a producer push does not refresh it. `pond remote remove
station` detaches but keeps the snapshot. `--purge` also removes its local
mount. `pond pull --rebuild-graft station` replaces the imported partition,
mount and recorded source tip together, not the identity of the source.

For cloud endpoints, consult [storage profiles and budgets](../reference/factories/storage.md).
Attachment documents travel with pond content; local modes, mount settings
and acknowledgements do not. Keep credentials in the environment. For example,
pass `--secret-access-key '${env:AWS_SECRET_ACCESS_KEY}'` as a literal reference
so the shell does not insert the secret into the command. Each replica needs
its own [runtime environment](../reference/concepts.md#substitution-and-credentials).

## Recovery capsules and activation

Use the [capsule recovery runbook](capsule-recovery.md) to publish, verify
and import a portable snapshot. Unlike a mirror restore, the new pond has a
fresh identity and automatic dispatch stays disabled until explicit activation.
The file-backed example above exercises ordinary restore, not capsule import.

## Inspection and maintenance

| Question | Evidence |
|---|---|
| What does this replica know? | `pond status` reads local state; `pond limits` shows resource budgets. Neither confirms what is now on a remote. |
| Did a write commit? | `pond log --limit 20` lists recent transactions. Use `pond log --txn-seq 42` for one lifecycle and `pond log --incomplete` for interrupted work. Pure reads are omitted. |
| Is my backup current? | `pond verify origin` compares content tips. A compatible but lagging backup can pass. Require `pond verify --exact origin` for equality with that named backup. |
| Is local storage consistent? | `pond fsck` checks local structure and content; `--quick` skips content rehashing. `pond tlog verify` checks the transparency log. |

### If a job fails

1. Preserve the command's diagnostics, the pond and its source data. Stop
   competing writers before recovery. A nonzero exit after commit may mean a
   monitor or backup failed while the new data is already durable.
2. If a backup is behind, inspect its destination, credentials and budget.
   Retry `pond push origin` on the producer and verify again. For a consumer
   behind its source, use `pond pull NAME`. Investigate divergent tips or
   identity mismatches before changing attachments.
3. If the control table records an interrupted transaction, inspect the
   incomplete log and use `pond recover` to reconcile transaction metadata.
   Recheck the log and the data before restarting jobs.
4. If the control table is lost but `data/` survives, preserve a copy first.
   `pond rebuild-control` reconstructs pond identity and write history from
   the data table and its commit log. `--force` moves an existing control
   directory aside. Re-establish [local settings](../reference/settings.md)
   and attachment modes and mounts; verify destinations before resuming
   writes. Rebuilding cannot recover the old publication acknowledgements.

### Housekeeping

When a primary or factory write commits data-table version 10, 20, 30
and so on, Steward writes a Delta checkpoint under `data/_delta_log/`.
A fresh snapshot can start there and replay the newer JSON commits.
The write keeps the commit history. If checkpoint publication fails,
Steward logs the failure and the data stays committed. The next scheduled
attempt is at the next interval.

`pond maintain` checkpoints and vacuums the local data and control tables.
These operations serve different purposes:

- `--compact` merges small files. A data-table merge records a transaction;
  push and verify the changed tip before publishing maintained packs.
- `--prune` trims control history up to a safe horizon, keeping recent
  transactions according to `--keep-txns`. `--allow-no-remote` explicitly
  accepts unrecoverable history loss where no push destination exists.
- `--collapse-versions N` selects native series above a physical fanout
  threshold. Zero disables it. By default it rechecks every selected source
  leaf and builds local packs in `data/_packs` without deleting user series
  rows or their large-file payloads.
- `--incremental-packs` requires a positive `--collapse-versions N`. After
  an append it can retain complete 4 MiB objects from an earlier file pack.
  It checks the manifest history, object presence and lengths, rehashes a
  leaf crossing the boundary and rebuilds the tail. Tables and files without
  a matching predecessor use the full path.

Inspect pack work with `pond maintain --dry-run --collapse-versions 100`.
This is not a general simulation of compaction or vacuum. After local packing,
`pond backup publish-consolidated origin` publishes packs for the already
matching snapshot. Ordinary pushes do not perform that step. See
[maintenance options](../reference/cli/commands.md#maintain) and
[upload cleanup](../reference/cli/commands.md#backup-cleanup-uploads).
Erasing a bucket is never a recovery step.

### Integrity checks with incremental packing

Run `pond fsck --verbose` before opting in and regularly thereafter, for
example daily in a separate job while the pond is idle. Full fsck recomputes
source leaf hashes, counts and table schema fingerprints. It checks retained
local pack indexes against their manifests and reads each distinct pack
object to verify its length and hash. `--quick` only checks structure.

Incremental maintenance skips historical payloads, so damage that preserves
the file length can go undetected until a full check or verified read.
Monitor the check's exit status and last successful completion separately.
On failure, preserve the pond and source records and investigate before
continuing. Omitting `--incremental-packs` restores full repacking of selected
series; it does not audit an unchanged series or repair a damaged pack.

### Scheduling

Serialize writers per pond. Set `POND`, the working directory and environment
explicitly for cron or a systemd oneshot. Capture stderr and the command's
exit status, including post-commit failures. Schedule collection, consumer
pulls, maintenance and site builds according to their separate costs. A
[read-only monitor](../reference/factories/monitor-report.md) can reevaluate
the last commit between writes; it cannot ingest a new reading.
