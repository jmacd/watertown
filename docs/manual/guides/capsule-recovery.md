---
title: Capsule recovery
doc_id: guide:capsule-recovery
---

# Recover into a fresh pond

Use this procedure for a **new pond identity** from a portable
`pondcapsule.4` snapshot. To keep the producer's identity and follow later
pushes, use [mirror restore](operations.md#backup-versus-import) instead.
For an existing authenticated capsule, start at verification. If the source
has failed and only its native backup remains, preserve that backup and
restore it separately before considering a new publication.

Keep independent source exports and a read-only recovery copy. Record pond
IDs, the source content tip, the capsule root and verification results outside
the storage being recovered. The commands below illustrate an operator
procedure, not an automated cutover.

## Prepare a snapshot

For a planned cutover, stop all writers, timers and automatic restarts first.
Set `SOURCE_POND` to the source directory. Here `origin` is an existing,
reviewed push-capable backup. Run each step only after the previous one
succeeds.

```bash
POND="$SOURCE_POND" pond freeze enable --reason "planned recovery"
POND="$SOURCE_POND" pond freeze status
POND="$SOURCE_POND" pond push origin
POND="$SOURCE_POND" pond verify --exact origin
POND="$SOURCE_POND" pond capsule publish origin
```

Record the frozen tip and the reported capsule root. Freeze prevents pond
data writes, not changes to external sources. Abort if the tip changes.
`capsule publish` creates a portable generation from the current logical
snapshot. The separate `capsule recipe publish` and `recipe inspect` commands
manage the static `watertown.commit.v1` extraction kit. They are **not**
steps in publishing or activating a capsule from `watertown.commit.v2`.

## Download and verify

Select the generation by the recorded root. Review the corresponding
`download-az.sh` or `download-mc.sh` helper and `objects.list` under
`recovery/generations/<root>/` before using it. Use a fresh download
directory and preserve the names and bytes of the manifest and all referenced
objects. Set `CAPSULE` to the **parent** of `recovery/`, not to the manifest
file. The downloaded data has this layout:

```text
recovery/refs/latest
recovery/manifests/<root>.json
recovery/objects/blake3=<payload-hash>
```

```bash
pond capsule verify "$CAPSULE"
```

`pond capsule inspect` performs the same verification. Neither command opens
a pond. Check the root against the independently recorded value, the manifest's
source against the expected commit, and the reported entry count and totals
against the source. Stop on an unsupported format, incomplete download,
noncanonical manifest, hash mismatch or invalid leaf or schema. A successful
verification of an unexpected snapshot is not approval to import it.

For independent verification without `pond`, use a trusted copy of the
generation's tools. Authenticate them separately before execution; the
payload hashes do not establish that the verifier is trustworthy. See
`CAPSULE-README.md` and `CAPSULE-FORMAT.md`. In an isolated Python 3.13
environment with the reviewed `capsule-requirements.lock` installed, keep
`parquet_schema.py` beside `capsule.py` and choose an absent `MATERIALIZED`
directory:

```bash
python "$CAPSULE/capsule.py" verify "$CAPSULE"
python "$CAPSULE/capsule.py" materialize "$CAPSULE" "$MATERIALIZED"
```

Review `inventory.json`, file versions, Parquet schemas, symlink descriptions
and dynamic recipes. Materialization neither creates live symlinks nor runs
recipes. Import takes the verified capsule, **not** this inspection directory.

## Import and resume

Choose an absent `TARGET_POND` with an existing parent directory, outside the
source and download trees. Do not initialize it first.

```bash
POND="$TARGET_POND" pond capsule import "$CAPSULE" --birthplace recovery-drill
```

Import writes journaled batches in private sibling staging, checks the
reconstructed logical contents, then renames the verified pond into place.
The target has a new ID. Automatic factories and remote pushes remain
suppressed across reopens.

After interruption, inspect the target and staging directory. If the target
is still absent, retry with the same capsule, target and birthplace to resume
matching checkpoints. Preserve conflicting or corrupt state for investigation.
If the target already exists, inspect it before deciding what to do; never
overwrite it or delete checkpoints to force a retry.

## Review before activation

```bash
POND="$TARGET_POND" pond status
POND="$TARGET_POND" pond fsck
POND="$TARGET_POND" pond remote list
```

Compare `CAPSULE_IMPORT_PROVENANCE.json` to the recorded root and source ID.
Check critical data, schemas, timestamps and every restored dynamic recipe.
Suppression applies to automatic work; do not manually run an unreviewed
factory. Check `/sys/remotes/`, storage profiles, local modes, environment
references and `/system/run/`. Repair or detach unsafe attachments before
enabling dispatch. Isolate the target's backup from the source and rehearse
its recovery. For a drill, leave the target inert.

For an approved cutover only:

```bash
POND="$TARGET_POND" pond capsule activate
```

Activation checks the completed journal and provenance, validates automatic
configurations without running them and opens remotes read-only to check
identity. Resolve any preflight failure before retrying. Enable one writer
only after successful activation.

## Rollback

Keep the source frozen while assessing the target. Stop target writers before
returning to the source. If the target has received writes, reconcile them
before switching back. Only an explicit rollback decision should lift the
source freeze with `pond freeze disable`. Retain the native backup, capsule,
trusted tools and cutover record under the applicable retention policy.
