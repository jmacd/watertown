#!/bin/bash
# EXPERIMENT: Damage a skipped source leaf and a retained pack independently.
# EXPECTED: Full fsck detects each fault; quick mode still reports the same root.
set -euo pipefail
source check.sh
source pack-fixture.sh

echo "=== Experiment: independent source and pack audits ==="
pack_fixture 1
append_log 1
pack_incrementally
check 'phase_has prefix prefix_objects=1' "the new pack retained a complete prefix"
check 'phase_has repack file_external_bytes=0' "the old source bytes were skipped"
pond fsck > "$WORK/root"
check 'grep -Eq "^[0-9a-f]{64}$" "$WORK/root"' "clean baseline has a root"

echo "--- substitute a valid external blob for a different leaf ---"
first=$(b3sum "$WORK/leaf-1" | awk '{print $1}')
second=$(b3sum "$WORK/leaf-2" | awk '{print $1}')
source_blob=$(find "$POND/data/_large_files" -name "blake3=$first.parquet")
other_blob=$(find "$POND/data/_large_files" -name "blake3=$second.parquet")
mv "$source_blob" "$WORK/original.parquet"
cp "$other_blob" "$source_blob"
pond fsck --quick > "$WORK/quick"
check 'cmp "$WORK/quick" "$WORK/root"' "source damage leaves the structural root unchanged"
check '! pond fsck --verbose > "$WORK/source-error" 2>&1' "full audit rejects the substituted source"
check_contains "$WORK/source-error" "failure identifies the logical leaf" "series content disagrees with its recorded logical leaf"
check_contains "$WORK/source-error" "the independently packed bytes still verify" "Pack objects verified: 3"
mv "$WORK/original.parquet" "$source_blob"
pond fsck > "$WORK/repaired"
check 'cmp "$WORK/repaired" "$WORK/root"' "restoring the source clears the failure"

echo "--- change one byte of the retained prefix without changing its length ---"
prefix=$(cat "$WORK/leaf-1" "$WORK/leaf-2" | b3sum | awk '{print $1}')
object="$POND/data/_packs/objects/$prefix"
cp "$object" "$WORK/original.pack"
printf X | dd of="$object" bs=1 seek=100 conv=notrunc status=none
pond fsck --quick > "$WORK/quick"
check 'cmp "$WORK/quick" "$WORK/root"' "pack damage leaves the structural root unchanged"
check '! pond fsck --verbose > "$WORK/pack-error" 2>&1' "full audit rejects the damaged pack"
check_contains "$WORK/pack-error" "failure identifies the shared object" "pack object $prefix:"
check_contains "$WORK/pack-error" "shared object counted once across two indexes" "FAILED (1 content error(s))"
pond cat /logs/events.log > "$WORK/readback"
check 'cmp "$HOST_LOG" "$WORK/readback"' "the original series remains readable"
mv "$WORK/original.pack" "$object"
pond fsck > "$WORK/repaired"
check 'cmp "$WORK/repaired" "$WORK/root"' "repair restores a clean full audit"
check_finish
