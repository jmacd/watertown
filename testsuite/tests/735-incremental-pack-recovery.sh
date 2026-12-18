#!/bin/bash
# EXPERIMENT: Repeated appends, interrupted publication, retry and pack GC.
# EXPECTED: The shared prefix survives reclamation and a fresh restore consumes it.
set -euo pipefail
source check.sh
source pack-fixture.sh

echo "=== Experiment: incremental pack recovery ==="
pack_fixture 1
PACKS="$POND/data/_packs"
prefix=$(cat "$WORK/leaf-1" "$WORK/leaf-2" | b3sum | awk '{print $1}')
old_tail=$(printf 'tail-0\n' | b3sum | awk '{print $1}')
for cycle in 1 2 3; do
    echo "--- append and repack $cycle, replacing tail $old_tail ---"
    append_log "$cycle"
    if [[ $cycle == 1 ]]; then
        cp -a "$PACKS/v4" "$WORK/prior-indexes"
    fi
    pack_incrementally
    check 'phase_has prefix prefix_objects=1' "cycle $cycle retains the shared prefix"
    check '[[ -f "$PACKS/objects/$old_tail" ]]' "previous tail survives the reader grace period"
    if [[ $cycle == 1 ]]; then
        # Recreate the on-disk state after the new objects are durable but
        # before the new index is published. Retry must use the same objects.
        mv "$PACKS/v4" "$WORK/completed-indexes"
        mv "$WORK/prior-indexes" "$PACKS/v4"
        pack_incrementally
        check 'phase_has repack series=1' "retry republishes the missing index"
        check 'phase_has repack objects_written=0' "retry reuses the durable tail"
        check 'diff -r "$WORK/completed-indexes" "$PACKS/v4"' "retry produces identical indexes and grace markers"
    fi

    pack_incrementally
    check 'phase_has gc objects_removed=1' "next pass collects exactly the superseded tail"
    check '[[ ! -e "$PACKS/objects/$old_tail" ]]' "the obsolete tail was collected"
    check '[[ -f "$PACKS/objects/$prefix" ]]' "the shared prefix is still reachable"
    old_tail=$(tail -c +4194305 "$HOST_LOG" | b3sum | awk '{print $1}')
    check '[[ -f "$PACKS/objects/$old_tail" ]]' "the current tail matches the host log"
    pond fsck --verbose > "$WORK/audit"
    check_contains "$WORK/audit" "only two current objects remain advertised" "Pack objects verified: 2"
done

echo "--- publish and restore through the consolidated locator ---"
remote="$WORK/backup"
mkdir "$remote"
pond backup add origin "file://$remote" >/dev/null
pond backup publish-consolidated origin 2>&1 | tee "$WORK/publish"
check_contains "$WORK/publish" "one complete pack published" "series=1, packs=1, objects=2,"
pond status | awk '/last pushed:/ {print $3}' > "$WORK/pushed"

# The ordinary append objects are all still present. A reader that silently
# used them instead of the consolidated pack would incorrectly succeed here.
object="$remote/_content/v2/objects/blake3=$prefix"
mv "$object" "$WORK/saved-prefix"
check '! POND="$WORK/incomplete" pond restore origin "file://$remote" > "$WORK/missing" 2>&1' \
    "fresh restore refuses a missing consolidated object"
check_contains "$WORK/missing" "restore names the missing prefix" "$prefix"
mv "$WORK/saved-prefix" "$object"

export POND="$WORK/restored"
pond restore origin "file://$remote"
pond cat /logs/events.log > "$WORK/readback"
check 'cmp "$HOST_LOG" "$WORK/readback"' "recovered every byte after three GC cycles"
pond status | awk '/last pulled:/ {print $3}' > "$WORK/pulled"
check 'grep -Eq "^[0-9a-f]{64}$" "$WORK/pushed" && cmp "$WORK/pushed" "$WORK/pulled"' \
    "mirror reached the published tip"
check 'pond fsck' "the fresh mirror passes full verification"
check_finish
