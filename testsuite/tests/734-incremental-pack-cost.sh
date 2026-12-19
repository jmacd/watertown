#!/bin/bash
# EXPERIMENT: Grow the packed prefix while keeping the old tail and append fixed.
# EXPECTED: Each warm repack hashes just 7 + 11 bytes; a settled run reads none.
set -euo pipefail
source check.sh
source pack-fixture.sh

echo "=== Experiment: incremental file pack cost ==="
for objects in 1 2; do
    echo "--- $objects complete 4 MiB object(s) ---"
    pack_fixture "$objects"
    append_log 1
    pond fsck --quick > "$WORK/before"
    pack_incrementally
    check 'phase_has prefix incremental=true' "the CLI selected incremental packing"
    check 'phase_has prefix "prefix_objects=$objects"' "retained all $objects complete objects"
    check 'phase_has prefix "whole_leaf_bytes=$((objects * 4194304))"' "all complete prefix leaves identified"
    check 'phase_has spool delta_scans=1' "one shared source scan"
    check 'phase_has spool file_versions=2' "requested only the tail and new leaf"
    check 'phase_has spool file_delta_rows=2' "the query returned only those two versions"
    check 'phase_has spool file_spooled_bytes=18' "only 18 inline bytes spooled"
    check 'phase_has repack file_external_bytes=0' "no historical blob reads"
    check 'phase_has repack file_hashed_bytes=18' "hash work stays flat as history grows"
    check 'phase_has repack file_bytes_written=18' "only the new tail was written"
    check 'phase_has repack file_objects_reused=0' "the prefix never reached write-time deduplication"
    pond cat /logs/events.log > "$WORK/readback"
    check 'cmp "$HOST_LOG" "$WORK/readback"' "logical stream matches the independently grown log"
    pond fsck > "$WORK/after"
    check 'grep -Eq "^[0-9a-f]{64}$" "$WORK/before" && cmp "$WORK/before" "$WORK/after"' \
        "full audit preserves the pre-pack root"

    pack_incrementally
    check 'phase_has spool delta_scans=0' "settled maintenance avoids the payload scan"
    check 'phase_has repack file_hashed_bytes=0' "settled maintenance hashes no leaves"
    check 'phase_has repack objects_written=0' "settled maintenance writes no objects"
done
check_finish
