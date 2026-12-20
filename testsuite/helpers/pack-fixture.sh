#!/bin/bash
# Shared file-series fixture for the incremental packing container tests.

pack_fixture() {
    local objects=$1 i
    WORK=$(mktemp -d)
    export POND="$WORK/pond"
    HOST_LOG="$WORK/events.log"
    TRACE="$WORK/maintain.log"
    pond init --birthplace test-host >/dev/null
    pond mkdir /logs >/dev/null
    cat > "$WORK/ingest.yaml" <<EOF
archived_pattern: $HOST_LOG.*
active_pattern: $HOST_LOG
pond_path: /logs
EOF
    pond mknod logfile-ingest /ingest --config-path "$WORK/ingest.yaml" >/dev/null

    # Two distinct 2 MiB source leaves per 4 MiB object. No packed prefix
    # object can also be an original leaf in the backup.
    for ((i = 1; i <= 2 * objects; i++)); do
        python3 - "$i" > "$WORK/leaf-$i" <<'PY'
import sys
line = bytes([64 + int(sys.argv[1])]) * 1023 + b"\n"
sys.stdout.buffer.write(line * 2048)
PY
        cat "$WORK/leaf-$i" >> "$HOST_LOG"
        pond run /ingest push >/dev/null
    done
    printf 'tail-0\n' >> "$HOST_LOG"
    pond run /ingest push >/dev/null
    pond maintain --collapse-versions 1 >/dev/null
}

append_log() {
    printf 'append-%03d\n' "$1" >> "$HOST_LOG"
    pond run /ingest push >/dev/null
}

pack_incrementally() {
    RUST_LOG=warn,pond::maintain_phases=debug \
        pond maintain --collapse-versions 1 --incremental-packs > "$TRACE" 2>&1 || {
            cat "$TRACE" >&2
            return 1
        }
    cat "$TRACE"
}

# Match complete fields: e.g. file_hashed_bytes=18 must not match 180.
phase_has() {
    grep -Eq "Maintain phase scope=pack phase=$1 elapsed_ms=[0-9]+ outcome=ok (.* )?$2( |$)" "$TRACE"
}
