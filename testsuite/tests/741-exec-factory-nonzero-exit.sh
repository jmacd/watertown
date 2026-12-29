#!/bin/bash
# REQUIRES: privileged
# EXPERIMENT: a nonzero exit from the `exec` sandbox must fail the factory
#             run and leave the pond unchanged -- no partial commit.
# EXPECTED:
#   - Only a verified staged write reaches child exit 42. `pond run` fails.
#   - The output path the program wrote to inside the sandbox is NOT present
#     in the pond: a failed run commits nothing, by design (see
#     docs/planning/0104-exec-factory/exec-factory-design.md, "Deletions, failure, and commit semantics").
set -e
source check.sh

echo "=== Experiment: exec factory discards output on nonzero exit ==="

pond init --birthplace test-host >/dev/null
pond mkdir -p /system/etc >/dev/null 2>&1
pond mkdir -p /data >/dev/null 2>&1

cat > /tmp/741-exec.yaml << 'EOF'
program: /bin/sh
args: ["-c", "mkdir -p data && printf staged > data/out.txt && printf staged | cmp -s - data/out.txt && exit 42"]
inputs: []
outputs: ["/data/out.txt"]
EOF
pond mknod exec /system/etc/741-fail --config-path /tmp/741-exec.yaml >/dev/null 2>&1

RUN_STATUS=0
RUN_OUT=$(RUST_LOG=error pond run /system/etc/741-fail 2>&1) || RUN_STATUS=$?
echo "$RUN_OUT"
check '[ "$RUN_STATUS" -ne 0 ]' "pond run reports failure"
check 'grep -Fq "exited with exit status: 42;" <<< "$RUN_OUT"' \
    "the child verified the staged bytes before deliberately failing"

CAT_STATUS=0
CAT_OUT=$(pond cat /data/out.txt 2>&1) || CAT_STATUS=$?
echo "$CAT_OUT"
check '[ "$CAT_STATUS" -ne 0 ]' "reading the discarded output fails"
check 'grep -Fq "NotFound: /data/out.txt" <<< "$CAT_OUT"' \
    "the staged output is absent from the pond"

check_finish
