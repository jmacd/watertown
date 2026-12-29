#!/bin/bash
# EXPERIMENT: pond apply -- update config and validation failure
# DESCRIPTION: Test that pond apply updates changed configs, and that
#   validation failures stop the batch before a write transaction starts.
# EXPECTED: Update succeeds for valid changes; invalid config prevents
#   the entire apply from running.
set -e
source check.sh

echo "=== Experiment: pond apply -- update and validation ==="

pond init --birthplace test-host

# ==============================================================================
# Step 1: Initial apply -- create a node
# ==============================================================================

echo ""
echo "--- Step 1: Initial apply ---"

cat > /tmp/derived.yaml << 'YAML'
version: v1
kind: mknod
metadata:
  path: /data/derived
spec:
  factory: sql-derived-table
  config:
    patterns:
      source: "table:///data/*.table"
    query: "SELECT 1 AS value"
YAML

INIT_OUT=$(pond apply -f /tmp/derived.yaml 2>&1)
echo "$INIT_OUT"
check 'echo "$INIT_OUT" | grep -q "created"' "node created on first apply"

# ==============================================================================
# Step 2: Update with changed config -- should update
# ==============================================================================

echo ""
echo "--- Step 2: Update with changed config ---"

cat > /tmp/derived.yaml << 'YAML'
version: v1
kind: mknod
metadata:
  path: /data/derived
spec:
  factory: sql-derived-table
  config:
    patterns:
      source: "table:///data/*.table"
    query: "SELECT 42 AS answer"
YAML

UPDATE_OUT=$(pond apply -f /tmp/derived.yaml 2>&1)
echo "$UPDATE_OUT"
check 'echo "$UPDATE_OUT" | grep -q "updated"' "node updated with new config"

# ==============================================================================
# Step 3: Apply with invalid config -- should fail pre-validation
# ==============================================================================

echo ""
echo "--- Step 3: Apply with invalid factory config ---"

cat > /tmp/bad.yaml << 'YAML'
version: v1
kind: mknod
metadata:
  path: /data/bad-node
spec:
  factory: sql-derived-table
  config:
    patterns: {}
YAML

expect_factory_rejection() {
    local status=0
    pond apply -f "$@" > /tmp/043-rejection.log 2>&1 || status=$?
    cat /tmp/043-rejection.log
    check '[ "$status" -ne 0 ]' "apply failed for $*"
    check_contains /tmp/043-rejection.log "factory validation rejected the bad document" \
        "/tmp/bad.yaml[0]: invalid config for factory 'sql-derived-table'"
    check_contains /tmp/043-rejection.log "the SQL factory checked its patterns" \
        "Patterns list cannot be empty"
}
expect_factory_rejection /tmp/bad.yaml

# The bad node should NOT exist
pond list "/data/*" > /tmp/043-list.txt
check_contains /tmp/043-list.txt "the original node is visible" "derived"
check_not_contains /tmp/043-list.txt "bad node was not created" "bad-node"

# ==============================================================================
# Step 4: Batch with one invalid file -- entire batch fails
# ==============================================================================

echo ""
echo "--- Step 4: Batch with one invalid file aborts all ---"

cat > /tmp/good.yaml << 'YAML'
version: v1
kind: mknod
metadata:
  path: /data/good-node
spec:
  factory: sql-derived-table
  config:
    patterns:
      source: "table:///data/*.table"
    query: "SELECT 99 AS good"
YAML

expect_factory_rejection /tmp/good.yaml /tmp/bad.yaml

# ==============================================================================
# Step 5: Original node from step 2 is still intact
# ==============================================================================

echo ""
echo "--- Step 5: Original node survives failed applies ---"

pond list "/data/*" > /tmp/043-list.txt
cat /tmp/043-list.txt
check_not_contains /tmp/043-list.txt "good-node not created (batch rejected)" "good-node"
check_not_contains /tmp/043-list.txt "bad-node not created (batch rejected)" "bad-node"
check_contains /tmp/043-list.txt "original derived node still exists" "derived"

check_finish
