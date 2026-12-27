#!/bin/bash
# EXPERIMENT: The later hook reads the pending recovery and then fails.
# EXPECTED: Neither stream advances. A fresh process can retry the same input
# without recovery work, duplicate samples or duplicate transitions.
set -eo pipefail
source check.sh

echo "=== Experiment: pre-commit rollback and retry ==="
pond init --birthplace test-host
pre-commit-fixture configure
pre-commit-fixture sample 10000 4.5
pre-commit-fixture idle 16000
pond fsck > /tmp/root-before
pond tlog show > /tmp/log-before

rc=0
pre-commit-fixture fail 17000 25.5 > /tmp/failed-tick 2>&1 || rc=$?
cat /tmp/failed-tick
check "[ $rc -ne 0 ]" "a fatal hook error failed the producer"
check_contains /tmp/failed-tick "the second hook saw the staged recovery" "failure after staging"

pond fsck > /tmp/root-after
pond tlog show > /tmp/log-after
pond status > /tmp/status
check 'cmp /tmp/root-before /tmp/root-after' "the committed content root is unchanged"
check 'cmp /tmp/log-before /tmp/log-after' "rollback added no commit or checkpoint"
check_contains /tmp/status "the failed write is closed" "no incomplete transactions"

pre-commit-fixture sample 17000 25.5
pond cat /water.series --format csv --sql \
    'SELECT "timestamp", value FROM source ORDER BY "timestamp"' > /tmp/water.csv
pond cat /state.series --format csv --sql \
    'SELECT "timestamp", peak, overdue FROM source ORDER BY "timestamp"' > /tmp/state.csv
cat /tmp/water.csv /tmp/state.csv
cat > /tmp/expected-water.csv <<'CSV'
timestamp,value
10000,4.5
17000,25.5
CSV
cat > /tmp/expected-state.csv <<'CSV'
timestamp,peak,overdue
10000,4.5,false
16000,4.5,true
17000,25.5,false
CSV
check 'cmp /tmp/expected-water.csv /tmp/water.csv' "retry committed the failed sample exactly once"
check 'cmp /tmp/expected-state.csv /tmp/state.csv' "retry preserved prior history and cleared overdue exactly once"
check 'pond tlog verify' "the commit log verifies after retry"
check_finish
