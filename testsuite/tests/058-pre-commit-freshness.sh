#!/bin/bash
# EXPERIMENT: Reopen a pond between producer ticks and read it with stock pond.
# EXPECTED: Inputs and transitions commit together. Crossing the fixture's
# 5000-microsecond freshness limit needs no new input; quiet ticks add no leaf.
set -eo pipefail
source check.sh

echo "=== Experiment: pre-commit freshness across restarts ==="
pond init --birthplace test-host
pre-commit-fixture configure
pond list-factories > /tmp/factories
check_not_contains /tmp/factories "the hook is isolated from pond" "pre-commit-fixture"

leaves() {
    pond tlog show | awk '/Tree size:/ && $3 ~ /^[0-9]+$/ {print $3; found=1} END {if (!found) exit 1}'
}

check_leaves() {
    local actual
    actual=$(leaves)
    check "[ $actual -eq $1 ]" "$2"
}

latest_seq() {
    pond show --mode concise | awk '$1 == "seq" && !seen++ {print $2}'
}

before=$(leaves)
pre-commit-fixture sample 10000 12.5
first=$(latest_seq)
check_leaves "$((before + 1))" "sample and first transition added one commit"

pre-commit-fixture sample 12000 15.5
check_leaves "$((before + 2))" "second sample committed without a transition"

pre-commit-fixture idle 17000
check_leaves "$((before + 2))" "still fresh at the exact limit; no heartbeat"

pre-commit-fixture idle 17001
overdue=$(latest_seq)
check_leaves "$((before + 3))" "an idle tick committed the overdue transition"
pre-commit-fixture idle 18000
check_leaves "$((before + 3))" "repeated overdue tick made no commit"

pond cat /water.series --format csv --sql \
    'SELECT "timestamp", value FROM source ORDER BY "timestamp"' > /tmp/water.csv
pond cat /state.series --format csv --sql \
    'SELECT "timestamp", source_seq, peak, overdue FROM source ORDER BY "timestamp"' > /tmp/state.csv
cat /tmp/water.csv /tmp/state.csv
cat > /tmp/expected-water.csv <<'CSV'
timestamp,value
10000,12.5
12000,15.5
CSV
cat > /tmp/expected-state.csv <<CSV
timestamp,source_seq,peak,overdue
10000,$first,12.5,false
17001,$overdue,15.5,true
CSV
check 'cmp /tmp/expected-water.csv /tmp/water.csv' "only the two real observations survived"
check 'cmp /tmp/expected-state.csv /tmp/state.csv' "each transition saw the right peak and commit sequence"
check 'pond tlog verify' "the commit log verifies after reopening"
check_finish
