#!/bin/bash
# EXPERIMENT: Grow sensor history, then the transition ledger, on a quiet tick.
# EXPECTED: Six healthy checks, the expected windows and no data commits.
# Compare medians on the same runner; elapsed times are not pass criteria.
# SPDX-FileCopyrightText: 2026 Caspar Water Company
# SPDX-License-Identifier: Apache-2.0
set -euo pipefail
source check.sh
source monitor-ingest.sh
export RUST_LOG=error

echo "=== Experiment: quiet water monitor cost ==="
end=1700000000
# A point every 30 seconds. Alternating five-minute pressure blocks let the
# actual hook produce one change per commit, ending with normal pressure.
duckdb -bail <<SQL
CREATE TEMP TABLE samples AS
  SELECT make_timestamp(${end}000000) - i * INTERVAL '30 seconds' AS "timestamp",
         IF(((i - 1) // 10) % 2 = 1, 0.25, 1.75)::DOUBLE AS pressure,
         42::DOUBLE AS depth, 3.25::DOUBLE AS tank,
         (10000-i)::DOUBLE AS chlorine, 'pumping' AS phase,
         0.125::DOUBLE AS score, 7.25::DOUBLE AS ph
  FROM range(1, 8641) AS r(i);
COPY (SELECT * FROM samples
      WHERE "timestamp" >= make_timestamp(${end}000000) - INTERVAL '1 hour' ORDER BY 1)
  TO '/tmp/hour.parquet' (FORMAT PARQUET);
COPY (SELECT * FROM samples ORDER BY 1)
  TO '/tmp/three-days.parquet' (FORMAT PARQUET);
SQL

setup() {
    export POND="/tmp/pond-$1"
    setup_monitor_ingest
    : > /tmp/station/water.json
    pre-commit-fixture alert-config "${REPO_ROOT:-/repo}/testsuite/testdata/monitor-cards/water.yaml"
    pond copy "host+series:///tmp/$2.parquet" /sensors.series
    pond copy "host:///tmp/$2.parquet" /pressure.parquet
}

sample() {
    local mode=$1
    pre-commit-fixture "$mode" "${end}000000" > "/tmp/$mode-$2.json"
}

quiet() {
    local name=$1 rows=$2 expected=$3
    pond tlog show > /tmp/before
    # Warm both paths, then interleave three fresh processes per mode.
    for run in 0 1 2 3; do
        sample baseline "$run"
        sample measure "$run"
    done
    pond tlog show > /tmp/after
    check 'cmp /tmp/before /tmp/after' "$name: no warm-up or measurement changed the commit log"
    jq -s --argjson rows "$rows" --argjson expected "$expected" '
      length == 4 and
      (if $rows > 0 then
        .[0].ledger_resumed and .[0].ledger_versions == 1 and .[0].ledger_rows_read == 1
       else .[0].ledger_rows_read == 0 end) and
      all(.[1:][]; .ledger_rows_read == 0 and .ledger_versions == 0 and (.ledger_resumed | not)) and
      all(.[]; .committed == false and .ledger_rows == $rows and
        .ledger_identity_us <= .ledger_us and .ledger_us + .checks_us <= .hook_us and .hook_us <= .transaction_us and
        all(.snapshot.checks[]; .reading.state == "healthy" and
            (.condition_active | not) and (.monitor_failed | not)) and
        (.snapshot.checks | map({key: .id, value: .reading.sample_count}) | from_entries) == $expected)
    ' /tmp/measure-{0,1,2,3}.json > /tmp/valid
    check 'jq -e . /tmp/valid' "$name: warm ticks replay no rows and retain all six decisions and prior transitions"
    check 'jq -se "length == 4 and all(.[]; .committed == false)" /tmp/baseline-{0,1,2,3}.json' "$name: unhooked writes were idle"

    jq -sr --arg name "$name" '
      def median: sort | .[1];
      .[:3] as $plain | .[4:] as $hook |
      ["| " + $name, $hook[0].ledger_rows, .[3].ledger_rows_read, $hook[0].ledger_versions, $hook[0].ledger_rows_read,
       ($plain | map(.transaction_us) | median),
       ($hook | map(.transaction_us) | median),
       ([range(3) as $i | $hook[$i].transaction_us - $plain[$i].transaction_us] | median),
       ($hook | map(.hook_us) | median),
       ($hook | map(.ledger_us) | median),
       ($hook | map(.ledger_identity_us) | median),
       ($hook | map(.checks_us) | median)] | join(" | ") + " |"
    ' /tmp/baseline-{1,2,3}.json /tmp/measure-{0,1,2,3}.json
}

echo '| Sensor history | Prior transitions | Warm-up rows read | Warm versions | Warm rows read | Plain write (us) | Hooked write (us) | Paired difference (us) | Hook (us) | Ledger (us) | Of which identity (us) | Checks (us) |'
echo '|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|'
hour='{"pressure":10,"well":120,"tank":120,"chlorine":120,"leak":120,"ph":120}'
full='{"pressure":10,"well":360,"tank":360,"chlorine":2880,"leak":8640,"ph":360}'
setup short hour
quiet '1 hour' 0 "$hour"
setup full three-days
quiet '3 days' 0 "$full"
jq -S '.snapshot | del(.transaction_sequence)' /tmp/measure-3.json > /tmp/without-history

setup history three-days
for ((block=23; block>=0; block--)); do
    count=$((24 - block))
    case "$count" in
        2|8|24) prior=$(pre-commit-fixture ledger-id) ;;
        *) prior= ;;
    esac
    pre-commit-fixture ingest "$((end - block * 300))000000" > "/tmp/tick-$block.json"
    if [[ -n "$prior" ]]; then
        pre-commit-fixture ledger-reads "$count" "$prior" > "/tmp/reads-$count.json"
    fi
done
check 'jq -se "length == 24 and all(.[]; .committed and .alerts.transitions == 1 and .alerts.failed_checks == [])" /tmp/tick-*.json' \
    "each five-minute boundary produced one real transition"
pond cat /alerts.series --format csv --sql \
    "SELECT COUNT(DISTINCT transaction_sequence) AS groups_count FROM source
     WHERE check_id = 'pressure' AND kind = 'condition'" > /tmp/history.csv
check 'grep -qx 24 /tmp/history.csv' "twelve alarm and recovery pairs occupy distinct commits"
quiet '3 days' 24 "$full"
jq -S '.snapshot | del(.transaction_sequence)' /tmp/measure-3.json > /tmp/with-history
check 'cmp /tmp/without-history /tmp/with-history' "closed incidents leave the same current decisions and evidence"

echo
echo '| Versions | Delta phase | Delta log files | Of which JSON | Of which checkpoints | Commit log files | Ledger files | Other files | Lists | HEADs | GETs | Ranged GETs | Bytes |'
echo '|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|'
for count in 2 8 24; do
    jq -r --arg count "$count" '
        .[] | ["| " + $count, .phase, .delta_log, .delta_json, .delta_checkpoints, .commit_log, .ledger, .other,
                .lists, .heads, .gets, .ranges, .bytes] | join(" | ") + " |"
    ' "/tmp/reads-$count.json"
done
check 'jq -se "map(.[] | select(.phase == \"open Delta\")) | map(.delta_checkpoints) == [0,1,1] and all(.[]; .delta_json < 10)" /tmp/reads-{2,8,24}.json' \
    "after crossing checkpoint boundaries, reopen reads one checkpoint and less than ten JSON commits"
check 'jq -se "map(.[] | select(.phase == \"series identity\") | .commit_log) == [1,1,1]" /tmp/reads-{2,8,24}.json' \
    "finding the tip reads one commit-log object at each history size"

pond copy host:///tmp/history.csv /unrelated.csv
sample measure-reads sibling
summary=("$POND"/cache/summary_*.json)
[[ ${#summary[@]} == 1 && -f ${summary[0]} ]]
mv "${summary[0]}" /tmp/saved-summary.json
sample measure-reads rebuild
echo
echo '| Quiet tick after unrelated commit | Prior rows | Versions listed | Rows decoded | Ledger files opened |'
echo '|---|---:|---:|---:|---:|'
for mode in sibling rebuild; do
    jq -r --arg mode "$mode" '
        ["| " + (if $mode == "sibling" then "Saved summary" else "Full replay" end),
         .ledger_rows, .ledger_versions, .ledger_rows_read, .reads.ledger] | join(" | ") + " |"
    ' "/tmp/measure-reads-$mode.json"
done
check 'jq -e ".ledger_rows == 24 and .ledger_versions == 0 and .ledger_rows_read == 0 and .reads.ledger == 0 and .committed == false" /tmp/measure-reads-sibling.json' \
    "an unrelated commit leaves the ledger summary reusable without opening any ledger file"
check 'jq -e ".ledger_rows == 24 and .ledger_versions == 24 and .ledger_rows_read == 24 and .reads.ledger == 24 and .committed == false" /tmp/measure-reads-rebuild.json' \
    "losing the summary replays all 24 ledger files through the same meter"
check 'jq -se "length == 2 and (.[0].snapshot.checks | length) == 6 and .[0].snapshot == .[1].snapshot" /tmp/measure-reads-{sibling,rebuild}.json' \
    "replay and reuse agree at the same committed snapshot"

jq '.result = "null"' /tmp/saved-summary.json > "${summary[0]}"
rc=0
pre-commit-fixture measure "${end}000000" > /tmp/bad-summary.log 2>&1 || rc=$?
check "[ $rc -eq 1 ]" "a damaged summary aborts the hook"
check_contains /tmp/bad-summary.log "diagnostic identifies the damaged summary" "table summary checksum mismatch"
check_finish
