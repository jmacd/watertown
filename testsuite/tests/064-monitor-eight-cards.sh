#!/bin/bash
# EXPERIMENT: Run the eight cards from 216 through three independent alert ledgers.
# EXPECTED: Each condition opens and clears once. A new alarm in an already
# alarming report gets a message containing only that change.
# SPDX-FileCopyrightText: 2026 Caspar Water Company
# SPDX-License-Identifier: Apache-2.0
set -euo pipefail
source check.sh
source monitor-ingest.sh

echo "=== Experiment: eight monitoring cards across three ponds ==="
start=1700000000
# Thirty-one minute-spaced rows give thirty aligned pumping intervals.
# After 25 hours the first batch is outside every window except leak score,
# which uses the latest value in its three-day window.
duckdb -bail <<SQL
CREATE TEMP TABLE clock AS SELECT make_timestamp(${start}000000) AS t;
COPY (
  SELECT t - i * INTERVAL '1 minute' AS "timestamp",
         38::DOUBLE AS depth, IF(i=2, 2.75, 3.25)::DOUBLE AS tank,
         100::DOUBLE AS chlorine, 'pumping' AS phase,
         0.625::DOUBLE AS score, IF(i=3, 6.0, 7.25)::DOUBLE AS ph,
         0::DOUBLE AS pump, 12::DOUBLE AS temperature,
         49::DOUBLE AS "Vulink1", IF(i=4, 12.5, 49)::DOUBLE AS "Vulink2"
  FROM clock, range(1, 32) AS r(i) ORDER BY 1
) TO '/tmp/first.parquet' (FORMAT PARQUET);
COPY (
  SELECT t + INTERVAL '25 hours' - i * INTERVAL '1 minute' AS "timestamp",
         42::DOUBLE AS depth, 3.25::DOUBLE AS tank,
         (200-i)::DOUBLE AS chlorine, 'pumping' AS phase,
         0.375::DOUBLE AS score, 7.25::DOUBLE AS ph,
         0::DOUBLE AS pump, 12::DOUBLE AS temperature,
         49::DOUBLE AS "Vulink1", 49::DOUBLE AS "Vulink2"
  FROM clock, range(1, 32) AS r(i) ORDER BY 1
) TO '/tmp/next.parquet' (FORMAT PARQUET);
COPY (SELECT t - INTERVAL '1 minute' AS "timestamp", 1.75::DOUBLE AS pressure FROM clock)
  TO '/tmp/normal.parquet' (FORMAT PARQUET);
COPY (SELECT t + INTERVAL '30 seconds' AS "timestamp", 0.25::DOUBLE AS pressure FROM clock)
  TO '/tmp/low.parquet' (FORMAT PARQUET);
COPY (SELECT t + INTERVAL '25 hours' - INTERVAL '1 minute' AS "timestamp", 1.75::DOUBLE AS pressure FROM clock)
  TO '/tmp/recovered.parquet' (FORMAT PARQUET);
SQL

setup_report() {
    report=$1
    export POND="/tmp/pond-$report"
    mailbox="/tmp/mail-$report"
    setup_monitor_ingest
    # Only the clock and the supplied Parquet inputs drive these ticks.
    : > /tmp/station/water.json
    pre-commit-fixture alert-config "${REPO_ROOT:-/repo}/testsuite/testdata/monitor-cards/$report.yaml"
    pond copy host+series:///tmp/first.parquet /sensors.series
}

tick() {
    RUST_LOG=error pre-commit-fixture notify "$((start + $2))000000" "$mailbox" ok > "/tmp/$report-$1.json"
    cat "/tmp/$report-$1.json"
    echo
}

message() {
    local seq
    seq=$(jq -er .transaction_sequence "/tmp/$report-$1.json") || return 1
    jq -e --arg report "$report" --argjson seq "$seq" --arg change "$2" --arg ids "$3" '
      .transaction_sequence == $seq and (.subject | startswith($report + ": ")) and
      ([.plain_text | split("\n")[] | select(test("^[a-z]+ ")) | split(": ")[0]] | sort)
        == ($ids | split(" ") | map(. + " " + $change) | sort)
    ' "$mailbox/inbox/$seq.json"
}

verify_history() {
    local count=$1
    shift
    pond cat /alerts.series --format csv --sql \
        'SELECT check_id, kind, active FROM source ORDER BY check_id, transaction_sequence' > /tmp/actual
    {
        echo "check_id,kind,active"
        for id in "$@"; do
            echo "$id,condition,true"
            echo "$id,condition,false"
        done
    } > /tmp/expected
    cat /tmp/actual
    check 'cmp /tmp/expected /tmp/actual' "$report: one opening and one recovery per card, no monitor failures"
    check "jq -se 'length == $count' /tmp/mail-$report/inbox/*.json" "$report: exactly $count messages"
}

setup_report water
pond copy host:///tmp/normal.parquet /pressure.parquet
tick first 0
check 'message first "alarm opened" "chlorine leak ph tank well"' "five water alarms share one email"
check 'jq -e ".checks[] | select(.id == \"chlorine\") | .reading.active_seconds == 1800 and .reading.rate == 0" /tmp/mail-water/public/status.json' \
    "chlorine alarm uses thirty minutes of pumping with no feed"
check 'jq -e ".checks[] | select(.id == \"leak\") | .reading.tone == \"concern\" and .condition_active" /tmp/mail-water/public/status.json' \
    "the concern band opens the leak condition"

pond copy host:///tmp/low.parquet /pressure.parquet
tick pressure 60
check 'message pressure "alarm opened" pressure' "new pressure alarm is sent without repeating the other five"
check 'jq -e ".checks | length == 6 and all(.[]; .condition_active)" /tmp/mail-water/public/status.json' \
    "the linked snapshot shows all six open conditions"
tick gap 600
check 'jq -e ".committed == false and .alerts.transitions == 0" /tmp/water-gap.json' \
    "aging out of the pressure window does not send a recovery"
pond copy host+series:///tmp/next.parquet /sensors.series
pond copy host:///tmp/recovered.parquet /pressure.parquet
tick recovered 90000
check 'message recovered recovered "chlorine leak ph pressure tank well"' "all six water recoveries share one email"
check 'jq -e ".checks[] | select(.id == \"leak\") | .reading.tone == \"watch\" and (.condition_active | not)" /tmp/mail-water/public/status.json' \
    "the watch band clears the leak condition"
verify_history 3 chlorine leak ph pressure tank well

setup_report septic
tick fresh 0
check 'jq -e ".alerts.transitions == 0" /tmp/septic-fresh.json' "recent pump telemetry starts healthy"
tick stale 86400
check 'message stale "alarm opened" septic' "the idle clock opens a septic alarm after 24 hours without telemetry"
pond copy host+series:///tmp/next.parquet /sensors.series
tick recovered 90000
check 'message recovered recovered septic' "fresh pump telemetry clears the septic alarm"
verify_history 2 septic

setup_report station
tick low 0
check 'message low "alarm opened" battery' "one low battery opens the field station alarm"
check_contains /tmp/mail-station/public/status.json "the second battery supplied the low reading" "Readings below the threshold: Vulink2"
tick stale 86400
check 'jq -e ".committed == false and .alerts.transitions == 0" /tmp/station-stale.json' \
    "a change from low battery to stale station does not reopen the same alarm"
pond copy host+series:///tmp/next.parquet /sensors.series
tick recovered 90000
check 'message recovered recovered battery' "fresh telemetry and charged batteries clear the station alarm"
verify_history 2 battery
check_finish
