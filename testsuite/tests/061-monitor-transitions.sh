#!/bin/bash
# EXPERIMENT: A failed chlorine check precedes a valid pressure recovery.
# EXPECTED: Both changes commit with the new reading and reach backup.
# Reopening separates the failed monitor from the still-open condition.
set -eo pipefail
source check.sh
source monitor-ingest.sh

echo "=== Experiment: monitor failure and recovery in one commit ==="
setup_monitor_ingest
cat > /tmp/monitor.yaml <<'YAML'
pond: water
title: Water status
output_dir: /tmp/public
checks:
  - id: chlorine
    label: Chlorine
    description: Synthetic low measurement.
    href: /chlorine
    type: average-range
    source: table:///chlorine.parquet
    value_column: chlorine
    lower_bound: 0.5
    upper_bound: 2.2
    window: 5m
  - id: pressure
    label: Pressure
    description: Five-minute mean pressure.
    href: /pressure
    type: average-range
    source: "oteljson:///ingest/water*.json"
    value_column: system_pressure_value
    lower_bound: 0.5
    upper_bound: 2.2
    window: 5m
YAML
pre-commit-fixture alert-config /tmp/monitor.yaml

# A non-finite value fails the monitor's decoder, rather than returning
# a successful empty window. Replace this input independently of pressure.
duckdb -bail <<'SQL'
COPY (SELECT make_timestamp(1699999900000000) AS "timestamp", 0.25::DOUBLE AS chlorine)
  TO '/tmp/low.parquet' (FORMAT PARQUET);
COPY (SELECT make_timestamp(1699999900000000) AS "timestamp", 'NaN'::DOUBLE AS chlorine)
  TO '/tmp/invalid.parquet' (FORMAT PARQUET);
COPY (SELECT make_timestamp(1700000250000000) AS "timestamp", 1.25::DOUBLE AS chlorine)
  TO '/tmp/normal.parquet' (FORMAT PARQUET);
SQL

tick() {
    RUST_LOG=error pre-commit-fixture ingest "${2}000000" > "/tmp/$1.json" 2> "/tmp/$1.log" || {
        cat "/tmp/$1.log" >&2
        return 1
    }
    cat "/tmp/$1.log" "/tmp/$1.json"
    echo
}

pond copy host:///tmp/low.parquet /chlorine.parquet
reading 1699999880 0.25
tick initial 1700000000
check 'jq -e ".committed and .alerts.transitions == 2" /tmp/initial.json' "both conditions opened"

pond copy host:///tmp/invalid.parquet /chlorine.parquet
mkdir /tmp/backup
pond backup add origin file:///tmp/backup
reading 1699999940 1.75
tick mixed 1700000000
check 'jq -e ".committed and .alerts.transitions == 2 and .alerts.failed_checks == [\"chlorine\"]" /tmp/mixed.json' \
    "chlorine failed and pressure recovered in the producer write"
check_contains /tmp/mixed.log "diagnostic identifies the check and source" "check 'chlorine' on table:///chlorine.parquet"
check_contains /tmp/mixed.log "diagnostic preserves the evaluation error" "non-finite value"
pond cat /ingest/water.json > /tmp/ingested
check 'cmp /tmp/station/water.json /tmp/ingested' "pressure observations survived the unrelated failure"
check 'pond verify --exact origin' "automatic backup reached the mixed commit"

pond tlog show > /tmp/before-repeat
tick repeated 1700000000
pond tlog show > /tmp/after-repeat
check 'jq -e "(.committed | not) and .alerts.transitions == 0 and .alerts.failed_checks == [\"chlorine\"]" /tmp/repeated.json' \
    "the repeated failure remains visible without another transition"
check 'cmp /tmp/before-repeat /tmp/after-repeat' "no repeated commit"

pond copy host:///tmp/low.parquet /chlorine.parquet
tick repaired 1700000000
check 'jq -e ".committed and .alerts.transitions == 1 and .alerts.failed_checks == []" /tmp/repaired.json' \
    "only monitor health changed when the low reading became readable"
pond copy host:///tmp/invalid.parquet /chlorine.parquet
tick failed_again 1700000000
pond copy host:///tmp/low.parquet /chlorine.parquet
tick gap 1700000300
check 'jq -e ".committed and .alerts.transitions == 1 and .alerts.failed_checks == []" /tmp/gap.json' \
    "a successful unknown clears only the monitor failure"
pond copy host:///tmp/normal.parquet /chlorine.parquet
tick normal 1700000300

initial=$(jq -er .transaction_sequence /tmp/initial.json)
mixed=$(jq -er .transaction_sequence /tmp/mixed.json)
repaired=$(jq -er .transaction_sequence /tmp/repaired.json)
failed_again=$(jq -er .transaction_sequence /tmp/failed_again.json)
gap=$(jq -er .transaction_sequence /tmp/gap.json)
normal=$(jq -er .transaction_sequence /tmp/normal.json)
pond cat /alerts.series --format csv --sql \
    'SELECT transaction_sequence, check_id, kind, active FROM source ORDER BY transaction_sequence, check_id, kind' \
    > /tmp/changes
cat /tmp/changes
cat > /tmp/expected <<CSV
transaction_sequence,check_id,kind,active
$initial,chlorine,condition,true
$initial,pressure,condition,true
$mixed,chlorine,monitor,true
$mixed,pressure,condition,false
$repaired,chlorine,monitor,false
$failed_again,chlorine,monitor,true
$gap,chlorine,monitor,false
$normal,chlorine,condition,false
CSV
check 'cmp /tmp/expected /tmp/changes' "the ledger closes the physical alarm only on a healthy reading"
check '[ ! -e /tmp/public/status.json ]' "the pre-commit hook never publishes"
check_finish
