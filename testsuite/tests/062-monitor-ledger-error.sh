#!/bin/bash
# EXPERIMENT: The configured ledger exists but contains unrelated series data.
# EXPECTED: No replacement ledger or partial observation commit on a read error.
set -eo pipefail
source check.sh
source monitor-ingest.sh

echo "=== Experiment: an unreadable alert history aborts the producer ==="
setup_monitor_ingest
cat > /tmp/monitor.yaml <<'YAML'
pond: water
title: Water status
output_dir: /tmp/public
checks:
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
duckdb -bail <<'SQL'
COPY (SELECT make_timestamp(1699999900000000) AS "timestamp", 42 AS unrelated)
  TO '/tmp/unrelated.parquet' (FORMAT PARQUET);
SQL
pond copy host+series:///tmp/unrelated.parquet /alerts.series
pond fsck > /tmp/root-before
pond tlog show > /tmp/log-before
reading 1699999880 0.25
rc=0
pre-commit-fixture ingest 1700000000000000 > /tmp/failed 2>&1 || rc=$?
cat /tmp/failed
check "[ $rc -eq 1 ]" "ledger read failure returned an error rather than panicking"
check_contains /tmp/failed "the error names the existing ledger" "alert ledger /alerts.series"
pond fsck > /tmp/root-after
pond tlog show > /tmp/log-after
check 'cmp /tmp/root-before /tmp/root-after' "the ledger and observations are unchanged"
check 'cmp /tmp/log-before /tmp/log-after' "nothing reached the commit log"
pond cat /alerts.series --format csv --sql 'SELECT unrelated FROM source' > /tmp/original
check_contains /tmp/original "the prior series remains readable" "42"
check_finish
