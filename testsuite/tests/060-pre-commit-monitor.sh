#!/bin/bash
# EXPERIMENT: Evaluate a real logfile-ingest append before commit and again
# in a fresh reader at exactly the same time, directly and through SQL.
# EXPECTED: Decisions and evidence agree. The evaluator publishes nothing.
set -eo pipefail
source check.sh

echo "=== Experiment: pre-commit monitor over OTLP and a derived series ==="
pond init --birthplace test-host
pond mkdir /ingest
mkdir -p /tmp/station /tmp/public
cat > /tmp/collect.yaml <<'YAML'
archived_pattern: /tmp/station/water-*.json
active_pattern: /tmp/station/water.json
pond_path: /ingest
timestamp_field: timeUnixNano
timestamp_unit: nanoseconds
YAML
pond mknod logfile-ingest /collect --config-path /tmp/collect.yaml

cat > /tmp/ratio.yaml <<'YAML'
patterns:
  readings: "oteljson:///ingest/water*.json"
query: >-
  SELECT "timestamp", system_pressure_value / 0.5 AS pressure_ratio FROM readings
YAML
pond mknod sql-derived-series /ratio --config-path /tmp/ratio.yaml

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
  - id: ratio
    label: Pressure ratio
    description: Pressure as a multiple of the lower limit.
    href: /pressure
    type: average-range
    source: "series:///ratio"
    value_column: pressure_ratio
    lower_bound: 1
    upper_bound: 4.4
    window: 5m
YAML
pre-commit-fixture monitor-config /tmp/monitor.yaml

reading() {
    jq -nc --arg ns "${1}000000000" --argjson value "$2" '
      {resourceMetrics:[{scopeMetrics:[{metrics:[
        {name:"system_pressure_value",gauge:{dataPoints:[{timeUnixNano:$ns,asDouble:$value}]}}
      ]}]}]}' >> /tmp/station/water.json
}

tick() {
    local label=$1 micros="${2}000000"
    pre-commit-fixture ingest "$micros" > "/tmp/$label.pending"
    pre-commit-fixture snapshot "$micros" > "/tmp/$label.snapshot"
    jq -sr --arg tick "$label" '
      "Monitor evaluation (\($tick)): \(.[0].evaluation_us) us under writer lock, \(.[1].evaluation_us) us after reopen."
    ' "/tmp/$label.pending" "/tmp/$label.snapshot"
}

same_report() {
    # A no-op has a candidate sequence in the writer but no new durable one.
    jq -se --argjson changed "$2" '
        length == 2 and .[0].committed == $changed and
        (if $changed then .[0].report == .[1].report
         else (.[0].report | del(.transaction_sequence)) == (.[1].report | del(.transaction_sequence))
         end)
    ' "/tmp/$1.pending" "/tmp/$1.snapshot"
}

decisions() {
    jq -e --arg state "$2" --argjson count "$3" --argjson averages "$4" '
        [.report.checks[].id] == ["pressure","ratio"] and
        all(.report.checks[]; .state == $state and .sample_count == $count) and
        [.report.checks[].average] == $averages
    ' "/tmp/$1.pending"
}

reading 1699999880 0.25
tick low 1700000000
check 'same_report low true' "initial write and reader agree, including sequence and evidence"
check 'decisions low alarm 1 "[0.25,0.5]"' "both inputs see the first low reading before commit"

reading 1699999940 1.75
tick recovered 1700000000
check 'same_report recovered true' "append and reader agree at the original evaluation time"
check 'decisions recovered healthy 2 "[1,2]"' \
    "both decisions include committed history and the pending recovery"

pond tlog show > /tmp/before-idle
tick quiet 1700000000
check 'same_report quiet false' "unchanged ingest evaluates without a new commit"
check 'decisions quiet healthy 2 "[1,2]"' "reopening on a quiet tick preserves both means"
tick gap 1700000300
check 'same_report gap false' "aging the readings changes the decision without writing a report"
check 'decisions gap unknown 0 "[null,null]"' "both five-minute windows are empty"
check 'jq -e "[.report.checks[].evidence.freshness.latest.value] == [1.75,3.5]" /tmp/gap.pending' \
    "out-of-window readings remain evidence but do not enter the mean"
pond tlog show > /tmp/after-idle
pond cat /ingest/water.json > /tmp/ingested
check 'cmp /tmp/before-idle /tmp/after-idle' "neither idle evaluation added a log entry"
check 'cmp /tmp/station/water.json /tmp/ingested' "the original OTLP bytes survived both appends"
check '[ ! -e /tmp/public/status.json ]' "evaluation left publication to the post-commit path"
check_finish
