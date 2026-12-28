#!/bin/bash
# Fixed-clock OTLP input for the pre-commit monitor experiments.
setup_monitor_ingest() {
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
}

reading() {
    jq -nc --arg ns "${1}000000000" --argjson value "$2" '
      {resourceMetrics:[{scopeMetrics:[{metrics:[
        {name:"system_pressure_value",gauge:{dataPoints:[{timeUnixNano:$ns,asDouble:$value}]}}
      ]}]}]}' >> /tmp/station/water.json
}

setup_alerts() {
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
}
