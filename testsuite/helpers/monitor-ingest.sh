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
