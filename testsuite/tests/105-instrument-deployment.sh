#!/bin/bash
# EXPERIMENT: A probe reports while deployed, on the bench, and after redeployment.
# EXPECTED: Site selection leaves raw observations intact. Existing range
# endpoints are inclusive, even when two inputs share a handoff instant.
# SPDX-FileCopyrightText: 2026 Caspar Water Company
# SPDX-License-Identifier: Apache-2.0
set -euo pipefail
source check.sh

echo "=== Experiment: instrument history and deployment windows ==="
pond init --birthplace test-host
pond mkdir /devices
duckdb -bail <<'SQL'
COPY (
  SELECT ts::TIMESTAMP_MS AS "timestamp", reading FROM (VALUES
    ('2026-01-01 09:59:59.999', 10),
    ('2026-01-01 10:00:00.000', 20),
    ('2026-01-01 10:00:00.001', 900)
  ) AS r(ts, reading) ORDER BY 1
) TO '/tmp/archive.parquet' (FORMAT PARQUET);
COPY (
  SELECT ts::TIMESTAMP_MS AS "timestamp", reading FROM (VALUES
    ('2026-01-01 10:29:59.999', 901),
    ('2026-01-01 10:30:00.000', 30),
    ('2026-01-01 11:00:00.000', 40),
    ('2026-01-01 11:00:00.001', 902)
  ) AS r(ts, reading) ORDER BY 1
) TO '/tmp/active.parquet' (FORMAT PARQUET);
SQL
pond copy host+series:///tmp/archive.parquet /devices/probe-archive.series
pond copy host+series:///tmp/active.parquet /devices/probe-active.series

cat > /tmp/views.yaml <<'YAML'
entries:
  - name: deployed
    factory: timeseries-join
    config:
      inputs:
        - pattern: "series:///devices/probe-*.series"
          scope: Probe
          range: { end: "2026-01-01T10:00:00Z" }
        - pattern: "series:///devices/probe-*.series"
          scope: Probe
          range: { begin: "2026-01-01T10:30:00Z", end: "2026-01-01T11:00:00Z" }
  - name: touching
    factory: timeseries-join
    config:
      inputs:
        - pattern: "series:///devices/probe-active.series"
          scope: Probe
          range: { end: "2026-01-01T10:30:00Z" }
        - pattern: "series:///devices/probe-active.series"
          scope: Probe
          range: { begin: "2026-01-01T10:30:00Z" }
YAML
pond mknod dynamic-dir /combined --config-path /tmp/views.yaml

pond cat /combined/deployed --format csv --sql \
    'SELECT "Probe.reading" AS reading FROM source ORDER BY "timestamp"' > /tmp/deployed
printf '%s\n' reading 10 20 30 40 > /tmp/expected
check 'cmp /tmp/expected /tmp/deployed' "only deployed readings survive across archive and live inputs"

pond cat /combined/deployed --format csv --sql \
    'SELECT "Probe.reading" AS reading FROM source ORDER BY "timestamp" DESC LIMIT 1' > /tmp/latest
check 'grep -qx 40 /tmp/latest' "the latest deployed reading precedes the latest bench reading"

pond cat /combined/touching --format csv --sql \
    'SELECT COUNT(*) AS copies FROM source WHERE "Probe.reading" = 30' > /tmp/handoff
check 'grep -qx 2 /tmp/handoff' "legacy end and begin both include the handoff instant"

pond cat 'series:///devices/probe-*.series' --format csv --sql \
    'SELECT reading FROM source ORDER BY "timestamp"' > /tmp/raw
printf '%s\n' reading 10 20 900 901 30 40 902 > /tmp/expected-raw
check 'cmp /tmp/expected-raw /tmp/raw' "raw history still includes all three bench readings"
check_finish
