#!/bin/bash
# EXPERIMENT: Build a monitoring page once, then publish real reports for eight checks.
# EXPECTED: A pressure SMS can link to the latest report without a site rebuild.
# SPDX-FileCopyrightText: 2026 Caspar Water Company
# SPDX-License-Identifier: Apache-2.0
set -euo pipefail
source check.sh

echo "=== Experiment: monitor-report to Sitegen ==="
pond init --birthplace monitor-site
mkdir /tmp/site
cat > /tmp/site/index.md <<'MD'
---
title: Monitoring
layout: page
---

# Monitoring

{{ monitor_status src="/status.json" title="Water" /}}

{{ monitor_status src="/septic.json" title="Septic" /}}

{{ monitor_status src="/station.json" title="Field station" /}}
MD
cat > /tmp/site/site.yaml <<'YAML'
site:
  title: Monitoring
  base_url: "/"
exports: []
routes:
  - { name: home, type: static, slug: "", page: /index.md }
YAML
pond run -d /tmp/site host+sitegen:///site.yaml build /output
check '[ "$(grep -o "data-status-url=" /output/index.html | wc -l)" -eq 3 ]' \
    "all three shortcodes expanded before any reports existed"
for asset in monitor-status.js monitor-status.css; do
    check '[ -s "/output/$asset" ] && [ "$(grep -oF "/$asset" /output/index.html | wc -l)" -eq 1 ]' \
        "one shared $asset for all three reports"
done
check_not_contains /output/index.html "monitoring needs no chart manifest" "chart.js"

for name in water septic station; do
    pond mknod monitor-report "/$name" --config-path "${REPO_ROOT:-/repo}/testsuite/testdata/monitor-cards/$name.yaml"
done

# Move the pressure observations relative to the real evaluator clock instead
# of sleeping between evaluations. Recovery retains the earlier low readings.
duckdb -bail <<SQL
CREATE TEMP TABLE clock AS SELECT make_timestamp($(date +%s)000000) AS t;
COPY (
  SELECT t - i * INTERVAL '1 minute' AS "timestamp",
         IF(i=2, 42, 38)::DOUBLE AS depth,
         IF(i=3, 2.75, 3.25)::DOUBLE AS tank,
         (100-i)::DOUBLE AS chlorine, 'pumping' AS phase,
         0.625::DOUBLE AS score, 7.25::DOUBLE AS ph, 0::DOUBLE AS pump,
         12::DOUBLE AS temperature, IF(i=2, 12.5, NULL)::DOUBLE AS "Vulink1",
         49::DOUBLE AS "Vulink2"
  FROM clock, range(1, 32) AS r(i) ORDER BY 1
) TO '/tmp/sensors.parquet' (FORMAT PARQUET);
CREATE TEMP TABLE alarm AS
  SELECT t - i * INTERVAL '15 seconds' AS "timestamp", 0.30::DOUBLE AS pressure
  FROM clock, range(1, 11) AS r(i);
CREATE TEMP TABLE recovery AS
  SELECT "timestamp" - INTERVAL '5 minutes' AS "timestamp", pressure FROM alarm
  UNION ALL SELECT "timestamp", 1.80::DOUBLE FROM alarm;
COPY (SELECT "timestamp", 1.80::DOUBLE AS pressure FROM alarm)
  TO '/tmp/quiet.parquet' (FORMAT PARQUET);
COPY alarm TO '/tmp/alarm.parquet' (FORMAT PARQUET);
COPY (SELECT "timestamp", 0.35::DOUBLE AS pressure FROM alarm)
  TO '/tmp/still-low.parquet' (FORMAT PARQUET);
COPY (SELECT "timestamp" - INTERVAL '5 minutes' AS "timestamp", pressure FROM alarm)
  TO '/tmp/interrupted.parquet' (FORMAT PARQUET);
COPY recovery TO '/tmp/recovery.parquet' (FORMAT PARQUET);
COPY (SELECT "timestamp" - INTERVAL '10 minutes' AS "timestamp", pressure FROM recovery)
  TO '/tmp/gap.parquet' (FORMAT PARQUET);
SQL
pond copy host+series:///tmp/sensors.parquet /sensors.series
for name in septic station; do
    pond run --read-only "/$name" push
    cp "/tmp/$name/status.json" "/output/$name.json"
done
for snapshot in quiet alarm still-low interrupted recovery gap; do
    # Explicit table cast over a replaceable file, not an append-only series.
    pond copy "host:///tmp/$snapshot.parquet" /pressure.parquet
    pond run --read-only /water push
    cp /tmp/water/status.json "/output/$snapshot.json"
done
# Seed the scheduled snapshot. The browser experiment must replace it before notifying.
cp /output/quiet.json /output/status.json
# A v4 producer from before the additive evidence fields.
jq 'del(.checks[].reason, .checks[].evidence)' /output/alarm.json > /output/legacy.json

pressure() {
    jq -e ".checks[] | select(.id == \"pressure\") | $2" "/output/$1.json"
}
check 'pressure quiet ".state == \"healthy\"" && jq -e ".state == \"alarm\"" /output/quiet.json' \
    "a tank alarm alone must not trigger a pressure notification"
check 'pressure alarm ".state == \"alarm\" and .sample_count == 10 and .average == 0.3"' \
    "ten low readings trigger the pressure alarm"
check 'pressure still-low ".state == \"alarm\" and .average == 0.35"' \
    "a later low reading is part of the same alarm"
check 'pressure interrupted ".state == \"unknown\" and .evidence.freshness.latest.value == 0.3"' \
    "loss of readings after an alarm does not establish recovery"
check 'pressure recovery ".state == \"healthy\" and .average == 1.8 and (.evidence.freshness.points | length) == 20"' \
    "recovery retains the low readings for display only"
check 'pressure gap ".state == \"unknown\" and .sample_count == 0 and .evidence.freshness.latest.value == 1.8"' \
    "an older normal reading cannot establish current pressure"
check_finish
