#!/bin/bash
# EXPERIMENT: Query CSV with SQL
# DESCRIPTION: Test using --sql flag with pond cat
# EXPECTED: SQL query filters and transforms data correctly
#
set -euo pipefail
source check.sh

echo "=== Experiment: Cat with SQL ==="

pond init --birthplace test-host

# Create test data
cat > /tmp/data.csv << 'EOF'
timestamp,temperature,humidity
2024-01-01T00:00:00Z,22.5,45
2024-01-01T01:00:00Z,23.1,44
2024-01-01T02:00:00Z,22.8,46
2024-01-01T03:00:00Z,24.0,43
2024-01-01T04:00:00Z,21.5,48
EOF

pond mkdir /sensors
pond copy host:///tmp/data.csv /sensors/readings.csv
echo "✓ setup complete"

# Query: Filter rows
echo ""
echo "=== Query: WHERE temperature > 23 ==="
pond cat 'csv:///sensors/readings.csv' --format=table --query "SELECT * FROM source WHERE temperature > 23" > /tmp/020-filter
cat /tmp/020-filter
check_contains /tmp/020-filter "two matching readings" "Summary: 2 total rows"
check 'grep -Eq "01:00:00.*\| 23\.1 +\| 44 +\|" /tmp/020-filter' "first matching reading"
check 'grep -Eq "03:00:00.*\| 24(\.0)? +\| 43 +\|" /tmp/020-filter' "second matching reading"

# Query: Aggregate
echo ""
echo "=== Query: AVG temperature ==="
pond cat 'csv:///sensors/readings.csv' --format=table --query "SELECT AVG(temperature) as avg_temp, AVG(humidity) as avg_humidity FROM source" > /tmp/020-avg
cat /tmp/020-avg
check_contains /tmp/020-avg "one aggregate row" "Summary: 1 total rows"
averages=$(awk -F'|' '/^\| *[0-9]/ {printf "%.2f %.2f\n", $2, $3}' /tmp/020-avg)
check '[[ "$averages" == "22.78 45.20" ]]' "average temperature and humidity"

# Query: Transform
echo ""
echo "=== Query: Temperature in Fahrenheit ==="
pond cat 'csv:///sensors/readings.csv' --format=table --query "SELECT timestamp, temperature * 9/5 + 32 as temp_f FROM source" > /tmp/020-transform
cat /tmp/020-transform
check_contains /tmp/020-transform "all five readings converted" "Summary: 5 total rows"
# Compare by timestamp, rounding only the displayed floating-point values.
awk -F'|' '/^\| *2024-/ {gsub(/ /, "", $2); printf "%s %.2f\n", substr($2,1,19), $3}' \
    /tmp/020-transform | sort > /tmp/020-actual
diff -u /tmp/020-actual - <<'EOF'
2024-01-01T00:00:00 72.50
2024-01-01T01:00:00 73.58
2024-01-01T02:00:00 73.04
2024-01-01T03:00:00 75.20
2024-01-01T04:00:00 70.70
EOF

check_finish
