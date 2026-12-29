#!/bin/bash
# EXPERIMENT: Verify CSV workflow and --format=table validation
# DESCRIPTION: 
#   1. --format=table on CSV should fail with helpful error
#   2. CSV should be copied as --format=data (default)
#   3. CSV should be queried using csv:// URL scheme
#
set -euo pipefail
source check.sh

echo "=== Experiment: CSV Workflow ==="
echo ""

pond init --birthplace test-host

cat > /tmp/data.csv << 'EOF'
timestamp,temperature,humidity
2024-01-01T00:00:00Z,20.0,45
2024-01-01T01:00:00Z,25.0,44
2024-01-01T02:00:00Z,30.0,46
EOF

pond mkdir /data

#############################
# TEST 1: host+table:// should reject CSV
#############################
echo "=== Test 1: host+table:// should reject CSV ==="
if pond copy "host+table:///tmp/data.csv" /data/bad.csv 2>&1; then
    echo "ERROR: Should have rejected CSV with host+table://"
    exit 1
else
    echo "OK: Correctly rejected CSV with host+table://"
fi

#############################
# TEST 2: Default host:// works for CSV (raw data)
#############################
echo ""
echo "=== Test 2: Copy CSV with host:// (raw data) ==="
pond copy host:///tmp/data.csv /data/readings.csv
pond describe /data/readings.csv
echo "✓ CSV copied as raw data"

#############################
# TEST 3: Query CSV using csv:// URL scheme
#############################
echo ""
echo "=== Test 3: Query CSV with csv:// scheme ==="
echo "--- All rows (with SELECT *) ---"
pond cat csv:///data/readings.csv --format=table --query "SELECT * FROM source" > /tmp/025-all
cat /tmp/025-all
check_contains /tmp/025-all "all three rows returned" "Summary: 3 total rows"

echo ""
echo "--- With SQL filter (temp >= 25) ---"
pond cat csv:///data/readings.csv --format=table --query "SELECT * FROM source WHERE temperature >= 25" > /tmp/025-filter
cat /tmp/025-filter
check_contains /tmp/025-filter "two rows after filtering" "Summary: 2 total rows"

temperatures() {
    awk -F'|' '/^\| *2024-/ {print $3 + 0}' "$1" | sort -n | paste -sd, -
}
all=$(temperatures /tmp/025-all)
filtered=$(temperatures /tmp/025-filter)
check '[[ "$all" == "20,25,30" ]]' "unfiltered temperatures"
check '[[ "$filtered" == "25,30" ]]' "filter includes 25 and excludes 20"
check_finish
