#!/bin/bash
# EXPERIMENT: Test CSV querying with csv:// URL scheme
# DESCRIPTION: The provider layer supports csv:// URLs - test if that works for querying
# HYPOTHESIS: Using csv:// prefix instead of file:// should enable CSV querying
#
set -euo pipefail
source check.sh

echo "=== Experiment: CSV URL Scheme ==="
echo ""

pond init --birthplace test-host

cat > /tmp/data.csv << 'EOF'
timestamp,temperature,humidity
2024-01-01T00:00:00Z,20.0,45
2024-01-01T01:00:00Z,25.0,44
2024-01-01T02:00:00Z,30.0,46
EOF

pond mkdir /data

# Copy as raw data (FilePhysicalVersion)
echo "=== Copy as --format=data (raw bytes) ==="
pond copy host:///tmp/data.csv /data/readings.csv
pond describe /data/readings.csv

echo ""
echo "=== Try querying with csv:// URL scheme ==="
# This should use CsvProvider instead of ParquetFormat
pond cat csv:///data/readings.csv --format=table --query "SELECT * FROM source WHERE temperature >= 25" > /tmp/024-csv
cat /tmp/024-csv
check_contains /tmp/024-csv "two matching rows" "Summary: 2 total rows"
check 'grep -Eq "\| 25(\.0)? +\| 44 +\|" /tmp/024-csv' "CSV retains the threshold row"
check 'grep -Eq "\| 30(\.0)? +\| 46 +\|" /tmp/024-csv' "CSV retains the warmer row"

echo ""
echo "=== Try querying with file:// URL scheme ==="
if pond cat file:///data/readings.csv --format=table --query "SELECT * FROM source WHERE temperature >= 25" > /tmp/024-file 2>&1; then
    echo "Expected table display to reject raw file bytes" >&2
    exit 1
fi
check_contains /tmp/024-file "raw file is not a table" "Table display mode only supports"

echo ""
echo "=== Check if we can use table:// scheme ==="
if pond cat table:///data/readings.csv --format=table --query "SELECT * FROM source WHERE temperature >= 25" > /tmp/024-table 2>&1; then
    echo "Expected the Parquet cast to reject CSV bytes" >&2
    exit 1
fi
check_contains /tmp/024-table "table cast requires Parquet" "not a valid Parquet file"

check_finish
