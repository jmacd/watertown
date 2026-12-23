#!/usr/bin/env bash
# Two real pond cat processes, using one pond and its persistent rollup cache.
set -euo pipefail

measure=
if [[ ${1:-} == --benchmark ]]; then
    measure="$(dirname "$(realpath "$0")")/measure-rollup.py"
    unset POND_SPRINTR_BENCH POND_SPRINTR_LOG POND_SPRINTR_WRITER POND_SPRINTR_STACK_DEPTH POND_SPRINTR_PROFILE
    shift
fi
if [[ $# != 1 ]]; then echo "usage: $0 [--benchmark] NEW_DIRECTORY" >&2; exit 2; fi
mkdir -- "$1"
cd -- "$1"
export POND="$PWD/pond"
unset POND_SPRINTR_DIR

pond init --birthplace sprintr-demo
pond mkdir /metrics
cat > reduce.yaml <<'YAML'
in_pattern: series:///metrics/cpu.series
out_pattern: data
time_column: timestamp
resolutions: [1m]
allowed_lateness: 0s
seal_target_bytes: 0
aggregations:
  - type: count
    columns: [value]
YAML
pond mknod temporal-reduce /reduced --config-path "$PWD/reduce.yaml"

query='SELECT COUNT(*) AS buckets, SUM("value.count") AS samples FROM source'
for phase in cold append; do
    case "$phase" in cold) minute=0 ;; append) minute=2 ;; esac
    duckdb -batch -c "COPY (
        SELECT TIMESTAMP '2024-01-01' + i * INTERVAL '1 minute' AS timestamp, i AS value
        FROM range($minute, $minute + 2) t(i) ORDER BY i
    ) TO '$phase.parquet' (FORMAT parquet)"
    pond copy "host+series://$PWD/$phase.parquet" /metrics/cpu.series
    command=(pond cat /reduced/data/res=1m.series --format=csv --sql "$query")
    if [[ -n $measure ]]; then
        python3 "$measure" "$phase" "${command[@]}"
    else
        POND_SPRINTR_DIR="$PWD/$phase" "${command[@]}" | tee "$phase.csv"
    fi
done

if [[ -n $measure ]]; then
    cat > materialize.yaml <<'YAML'
source: series:///metrics/cpu.series
target: /metrics/saved.series
time_column: timestamp
YAML
    pond mknod materialize-series /materialize --config-path "$PWD/materialize.yaml"
    pond run /materialize
    python3 "$measure" unchanged pond run /materialize
    duckdb -batch -c "COPY (
        SELECT TIMESTAMP '2024-01-01 00:04:00' AS timestamp, 4::BIGINT AS value
    ) TO 'tick.parquet' (FORMAT parquet)"
    pond copy "host+series://$PWD/tick.parquet" /metrics/cpu.series
    python3 "$measure" tick pond run /materialize
fi
