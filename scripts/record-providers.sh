#!/usr/bin/env bash
# Two input providers, a composite catalog table, and two uses of that table.
set -euo pipefail

if [[ $# != 1 ]]; then echo "usage: $0 NEW_DIRECTORY" >&2; exit 2; fi
mkdir -- "$1"
cd -- "$1"
mkdir inputs
printf 'station,sample,temperature\neast,1,12\neast,2,14\n' >inputs/east.csv
printf 'station,sample,temperature\nwest,1,17\nwest,2,18\n' >inputs/west.csv

POND_SPRINTR_DIR="$PWD/trace" pond cat -d "$PWD/inputs" 'host+csv:///*.csv' --format=csv \
    --sql "SELECT a.sample, a.temperature AS east, b.temperature AS west
           FROM source a JOIN source b ON a.sample = b.sample
           WHERE a.station = 'east' AND b.station = 'west' ORDER BY a.sample" \
    | tee result.csv
