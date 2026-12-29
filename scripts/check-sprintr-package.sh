#!/bin/sh
# SPDX-FileCopyrightText: 2026 Caspar Water Company
# SPDX-License-Identifier: Apache-2.0

# Run only inside the disposable Bookworm image/package verification containers.
set -eu
export POND_INSTANCE=package-check RUST_LOG=warn
work=$(mktemp -d)
export POND="$work/pond"
spool="/var/log/watertown-sprintr/$POND_INSTANCE"
pond init --birthplace package-check
baseline=$(pond maintain --dry-run)
test ! -e "$spool"

umask 077
mkdir -p "$spool"
pond list / >/dev/null
recorded=$(pond maintain --dry-run)
test "$baseline" = "$recorded"
set -- "$spool"/*
test "$#" = 1
grep -q '"complete":true' "$1/manifest.json"
grep -q '"command":"maintain"' "$1/manifest.json"
grep -q '"argv":\["[^"]*pond","maintain","--dry-run"\]' "$1/manifest.json"
grep -q '"command_outcome":"success"' "$1/manifest.json"
for table in logs log_attrs resource_attrs scope_attrs; do
    test -n "$(find "$1/capture/$table" -name '*.parquet' -size +0c -print -quit)"
done

if pond run /absent-factory; then
    echo "expected the absent factory to fail" >&2
    exit 1
fi
set -- "$spool"/*
test "$#" = 2
grep -q '"command_outcome":"error"' "$spool"/*/manifest.json
POND_SPRINTR_DIR="$work/manual" POND_SPRINTR_WRITER=legible pond maintain --dry-run >/dev/null
test -s "$work/manual/sprintr.jsonl"
test ! -e "$work/manual/INCOMPLETE"
set -- "$spool"/*
test "$#" = 2

# A broken recorder must not change a successful command's output or status.
partial=$(POND_SPRINTR_DIR="$work/partial" POND_SPRINTR_STACK_DEPTH=invalid pond maintain --dry-run)
test "$baseline" = "$partial"
grep -q '"complete":false' "$work/partial/INCOMPLETE"
