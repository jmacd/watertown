#!/bin/bash
# SPDX-FileCopyrightText: 2026 Caspar Water Company
# SPDX-License-Identifier: Apache-2.0

# Print a unique, private directory. Keep recordings out of the test's
# /output, which is reused by other tests and sometimes served by Vite.
recording_directory() {
    local label="${1%.sh}" parent
    parent="${TESTSUITE_SPRINTR_ROOT:-$(dirname "${BASH_SOURCE[0]}")/../target/testsuite-sprintr}"
    label="${label//[^a-zA-Z0-9_-]/_}"
    mkdir -p "$parent" || return 1
    parent=$(cd "$parent" && pwd -P) || return 1
    mktemp -d "${parent}/${label}-$(date -u +%Y%m%dT%H%M%SZ).XXXXXX"
}

record_test() {
    local directory
    unset POND_SPRINTR_DIR POND_SPRINTR_ROOT
    if directory=$(recording_directory "$1"); then
        export POND_SPRINTR_ROOT="$directory"
        echo "Sprintr: $directory"
    else
        echo "WARNING: cannot create a Sprintr directory for $1" >&2
    fi
}
