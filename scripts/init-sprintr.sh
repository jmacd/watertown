#!/usr/bin/env bash
set -euo pipefail

cd "$(dirname "$0")/.."
if [[ $(git submodule status -- sprintr) == +* ]]; then
    echo "sprintr is on a different revision; leaving the active checkout untouched" >&2
    exit 1
fi
git submodule update --init -- sprintr
# sprintr's tools/watertown is a separate example input. Do not recurse into it.
git -C sprintr submodule update --init --depth 1 -- tools/otel-arrow
