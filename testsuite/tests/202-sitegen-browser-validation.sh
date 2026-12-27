#!/bin/bash
# EXPERIMENT: Sitegen browser validation — Puppeteer checks on rendered site
# EXPECTED: All pages load, styles applied, sidebar links work, no JS errors
# REQUIRES: host
#
# This test delegates to testsuite/browser/test.sh which:
#   1. Generates root site via test 201 (Docker)
#   2. Serves at / with Vite, validates with Puppeteer
#   3. Generates subdir site via test 205 (Docker)
#   4. Serves at /myapp/ with Vite, validates with Puppeteer
#
# run-test.sh detects '# REQUIRES: host' and runs this directly (not in Docker).
#
# For manual inspection instead, run:
#   cd testsuite/browser && SITE_ROOT=/tmp/test-output npm run serve
#
# Prerequisites: Node.js >=22, Docker
# First-time:    cd testsuite/browser && npm ci
set -e

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
BROWSER_DIR="$(cd "${SCRIPT_DIR}/../browser" && pwd)"

exec bash "${BROWSER_DIR}/test.sh" "$@"
