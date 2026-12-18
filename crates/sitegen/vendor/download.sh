#!/bin/bash
# Download and bundle JavaScript vendor dependencies for offline use.
#
# Run this once (requires network) to populate vendor/dist/.
# After that, sitegen generates sites that work fully offline
# with no CDN dependency.
#
# If brotli and gzip are available, pre-compressed (.br, .gz) variants
# are created alongside the originals for production serving.
#
# Prerequisites: Node.js >= 22.12, npm
# Optional: brotli (for .br pre-compression), gzip (for .gz)
#
# Usage:
#   cd crates/sitegen/vendor && bash download.sh
#
set -e

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
DIST_DIR="${SCRIPT_DIR}/dist"
WORK_DIR="${SCRIPT_DIR}/.work"

echo "=== Downloading vendor dependencies ==="

rm -rf "${WORK_DIR}"
mkdir -p "${WORK_DIR}" "${DIST_DIR}"

cp "${SCRIPT_DIR}/package.json" "${SCRIPT_DIR}/package-lock.json" "${WORK_DIR}/"
cd "${WORK_DIR}"
echo "Installing packages..."
npm ci --ignore-scripts --include=optional --no-audit --no-fund

# -- DuckDB-WASM: copy dist files directly --
echo "Copying DuckDB-WASM files..."
cp node_modules/@duckdb/duckdb-wasm/dist/duckdb-eh.wasm "${DIST_DIR}/"
cp node_modules/@duckdb/duckdb-wasm/dist/duckdb-browser-eh.worker.js "${DIST_DIR}/"

# Bundle the DuckDB ESM wrapper (tree-shakes away Node.js code)
cat > _duckdb.mjs << 'EOF'
export * from "@duckdb/duckdb-wasm";
EOF
node_modules/.bin/esbuild _duckdb.mjs --bundle --format=esm --outfile="${DIST_DIR}/duckdb-browser.mjs" --minify 2>&1

# -- Vega / Vega-Lite / Vega-Embed: the single charting bundle --
# vega-embed pulls in vega + vega-lite. Every chart asset (explorer, chart
# pages, overlay analysis) renders through this bundle; the assets lazy-import
# it so it never affects initial page load. This is the all-in Vega-Lite
# charting path (Observable Plot and D3 were dropped).
echo "Bundling Vega-Lite (vega-embed)..."
cat > _vega.mjs << 'EOF'
export { default as vegaEmbed } from "vega-embed";
EOF
node_modules/.bin/esbuild _vega.mjs --bundle --format=esm --outfile="${DIST_DIR}/vega-bundle.mjs" --minify 2>&1

# -- Cleanup work directory --
cd "${SCRIPT_DIR}"
rm -rf "${WORK_DIR}"

# -- Pre-compress for production serving --
# Brotli and gzip pre-compressed files let Caddy/nginx serve compressed
# responses without on-the-fly compression overhead. These are optional;
# the site works without them, just with larger transfers.

HAS_BROTLI=false
HAS_GZIP=false
if command -v brotli >/dev/null 2>&1; then
    HAS_BROTLI=true
fi
if command -v gzip >/dev/null 2>&1; then
    HAS_GZIP=true
fi

if [ "$HAS_BROTLI" = true ] || [ "$HAS_GZIP" = true ]; then
    echo "Pre-compressing vendor files..."
    for f in "${DIST_DIR}"/*.mjs "${DIST_DIR}"/*.js "${DIST_DIR}"/*.wasm; do
        [ -f "$f" ] || continue
        if [ "$HAS_BROTLI" = true ]; then
            brotli -f -k -q 11 "$f"
        fi
        if [ "$HAS_GZIP" = true ]; then
            gzip -f -k -9 "$f"
        fi
    done
else
    echo "Note: brotli/gzip not found; skipping pre-compression."
    echo "  Install brotli for smaller production downloads."
fi

echo ""
echo "=== Vendor files ready ==="
ls -lh "${DIST_DIR}/"
echo ""
echo "Total:"
du -sh "${DIST_DIR}"
