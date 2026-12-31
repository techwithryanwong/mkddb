#!/usr/bin/env bash
# Verify WASM/browser and tiny-footprint builds for the embedded edge package.
set -euo pipefail
cd "$(dirname "$0")/.."
GOOS=js GOARCH=wasm go build ./internal/edge
go build -tags tiny ./internal/edge
deps="$(go list -tags tiny -deps ./internal/edge)"
if echo "$deps" | grep -Eq 'internal/(server|protocol)$'; then
  echo "tiny build unexpectedly depends on server/protocol" >&2
  exit 1
fi
echo "wasm/tiny build checks passed"
