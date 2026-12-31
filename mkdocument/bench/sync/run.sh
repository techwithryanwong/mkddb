#!/usr/bin/env bash
# Run the M11-12 sync benchmark suite. From mkdocument/: ./bench/sync/run.sh [--baseline]
set -euo pipefail
cd "$(dirname "$0")/../.."
if [[ "${1:-}" == "--baseline" ]]; then
  MKDOCUMENT_BENCH_WRITE=1 go test ./bench/sync -run TestGenerateSyncBaselineResults -v -count=1
else
  go test ./bench/sync -run TestSyncAcceptanceSuite -v -count=1
  go test ./bench/sync -bench . -benchmem -benchtime=1s -run '^$'
fi
