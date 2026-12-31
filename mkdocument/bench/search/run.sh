#!/usr/bin/env bash
# Run the M6-09 search benchmark suite. From mkdocument/: ./bench/search/run.sh [--baseline]
set -euo pipefail
cd "$(dirname "$0")/../.."
if [[ "${1:-}" == "--baseline" ]]; then
  MKDOCUMENT_BENCH_WRITE=1 go test ./bench/search -run TestGenerateBaselineResults -v -count=1
else
  go test ./bench/search -run TestSearchAcceptanceSuite -v -count=1
  go test ./bench/search -bench . -benchmem -benchtime=1s -run '^$'
fi
