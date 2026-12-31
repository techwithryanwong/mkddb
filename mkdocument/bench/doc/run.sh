#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/../.."
if [[ "${1:-}" == "--baseline" ]]; then
  MKDOCUMENT_BENCH_WRITE=1 go test ./bench/doc -run TestGenerateDocBaselineResults -v -count=1
else
  go test ./bench/doc -run TestDocWorkloadsAcceptance -v -count=1
  go test ./bench/doc -bench . -benchmem -benchtime=1s -run '^$'
fi
