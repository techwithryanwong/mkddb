#!/usr/bin/env bash
# 1M-row cursor constant-RSS measurement helper (task M5-14).
# Builds mkdocd, seeds MKDOC_CONFORMANCE_ROWS rows (default 1,000,000) in
# batches, streams them back through a batched cursor and reports/samples
# mkdocd RSS. Configure the growth bound with MKDOC_CONFORMANCE_MAX_GROWTH_MB.
set -euo pipefail
ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
cd "$ROOT"
export MKDOC_CONFORMANCE=1
export MKDOC_CONFORMANCE_RSS=1
exec go test ./conformance -run '^TestCursor1MConstantRSS$' -count=1 -v -timeout 30m
