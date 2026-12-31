#!/usr/bin/env bash
# 1M-row cursor constant-RSS measurement helper (task M5-14).
# Builds mkdocumentd, seeds MKDOCUMENT_CONFORMANCE_ROWS rows (default 1,000,000) in
# batches, streams them back through a batched cursor and reports/samples
# mkdocumentd RSS. Configure the growth bound with MKDOCUMENT_CONFORMANCE_MAX_GROWTH_MB.
set -euo pipefail
ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
cd "$ROOT"
export MKDOCUMENT_CONFORMANCE=1
export MKDOCUMENT_CONFORMANCE_RSS=1
exec go test ./conformance -run '^TestCursor1MConstantRSS$' -count=1 -v -timeout 30m
