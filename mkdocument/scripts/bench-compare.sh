#!/usr/bin/env bash
# Compare mkdocument benchmark results JSON against a baseline and enforce the
# BENCHMARKS.md §4 regression gate (>5% throughput or >10% p99, p<0.05 across
# 5 runs). Works offline: no network fetch, no benchstat install.
set -euo pipefail

ROOT="$(cd "$(dirname "$0")/.." && pwd)"
cd "$ROOT"

BIN=""
cleanup() {
  if [ -n "$BIN" ] && [ -f "$BIN" ]; then
    rm -f "$BIN"
  fi
}
trap cleanup EXIT

build_compare() {
  if [ -n "$BIN" ]; then
    return 0
  fi
  BIN="$(mktemp "${TMPDIR:-/tmp}/mkdocument-benchcompare.XXXXXX")"
  GOPROXY="${GOPROXY:-off}" go build -o "$BIN" ./bench/results/benchcompare
}

usage() {
  cat <<'EOF'
Usage:
  scripts/bench-compare.sh BASELINE CANDIDATE
  scripts/bench-compare.sh --validate PATH
  scripts/bench-compare.sh --self-test

BASELINE and CANDIDATE may be:
  - a suite results JSON file (generated_at, environment, results)
  - a multi-run wrapper JSON ({"runs":[...]})
  - a directory of per-run *.json files

Exit codes:
  0  no significant regression / schema valid / self-test passed
  1  regression detected
  2  usage, I/O, or schema error
EOF
}

run_compare() {
  build_compare
  "$BIN" "$@"
}

self_test() {
  local fixtures="bench/results/testdata"
  local failed=0

  echo "== schema: committed baselines =="
  run_compare --validate bench/results/doc-baseline.json
  run_compare --validate bench/results/search-baseline.json
  run_compare --validate bench/results/sync-baseline.json
  if [ -f bench/results/ts-baseline.json ]; then
    run_compare --validate bench/results/ts-baseline.json
  fi

  echo "== clean 5-run compare (expect exit 0) =="
  if run_compare "$fixtures/baseline-5.json" "$fixtures/candidate-clean-5.json"; then
    echo "clean compare: exit 0"
  else
    echo "clean compare failed" >&2
    failed=1
  fi

  echo "== throughput regression (expect exit 1) =="
  set +e
  run_compare "$fixtures/baseline-5.json" "$fixtures/candidate-qps-regress-5.json"
  local code=$?
  set -e
  if [ "$code" -eq 1 ]; then
    echo "throughput regression: exit 1"
  else
    echo "throughput regression: got exit $code, want 1" >&2
    failed=1
  fi

  echo "== p99 regression (expect exit 1) =="
  set +e
  run_compare "$fixtures/baseline-5.json" "$fixtures/candidate-p99-regress-5.json"
  code=$?
  set -e
  if [ "$code" -eq 1 ]; then
    echo "p99 regression: exit 1"
  else
    echo "p99 regression: got exit $code, want 1" >&2
    failed=1
  fi

  echo "== invalid schema (expect exit 2) =="
  set +e
  run_compare --validate "$fixtures/invalid-missing-results.json" >/dev/null
  code=$?
  set -e
  if [ "$code" -eq 2 ]; then
    echo "invalid schema: exit 2"
  else
    echo "invalid schema: got exit $code, want 2" >&2
    failed=1
  fi

  if [ "$failed" -ne 0 ]; then
    echo "bench-compare self-test FAILED" >&2
    return 1
  fi
  echo "bench-compare self-test passed"
}

if [ "${1:-}" = "-h" ] || [ "${1:-}" = "--help" ]; then
  usage
  exit 0
fi

if [ "${1:-}" = "--self-test" ]; then
  self_test
  exit $?
fi

if [ "${1:-}" = "--validate" ]; then
  if [ "$#" -ne 2 ]; then
    usage >&2
    exit 2
  fi
  run_compare --validate "$2"
  exit $?
fi

if [ "$#" -ne 2 ]; then
  usage >&2
  exit 2
fi

run_compare "$1" "$2"
