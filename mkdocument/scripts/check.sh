#!/usr/bin/env bash
# CI-equivalent local checks for the mkdocument Go module (run from anywhere).
set -euo pipefail
cd "$(dirname "$0")/.."

bench=0
for arg in "$@"; do
  case "$arg" in
    --bench) bench=1 ;;
    -h|--help)
      echo "Usage: scripts/check.sh [--bench]"
      echo "  --bench  also run the local benchmark regression-gate fixture tests"
      exit 0
      ;;
    *)
      echo "unknown argument: $arg" >&2
      echo "Usage: scripts/check.sh [--bench]" >&2
      exit 2
      ;;
  esac
done

unformatted="$(gofmt -l ./cmd ./internal)"
if [ -n "$unformatted" ]; then
  echo "gofmt needed for:"
  echo "$unformatted"
  exit 1
fi
go vet ./...
go build ./...
go test ./... -race -count=1
if [ "$bench" -eq 1 ]; then
  go test ./bench/results -count=1
  ./scripts/bench-compare.sh --self-test
fi
echo "mkdocument checks passed"
