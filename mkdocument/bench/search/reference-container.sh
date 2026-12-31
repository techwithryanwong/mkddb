#!/usr/bin/env bash
# Run M6-09 search + document benchmark gates on the reference container
# (docs/BENCHMARKS.md §1: 1 vCPU / 1 GiB / Linux NVMe).
set -euo pipefail
cd "$(dirname "$0")/../.."
export GOMAXPROCS="${GOMAXPROCS:-1}"
export GOGC="${GOGC:-100}"
export GOMEMLIMIT="${GOMEMLIMIT:-850MiB}"
MKDOCUMENT_REFERENCE_CONTAINER=1 MKDOCUMENT_BENCH_WRITE=1 \
  MKDOCUMENT_BENCH_OUT="${MKDOCUMENT_BENCH_OUT:-bench/results/search-reference.json}" \
  go test ./bench/search -run TestGenerateBaselineResults -count=1 -v
MKDOCUMENT_REFERENCE_CONTAINER=1 MKDOCUMENT_BENCH_WRITE=1 \
  MKDOCUMENT_BENCH_OUT="${MKDOCUMENT_DOC_OUT:-bench/results/doc-reference.json}" \
  go test ./bench/doc -run TestGenerateDocBaselineResults -count=1 -v
