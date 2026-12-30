#!/usr/bin/env bash
# OLTP scorecard driver (WP-E / T16b).
#
#   bash bench/oltp/run_oltp.sh --check     # build + environment check only
#   bash bench/oltp/run_oltp.sh --smoke     # small fast verification matrix
#   bash bench/oltp/run_oltp.sh             # full matrix -> bench/baseline/oltp/
#
# The Python orchestrator manages matched MySQL 8.4, PostgreSQL 16+, and mkddb
# containers plus a self-contained Go OLTP driver. Keep scripts/pin_baseline.sh
# as the mandatory three-suite parity gate for every PR.
set -euo pipefail
ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
cd "$ROOT"
exec python3 bench/oltp/run_matrix.py "$@"
