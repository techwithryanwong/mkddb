#!/usr/bin/env bash
# Reproducible REALHEAVYWRITETEST matrix runner (plan §6).
#
# Runs fresh mkddb data directories per cell with host-enforced limits recorded
# in the report metadata; for authoritative 1-vCPU/1-GiB results run the same
# commands inside a container started with:
#   docker run --cpus=1 --memory=1g --memory-swap=1g ...
# MySQL cells run against a disposable MySQL 8.4.13 target (set MYSQL_HOST /
# MYSQL_PORT / MYSQL_USER / MYSQL_PASSWORD) or are skipped when unreachable.
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
WORKSPACE="$(cd "$ROOT/../.." && pwd)"
MD="${MD:-$WORKSPACE/REALHEAVYWRITETEST.md}"
OUT="${OUT:-$ROOT/bench/heavywrite_results}"
SCALES="${SCALES:-0.01 0.10 1.0}"
VARIANTS="${VARIANTS:-declared optimized}"
REPETITIONS="${REPETITIONS:-1}"
WORKLOADS="${WORKLOADS:-read write}"
MATRIX_CPUS="${MATRIX_CPUS:-1}"
MATRIX_MEM="${MATRIX_MEM:-1g}"
MKDD_DB="${MKDD_DB:-social_heavy_bench}"
MYSQL_HOST="${MYSQL_HOST:-127.0.0.1}"
MYSQL_PORT="${MYSQL_PORT:-33062}"
MYSQL_USER="${MYSQL_USER:-root}"
MYSQL_PASSWORD="${MYSQL_PASSWORD:-mkddb}"
RUN_MYSQL="${RUN_MYSQL:-0}"

mkdir -p "$OUT"
TMP="$(mktemp -d)"
SERVER_PID=""
cleanup() {
  if [[ -n "$SERVER_PID" ]] && kill -0 "$SERVER_PID" 2>/dev/null; then
    kill "$SERVER_PID" 2>/dev/null || true
    wait "$SERVER_PID" 2>/dev/null || true
  fi
  rm -rf "$TMP"
}
trap cleanup EXIT

cd "$ROOT"
go build -o "$TMP/mkddb" ./cmd/mkddb
go build -o "$TMP/heavywrite" ./cmd/heavywrite
MKDD="$TMP/mkddb"
HW="$TMP/heavywrite"

start_mkddb() {
  local dir="$1" port="$2" log="$3"
  GOMAXPROCS=1 GOMEMLIMIT=650MiB GOGC=50 "$MKDD" --db "$dir" serve --engine mysql --listen "127.0.0.1:$port" >"$log" 2>&1 &
  SERVER_PID=$!
  for _ in $(seq 1 100); do
    if (echo >"/dev/tcp/127.0.0.1/$port") >/dev/null 2>&1; then
      return 0
    fi
    sleep 0.05
  done
  echo "mkddb server failed to start on $port (see $log)" >&2
  return 1
}

stop_mkddb() {
  if [[ -n "$SERVER_PID" ]] && kill -0 "$SERVER_PID" 2>/dev/null; then
    kill "$SERVER_PID" 2>/dev/null || true
    wait "$SERVER_PID" 2>/dev/null || true
  fi
  SERVER_PID=""
}

write_cell_env() {
  local file="$1" label="$2" scale="$3" variant="$4" workload="$5" engine="$6"
  cat >"$file" <<EOF
{
  "label": "$label",
  "engine": "$engine",
  "seed_scale": $scale,
  "width_variant": "$variant",
  "workload": "$workload",
  "cpus": "$MATRIX_CPUS",
  "memory": "$MATRIX_MEM",
  "GOMAXPROCS": "1",
  "GOMEMLIMIT": "650MiB",
  "GOGC": "50",
  "md": "$MD"
}
EOF
}

optimize_all_tables() {
  local dir="$1" log="$2"
  local tables
  tables="$(grep -oE '^CREATE TABLE [a-z_]+' "$MD" | awk '{print $3}')"
  for t in $tables; do
    "$MKDD" --db "$dir" optimize --table "$t" --apply --json >>"$log" 2>&1 || true
  done
}

run_mkddb_cell() {
  local scale="$1" variant="$2" workload="$3" port="$4"
  local slug="mkddb_s${scale}_${variant}_${workload}"
  local cell="$TMP/$slug"
  mkdir -p "$cell"
  local dir="$cell/db" log="$cell/server.log"
  mkdir -p "$dir"
  start_mkddb "$dir" "$port" "$log"
  write_cell_env "$cell/env.json" "$slug" "$scale" "$variant" "$workload" "mkddb"
  local seed_args=(-md "$MD" -addr "127.0.0.1:$port" -user root -db "$MKDD_DB" -fresh -seed-scale "$scale")
  if [[ "$variant" == "optimized" ]]; then
    "$HW" "${seed_args[@]}" -seed-only -json-out "$cell/seed.json" >>"$cell/run.log" 2>&1
    optimize_all_tables "$dir" "$cell/optimize.log"
    local query_args=(-md "$MD" -addr "127.0.0.1:$port" -user root -db "$MKDD_DB")
  else
    local query_args=("${seed_args[@]}")
  fi
  local reps=1
  if [[ "$workload" == "read" ]]; then reps="$REPETITIONS"; fi
  "$HW" "${query_args[@]}" -label "$slug" -workload "$workload" -reps "$reps" -explain -json-out "$OUT/$slug.json" >>"$cell/run.log" 2>&1 || true
  cp "$cell/env.json" "$OUT/${slug}.env.json" 2>/dev/null || true
  cp "$cell/optimize.log" "$OUT/${slug}.optimize.log" 2>/dev/null || true
  stop_mkddb
}

run_mysql_cell() {
  local scale="$1" workload="$2"
  if [[ "$RUN_MYSQL" != "1" ]]; then
    return 0
  fi
  local slug="mysql_s${scale}_${workload}"
  local cell="$TMP/$slug"
  mkdir -p "$cell"
  write_cell_env "$cell/env.json" "$slug" "$scale" "declared" "$workload" "mysql"
  local reps=1
  if [[ "$workload" == "read" ]]; then reps="$REPETITIONS"; fi
  "$HW" -md "$MD" -addr "$MYSQL_HOST:$MYSQL_PORT" -user "$MYSQL_USER" -password "$MYSQL_PASSWORD" \
    -db "$MKDD_DB" -fresh -seed-scale "$scale" -label "$slug" -workload "$workload" -reps "$reps" \
    -explain -json-out "$OUT/$slug.json" >>"$cell/run.log" 2>&1 || true
  cp "$cell/env.json" "$OUT/${slug}.env.json" 2>/dev/null || true
}

PORT=33171
for scale in $SCALES; do
  for variant in $VARIANTS; do
    for workload in $WORKLOADS; do
      echo "== mkddb scale=$scale variant=$variant workload=$workload =="
      run_mkddb_cell "$scale" "$variant" "$workload" "$PORT"
      PORT=$((PORT + 1))
    done
  done
  for workload in $WORKLOADS; do
    echo "== mysql scale=$scale workload=$workload =="
    run_mysql_cell "$scale" "$workload"
  done
done

echo "Results written to $OUT"
