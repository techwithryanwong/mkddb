#!/usr/bin/env bash
# Reproducible REALECOM harness. See bench/realecom/README.md.
#
# Required inputs (all have defaults):
#   TIER=smoke|mid|reference
#   OUT_DIR=bench/realecom/results
#   SEED_DIR=/tmp/realecom-seed-$TIER
#   MYSQL_ADDR=127.0.0.1:33062 MYSQL_USER=root MYSQL_PASSWORD=mkddb MYSQL_DB=realecom_bench
#   MKDD_ADDR=127.0.0.1:33071 MKDD_DB=realecom_bench
#   MKDD_DB_DIR=/tmp/realecom-mkddb-data
#   MANAGE_ENGINES=1 starts a local mkddb wire server with --query-cache 0.
#   CLIENT_CONCURRENCY=1,4,16,64 TRIALS=3
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
cd "$ROOT"

TIER="${TIER:-smoke}"
OUT_DIR="${OUT_DIR:-$ROOT/bench/realecom/results}"
SEED_DIR="${SEED_DIR:-/tmp/realecom-seed-$TIER}"
MYSQL_ADDR="${MYSQL_ADDR:-127.0.0.1:33062}"
MYSQL_USER="${MYSQL_USER:-root}"
MYSQL_PASSWORD="${MYSQL_PASSWORD:-mkddb}"
MYSQL_DB="${MYSQL_DB:-realecom_bench}"
MKDD_ADDR="${MKDD_ADDR:-127.0.0.1:33071}"
MKDD_DB="${MKDD_DB:-realecom_bench}"
MKDD_DB_DIR="${MKDD_DB_DIR:-/tmp/realecom-mkddb-data}"
MANAGE_ENGINES="${MANAGE_ENGINES:-1}"
CLIENT_CONCURRENCY="${CLIENT_CONCURRENCY:-1,4,16,64}"
TRIALS="${TRIALS:-3}"
WARMUP="${WARMUP:-1}"
SEED_MANIFEST="${SEED_MANIFEST:-$ROOT/bench/realecom/manifest.json}"
COLD_PASS="${COLD_PASS:-1}"
SHUFFLED_READS="${SHUFFLED_READS:-1}"
PROFILE_RUN="${PROFILE_RUN:-1}"

export MKDD_DB_DIR="${MKDD_DB_DIR}"
[ -n "${MYSQL_DATA_DIR:-}" ] && export MYSQL_DATA_DIR
export WIDTH_MODE="${WIDTH_MODE:-declared}"
mkdir -p "$OUT_DIR" "$SEED_DIR"
BIN="$OUT_DIR/realecomscale"
go build -o "$BIN" ./cmd/realecomscale
go build -o "$OUT_DIR/mkddb" ./cmd/mkddb

ANALYZE_LIST="categories,customers,addresses,products,product_variants,warehouses,inventory,inventory_movements,carts,cart_items,coupons,orders,order_items,order_status_history,payments,shipments,returns,return_items,reviews,daily_sales"

run_sql() { # addr user pass db sql
  MYSQL_PWD="$3" mysql -h"$(echo "$1" | cut -d: -f1)" -P"$(echo "$1" | cut -d: -f2)" -u"$2" "$4" -e "$5"
}
mysql_ready() {
  for _ in $(seq 1 90); do
    run_sql "$MYSQL_ADDR" "$MYSQL_USER" "$MYSQL_PASSWORD" "" "SELECT 1" >/dev/null 2>&1 && return 0
    sleep 1
  done
  echo "MySQL oracle at $MYSQL_ADDR is not ready" >&2
  return 1
}
mkddb_start() {
  rm -rf "$MKDD_DB_DIR"; mkdir -p "$MKDD_DB_DIR"
  ( "$OUT_DIR/mkddb" --db "$MKDD_DB_DIR" serve --listen "$MKDD_ADDR" --query-cache 0 --backfill-row off >"$OUT_DIR/mkddb-server.log" 2>&1 & echo $! >"$OUT_DIR/mkddb.pid" )
  for _ in $(seq 1 60); do
    (echo >/dev/tcp/"$(echo "$MKDD_ADDR" | cut -d: -f1)"/"$(echo "$MKDD_ADDR" | cut -d: -f2)") >/dev/null 2>&1 && return 0
    sleep 0.5
  done
  echo "mkddb did not start at $MKDD_ADDR" >&2; return 1
}
mkddb_stop() {
  if [ -f "$OUT_DIR/mkddb.pid" ]; then kill "$(cat "$OUT_DIR/mkddb.pid")" 2>/dev/null || true; rm -f "$OUT_DIR/mkddb.pid"; fi
}

if [ "$MANAGE_ENGINES" = "1" ]; then
  trap mkddb_stop EXIT
  mkddb_start
fi
mysql_ready

"$BIN" extract -md "$ROOT/REALECOMTEST.md" -out "$OUT_DIR/manifest.json"
"$BIN" gen-seed -md "$ROOT/REALECOMTEST.md" -tier "$TIER" -out "$SEED_DIR"

load_both() {
  run_sql "$MYSQL_ADDR" "$MYSQL_USER" "$MYSQL_PASSWORD" "" "DROP DATABASE IF EXISTS $MYSQL_DB; CREATE DATABASE $MYSQL_DB" >/dev/null 2>&1
  "$BIN" load -manifest "$OUT_DIR/manifest.json" -seed-dir "$SEED_DIR" \
    -addr "$MYSQL_ADDR" -user "$MYSQL_USER" -password "$MYSQL_PASSWORD" -db "$MYSQL_DB" -fresh -batch 200
  "$BIN" load -manifest "$OUT_DIR/manifest.json" -seed-dir "$SEED_DIR" \
    -addr "$MKDD_ADDR" -user root -password '' -db "$MKDD_DB" -fresh -batch 100
  run_sql "$MYSQL_ADDR" "$MYSQL_USER" "$MYSQL_PASSWORD" "$MYSQL_DB" "ANALYZE TABLE $ANALYZE_LIST" >/dev/null 2>&1 || true
  run_sql "$MKDD_ADDR" root "" "$MKDD_DB" "ANALYZE TABLE $ANALYZE_LIST" >/dev/null 2>&1 || true
}

read_matrix() {
  local clients="$1"
  local mysql_out="$OUT_DIR/mysql-read-c${clients}.json"
  local mkddb_out="$OUT_DIR/mkddb-read-c${clients}.json"
  "$BIN" run -manifest "$OUT_DIR/manifest.json" -addr "$MYSQL_ADDR" -user "$MYSQL_USER" \
    -password "$MYSQL_PASSWORD" -db "$MYSQL_DB" -workload read -clients "$clients" \
    -trials "$TRIALS" -explain -out "$mysql_out" -label "mysql-read-c${clients}"
  "$BIN" run -manifest "$OUT_DIR/manifest.json" -addr "$MKDD_ADDR" -user root -password '' \
    -db "$MKDD_DB" -workload read -clients "$clients" -trials "$TRIALS" -explain \
    -baseline "$mysql_out" -out "$mkddb_out" -label "mkddb-read-c${clients}"
}

load_both
# Cold pass: stop both servers (if managed), evict data-file page cache, start
# again, then a single measured pass; followed by a separate warm repeated pass.
if [ "$COLD_PASS" = "1" ]; then
  if [ -n "${COLD_STOP_MYSQL:-}" ]; then bash -c "$COLD_STOP_MYSQL" >/dev/null 2>&1 || true; fi
  if [ -n "${COLD_STOP_MKDD:-}" ]; then bash -c "$COLD_STOP_MKDD" >/dev/null 2>&1 || true; fi
  if [ "$MANAGE_ENGINES" = "1" ]; then mkddb_stop; fi
  python3 bench/realecom/drop_cache.py "$MKDD_DB_DIR" ${MYSQL_DATA_DIR:-} >/dev/null 2>&1 || true
  if [ -n "${COLD_START_MYSQL:-}" ]; then bash -c "$COLD_START_MYSQL" >/dev/null 2>&1 || true; mysql_ready; fi
  if [ -n "${COLD_START_MKDD:-}" ]; then
    bash -c "$COLD_START_MKDD" >/dev/null 2>&1 || true
    for _ in $(seq 1 90); do (echo >/dev/tcp/"$(echo "$MKDD_ADDR" | cut -d: -f1)"/"$(echo "$MKDD_ADDR" | cut -d: -f2)") >/dev/null 2>&1 && break; sleep 0.5; done
  elif [ "$MANAGE_ENGINES" = "1" ]; then mkddb_start; fi
  "$BIN" run -manifest "$OUT_DIR/manifest.json" -addr "$MYSQL_ADDR" -user "$MYSQL_USER" \
    -password "$MYSQL_PASSWORD" -db "$MYSQL_DB" -workload read -clients 1 -trials 1 -cold \
    -explain -out "$OUT_DIR/mysql-read-cold.json" -label mysql-read-cold
  "$BIN" run -manifest "$OUT_DIR/manifest.json" -addr "$MKDD_ADDR" -user root -password '' \
    -db "$MKDD_DB" -workload read -clients 1 -trials 1 -cold -explain \
    -baseline "$OUT_DIR/mysql-read-cold.json" -out "$OUT_DIR/mkddb-read-cold.json" -label mkddb-read-cold
fi
# warm repeated measured passes
read_matrix 1
if [ "$SHUFFLED_READS" = "1" ]; then
  "$BIN" run -manifest "$OUT_DIR/manifest.json" -addr "$MYSQL_ADDR" -user "$MYSQL_USER" \
    -password "$MYSQL_PASSWORD" -db "$MYSQL_DB" -workload read -clients 1 -trials 1 \
    -order shuffled -explain -out "$OUT_DIR/mysql-read-shuffled.json" -label mysql-read-shuffled
  "$BIN" run -manifest "$OUT_DIR/manifest.json" -addr "$MKDD_ADDR" -user root -password '' \
    -db "$MKDD_DB" -workload read -clients 1 -trials 1 -order shuffled -explain \
    -baseline "$OUT_DIR/mysql-read-shuffled.json" -out "$OUT_DIR/mkddb-read-shuffled.json" -label mkddb-read-shuffled
  "$BIN" run -manifest "$OUT_DIR/manifest.json" -addr "$MYSQL_ADDR" -user "$MYSQL_USER" \
    -password "$MYSQL_PASSWORD" -db "$MYSQL_DB" -workload read -clients 1 -trials 1 \
    -order isolated -explain -out "$OUT_DIR/mysql-read-isolated.json" -label mysql-read-isolated
  "$BIN" run -manifest "$OUT_DIR/manifest.json" -addr "$MKDD_ADDR" -user root -password '' \
    -db "$MKDD_DB" -workload read -clients 1 -trials 1 -order isolated -explain \
    -baseline "$OUT_DIR/mysql-read-isolated.json" -out "$OUT_DIR/mkddb-read-isolated.json" -label mkddb-read-isolated
fi
if [ "$PROFILE_RUN" = "1" ]; then
  "$BIN" run -manifest "$OUT_DIR/manifest.json" -addr "$MKDD_ADDR" -user root -password '' \
    -db "$MKDD_DB" -workload read -clients 1 -trials 1 -profile-counters \
    -out "$OUT_DIR/mkddb-read-profile.json" -label mkddb-read-profile
fi
# write workload runs from fresh seeds on each engine.
load_both
"$BIN" run -manifest "$OUT_DIR/manifest.json" -addr "$MYSQL_ADDR" -user "$MYSQL_USER" \
  -password "$MYSQL_PASSWORD" -db "$MYSQL_DB" -workload write -clients 1 -trials 1 \
  -state-hash -out "$OUT_DIR/mysql-write.json" -label mysql-write
"$BIN" run -manifest "$OUT_DIR/manifest.json" -addr "$MKDD_ADDR" -user root -password '' \
  -db "$MKDD_DB" -workload write -clients 1 -trials 1 -state-hash \
  -baseline "$OUT_DIR/mysql-write.json" -out "$OUT_DIR/mkddb-write.json" -label mkddb-write

# Concurrency: read snapshot and dependency-safe writes for each client count.
for c in $(echo "$CLIENT_CONCURRENCY" | tr ',' ' '); do
  if [ "$c" = "1" ]; then continue; fi
  read_matrix "$c"
  load_both
  "$BIN" run -manifest "$OUT_DIR/manifest.json" -addr "$MYSQL_ADDR" -user "$MYSQL_USER" \
    -password "$MYSQL_PASSWORD" -db "$MYSQL_DB" -workload write -clients "$c" -trials 1 \
    -state-hash -out "$OUT_DIR/mysql-write-c${c}.json" -label "mysql-write-c${c}"
  "$BIN" run -manifest "$OUT_DIR/manifest.json" -addr "$MKDD_ADDR" -user root -password '' \
    -db "$MKDD_DB" -workload write -clients "$c" -trials 1 -state-hash \
    -baseline "$OUT_DIR/mysql-write-c${c}.json" -out "$OUT_DIR/mkddb-write-c${c}.json" \
    -label "mkddb-write-c${c}"
  read_matrix "$c"
  "$BIN" run -manifest "$OUT_DIR/manifest.json" -addr "$MYSQL_ADDR" -user "$MYSQL_USER" \
    -password "$MYSQL_PASSWORD" -db "$MYSQL_DB" -workload mixed -clients "$c" -trials 1 \
    -out "$OUT_DIR/mysql-mixed-c${c}.json" -label "mysql-mixed-c${c}"
  "$BIN" run -manifest "$OUT_DIR/manifest.json" -addr "$MKDD_ADDR" -user root -password '' \
    -db "$MKDD_DB" -workload mixed -clients "$c" -trials 1 \
    -out "$OUT_DIR/mkddb-mixed-c${c}.json" -label "mkddb-mixed-c${c}"
done

python3 bench/realecom/summarize.py "$OUT_DIR"
