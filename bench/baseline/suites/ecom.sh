#!/usr/bin/env bash
# ECOM three-suite baseline runner. Paths/flags come from environment.
set -euo pipefail
REPO_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/../../.." && pwd)"
BIN="${BIN:?BIN required}"
OUT="${OUT:?OUT required}"
MD="$REPO_ROOT/../../REALECOMTEST.md"
MYSQL_ADDR="${MYSQL_ADDR:-127.0.0.1:33062}"
MYSQL_PW="${MYSQL_PW:-mkddb}"
MKDD_PORT="${MKDD_PORT:-33201}"
DB="${DB:-realecom_bench}"

mkdir -p "$OUT" "$OUT/seed"
rm -rf "$OUT/mkddb_db"; mkdir -p "$OUT/mkddb_db"
SERVER_PID=""
cleanup() {
  if [[ -n "$SERVER_PID" ]] && kill -0 "$SERVER_PID" 2>/dev/null; then
    kill "$SERVER_PID" 2>/dev/null || true
    wait "$SERVER_PID" 2>/dev/null || true
  fi
}
trap cleanup EXIT

start_mkddb() {
  "$BIN/mkddb" --db "$OUT/mkddb_db" serve --listen "127.0.0.1:$MKDD_PORT" --query-cache 0 --backfill-row off >"$OUT/mkddb-server.log" 2>&1 &
  SERVER_PID=$!
  for _ in $(seq 1 100); do
    (echo >/dev/tcp/127.0.0.1/$MKDD_PORT) >/dev/null 2>&1 && return 0
    sleep 0.1
  done
  echo "mkddb failed to start" >&2; return 1
}
stop_mkddb() {
  if [[ -n "$SERVER_PID" ]] && kill -0 "$SERVER_PID" 2>/dev/null; then
    kill "$SERVER_PID" 2>/dev/null || true
    wait "$SERVER_PID" 2>/dev/null || true
  fi
  SERVER_PID=""
}
run_mysql() { # sql
  MYSQL_PWD="$MYSQL_PW" mysql -h"${MYSQL_ADDR%%:*}" -P"${MYSQL_ADDR##*:}" -uroot --protocol=tcp -N -e "$1"
}
run_mkddb_sql() { # db sql
  mysql -h127.0.0.1 -P"$MKDD_PORT" -uroot --protocol=tcp -D"$1" -N -e "$2" 2>/dev/null
}

echo "== extract manifest / gen seed =="
"$BIN/realecomscale" extract -md "$MD" -out "$OUT/manifest.json"
"$BIN/realecomscale" gen-seed -md "$MD" -tier smoke -out "$OUT/seed"

load_fresh() {
  run_mysql "DROP DATABASE IF EXISTS $DB; CREATE DATABASE $DB CHARACTER SET utf8mb4 COLLATE utf8mb4_general_ci;"
  "$BIN/realecomscale" load -manifest "$OUT/manifest.json" -seed-dir "$OUT/seed" \
    -addr "$MYSQL_ADDR" -user root -password "$MYSQL_PW" -db "$DB" -fresh -batch 200
  "$BIN/realecomscale" load -manifest "$OUT/manifest.json" -seed-dir "$OUT/seed" \
    -addr "127.0.0.1:$MKDD_PORT" -user root -password '' -db "$DB" -fresh -batch 100
  ANALYZE_LIST="categories,customers,addresses,products,product_variants,warehouses,inventory,inventory_movements,carts,cart_items,coupons,orders,order_items,order_status_history,payments,shipments,returns,return_items,reviews,daily_sales"
  run_mysql "ANALYZE TABLE $ANALYZE_LIST" >/dev/null 2>&1 || true
  run_mkddb_sql "$DB" "ANALYZE TABLE $ANALYZE_LIST" >/dev/null 2>&1 || true
}

echo "== run 1: reads =="
start_mkddb
load_fresh
"$BIN/realecomscale" run -manifest "$OUT/manifest.json" -addr "$MYSQL_ADDR" -user root \
  -password "$MYSQL_PW" -db "$DB" -workload read -clients 1 -trials 3 -explain \
  -out "$OUT/mysql_read.json" -label mysql-smoke-read
"$BIN/realecomscale" run -manifest "$OUT/manifest.json" -addr "127.0.0.1:$MKDD_PORT" -user root -password '' \
  -db "$DB" -workload read -clients 1 -trials 3 -explain \
  -baseline "$OUT/mysql_read.json" -out "$OUT/mkddb_read.json" -label mkddb-smoke-read
stop_mkddb

echo "== run 2: writes =="
rm -rf "$OUT/mkddb_db"; mkdir -p "$OUT/mkddb_db"
start_mkddb
load_fresh
"$BIN/realecomscale" run -manifest "$OUT/manifest.json" -addr "$MYSQL_ADDR" -user root \
  -password "$MYSQL_PW" -db "$DB" -workload write -clients 1 -trials 1 -state-hash \
  -out "$OUT/mysql_write.json" -label mysql-smoke-write
"$BIN/realecomscale" run -manifest "$OUT/manifest.json" -addr "127.0.0.1:$MKDD_PORT" -user root -password '' \
  -db "$DB" -workload write -clients 1 -trials 1 -state-hash \
  -baseline "$OUT/mysql_write.json" -out "$OUT/mkddb_write.json" -label mkddb-smoke-write
stop_mkddb
echo "ECOM_DONE"
