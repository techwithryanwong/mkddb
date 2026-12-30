#!/usr/bin/env bash
# SaaS three-suite baseline runner. Seed schema/seeds come from SAAS_SEED_DIR.
set -euo pipefail
REPO_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/../../.." && pwd)"
BIN="${BIN:?BIN required}"
OUT="${OUT:?OUT required}"
TESTSCRATCH="${SAAS_SEED_DIR:?SAAS_SEED_DIR required}"
MD="$REPO_ROOT/../../REALTEST.md"
MYSQL_ADDR="${MYSQL_ADDR:-127.0.0.1:33062}"
MYSQL_PW="${MYSQL_PW:-mkddb}"
MKDD_PORT="${MKDD_PORT:-33203}"
DB="${DB:-saas_bench}"

mkdir -p "$OUT"
rm -rf "$OUT/mkddb_db"; mkdir -p "$OUT/mkddb_db"
sed '/^CREATE DATABASE /d; /^USE /d' "$TESTSCRATCH/schema.sql" > "$OUT/schema_stripped.sql"
ANALYZE_LIST="$(grep -oE '^CREATE TABLE [a-z_]+' "$TESTSCRATCH/schema.sql" | awk '{print $3}' | paste -sd, -)"
echo "tables for ANALYZE: $ANALYZE_LIST"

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
run_mysql() { MYSQL_PWD="$MYSQL_PW" mysql -h"${MYSQL_ADDR%%:*}" -P"${MYSQL_ADDR##*:}" -uroot --protocol=tcp -N -e "$1"; }
run_mkddb() { mysql -h127.0.0.1 -P"$MKDD_PORT" -uroot --protocol=tcp -D"$DB" -N -e "$1" 2>/dev/null; }

load_mysql() {
  run_mysql "DROP DATABASE IF EXISTS $DB; CREATE DATABASE $DB CHARACTER SET utf8mb4 COLLATE utf8mb4_general_ci;"
  MYSQL_PWD="$MYSQL_PW" mysql -h"${MYSQL_ADDR%%:*}" -P"${MYSQL_ADDR##*:}" -uroot --protocol=tcp "$DB" < "$OUT/schema_stripped.sql" 2>/dev/null
  MYSQL_PWD="$MYSQL_PW" mysql -h"${MYSQL_ADDR%%:*}" -P"${MYSQL_ADDR##*:}" -uroot --protocol=tcp "$DB" < "$TESTSCRATCH/tiny_seed.sql" 2>/dev/null
  run_mysql "ANALYZE TABLE $ANALYZE_LIST" >/dev/null 2>&1 || true
}
load_mkddb_fresh() {
  stop_mkddb
  rm -rf "$OUT/mkddb_db"; mkdir -p "$OUT/mkddb_db"
  start_mkddb
  mysql -h127.0.0.1 -P"$MKDD_PORT" -uroot --protocol=tcp -D"$DB" < "$OUT/schema_stripped.sql" 2>/dev/null
  mysql -h127.0.0.1 -P"$MKDD_PORT" -uroot --protocol=tcp -D"$DB" < "$TESTSCRATCH/tiny_seed.sql" 2>/dev/null
  run_mkddb "ANALYZE TABLE $ANALYZE_LIST" >/dev/null 2>&1 || true
}

echo "== fresh seed both engines =="
load_mysql
load_mkddb_fresh
echo "tenants mysql=$(run_mysql "SELECT COUNT(*) FROM $DB.tenants") mkddb=$(run_mkddb 'SELECT COUNT(*) FROM tenants')"

echo "== realtest reads (700) =="
"$BIN/heavywrite" -md "$MD" -addr "$MYSQL_ADDR" -user root -password "$MYSQL_PW" -db "$DB" \
  -workload read -reps 1 -label mysql-realtest-read -json-out "$OUT/mysql_read.json"
"$BIN/heavywrite" -md "$MD" -addr "127.0.0.1:$MKDD_PORT" -user root -password '' -db "$DB" \
  -workload read -reps 1 -label mkddb-realtest-read -baseline "$OUT/mysql_read.json" -json-out "$OUT/mkddb_read.json"
"$BIN/cmp" -mode reads -md "$MD" \
  -a-addr "$MYSQL_ADDR" -a-user root -a-pass "$MYSQL_PW" -a-db "$DB" \
  -b-addr "127.0.0.1:$MKDD_PORT" -b-user root -b-pass '' -b-db "$DB" -timeout 30s \
  > "$OUT/reads_cmp.txt" 2>&1

echo "== refresh both engines for write workload =="
load_mysql
load_mkddb_fresh

echo "== realtest writes (300) =="
"$BIN/heavywrite" -md "$MD" -addr "$MYSQL_ADDR" -user root -password "$MYSQL_PW" -db "$DB" \
  -workload write -reps 1 -label mysql-realtest-write -json-out "$OUT/mysql_write.json"
"$BIN/heavywrite" -md "$MD" -addr "127.0.0.1:$MKDD_PORT" -user root -password '' -db "$DB" \
  -workload write -reps 1 -label mkddb-realtest-write -baseline "$OUT/mysql_write.json" -json-out "$OUT/mkddb_write.json"
"$BIN/cmp" -mode state \
  -a-addr "$MYSQL_ADDR" -a-user root -a-pass "$MYSQL_PW" -a-db "$DB" \
  -b-addr "127.0.0.1:$MKDD_PORT" -b-user root -b-pass '' -b-db "$DB" -timeout 30s \
  > "$OUT/state_cmp.txt" 2>&1
stop_mkddb
echo "REALTEST_DONE"
