#!/usr/bin/env bash
# Heavy/social three-suite baseline runner. Seed schema/seeds come from HEAVY_SEED_DIR.
set -euo pipefail
REPO_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/../../.." && pwd)"
BIN="${BIN:?BIN required}"
OUT="${OUT:?OUT required}"
SEEDSRC="${HEAVY_SEED_DIR:?HEAVY_SEED_DIR required}"
MD="$REPO_ROOT/../../REALHEAVYWRITETEST.md"
MYSQL_ADDR="${MYSQL_ADDR:-127.0.0.1:33062}"
MYSQL_PW="${MYSQL_PW:-mkddb}"
MKDD_PORT="${MKDD_PORT:-33202}"
DB="${DB:-social_heavy_bench}"

mkdir -p "$OUT"
rm -rf "$OUT/mkddb_db"; mkdir -p "$OUT/mkddb_db"
# Strip CREATE DATABASE / USE lines from the schema for loading into an already-selected DB.
sed '/^CREATE DATABASE /d; /^USE /d' "$SEEDSRC/schema.sql" > "$OUT/schema_stripped.sql"
ANALYZE_LIST="$(grep -oE '^CREATE TABLE [a-z_]+' "$SEEDSRC/schema.sql" | awk '{print $3}' | paste -sd, -)"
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
run_mysql() { # sql
  MYSQL_PWD="$MYSQL_PW" mysql -h"${MYSQL_ADDR%%:*}" -P"${MYSQL_ADDR##*:}" -uroot --protocol=tcp -N -e "$1"
}
run_mkddb() { # sql
  mysql -h127.0.0.1 -P"$MKDD_PORT" -uroot --protocol=tcp -D"$DB" -N -e "$1" 2>/dev/null
}

load_mysql() {
  run_mysql "DROP DATABASE IF EXISTS $DB; CREATE DATABASE $DB CHARACTER SET utf8mb4 COLLATE utf8mb4_general_ci;"
  MYSQL_PWD="$MYSQL_PW" mysql -h"${MYSQL_ADDR%%:*}" -P"${MYSQL_ADDR##*:}" -uroot --protocol=tcp "$DB" < "$OUT/schema_stripped.sql" 2>/dev/null
  MYSQL_PWD="$MYSQL_PW" mysql -h"${MYSQL_ADDR%%:*}" -P"${MYSQL_ADDR##*:}" -uroot --protocol=tcp "$DB" < "$SEEDSRC/seed.sql" 2>/dev/null
  run_mysql "ANALYZE TABLE $ANALYZE_LIST" >/dev/null 2>&1 || true
}
load_mkddb_fresh() {
  stop_mkddb
  rm -rf "$OUT/mkddb_db"; mkdir -p "$OUT/mkddb_db"
  start_mkddb
  mysql -h127.0.0.1 -P"$MKDD_PORT" -uroot --protocol=tcp -D"$DB" < "$OUT/schema_stripped.sql" 2>/dev/null
  mysql -h127.0.0.1 -P"$MKDD_PORT" -uroot --protocol=tcp -D"$DB" < "$SEEDSRC/seed.sql" 2>/dev/null
  run_mkddb "ANALYZE TABLE $ANALYZE_LIST" >/dev/null 2>&1 || true
}

echo "== refresh both engines with validation seed =="
load_mysql
load_mkddb_fresh

echo "$(run_mkddb 'SELECT COUNT(*) FROM users') users on mkddb; $(run_mysql "SELECT COUNT(*) FROM $DB.users") on mysql"

echo "== social reads (300) =="
"$BIN/heavywrite" -md "$MD" -addr "$MYSQL_ADDR" -user root -password "$MYSQL_PW" -db "$DB" \
  -workload read -reps 1 -label mysql-social-val-read -json-out "$OUT/mysql_read.json"
"$BIN/heavywrite" -md "$MD" -addr "127.0.0.1:$MKDD_PORT" -user root -password '' -db "$DB" \
  -workload read -reps 1 -label mkddb-social-val-read -baseline "$OUT/mysql_read.json" -json-out "$OUT/mkddb_read.json"

echo "== refresh both engines for write workload =="
load_mysql
load_mkddb_fresh

echo "== social writes (700) =="
"$BIN/heavywrite" -md "$MD" -addr "$MYSQL_ADDR" -user root -password "$MYSQL_PW" -db "$DB" \
  -workload write -reps 1 -label mysql-social-val-write -json-out "$OUT/mysql_write.json"
"$BIN/heavywrite" -md "$MD" -addr "127.0.0.1:$MKDD_PORT" -user root -password '' -db "$DB" \
  -workload write -reps 1 -label mkddb-social-val-write -baseline "$OUT/mysql_write.json" -json-out "$OUT/mkddb_write.json"
stop_mkddb

echo "HEAVY_DONE"
