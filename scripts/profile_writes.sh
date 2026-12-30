#!/usr/bin/env bash
# Repeatable write-path profiling pass (Issue 1/2 shared diagnosis).
#
# Captures server CPU + heap pprof profiles while running a writebench cell and
# saves the writebench report containing mkddb_write_* counter deltas
# (wal_sync, commit, index, fk, lock_wait, alloc_bytes_total, gc_pause).
#
# Usage:
#   SEED_SQL=bench/writebench/seeds/heavy.sql \\
#   CORPUS_MD=../../REALHEAVYWRITETEST.md \\
#   bash scripts/profile_writes.sh [out-dir]
#
# Optional env: CLIENTS (default 1), MODE (autocommit|batch), MODE_BATCH_SIZE,
# PROFILE_PORT (default 33391), PROFILE_METRICS_PORT (default 33399),
# PROFILE_SECONDS (default 8), PROFILE_PPROF=1 (default), WAL_SYNC (default full).
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT"

SEED_SQL="${SEED_SQL:?SEED_SQL is required}"
CORPUS_MD="${CORPUS_MD:?CORPUS_MD is required}"
if [ ! -f "$CORPUS_MD" ] && [ -f "$ROOT/$CORPUS_MD" ]; then
  CORPUS_MD="$ROOT/$CORPUS_MD"
fi
OUT="${1:-$ROOT/bench/baseline/profile_$(date -u +%Y%m%d_%H%M%S)}"
CLIENTS="${CLIENTS:-1}"
MODE="${MODE:-autocommit}"
MODE_BATCH_SIZE="${MODE_BATCH_SIZE:-20}"
PORT="${PROFILE_PORT:-33391}"
METRICS_PORT="${PROFILE_METRICS_PORT:-33399}"
PROFILE_SECONDS="${PROFILE_SECONDS:-8}"
WAL_SYNC="${WAL_SYNC:-full}"

mkdir -p "$OUT/bin" "$OUT/db"
go build -o "$OUT/bin/mkddb" ./cmd/mkddb
go build -o "$OUT/bin/writebench" ./cmd/writebench

DB_DIR="$OUT/db"
rm -rf "$DB_DIR"
mkdir -p "$DB_DIR"

SERVER_PID=""
cleanup() {
  if [ -n "$SERVER_PID" ] && kill -0 "$SERVER_PID" 2>/dev/null; then
    kill "$SERVER_PID" 2>/dev/null || true
    wait "$SERVER_PID" 2>/dev/null || true
  fi
}
trap cleanup EXIT

start_server() {
  "$OUT/bin/mkddb" --db "$DB_DIR" serve \
    --listen "127.0.0.1:$PORT" \
    --query-cache 0 \
    --disable-binlog \
    --backfill-row off \
    --wal-sync "$WAL_SYNC" \
    --pprof \
    --metrics-addr "127.0.0.1:$METRICS_PORT" \
    >"$OUT/server.log" 2>&1 &
  SERVER_PID=$!
  for _ in $(seq 1 200); do
    if (echo >/dev/tcp/127.0.0.1/"$PORT") >/dev/null 2>&1; then return 0; fi
    sleep 0.1
  done
  echo "mkddb server failed to start (see $OUT/server.log)" >&2
  return 1
}

DB_PREFIX="wb_profile"
DB_TAG="prof"
COMMON_ARGS=(
  -md "$CORPUS_MD" -seed-sql "$SEED_SQL"
  -engine mkddb -addr "127.0.0.1:$PORT" -user root -password ""
  -db-prefix "$DB_PREFIX" -db-tag "$DB_TAG"
  -clients "$CLIENTS" -topology isolated
)

start_server
echo "== prepare (untimed ANALYZE + persisted stats) =="
"$OUT/bin/writebench" "${COMMON_ARGS[@]}" -suite "profile:$(basename "$CORPUS_MD")" \
  -mode "$MODE" -trials 1 -prepare-only -out "$OUT/prepare.json"

echo "== capture CPU/heap pprof + writebench counters =="
if [ "${PROFILE_PPROF:-1}" = "1" ]; then
  curl -sS "http://127.0.0.1:$METRICS_PORT/debug/pprof/profile?seconds=$PROFILE_SECONDS" \
    -o "$OUT/cpu.pprof" &
  CPU_CURL=$!
else
  CPU_CURL=""
fi

"$OUT/bin/writebench" "${COMMON_ARGS[@]}" -suite "profile:$(basename "$CORPUS_MD")" \
  -mode "$MODE" -batch-size "$MODE_BATCH_SIZE" -clients "$CLIENTS" -trials 1 \
  -skip-setup -out "$OUT/writebench.json"

if [ "${PROFILE_PPROF:-1}" = "1" ]; then
  curl -sS "http://127.0.0.1:$METRICS_PORT/debug/pprof/heap" -o "$OUT/heap.pprof" || true
  wait "$CPU_CURL" 2>/dev/null || true
fi

python3 - "$OUT/writebench.json" <<'PY'
import json, sys
d = json.load(open(sys.argv[1]))
t = (d.get("trials") or [{}])[0]
sd = t.get("status_delta") or {}
print("wall_ms=%.1f errors=%s slowest=%s" % (t.get("wall_ms", 0), t.get("errors", 0), json.dumps(t.get("slowest"))))
for k in ["wal_append_ms","wal_apply_ms","wal_sync_ms","wal_sync_calls","commit_ms","commit_count",
          "lock_wait_ms","index_ms","fk_ms"]:
    print("%-20s %s" % (k, sd.get(k)))
raw = sd.get("raw_counters") or {}
for k in ["mkddb_write_alloc_bytes_total","mkddb_write_gc_pause_ns","mkddb_write_wal_sync_calls",
          "mkddb_write_index_ns","mkddb_write_fk_ns","mkddb_write_lock_wait_ns"]:
    if k in raw:
        print("%-34s %d" % (k, raw[k]))
PY

echo "profiles: $OUT/cpu.pprof  $OUT/heap.pprof"
echo "inspect:  go tool pprof -top -nodecount=25 $OUT/bin/mkddb $OUT/cpu.pprof"
echo "          go tool pprof -top -inuse_space -nodecount=25 $OUT/bin/mkddb $OUT/heap.pprof"
