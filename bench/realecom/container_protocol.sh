#!/usr/bin/env bash
# Fair reference-scale comparison protocol for REALECOMTEST.md.
#
# Starts both engines in identical 1-vCPU / 1-GiB Linux containers, with the
# same host filesystem/network path, and drives them from the same Go client
# outside the containers. `run_matrix.sh` performs the load, ANALYZE, cold/warm
# reads, dependency-safe writes, mixed and concurrency measurements.
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
cd "$ROOT"

TIER="${TIER:-smoke}"
DATA_ROOT="${REALECOM_DATA_ROOT:-/tmp/realecom-scale}"
MYSQL_PORT="${MYSQL_PORT:-33062}"
MKDD_PORTS="${MKDD_PORTS:-33071}"
CLIENT_CONCURRENCY="${CLIENT_CONCURRENCY:-1,4,16,64}"
TRIALS="${TRIALS:-3}"
SEED_DIR="$DATA_ROOT/seed-$TIER"
OUT_DIR="$DATA_ROOT/results-$TIER"

mkdir -p "$DATA_ROOT"/{bin,mysql-data,mkddb-data}
# Build a static Linux binary because the container runtime is Linux.
CGO_ENABLED=0 GOOS=linux GOARCH=amd64 go build -o "$DATA_ROOT/bin/realecom-mkddb" ./cmd/mkddb
go build -o "$DATA_ROOT/realecomscale" ./cmd/realecomscale

# Both containers: 1 vCPU, 1 GiB, host network (same loopback path), data on the
# same host bind-mounted filesystem.
docker rm -f realecom-mysql realecom-mkddb >/dev/null 2>&1 || true
docker run -d --name realecom-mysql \
  --cpus=1 --memory=1g --memory-swap=1g --network host \
  -e MYSQL_ROOT_PASSWORD=mkddb -e MYSQL_DATABASE=realecom_bench \
  -v "$DATA_ROOT/mysql-data:/var/lib/mysql" \
  mysql:8.4 --bind-address=127.0.0.1 --port="$MYSQL_PORT" \
  --innodb-buffer-pool-size=256M
docker run -d --name realecom-mkddb \
  --cpus=1 --memory=1g --memory-swap=1g --network host \
  -e GOMAXPROCS=1 -e GOMEMLIMIT=768MiB -e GOGC=50 \
  -v "$DATA_ROOT/mkddb-data:/data" -v "$DATA_ROOT/bin/realecom-mkddb:/mkddb:ro" \
  debian:bookworm-slim /mkddb --db /data serve --listen "127.0.0.1:$MKDD_PORTS" --query-cache 0 --backfill-row off

wait_mysql() {
  for _ in $(seq 1 180); do
    if mysql -h127.0.0.1 -P"$MYSQL_PORT" -uroot -pmkddb -e 'SELECT 1' >/dev/null 2>&1; then return 0; fi
    sleep 1
  done
  echo "mysql container did not become ready" >&2
  return 1
}
wait_mkddb() {
  for _ in $(seq 1 120); do
    if (echo >/dev/tcp/127.0.0.1/"$MKDD_PORTS") >/dev/null 2>&1; then return 0; fi
    sleep 0.5
  done
  echo "mkddb container did not become ready" >&2
  return 1
}
wait_mysql
wait_mkddb

mysql -h127.0.0.1 -P"$MYSQL_PORT" -uroot -pmkddb -e \
  'DROP DATABASE IF EXISTS realecom_bench; CREATE DATABASE realecom_bench' 2>/dev/null

"$DATA_ROOT/realecomscale" extract -md REALECOMTEST.md -out "$OUT_DIR/manifest.json" >/dev/null 2>&1 || true
# run_matrix does extraction/generation/load/ANALYZE and all timed passes.
REALECOM_CPU_QUOTA=1 REALECOM_MEMORY_LIMIT=1GiB \
  TIER="$TIER" SEED_DIR="$SEED_DIR" OUT_DIR="$OUT_DIR" \
  MYSQL_ADDR="127.0.0.1:$MYSQL_PORT" MKDD_ADDR="127.0.0.1:$MKDD_PORTS" \
  MYSQL_USER=root MYSQL_PASSWORD=mkddb \
  MYSQL_DATA_DIR="$DATA_ROOT/mysql-data" MKDD_DB_DIR="$DATA_ROOT/mkddb-data" \
  COLD_STOP_MYSQL="docker stop realecom-mysql" COLD_START_MYSQL="docker start realecom-mysql" \
  COLD_STOP_MKDD="docker stop realecom-mkddb" COLD_START_MKDD="docker start realecom-mkddb" \
  CLIENT_CONCURRENCY="$CLIENT_CONCURRENCY" TRIALS="$TRIALS" \
  MANAGE_ENGINES=0 \
  bash bench/realecom/run_matrix.sh

docker rm -f realecom-mysql realecom-mkddb >/dev/null 2>&1 || true
echo "reports and manifest are under $OUT_DIR"
