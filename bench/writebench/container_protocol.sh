#!/usr/bin/env bash
# Matched-environment write-path comparison protocol.
#
# MySQL 8.4 and mkddb run in identical 1-vCPU / 1-GiB Linux containers with
# data on identically configured Docker local volumes and the same host-loopback
# client path. MySQL uses durable InnoDB defaults
# (innodb_flush_log_at_trx_commit=1, sync_binlog=1); mkddb uses --wal-sync full
# for durable cells and --wal-sync background as a diagnostic.
#
# Containers stay alive for the whole matrix. Only the in-container mysqld /
# mkddb processes are restarted between cells, and prepared seed templates are
# restored from inside the container volume. For mkddb concurrency cells all
# clients share one mkddb server process and operate on disjoint per-client
# table copies (writebench -topology shared); a same-table coalescing probe
# asserts wal_sync_calls / commit_count < 1 at c=4/16. MySQL clients connect to
# one mysqld process with one database per client.
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
cd "$ROOT"

DATA_ROOT="${WB_DATA_ROOT:-/tmp/writebench-scale}"
MYSQL_PORT="${WB_MYSQL_PORT:-33262}"
MKDD_PORT="${WB_MKDD_PORT:-33272}"
MKDD_ASYNC_PORT="${WB_MKDD_ASYNC_PORT:-33292}"
TRIALS="${WB_TRIALS:-3}"
CLIENTS="${WB_CLIENTS:-1,4,16}"
MODES="${WB_MODES:-autocommit,batch}"
SUITES="${WB_SUITES:-ecom,saas,heavy}"
ENGINES="${WB_ENGINES:-mysql,mkddb}"
BATCH_SIZE="${WB_BATCH_SIZE:-20}"
RESUME="${WB_RESUME:-0}"
MYSQL_IMAGE="${WB_MYSQL_IMAGE:-mysql:8.4}"
MYSQL_PW="mkddb"
CREATE_TIMEOUT="${WB_CREATE_TIMEOUT:-60}"
MYSQL_PORT_IN=3306
WB_ARCHIVE="${WB_ARCHIVE:-1}"
WB_ARCHIVE_DIR="${WB_ARCHIVE_DIR:-$ROOT/bench/baseline/post_wp_matrix}"
WB_BEFORE_SUMMARY="${WB_BEFORE_SUMMARY:-$ROOT/bench/baseline/writebench_matrix/summary.json}"

mkdir -p "$DATA_ROOT"/{bin,results,seeds}
cp bench/writebench/seeds/*.sql "$DATA_ROOT/seeds/"
CGO_ENABLED=0 GOOS=linux GOARCH=amd64 go build -o "$DATA_ROOT/bin/writebench-mkddb" ./cmd/mkddb
go build -o "$DATA_ROOT/bin/writebench" ./cmd/writebench

run_limited() { # seconds cmd...
  local secs="$1"; shift
  ( "$@" ) & local pid=$!
  local n=0
  while kill -0 "$pid" 2>/dev/null; do
    if [ "$n" -ge "$secs" ]; then kill -9 "$pid" 2>/dev/null || true; wait "$pid" 2>/dev/null || true; return 124; fi
    sleep 1; n=$((n+1))
  done
  wait "$pid"
}

ensure_containers() {
  docker volume create wb-mysql-vol >/dev/null
  docker volume create wb-mkddb-vol >/dev/null
  docker volume create wb-mkddb-async-vol >/dev/null
  if ! docker inspect wb-mysql >/dev/null 2>&1; then
    run_limited "$CREATE_TIMEOUT" docker run -d --name wb-mysql \
      --cpus=1 --memory=1g --memory-swap=1g \
      -p "127.0.0.1:$MYSQL_PORT:$MYSQL_PORT_IN" \
      -v wb-mysql-vol:/data --entrypoint /bin/bash "$MYSQL_IMAGE" \
      -c 'while true; do sleep 3600; done' >/dev/null
  fi
  if ! docker inspect wb-mkddb >/dev/null 2>&1; then
    run_limited "$CREATE_TIMEOUT" docker run -d --name wb-mkddb \
      --cpus=1 --memory=1g --memory-swap=1g \
      -p "127.0.0.1:$MKDD_PORT:3306" \
      -v wb-mkddb-vol:/data \
      debian:bookworm-slim bash -c 'while true; do sleep 3600; done' >/dev/null
  fi
  if [[ ",$ENGINES," == *",mkddb-async,"* ]]; then
    if ! docker inspect wb-mkddb-async >/dev/null 2>&1; then
      run_limited "$CREATE_TIMEOUT" docker run -d --name wb-mkddb-async \
        --cpus=1 --memory=1g --memory-swap=1g \
        -p "127.0.0.1:$MKDD_ASYNC_PORT:3306" \
        -v wb-mkddb-async-vol:/data \
        debian:bookworm-slim bash -c 'while true; do sleep 3600; done' >/dev/null
    fi
  fi
  for c in wb-mysql wb-mkddb wb-mkddb-async; do
    if docker inspect "$c" >/dev/null 2>&1; then
      if [ "$(docker inspect -f '{{.State.Running}}' "$c")" != "true" ]; then
        run_limited "$CREATE_TIMEOUT" docker start "$c" >/dev/null
      fi
    fi
  done
  # Keep the static binary current inside reused containers.
  docker cp "$DATA_ROOT/bin/writebench-mkddb" wb-mkddb:/mkddb >/dev/null
  if docker inspect wb-mkddb-async >/dev/null 2>&1; then
    docker cp "$DATA_ROOT/bin/writebench-mkddb" wb-mkddb-async:/mkddb >/dev/null
  fi
}

container_bash() { docker exec "$1" bash -c "$2"; }

mysql_wait() { # password [port]
  local pw="$1" port="${2:-$MYSQL_PORT}"
  for _ in $(seq 1 180); do
    if MYSQL_PWD="$pw" mysql -h127.0.0.1 -P"$port" -uroot --protocol=tcp -N -e 'SELECT 1' >/dev/null 2>&1; then return 0; fi
    sleep 1
  done
  echo "mysql port $port did not become ready" >&2
  return 1
}
mysql_start() {
  container_bash wb-mysql 'chown -R mysql:mysql /data/work 2>/dev/null || true'
  docker exec -d wb-mysql bash -c 'echo $$ > /tmp/mysql-wrapper.pid; exec /usr/sbin/mysqld --user=mysql --datadir=/data/work --bind-address=0.0.0.0 --port=3306 --socket=/tmp/mysql.sock --pid-file=/data/work/mysqld.pid --innodb-buffer-pool-size=256M --innodb-flush-log-at-trx-commit=1 --sync-binlog=1 --disable-log-bin --default-time-zone=+00:00'
  mysql_wait "$MYSQL_PW"
}
mysql_stop() {
  # Kill the wrapper tracked in /tmp/mysql-wrapper.pid and any mysqld child /
  # stale server left behind by an earlier protocol run, then wait until the
  # port/process is gone so the next cell always starts a fresh datadir.
  container_bash wb-mysql 'pids=""; if [ -f /tmp/mysql-wrapper.pid ]; then pids="$pids $(cat /tmp/mysql-wrapper.pid)"; fi; for p in $(pidof mysqld 2>/dev/null); do pids="$pids $p"; done; for pid in $pids; do kill -TERM "$pid" 2>/dev/null || true; done; for i in $(seq 1 150); do alive=0; for pid in $pids; do kill -0 "$pid" 2>/dev/null && alive=1; done; [ "$alive" = 0 ] && break; sleep 0.1; done; for pid in $pids; do kill -KILL "$pid" 2>/dev/null || true; done; rm -f /tmp/mysql-wrapper.pid' || true
  sleep 0.1
}

mysql_init_base() {
  mysql_stop || true
  container_bash wb-mysql 'rm -rf /data/work /data/base /data/templates; mkdir -p /data/work; chown mysql:mysql /data/work; /usr/sbin/mysqld --initialize-insecure --user=mysql --datadir=/data/work'
  container_bash wb-mysql 'chown -R mysql:mysql /data/work'
  docker exec -d wb-mysql bash -c 'echo $$ > /tmp/mysql-wrapper.pid; exec /usr/sbin/mysqld --user=mysql --datadir=/data/work --bind-address=0.0.0.0 --port=3306 --socket=/tmp/mysql.sock --pid-file=/data/work/mysqld.pid --innodb-buffer-pool-size=256M --innodb-flush-log-at-trx-commit=1 --sync-binlog=1 --disable-log-bin --default-time-zone=+00:00'
  for _ in $(seq 1 180); do
    if container_bash wb-mysql 'mysqladmin --socket=/tmp/mysql.sock -uroot ping >/dev/null 2>&1'; then break; fi
    sleep 1
  done
  container_bash wb-mysql "mysql --socket=/tmp/mysql.sock -uroot -e \"ALTER USER 'root'@'localhost' IDENTIFIED BY 'mkddb'; CREATE USER IF NOT EXISTS 'root'@'%' IDENTIFIED BY 'mkddb'; GRANT ALL PRIVILEGES ON *.* TO 'root'@'%' WITH GRANT OPTION; FLUSH PRIVILEGES;\""
  mysql_wait "$MYSQL_PW"
  mysql_stop
  container_bash wb-mysql 'rm -rf /data/base; cp -a --sparse=always /data/work /data/base; mkdir -p /data/templates'
}

mkddb_wait() { # port
  for _ in $(seq 1 180); do
    if mysql -h127.0.0.1 -P"$1" -uroot --protocol=tcp -N -e 'SELECT 1' >/dev/null 2>&1; then return 0; fi
    sleep 0.5
  done
  echo "mkddb port $1 did not become ready" >&2
  return 1
}
mkddb_stop() { # container
  # Stop the tracked pid and any stale /mkddb process (pid file can lag behind
  # a previous run), preventing two servers from fighting over /data/work.
  container_bash "$1" 'pids=""; if [ -f /tmp/mkddb.pid ]; then pids="$pids $(cat /tmp/mkddb.pid)"; fi; for p in $(pidof mkddb 2>/dev/null); do pids="$pids $p"; done; for pid in $pids; do kill -TERM "$pid" 2>/dev/null || true; done; for i in $(seq 1 150); do alive=0; for pid in $pids; do kill -0 "$pid" 2>/dev/null && alive=1; done; [ "$alive" = 0 ] && break; sleep 0.1; done; for pid in $pids; do kill -KILL "$pid" 2>/dev/null || true; done; rm -f /tmp/mkddb.pid' || true
  sleep 0.05
}
mkddb_start() { # container sync port [extra-flags]
  local c="$1" sync="$2" port="$3" more="${4:-}"
  local extra=""
  if [ "$sync" = "full" ]; then extra="--wal-sync full"; else extra="--wal-sync background --wal-sync-interval 100ms"; fi
  mkddb_stop "$c"
  docker exec -d "$c" bash -c "export GOMAXPROCS=1 GOMEMLIMIT=700MiB GOGC=30; echo \$\$ > /tmp/mkddb.pid; exec /mkddb --db /data/work serve --listen 0.0.0.0:3306 --query-cache 0 --disable-binlog --backfill-row off --pool-timeout 10m $extra $more --allow-insecure-remote"
  mkddb_wait "$port"
}

suite_md() {
  case "$1" in
    ecom)  echo "$ROOT/../../REALECOMTEST.md" ;;
    saas)  echo "$ROOT/../../REALTEST.md" ;;
    heavy) echo "$ROOT/../../REALHEAVYWRITETEST.md" ;;
  esac
}
suite_seed() { echo "$DATA_ROOT/seeds/$1.sql"; }
record_env() {
  python3 - "$DATA_ROOT/results/env.json" "$MYSQL_PORT" "$MKDD_PORT" "$MYSQL_IMAGE" "$DATA_ROOT" "$ROOT" <<'PY'
import hashlib, json, os, subprocess, sys
out, mysql_port, mkdd_port, image, data_root, root = sys.argv[1:]
def sha(p):
    h = hashlib.sha256()
    with open(p, 'rb') as f:
        for c in iter(lambda: f.read(1 << 20), b''): h.update(c)
    return h.hexdigest()
env = {
    "mysql": {"port": int(mysql_port), "image": image,
              "flags": ["--innodb-buffer-pool-size=256M", "--innodb-flush-log-at-trx-commit=1", "--sync-binlog=1", "--disable-log-bin", "--default-time-zone=+00:00"]},
    "mkddb": {"port": int(mkdd_port), "flags_full": ["serve", "--query-cache", "0", "--disable-binlog", "--backfill-row", "off", "--pool-timeout", "10m", "--wal-sync", "full", "--allow-insecure-remote"],
              "flags_async": ["serve", "--query-cache", "0", "--disable-binlog", "--backfill-row", "off", "--pool-timeout", "10m", "--wal-sync", "background", "--wal-sync-interval", "100ms", "--allow-insecure-remote"]},
    "containers": {"cpus": 1, "memory": "1g", "volume_driver": "local"},
    "binaries": {
        "writebench": {"path": os.path.join(data_root, "bin/writebench"), "sha256": sha(os.path.join(data_root, "bin/writebench"))},
        "writebench-mkddb": {"path": os.path.join(data_root, "bin/writebench-mkddb"), "sha256": sha(os.path.join(data_root, "bin/writebench-mkddb"))},
    },
    "seeds": {},
}
for name in ["ecom", "saas", "heavy"]:
    p = os.path.join(data_root, "seeds", name + ".sql")
    env["seeds"][name] = {"path": p, "sha256": sha(p)} if os.path.exists(p) else {"path": p}
for name in ["REALECOMTEST.md", "REALTEST.md", "REALHEAVYWRITETEST.md"]:
    p = os.path.abspath(os.path.join(root, "..", "..", name))
    if os.path.exists(p):
        env.setdefault("corpora", {})[name] = {"path": p, "sha256": sha(p)}
env["client_driver"] = {"protocol": "tcp", "ParseTime": False, "InterpolateParams": True}
with open(out, "w") as f:
    json.dump(env, f, indent=2, sort_keys=True); f.write("\n")
PY
}

merge_trials() { # out env_json trial_json...
  local out="$1" env_json="$2"; shift 2
  python3 - "$out" "$env_json" "$@" <<'PY'
import json, os, sys
out, env_json, paths = sys.argv[1], sys.argv[2], sys.argv[3:]
trials = []
for p in paths:
    trials.extend(json.load(open(p)).get("trials", []))
walls = sorted(t["wall_ms"] for t in trials)
def med(xs):
    n = len(xs)
    if not n: return 0.0
    return xs[n//2] if n % 2 else (xs[n//2-1] + xs[n//2]) / 2
rep = json.load(open(paths[0]))
rep["trials"] = trials
rep["wall_median_ms"] = med(walls)
rep["wall_min_ms"] = min(walls) if walls else 0.0
rep["wall_max_ms"] = max(walls) if walls else 0.0
rep["environment"] = json.load(open(env_json))
errors = sum(t.get("errors", 0) for t in trials)
rep["total_errors"] = errors
with open(out, "w") as f:
    json.dump(rep, f, indent=2); f.write("\n")
if not trials or errors:
    print(f"cell failed: {out} errors={errors} trials={len(trials)}", file=sys.stderr)
    sys.exit(1)
PY
}

ensure_containers
record_env
if [ "$RESUME" = "1" ]; then
  mysql_stop || true
  mkddb_stop wb-mkddb || true
  mkddb_stop wb-mkddb-async 2>/dev/null || true
  container_bash wb-mkddb 'mkdir -p /data/templates'
  container_bash wb-mkddb-async 'mkdir -p /data/templates' 2>/dev/null || true
else
  mysql_init_base
  mkddb_stop wb-mkddb || true
  mkddb_stop wb-mkddb-async 2>/dev/null || true
  container_bash wb-mkddb 'rm -rf /data/work /data/templates; mkdir -p /data/work /data/templates'
  container_bash wb-mkddb-async 'rm -rf /data/work /data/templates; mkdir -p /data/work /data/templates' 2>/dev/null || true
fi

overall_fail=0
for suite in ${SUITES//,/ }; do
  md="$(suite_md "$suite")"; seed="$(suite_seed "$suite")"
  for c in ${CLIENTS//,/ }; do
    for eng in ${ENGINES//,/ }; do
      case "$eng" in
        mysql) addr="127.0.0.1:$MYSQL_PORT"; pass="$MYSQL_PW"; report_eng="mysql"; container="wb-mysql"; port="$MYSQL_PORT" ;;
        mkddb) addr="127.0.0.1:$MKDD_PORT"; pass=""; report_eng="mkddb"; container="wb-mkddb"; port="$MKDD_PORT" ;;
        mkddb-async) addr="127.0.0.1:$MKDD_ASYNC_PORT"; pass=""; report_eng="mkddb-async"; container="wb-mkddb-async"; port="$MKDD_ASYNC_PORT" ;;
      esac
      tag="${suite}_c${c}"
      tpl="/data/templates/${eng}_${tag}"
      fmtpl="/data/templates/${eng}_${tag}"
      if [ "$RESUME" = "1" ]; then
        all_done=1
        for m in ${MODES//,/ }; do
          cp_cell="$DATA_ROOT/results/${suite}_${eng}_${m}_c${c}.json"
          if ! python3 -c "import json,sys; d=json.load(open(sys.argv[1])); t=d.get('trials',[]); sys.exit(0 if len(t)>=int(sys.argv[2]) and not d.get('total_errors') and not any(x.get('errors') for x in t) else 1)" "$cp_cell" "$TRIALS" 2>/dev/null; then
            all_done=0
          fi
        done
        if [ "$all_done" = "1" ]; then
          echo "== reuse complete engine $suite $eng c=$c =="
          continue
        fi
      fi
      if [ "$RESUME" = "1" ] && ([ "$eng" = "mysql" ] && container_bash wb-mysql "test -d $fmtpl" || [ "$eng" != "mysql" ] && container_bash "$container" "test -d $fmtpl"); then
        echo "== reuse template $eng $suite c=$c =="
      else
      echo "== prepare $eng $suite c=$c =="
      if [ "$eng" = "mysql" ]; then
        mysql_stop || true
        container_bash wb-mysql 'rm -rf /data/work; cp -a --sparse=always /data/base /data/work'
        mysql_start
        "$DATA_ROOT/bin/writebench" -suite "smoke:$suite" -md "$md" -seed-sql "$seed" \
          -engine "$report_eng" -addr "127.0.0.1:$MYSQL_PORT" -user root -password "$MYSQL_PW" \
          -db-prefix "wb_${suite}" -db-tag "$tag" -clients "$c" -trials 1 -mode autocommit \
          -topology isolated -prepare-only -out "$DATA_ROOT/results/prep_${eng}_${tag}.json"
        mysql_stop
        container_bash wb-mysql "mkdir -p $(dirname $tpl); rm -rf $tpl; cp -a --sparse=always /data/work $tpl"
      else
        sync="full"; [ "$eng" = "mkddb-async" ] && sync="background"
        mkddb_stop "$container"
        container_bash "$container" 'rm -rf /data/work; mkdir -p /data/work'
        mkddb_start "$container" "$sync" "$port" --no-history
        "$DATA_ROOT/bin/writebench" -suite "smoke:$suite" -md "$md" -seed-sql "$seed" \
          -engine "$report_eng" -addr "127.0.0.1:$port" -user root -password "" \
          -db-prefix "wb_${suite}" -db-tag "$tag" -clients "$c" -trials 1 -mode autocommit \
          -topology shared -prepare-only -out "$DATA_ROOT/results/prep_${eng}_${tag}.json"
        mkddb_stop "$container"
        container_bash "$container" "mkdir -p $(dirname $tpl); rm -rf $tpl; cp -a --sparse=always /data/work $tpl"
      fi
      fi
      for mode in ${MODES//,/ }; do
        trial_paths=()
        for trial in $(seq 1 "$TRIALS"); do
          out_trial="$DATA_ROOT/results/${suite}_${eng}_${mode}_c${c}.trial${trial}.json"
          if [ "$RESUME" = "1" ] && [ -f "$out_trial" ] && python3 -c "import json,sys; d=json.load(open(sys.argv[1])); t=d.get('trials',[]); sys.exit(0 if len(t)==1 and t[0].get('errors',1)==0 else 1)" "$out_trial" 2>/dev/null; then
            echo "== reuse cell $suite $eng $mode c=$c trial=$trial =="
            trial_paths+=("$out_trial")
            continue
          fi
          echo "== cell $suite $eng $mode c=$c trial=$trial =="
          if [ "$eng" = "mysql" ]; then
            mysql_stop || true
            container_bash wb-mysql "rm -rf /data/work; cp -a --sparse=always $tpl /data/work"
            mysql_start
          else
            sync="full"; [ "$eng" = "mkddb-async" ] && sync="background"
            mkddb_stop "$container"
            container_bash "$container" "rm -rf /data/work; cp -a --sparse=always $tpl /data/work"
            mkddb_start "$container" "$sync" "$port"
          fi
          extra=()
          if [ "$eng" != "mysql" ] && [ "$c" -ge 4 ]; then extra+=(-require-coalesce); fi
          if ! "$DATA_ROOT/bin/writebench" \
            -suite "smoke:$suite" -md "$md" -seed-sql "$seed" \
            -engine "$report_eng" -addr "$addr" -user root -password "$pass" \
            -db-prefix "wb_${suite}" -db-tag "$tag" -clients "$c" -trials 1 \
            -mode "$mode" -batch-size "$BATCH_SIZE" -topology "$([ "$eng" = mysql ] && echo isolated || echo shared)" \
            -skip-setup ${extra[@]+"${extra[@]}"} -out "$out_trial"; then
            echo "cell assertion failed: $suite $eng $mode c=$c trial=$trial" >&2
            overall_fail=1
          fi
          trial_paths+=("$out_trial")
        done
        out="$DATA_ROOT/results/${suite}_${eng}_${mode}_c${c}.json"
        if ! merge_trials "$out" "$DATA_ROOT/results/env.json" "${trial_paths[@]}"; then
          overall_fail=1
        fi
      done
      # Release template storage before the next engine/client-size prefix.
      if [ "$eng" = "mysql" ]; then
        container_bash wb-mysql "rm -rf $tpl" || true
      else
        container_bash "$container" "rm -rf $tpl" || true
      fi
    done
  done
done

# Restart MySQL normally so reused containers are left healthy.
if [ "$overall_fail" -ne 0 ]; then
  echo "WB_FAIL results=$DATA_ROOT/results" >&2
  exit 1
fi

full_grid=1
[ "$SUITES" = "ecom,saas,heavy" ] || full_grid=0
[ "$CLIENTS" = "1,4,16" ] || full_grid=0
[ "$MODES" = "autocommit,batch" ] || full_grid=0
[ "$ENGINES" = "mysql,mkddb" ] || full_grid=0
[ "$TRIALS" -ge 3 ] || full_grid=0

summ_args=(--results "$DATA_ROOT/results" --out "$DATA_ROOT/results"
  --trials "$TRIALS" --suites "$SUITES" --engines "$ENGINES"
  --modes "$MODES" --clients "$CLIENTS")
[ -f "$WB_BEFORE_SUMMARY" ] && summ_args+=(--before "$WB_BEFORE_SUMMARY")
if [ "$full_grid" = "1" ]; then
  summ_args+=(--strict --no-archive-partial)
  if [ "$WB_ARCHIVE" = "1" ]; then
    summ_args+=(--archive "$WB_ARCHIVE_DIR")
  fi
fi
if ! python3 "$ROOT/bench/writebench/summarize.py" "${summ_args[@]}"; then
  echo "WB_FAIL summary gate failed results=$DATA_ROOT/results" >&2
  exit 1
fi
echo "WB_DONE results=$DATA_ROOT/results"
