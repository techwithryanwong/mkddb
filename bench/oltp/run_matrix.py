#!/usr/bin/env python3
"""OLTP scorecard matrix orchestrator (T16b).

Runs matched-container cells for MySQL 8.4 (durable InnoDB), PostgreSQL 16+
(fsync=on, synchronous_commit=on), and mkddb (1 CPU / 1 GiB, --wal-sync full)
across YCSB A-F, sysbench-style OLTP workloads, core/connection dimensions,
hot-row contention, sustained checkpoint load, delete/reinsert churn, and
crash recovery.  Results and before/after JSON are archived under
bench/baseline/oltp/.
"""
import argparse
import datetime
import hashlib
import json
import os
import platform
import re
import shutil
import subprocess
import sys
import time
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
DATA_ROOT = Path(os.environ.get("OLTP_DATA_ROOT", "/tmp/oltp-scorecard"))
RESULTS_DIR = DATA_ROOT / "results"
CELLS_DIR = RESULTS_DIR / "cells"
ARCHIVE_DIR = Path(os.environ.get("OLTP_ARCHIVE_DIR", str(ROOT / "bench/baseline/oltp")))
DRIVER = DATA_ROOT / "bin" / "oltpdriver"
MKDD_BIN = DATA_ROOT / "bin" / "mkddb"
BEFORE_MKDD_SRC = Path(os.environ.get("OLTP_MKDD_BEFORE_BIN", "/tmp/writebench-matrix/bin/writebench-mkddb"))

MYSQL_PORT = int(os.environ.get("OLTP_MYSQL_PORT", "33362"))
PG_PORT = int(os.environ.get("OLTP_POSTGRES_PORT", "33363"))
MKDD_PORT = int(os.environ.get("OLTP_MKDD_PORT", "33372"))
BEFORE_PORT = int(os.environ.get("OLTP_MKDD_BEFORE_PORT", "33382"))

MAIN_WORKLOADS = [
    "ycsb_a", "ycsb_b", "ycsb_c", "ycsb_d", "ycsb_e", "ycsb_f",
    "oltp_point_select", "oltp_read_write", "oltp_update_index", "oltp_insert",
]
MAIN_CLIENTS = [1, 4, 16]
CORE_LEVELS = [1, 4, 8, 16]
SWEEP_CLIENTS = [1, 4, 16, 64, 256]
BEFORE_WORKLOADS = ["ycsb_a", "ycsb_b", "ycsb_c", "oltp_point_select", "oltp_read_write"]

DEFAULT_DURATION = float(os.environ.get("OLTP_DURATION", "2.0"))
DEFAULT_WARMUP = float(os.environ.get("OLTP_WARMUP", "0.4"))
YCSB_ROWS = int(os.environ.get("OLTP_YCSB_ROWS", "10000"))
SBTEST_ROWS = int(os.environ.get("OLTP_SBTEST_ROWS", "10000"))
CHURN_ROWS = int(os.environ.get("OLTP_CHURN_ROWS", "3000"))
CHURN_CYCLES = int(os.environ.get("OLTP_CHURN_CYCLES", "4"))


def utcnow():
    return datetime.datetime.now(datetime.timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def log(msg):
    print(f"[oltp {datetime.datetime.now().strftime('%H:%M:%S')}] {msg}", flush=True)


def run(cmd, check=True, capture=True, timeout=None, input_text=None):
    p = subprocess.run(
        cmd, capture_output=capture, text=True, timeout=timeout, input=input_text
    )
    if check and p.returncode != 0:
        raise RuntimeError(
            f"command failed rc={p.returncode}: {cmd}\n"
            f"stdout:\n{p.stdout}\nstderr:\n{p.stderr}"
        )
    return p


def sha256_file(path):
    h = hashlib.sha256()
    with open(path, "rb") as f:
        for chunk in iter(lambda: f.read(1 << 20), b""):
            h.update(chunk)
    return h.hexdigest()


def docker_info():
    try:
        p = run(["docker", "info", "--format", "{{.NCPU}} {{.MemTotal}} {{.ServerVersion}}"], check=False)
        if p.returncode == 0:
            parts = p.stdout.strip().split()
            if len(parts) >= 3:
                return int(parts[0]), int(parts[1]), parts[2]
    except Exception:
        pass
    return os.cpu_count() or 1, 0, "unknown"


DOCKER_VM_CPUS, DOCKER_VM_MEM, DOCKER_VERSION = docker_info()
HOST_CPUS = os.cpu_count() or DOCKER_VM_CPUS

ENGINES = {
    "mysql": {
        "key": "mysql", "driver_engine": "mysql", "report_engine": "mysql",
        "container": "oltp-mysql", "volume": "oltp-mysql-vol", "port": MYSQL_PORT,
        "user": "root", "password": "", "db": "oltp", "image": "mysql:8.4",
        "data_path": "/data/work", "proc_names": ["mysqld"],
    },
    "postgres": {
        "key": "postgres", "driver_engine": "postgres", "report_engine": "postgres",
        "container": "oltp-postgres", "volume": "oltp-postgres-vol", "port": PG_PORT,
        "user": "postgres", "password": "", "db": "oltp", "image": "postgres:16-alpine",
        "data_path": "/var/lib/postgresql/data", "proc_names": ["postgres"],
    },
    "mkddb": {
        "key": "mkddb", "driver_engine": "mkddb", "report_engine": "mkddb",
        "container": "oltp-mkddb", "volume": "oltp-mkddb-vol", "port": MKDD_PORT,
        "user": "root", "password": "", "db": "oltp", "image": "debian:bookworm-slim",
        "data_path": "/data/work", "proc_names": ["mkddb"], "binary": str(MKDD_BIN),
    },
    "mkddb_before": {
        "key": "mkddb_before", "driver_engine": "mkddb", "report_engine": "mkddb_before",
        "container": "oltp-mkddb-before", "volume": "oltp-mkddb-before-vol", "port": BEFORE_PORT,
        "user": "root", "password": "", "db": "oltp", "image": "debian:bookworm-slim",
        "data_path": "/data/work", "proc_names": ["mkddb"],
        "binary": str(BEFORE_MKDD_SRC),
    },
}

ENGINE_STATE = {}


def addr_of(cfg):
    return f"127.0.0.1:{cfg['port']}"


def driver_json(cfg, args, out_path, timeout=None):
    cmd = [
        str(DRIVER), "-engine", cfg["driver_engine"], "-addr", addr_of(cfg),
        "-user", cfg["user"], "-password", cfg["password"], "-db", cfg["db"],
        "-out", str(out_path),
    ] + args
    p = run(cmd, timeout=timeout)
    return json.loads(Path(out_path).read_text())


def wait_gone_exec(container, pattern):
    for _ in range(300):
        p = run(["docker", "exec", container, "sh", "-c", f"pgrep -f {pattern!r} || true"], check=False)
        if not p.stdout.strip():
            return
        time.sleep(0.05)


def proc_kill_script(names, hard=False):
    alt = "|".join(names)
    sig = "KILL" if hard else "TERM"
    return (
        "pids=''; "
        "for d in /proc/[0-9]*; do "
        "comm=$(cat \"$d/comm\" 2>/dev/null) || continue; "
        f"case \"$comm\" in {alt}) p=\"${{d##*/}}\"; pids=\"$pids $p\";; esac; "
        "done; "
        f"for p in $pids; do kill -{sig} $p 2>/dev/null || true; done; "
        + ("" if hard else
           "for i in $(seq 1 100); do "
           "alive=0; for p in $pids; do kill -0 $p 2>/dev/null && alive=1; done; "
           "[ $alive = 0 ] && break; sleep 0.1; done; "
           "for p in $pids; do kill -KILL $p 2>/dev/null || true; done")
    )


def stop_proc(container, names):
    run(["docker", "exec", container, "bash", "-c", proc_kill_script(names)], check=False)
    time.sleep(0.05)


def mkddb_stop(cfg):
    stop_proc(cfg["container"], ["mkddb"])


def mkddb_start(cfg, cores, extra_flags=""):
    mkddb_stop(cfg)
    gomax = max(1, min(cores, DOCKER_VM_CPUS))
    if cfg["key"] == "mkddb_before":
        flags = "--query-cache 0 --wal-sync full --backfill-row off --allow-insecure-remote"
    else:
        flags = (
            "--query-cache 0 --disable-binlog --wal-sync full --backfill-row off --allow-insecure-remote "
            "--checkpoint-interval 60s --wal-checkpoint-bytes 67108864"
        )
    if extra_flags:
        flags += " " + extra_flags
    cmd = (
        f"export GOMAXPROCS={gomax} GOMEMLIMIT=700MiB GOGC=30; "
        "echo $$ > /tmp/mkddb.pid; "
        f"exec /mkddb --db /data/work serve --listen 0.0.0.0:3306 {flags}"
    )
    run(["docker", "exec", "-d", cfg["container"], "bash", "-c", cmd])
    wait_ready(cfg, timeout=60)
    st = ENGINE_STATE.setdefault(cfg["key"], {})
    st.update({"cores": cores, "gomaxprocs": gomax, "extra_flags": extra_flags})


def start_mysqld_process(cfg):
    flags = (
        "--user=mysql --datadir=/data/work --bind-address=0.0.0.0 --port=3306 "
        "--socket=/tmp/mysql.sock --pid-file=/data/work/mysqld.pid "
        "--innodb-buffer-pool-size=256M --innodb-flush-log-at-trx-commit=1 "
        "--sync-binlog=1 --disable-log-bin --max-connections=512 "
        "--default-time-zone=+00:00"
    )
    cmd = f"echo $$ > /tmp/mysql.pid; exec /usr/sbin/mysqld {flags}"
    run(["docker", "exec", "-d", cfg["container"], "bash", "-c", cmd])


def mysql_start(cfg):
    stop_proc(cfg["container"], ["mysqld"])
    start_mysqld_process(cfg)
    wait_ready(cfg, timeout=90)


def postgres_start(cfg):
    run(["docker", "start", cfg["container"]])
    wait_ready(cfg, timeout=90)


def wait_ready(cfg, timeout=60, out_name=None):
    out = RESULTS_DIR / (out_name or f"ping_{cfg['key']}.json")
    # Ping without depending on the application database having been created
    # yet (MySQL/mkddb prepare creates it afterwards; Postgres always has
    # the built-in postgres database).
    ping_db = "postgres" if cfg["driver_engine"] == "postgres" else ""
    cmd = [
        str(DRIVER), "-engine", cfg["driver_engine"], "-addr", addr_of(cfg),
        "-user", cfg["user"], "-password", cfg["password"], "-db", ping_db,
        "-action", "ping", "-timeout", f"{int(timeout)}s", "-out", str(out),
    ]
    p = run(cmd, check=False, timeout=timeout + 20)
    if p.returncode != 0:
        raise RuntimeError(f"engine {cfg['key']} not ready: {p.stderr}\n{p.stdout}")
    return json.loads(out.read_text())


def ensure_container_removed(name, volume):
    run(["docker", "rm", "-f", name], check=False)
    run(["docker", "volume", "rm", volume], check=False)


def create_mysql(fresh=True):
    cfg = ENGINES["mysql"]
    if fresh:
        ensure_container_removed(cfg["container"], cfg["volume"])
        run(["docker", "volume", "create", cfg["volume"]])
        run([
            "docker", "run", "-d", "--name", cfg["container"],
            "--cpus=1", "--memory=1g", "--memory-swap=1g",
            "-p", f"127.0.0.1:{cfg['port']}:3306",
            "-v", f"{cfg['volume']}:/data",
            "--entrypoint", "/bin/bash", cfg["image"],
            "-c", "while true; do sleep 3600; done",
        ])
        run([
            "docker", "exec", cfg["container"], "bash", "-c",
            "rm -rf /data/work; mkdir -p /data/work; chown mysql:mysql /data/work; "
            "/usr/sbin/mysqld --initialize-insecure --user=mysql --datadir=/data/work",
        ], timeout=120)
        start_mysqld_process(cfg)
        for _ in range(300):
            p = run([
                "docker", "exec", cfg["container"], "bash", "-c",
                "mysql --socket=/tmp/mysql.sock -uroot -N -e 'SELECT 1'",
            ], check=False)
            if p.returncode == 0:
                break
            time.sleep(0.2)
        else:
            raise RuntimeError("mysql socket did not become ready during init")
        run([
            "docker", "exec", cfg["container"], "bash", "-c",
            "mysql --socket=/tmp/mysql.sock -uroot -e \""
            "CREATE USER IF NOT EXISTS 'root'@'%' IDENTIFIED BY ''; "
            "GRANT ALL PRIVILEGES ON *.* TO 'root'@'%' WITH GRANT OPTION; FLUSH PRIVILEGES;\"",
        ])
        wait_ready(cfg, timeout=90)
    else:
        if run(["docker", "inspect", cfg["container"]], check=False).returncode != 0:
            create_mysql(True)
            return
        if run(["docker", "inspect", "-f", "{{.State.Running}}", cfg["container"]], check=False).stdout.strip() != "true":
            run(["docker", "start", cfg["container"]])
        mysql_start(cfg)


def create_postgres(fresh=True):
    cfg = ENGINES["postgres"]
    if fresh:
        ensure_container_removed(cfg["container"], cfg["volume"])
        run(["docker", "volume", "create", cfg["volume"]])
        run([
            "docker", "run", "-d", "--name", cfg["container"],
            "--cpus=1", "--memory=1g", "--memory-swap=1g",
            "-p", f"127.0.0.1:{cfg['port']}:5432",
            "-v", f"{cfg['volume']}:/var/lib/postgresql/data",
            "-e", "POSTGRES_HOST_AUTH_METHOD=trust",
            "-e", "POSTGRES_USER=postgres",
            "-e", "POSTGRES_DB=oltp",
            cfg["image"],
            "-c", "fsync=on", "-c", "synchronous_commit=on",
            "-c", "max_connections=500", "-c", "shared_buffers=128MB",
            "-c", "checkpoint_timeout=30s", "-c", "max_wal_size=128MB",
            "-c", "log_min_messages=warning",
        ])
        wait_ready(cfg, timeout=90)
    else:
        if run(["docker", "inspect", cfg["container"]], check=False).returncode != 0:
            create_postgres(True)
            return
        if run(["docker", "inspect", "-f", "{{.State.Running}}", cfg["container"]], check=False).stdout.strip() != "true":
            postgres_start(cfg)


def create_mkddb(cfg, fresh=True):
    if fresh:
        ensure_container_removed(cfg["container"], cfg["volume"])
        run(["docker", "volume", "create", cfg["volume"]])
        run([
            "docker", "run", "-d", "--name", cfg["container"],
            "--cpus=1", "--memory=1g", "--memory-swap=1g",
            "-p", f"127.0.0.1:{cfg['port']}:3306",
            "-v", f"{cfg['volume']}:/data",
            "--entrypoint", "/bin/bash", cfg["image"],
            "-c", "while true; do sleep 3600; done",
        ])
        run(["docker", "exec", cfg["container"], "bash", "-c", "rm -rf /data/work; mkdir -p /data/work"])
        run(["docker", "cp", cfg["binary"], f"{cfg['container']}:/mkddb"])
        run(["docker", "exec", cfg["container"], "chmod", "+x", "/mkddb"])
    else:
        if run(["docker", "inspect", cfg["container"]], check=False).returncode != 0:
            # Resume: recreate the container around the existing volume without
            # deleting prepared database files.
            if run(["docker", "volume", "inspect", cfg["volume"]], check=False).returncode != 0:
                run(["docker", "volume", "create", cfg["volume"]])
            run([
                "docker", "run", "-d", "--name", cfg["container"],
                "--cpus=1", "--memory=1g", "--memory-swap=1g",
                "-p", f"127.0.0.1:{cfg['port']}:3306",
                "-v", f"{cfg['volume']}:/data",
                "--entrypoint", "/bin/bash", cfg["image"],
                "-c", "while true; do sleep 3600; done",
            ])
            run(["docker", "exec", cfg["container"], "bash", "-c", "mkdir -p /data/work"])
        if run(["docker", "inspect", "-f", "{{.State.Running}}", cfg["container"]], check=False).stdout.strip() != "true":
            run(["docker", "start", cfg["container"]])
        run(["docker", "cp", cfg["binary"], f"{cfg['container']}:/mkddb"])
        run(["docker", "exec", cfg["container"], "chmod", "+x", "/mkddb"])


def set_cores(cfg, cores):
    st = ENGINE_STATE.setdefault(cfg["key"], {})
    # Docker cannot assign more CPUs than the VM exposes; requested core
    # levels above the VM limit still record effective_cores on the cell.
    quota = max(1, min(int(cores), int(DOCKER_VM_CPUS)))
    if st.get("container_cpus") == quota:
        return
    run(["docker", "update", "--cpus", str(quota), cfg["container"]])
    st["container_cpus"] = quota


def ensure_mkddb_running(cfg, cores, force=False):
    st = ENGINE_STATE.get(cfg["key"], {})
    if force or st.get("cores") != cores or st.get("running") is not True or "extra_flags" not in st:
        mkddb_start(cfg, cores, st.get("extra_flags", ""))
        ENGINE_STATE[cfg["key"]]["running"] = True


def process_peak_rss_mb(cfg):
    names = "|".join(cfg["proc_names"])
    shell = (
        "for d in /proc/[0-9]*; do "
        "comm=$(cat \"$d/comm\" 2>/dev/null) || continue; "
        f"case \"$comm\" in {names}) "
        "h=$(awk '/^VmHWM:/{print $2}' \"$d/status\" 2>/dev/null); "
        "r=$(awk '/^VmRSS:/{print $2}' \"$d/status\" 2>/dev/null); "
        "echo \"$comm $h $r\";; esac; done"
    )
    p = run(["docker", "exec", cfg["container"], "sh", "-c", shell], check=False)
    max_hwm = 0.0
    sum_rss = 0.0
    for line in p.stdout.splitlines():
        parts = line.split()
        if len(parts) < 3:
            continue
        try:
            h = float(parts[1] or 0)
            r = float(parts[2] or 0)
        except ValueError:
            continue
        max_hwm = max(max_hwm, h)
        sum_rss += r
    kb = max(max_hwm, sum_rss)
    return round(kb / 1024.0, 1)


def db_dir_size_bytes(cfg):
    p = run(["docker", "exec", cfg["container"], "sh", "-c", f"du -sk {cfg['data_path']} 2>/dev/null | awk '{{print $1}}'"], check=False)
    try:
        return int(p.stdout.strip().splitlines()[0]) * 1024
    except Exception:
        return 0


def engine_platform_info(cfg):
    info = {
        "container": cfg["container"],
        "image": cfg["image"],
        "port": cfg["port"],
        "data_path": cfg["data_path"],
        "driver_engine": cfg["driver_engine"],
        "report_engine": cfg["report_engine"],
    }
    try:
        p = run(["docker", "image", "inspect", cfg["image"], "--format", "{{json .RepoDigests}} {{.Id}}"], check=False)
        if p.returncode == 0:
            info["image_inspect"] = p.stdout.strip()
    except Exception:
        pass
    if cfg["key"] in ("mkddb", "mkddb_before"):
        binpath = cfg.get("binary")
        if binpath and os.path.exists(binpath):
            info["binary_sha256"] = sha256_file(binpath)
        if cfg["key"] == "mkddb":
            info["flags"] = [
                "serve", "--query-cache", "0", "--disable-binlog", "--wal-sync", "full",
                "--backfill-row", "off",
                "--allow-insecure-remote", "--checkpoint-interval", "60s",
                "--wal-checkpoint-bytes", "67108864",
            ]
            info["sustained_flags"] = [
                "serve", "--query-cache", "0", "--disable-binlog", "--wal-sync", "full",
                "--backfill-row", "off",
                "--allow-insecure-remote", "--checkpoint-interval", "1s",
                "--wal-checkpoint-bytes", "8388608",
            ]
            info["go_env"] = "GOMAXPROCS=min(requested_cores,docker_vm_cpus) GOMEMLIMIT=700MiB GOGC=30"
        else:
            info["flags"] = ["serve", "--query-cache", "0", "--wal-sync", "full", "--backfill-row", "off", "--allow-insecure-remote"]
    elif cfg["key"] == "mysql":
        info["flags"] = [
            "--innodb-buffer-pool-size=256M", "--innodb-flush-log-at-trx-commit=1",
            "--sync-binlog=1", "--disable-log-bin", "--max-connections=512",
            "--default-time-zone=+00:00",
        ]
    elif cfg["key"] == "postgres":
        info["flags"] = [
            "-c", "fsync=on", "-c", "synchronous_commit=on", "-c", "max_connections=500",
            "-c", "shared_buffers=128MB", "-c", "checkpoint_timeout=30s",
            "-c", "max_wal_size=128MB",
        ]
    return info


class Runner:
    def __init__(self, args):
        self.args = args
        self.resume = bool(getattr(args, "resume", False))
        self.cell_seq = 0
        self.insert_seq = {}
        self.cells = []
        self.logs_dir = DATA_ROOT / "logs"
        self.logs_dir.mkdir(parents=True, exist_ok=True)
        RESULTS_DIR.mkdir(parents=True, exist_ok=True)
        CELLS_DIR.mkdir(parents=True, exist_ok=True)

    def reused_cell(self, out_path, cfg, workload, clients, cores, profile, hot_rows=0):
        if not self.resume or not out_path.exists():
            return None
        try:
            data = json.loads(out_path.read_text())
        except Exception:
            return None
        if (
            data.get("action") == "run"
            and data.get("engine") == cfg["report_engine"]
            and data.get("workload") == workload
            and data.get("clients") == clients
            and data.get("cores") == cores
            and data.get("profile") == profile
            and data.get("hot_rows", 0) == hot_rows
            and data.get("errors", 0) == 0
        ):
            return data
        return None

    def recover_engine(self, cfg, cores, extra_flags):
        try:
            if cfg["driver_engine"] == "mkddb":
                try:
                    mkddb_start(cfg, cores, extra_flags)
                except Exception:
                    run(["docker", "exec", cfg["container"], "bash", "-c", proc_kill_script(["mkddb"], hard=True)], check=False)
                    time.sleep(0.2)
                    mkddb_start(cfg, cores, extra_flags)
                ENGINE_STATE[cfg["key"]]["running"] = True
            elif cfg["key"] == "mysql":
                mysql_start(cfg)
                ENGINE_STATE[cfg["key"]]["running"] = True
            elif cfg["key"] == "postgres":
                run(["docker", "restart", cfg["container"]])
                wait_ready(cfg, timeout=90)
                ENGINE_STATE[cfg["key"]]["running"] = True
        except Exception as exc:  # noqa: BLE001
            log(f"warn: recovery for {cfg['report_engine']} failed: {exc}")

    def next_insert_base(self, cfg):
        # Keep inserted rowids near the seeded range. mkddb's fixed-width
        # tables map rowid to a direct slot offset, so multi-billion insert
        # IDs create giant sparse slot spaces and make post-restart scans hang.
        n = self.insert_seq.get(cfg["key"], 0) + 1
        self.insert_seq[cfg["key"]] = n
        return 20_000 + n * 20_000

    def run_cell(self, cfg, workload, clients, cores, profile, filename,
                 duration=None, warmup=None, hot_rows=0, extra_flags="", bucket_seconds=1.0,
                 trials=1, label="", insert_base=None):
        out_path = CELLS_DIR / filename
        reused = self.reused_cell(out_path, cfg, workload, clients, cores, profile, hot_rows)
        if reused is not None:
            log(f"reuse cell {filename}")
            self.cells.append(reused)
            return reused
        duration = DEFAULT_DURATION if duration is None else duration
        warmup = DEFAULT_WARMUP if warmup is None else warmup
        is_mkddb = cfg["driver_engine"] == "mkddb"
        if is_mkddb:
            st = ENGINE_STATE.setdefault(cfg["key"], {})
            if st.get("extra_flags", "") != extra_flags or st.get("cores") != cores or not st.get("running"):
                mkddb_start(cfg, cores, extra_flags)
                ENGINE_STATE[cfg["key"]]["running"] = True
        set_cores(cfg, cores)
        # For mysql/postgres ensure running.
        if cfg["key"] == "mysql":
            p = run(["docker", "exec", cfg["container"], "bash", "-c",
                     "found=0; for d in /proc/[0-9]*; do [ \"$(cat $d/comm 2>/dev/null)\" = mysqld ] && found=1; done; echo $found"], check=False)
            if p.stdout.strip() != "1":
                mysql_start(cfg)
            ENGINE_STATE[cfg["key"]]["running"] = True
        elif cfg["key"] == "postgres":
            if run(["docker", "inspect", "-f", "{{.State.Running}}", cfg["container"]], check=False).stdout.strip() != "true":
                postgres_start(cfg)
            ENGINE_STATE[cfg["key"]]["running"] = True
        if insert_base is None:
            if workload in ("ycsb_d", "ycsb_e", "oltp_insert"):
                insert_base = self.next_insert_base(cfg)
            else:
                insert_base = 20_000
        cmd_args = [
            "-action", "run", "-workload", workload, "-clients", str(clients),
            "-duration", str(duration), "-warmup", str(warmup), "-trial", "1",
            "-cores", str(cores), "-memory-mb", "1024", "-hot-rows", str(hot_rows),
            "-seed", "20261229", "-insert-base", str(insert_base),
            "-ycsb-rows", str(YCSB_ROWS), "-sbtest-rows", str(SBTEST_ROWS),
            "-bucket-seconds", str(bucket_seconds), "-label", label,
        ]
        log(f"cell {cfg['report_engine']} {workload} c={clients} cores={cores} profile={profile} dur={duration}s")
        t0 = time.time()
        timeout_s = max(30.0, duration * 10 + 20)
        err_text = ""
        try:
            p = run([
                str(DRIVER), "-engine", cfg["driver_engine"], "-addr", addr_of(cfg),
                "-user", cfg["user"], "-password", cfg["password"], "-db", cfg["db"],
                "-out", str(out_path),
            ] + cmd_args, check=False, timeout=timeout_s)
            if p.returncode != 0:
                err_text = f"cell failed rc={p.returncode}: {p.stderr}"
        except subprocess.TimeoutExpired as exc:
            err_text = f"cell timed out after {timeout_s}s: {exc}"
        if err_text:
            log(f"  !! {err_text}")
            self.recover_engine(cfg, cores, extra_flags)
            data = {
                "engine": cfg["report_engine"], "workload": workload, "action": "run",
                "clients": clients, "duration_s": duration, "warmup_s": warmup,
                "trial": 1, "cores": cores, "memory_mb": 1024,
                "hot_rows": hot_rows, "seed": 20261229, "insert_base": insert_base,
                "addr": addr_of(cfg), "server_version": "",
                "started_at": utcnow(), "wall_ms": round(timeout_s * 1000, 1),
                "timed_wall_ms": round(timeout_s * 1000, 1), "ops": 0,
                "statements": 0, "errors": 1, "first_error": err_text,
                "throughput_ops_sec": 0.0, "throughput_statements_sec": 0.0,
                "latency_ms": {"count": 0, "p50": 0.0, "p95": 0.0, "p99": 0.0,
                               "p999": 0.0, "mean": 0.0, "max": 0.0},
                "mean_ms_per_op": 0.0, "buckets_ops_sec": [],
                "driver_allocs_per_op": 0.0, "driver_alloc_bytes_per_op": 0.0,
                "driver_gc_pause_ms": 0.0, "driver_num_gc": 0,
                "clients_detail": [], "label": label,
            }
            data["base_engine"] = cfg["driver_engine"]
            data["container"] = cfg["container"]
            data["profile"] = profile
            data["requested_cores"] = cores
            data["effective_cores"] = min(cores, DOCKER_VM_CPUS)
            data["host_cpus"] = HOST_CPUS
            data["docker_vm_cpus"] = DOCKER_VM_CPUS
            data["peak_rss_mb"] = process_peak_rss_mb(cfg)
            data["profile_elapsed_s"] = round(time.time() - t0, 3)
            out_path.write_text(json.dumps(data, indent=2) + "\n")
            self.cells.append(data)
            return data
        data = json.loads(out_path.read_text())
        data["engine"] = cfg["report_engine"]
        data["base_engine"] = cfg["driver_engine"]
        data["container"] = cfg["container"]
        data["profile"] = profile
        data["requested_cores"] = cores
        data["effective_cores"] = min(cores, DOCKER_VM_CPUS)
        data["host_cpus"] = HOST_CPUS
        data["docker_vm_cpus"] = DOCKER_VM_CPUS
        data["memory_mb"] = 1024
        data["peak_rss_mb"] = process_peak_rss_mb(cfg)
        data["profile_elapsed_s"] = round(time.time() - t0, 3)
        if cfg["key"] == "mkddb":
            data["checkpoint_flags"] = extra_flags or "--checkpoint-interval 60s --wal-checkpoint-bytes 67108864"
        elif cfg["key"] == "postgres" and profile == "sustained":
            data["checkpoint_flags"] = "checkpoint_timeout=30s (PG minimum); max_wal_size=128MB"
        elif cfg["key"] == "mysql":
            data["checkpoint_flags"] = "InnoDB durable redo/checkpoint defaults (flush_log_at_trx_commit=1, sync_binlog=1)"
        out_path.write_text(json.dumps(data, indent=2) + "\n")
        self.cells.append(data)
        log(
            f"  -> {data['throughput_ops_sec']:.0f} ops/s p50={data['latency_ms']['p50']:.3f}ms "
            f"p99={data['latency_ms']['p99']:.3f}ms errors={data['errors']} "
            f"rss={data['peak_rss_mb']}MB"
        )
        return data

    def prepare_engine(self, cfg):
        log(f"prepare {cfg['report_engine']} (ycsb={YCSB_ROWS}, sbtest={SBTEST_ROWS}, churn={CHURN_ROWS})")
        out = RESULTS_DIR / f"prep_{cfg['key']}.json"
        res = driver_json(
            cfg, [
                "-action", "prepare", "-ycsb-rows", str(YCSB_ROWS),
                "-sbtest-rows", str(SBTEST_ROWS), "-churn-rows", str(CHURN_ROWS),
            ],
            out, timeout=600,
        )
        return res

    def run_churn(self, cfg):
        out = CELLS_DIR / f"churn_{cfg['report_engine']}.json"
        if self.resume and out.exists():
            try:
                res = json.loads(out.read_text())
                if res.get("action") == "churn" and res.get("errors", 0) == 0:
                    log(f"reuse churn {cfg['report_engine']}")
                    self.cells.append(res)
                    return res
            except Exception:
                pass
        log(f"churn {cfg['report_engine']}")
        before = db_dir_size_bytes(cfg)
        res = driver_json(
            cfg, [
                "-action", "churn", "-churn-rows", str(CHURN_ROWS),
                "-churn-cycles", str(CHURN_CYCLES),
                "-label", "delete/reinsert churn",
            ],
            out, timeout=300,
        )
        after = db_dir_size_bytes(cfg)
        res["db_size_before_bytes"] = before
        res["db_size_after_bytes"] = after
        res["db_growth_bytes"] = after - before
        res["db_growth_pct"] = round(100.0 * (after - before) / before, 2) if before else None
        res["data_path"] = cfg["data_path"]
        addr = addr_of(cfg)
        res["addr"] = addr
        out.write_text(json.dumps(res, indent=2) + "\n")
        self.cells.append(res)
        log(
            f"  -> deleted={res['deleted']} inserted={res['inserted']} "
            f"size {before}->{after} ({res['db_growth_pct']}%) errors={res['errors']}"
        )
        return res

    def kill_and_restart(self, cfg):
        key = cfg["key"]
        if key in ("mkddb", "mkddb_before"):
            run(["docker", "exec", cfg["container"], "bash", "-c", proc_kill_script(["mkddb"], hard=True)])
            time.sleep(0.1)
            t0 = time.time()
            flags = ENGINE_STATE.get(key, {}).get("extra_flags", "")
            cores = ENGINE_STATE.get(key, {}).get("cores", 1)
            mkddb_start(cfg, cores, flags)
            return time.time() - t0
        if key == "mysql":
            run(["docker", "exec", cfg["container"], "bash", "-c", proc_kill_script(["mysqld"], hard=True)])
            time.sleep(0.1)
            t0 = time.time()
            mysql_start(cfg)
            return time.time() - t0
        if key == "postgres":
            run(["docker", "kill", "-s", "KILL", cfg["container"]], check=False)
            time.sleep(0.1)
            t0 = time.time()
            run(["docker", "start", cfg["container"]])
            wait_ready(cfg, timeout=90)
            return time.time() - t0
        raise ValueError(key)

    def run_crash(self, cfg):
        out = CELLS_DIR / f"crash_{cfg['report_engine']}.json"
        if self.resume and out.exists():
            try:
                res = json.loads(out.read_text())
                if res.get("action") == "crash" and res.get("ok"):
                    log(f"reuse crash {cfg['report_engine']}")
                    self.cells.append(res)
                    return res
            except Exception:
                pass
        log(f"crash recovery {cfg['report_engine']}")
        before_out = RESULTS_DIR / f"count_before_{cfg['key']}.json"
        count_before = driver_json(cfg, ["-action", "count", "-table", "churn"], before_out)
        t0 = time.time()
        # Give just-committed state a moment to settle; WAL durability is already
        # exercised by committed churn rows.
        time.sleep(0.2)
        recovery_s = self.kill_and_restart(cfg)
        after_out = RESULTS_DIR / f"count_after_{cfg['key']}.json"
        count_after = driver_json(cfg, ["-action", "count", "-table", "churn"], after_out)
        rep = {
            "engine": cfg["report_engine"],
            "action": "crash",
            "recovery_seconds": round(recovery_s, 3),
            "rows_before": count_before.get("rows", 0),
            "rows_after": count_after.get("rows", 0),
            "ok": count_before.get("rows", 0) == count_after.get("rows", 0),
            "started_at": utcnow(),
        }
        out.write_text(json.dumps(rep, indent=2) + "\n")
        self.cells.append(rep)
        log(f"  -> recovery={rep['recovery_seconds']}s rows {rep['rows_before']}->{rep['rows_after']} ok={rep['ok']}")
        return rep

    def ping_version(self, cfg):
        out = RESULTS_DIR / f"version_{cfg['key']}.json"
        try:
            d = driver_json(cfg, ["-action", "ping", "-timeout", "5s"], out)
            return d
        except Exception:
            return None


def build_binaries():
    (DATA_ROOT / "bin").mkdir(parents=True, exist_ok=True)
    log("build static Linux mkddb binary")
    env = os.environ.copy()
    env.update({"CGO_ENABLED": "0", "GOOS": "linux", "GOARCH": "amd64"})
    p = subprocess.run(["go", "build", "-o", str(MKDD_BIN), "./cmd/mkddb"], cwd=str(ROOT), env=env, capture_output=True, text=True)
    if p.returncode != 0:
        raise RuntimeError(f"build linux mkddb failed:\n{p.stdout}\n{p.stderr}")
    log("build oltpdriver")
    p = subprocess.run(["go", "build", "-o", str(DRIVER), "./bench/oltp/driver"], cwd=str(ROOT), capture_output=True, text=True)
    if p.returncode != 0:
        raise RuntimeError(f"build oltpdriver failed:\n{p.stdout}\n{p.stderr}")


def environment_manifest():
    info = {
        "generated_at": utcnow(),
        "host": {
            "platform": platform.platform(),
            "machine": platform.machine(),
            "host_cpus": HOST_CPUS,
            "docker_vm_cpus": DOCKER_VM_CPUS,
            "docker_vm_mem_bytes": DOCKER_VM_MEM,
            "docker_version": DOCKER_VERSION,
        },
        "config": {
            "main_workloads": MAIN_WORKLOADS,
            "main_clients": MAIN_CLIENTS,
            "core_levels": CORE_LEVELS,
            "sweep_clients": SWEEP_CLIENTS,
            "duration_s": DEFAULT_DURATION,
            "warmup_s": DEFAULT_WARMUP,
            "ycsb_rows": YCSB_ROWS,
            "sbtest_rows": SBTEST_ROWS,
            "churn_rows": CHURN_ROWS,
            "churn_cycles": CHURN_CYCLES,
        },
        "binaries": {
            "oltpdriver": {"path": str(DRIVER), "sha256": sha256_file(DRIVER)},
            "mkddb": {"path": str(MKDD_BIN), "sha256": sha256_file(MKDD_BIN)},
        },
        "engines": {},
        "seeds": {
            "oltpdriver_seed": 20261229,
            "ycsb_distribution": "zipfian(s=1.2,v=1) for ycsb workloads; uniform when hot_rows>0",
            "oltp_read_write_profile": "10 point selects + 4 range queries (20-row span) + index update + non-index update + delete/insert inside one explicit transaction",
            "ycsb_e_scan_rows": 100,
        },
    }
    for key in ("mysql", "postgres", "mkddb"):
        info["engines"][key] = engine_platform_info(ENGINES[key])
    if BEFORE_MKDD_SRC.exists():
        info["engines"]["mkddb_before"] = engine_platform_info(ENGINES["mkddb_before"])
        info["binaries"]["mkddb_before"] = {
            "path": str(BEFORE_MKDD_SRC), "sha256": sha256_file(BEFORE_MKDD_SRC)
        }
    return info


def cell_summary(d):
    lat = d.get("latency_ms") or {}
    res = {
        "engine": d.get("engine"),
        "workload": d.get("workload"),
        "clients": d.get("clients"),
        "cores": d.get("cores"),
        "requested_cores": d.get("requested_cores"),
        "effective_cores": d.get("effective_cores"),
        "hot_rows": d.get("hot_rows"),
        "profile": d.get("profile"),
        "ops": d.get("ops"),
        "statements": d.get("statements"),
        "errors": d.get("errors", 0),
        "throughput_ops_sec": d.get("throughput_ops_sec"),
        "throughput_statements_sec": d.get("throughput_statements_sec"),
        "mean_ms_per_op": d.get("mean_ms_per_op"),
        "p50_ms": lat.get("p50"),
        "p95_ms": lat.get("p95"),
        "p99_ms": lat.get("p99"),
        "p999_ms": lat.get("p999"),
        "peak_rss_mb": d.get("peak_rss_mb"),
        "driver_allocs_per_op": d.get("driver_allocs_per_op"),
        "driver_gc_pause_ms": d.get("driver_gc_pause_ms"),
        "engine_alloc_bytes_per_op": d.get("engine_alloc_bytes_per_op"),
        "engine_gc_pause_ms": d.get("engine_gc_pause_ms"),
        "duration_s": d.get("duration_s"),
        "wall_ms": d.get("wall_ms"),
        "timed_wall_ms": d.get("timed_wall_ms"),
        "buckets_ops_sec": d.get("buckets_ops_sec"),
        "first_error": d.get("first_error"),
    }
    return res


def write_archive(runner, env_manifest):
    cells = runner.cells
    ARCHIVE_DIR.mkdir(parents=True, exist_ok=True)
    archive_cells = ARCHIVE_DIR / "cells"
    shutil.rmtree(archive_cells, ignore_errors=True)
    archive_cells.mkdir(parents=True)
    for p in sorted(CELLS_DIR.glob("*.json")):
        shutil.copy2(p, archive_cells / p.name)

    run_cells = [c for c in cells if c.get("action") == "run"]
    churn_cells = [c for c in cells if c.get("action") == "churn"]
    crash_cells = [c for c in cells if c.get("action") == "crash"]

    keyed = {}
    for c in run_cells:
        key = (c["engine"], c.get("profile"), c.get("workload"), c.get("clients"), c.get("cores"), c.get("hot_rows", 0))
        keyed[key] = c

    def find(engine, profile, workload, clients, cores=None, hot_rows=0):
        for k, v in keyed.items():
            if k[0] != engine or k[1] != profile or k[2] != workload or k[3] != clients or k[5] != hot_rows:
                continue
            if cores is not None and k[4] != cores:
                continue
            return v
        return None

    # Main matrix summaries and ratios vs MySQL.
    main = {}
    failed = []
    total_main = 0
    for wl in MAIN_WORKLOADS:
        main[wl] = {}
        for clients in MAIN_CLIENTS:
            main[wl][clients] = {}
            my = find("mysql", "main", wl, clients, cores=1)
            if my:
                main[wl][clients]["mysql"] = cell_summary(my)
            for eng in ("postgres", "mkddb", "mkddb_before"):
                c = find(eng, "main", wl, clients, cores=1)
                if c:
                    main[wl][clients][eng] = cell_summary(c)
            mk = find("mkddb", "main", wl, clients, cores=1)
            if my and mk:
                ratio_ms = None
                if mk.get("mean_ms_per_op") and my.get("mean_ms_per_op"):
                    ratio_ms = mk["mean_ms_per_op"] / my["mean_ms_per_op"]
                ratio_tp = None
                if mk.get("throughput_ops_sec") and my.get("throughput_ops_sec"):
                    ratio_tp = mk["throughput_ops_sec"] / my["throughput_ops_sec"]
                # ensure division by zero never yields inf/nan in JSON
                main[wl][clients]["ratio_ms_per_op_mkddb_over_mysql"] = ratio_ms
                main[wl][clients]["throughput_ratio_mkddb_over_mysql"] = ratio_tp
                total_main += 1
                if ratio_ms is not None and ratio_ms >= 1.0:
                    failed.append({
                        "workload": wl, "clients": clients,
                        "ratio_ms_per_op": ratio_ms,
                        "throughput_ratio": ratio_tp,
                    })

    core_scaling = {}
    for cores in CORE_LEVELS:
        core_scaling[cores] = {}
        for eng in ("mysql", "postgres", "mkddb"):
            c = find(eng, "core_scaling", "ycsb_b", 16, cores=cores) or find(eng, "main", "ycsb_b", 16, cores=cores)
            if c:
                core_scaling[cores][eng] = cell_summary(c)

    connection_sweep = {}
    for clients in SWEEP_CLIENTS:
        connection_sweep[clients] = {}
        for eng in ("mysql", "postgres", "mkddb"):
            c = find(eng, "connection_sweep", "ycsb_b", clients, cores=4)
            if c:
                connection_sweep[clients][eng] = cell_summary(c)

    hot_row = {}
    for wl in ("ycsb_a", "oltp_update_index"):
        hot_row[wl] = {}
        for clients in (4, 16):
            hot_row[wl][clients] = {}
            for eng in ("mysql", "postgres", "mkddb"):
                c = find(eng, "hot_row", wl, clients, cores=1, hot_rows=1)
                if c:
                    hot_row[wl][clients][eng] = cell_summary(c)

    sustained = {}
    for eng in ("mysql", "postgres", "mkddb"):
        c = find(eng, "sustained", "ycsb_a", 16, cores=1)
        if c:
            sustained[eng] = cell_summary(c)

    churn = {}
    for c in churn_cells:
        churn[c["engine"]] = {
            "churn_rows": c.get("churn_rows"), "cycles": c.get("cycles"),
            "deleted": c.get("deleted"), "inserted": c.get("inserted"),
            "errors": c.get("errors", 0), "wall_ms": c.get("wall_ms"),
            "rows_after": c.get("rows_after"),
            "db_size_before_bytes": c.get("db_size_before_bytes"),
            "db_size_after_bytes": c.get("db_size_after_bytes"),
            "db_growth_bytes": c.get("db_growth_bytes"),
            "db_growth_pct": c.get("db_growth_pct"),
        }
    crash = {}
    for c in crash_cells:
        crash[c["engine"]] = c

    # Before/after for the workloads covered by the pre-WP binary.
    before_after = {}
    for wl in BEFORE_WORKLOADS:
        before_after[wl] = {}
        for clients in MAIN_CLIENTS:
            after = find("mkddb", "main", wl, clients, cores=1)
            before = find("mkddb_before", "main", wl, clients, cores=1)
            my = find("mysql", "main", wl, clients, cores=1)
            if not (after and before):
                continue
            entry = {
                "after_ops_sec": after.get("throughput_ops_sec"),
                "before_ops_sec": before.get("throughput_ops_sec"),
                "after_p99_ms": (after.get("latency_ms") or {}).get("p99"),
                "before_p99_ms": (before.get("latency_ms") or {}).get("p99"),
                "after_mean_ms": after.get("mean_ms_per_op"),
                "before_mean_ms": before.get("mean_ms_per_op"),
            }
            if my:
                entry["mysql_ops_sec"] = my.get("throughput_ops_sec")
                entry["ratio_after_vs_before_mean_ms"] = (
                    after["mean_ms_per_op"] / before["mean_ms_per_op"]
                    if before.get("mean_ms_per_op") else None
                )
            before_after[wl][clients] = entry

    hammerdb = shutil.which("hammerdbcli") or shutil.which("hammerdb")
    tpcc = {
        "workload": "TPC-C via HammerDB",
        "available": bool(hammerdb),
        "path": hammerdb,
        "status": "not_run" if hammerdb else "skipped",
        "reason": None if hammerdb else "hammerdb binary not installed in this environment",
    }

    gates = {
        "main_cells_complete": total_main == len(MAIN_WORKLOADS) * len(MAIN_CLIENTS),
        "main_expected_ratio_cells": len(MAIN_WORKLOADS) * len(MAIN_CLIENTS),
        "main_ratio_cells_present": total_main,
        "main_all_ratios_lt_1_vs_mysql_at_c_1_4_16": len(failed) == 0 and total_main == len(MAIN_WORKLOADS) * len(MAIN_CLIENTS),
        "main_ratio_failures": failed,
        "main_zero_errors": all(
            c.get("errors", 0) == 0 for c in run_cells if c.get("profile") == "main"
        ),
        "churn_zero_errors": all(c.get("errors", 0) == 0 for c in churn_cells),
        "crash_recovery_ok": all(c.get("ok") for c in crash_cells) if crash_cells else False,
        "core_levels_covered": sorted(
            c0 for c0 in CORE_LEVELS
            if any(find(eng, "core_scaling", "ycsb_b", 16, cores=c0) or find(eng, "main", "ycsb_b", 16, cores=c0)
                   for eng in ("mysql", "postgres", "mkddb"))
        ),
        "connection_range_covered": sorted(
            c1 for c1 in SWEEP_CLIENTS
            if any(find(eng, "connection_sweep", "ycsb_b", c1, cores=4) for eng in ("mysql", "postgres", "mkddb"))
        ),
        "hot_row_contention_present": bool(hot_row.get("ycsb_a", {}).get(16)),
        "sustained_checkpoint_cells": sorted(sustained.keys()),
        "tpcc_hammerdb_available": bool(hammerdb),
    }

    after = {
        "label": "after",
        "generated_at": utcnow(),
        "environment": env_manifest,
        "engines": {k: engine_platform_info(ENGINES[k]) for k in ("mysql", "postgres", "mkddb")},
        "cells_dir": "cells",
        "cell_count": len(cells),
        "run_cell_count": len(run_cells),
        "workloads": MAIN_WORKLOADS,
        "dimensions": {
            "cores": CORE_LEVELS,
            "connections": sorted(set(MAIN_CLIENTS + SWEEP_CLIENTS)),
            "hot_row_contention": True,
            "tail_latency_ms": ["p50", "p99", "p999"],
            "sustained_checkpoints": True,
            "delete_reinsert_churn": True,
            "crash_recovery": True,
            "peak_rss": True,
            "allocs_per_op": True,
            "gc_pause": True,
        },
        "main": main,
        "before_after": before_after,
        "core_scaling": core_scaling,
        "connection_sweep": connection_sweep,
        "hot_row": hot_row,
        "sustained": sustained,
        "churn": churn,
        "crash_recovery": crash,
        "tpcc_hammerdb": tpcc,
        "gates": gates,
    }

    # Pre-existing baselines snapshot for before.json.
    before = {
        "label": "before",
        "generated_at": utcnow(),
        "note": (
            "Pre-WP-E baselines. No OLTP scorecard existed before T16b; "
            "writebench_matrix/pin_baseline summaries are the pre-WP references. "
            "mkddb_before cells use the archived pre-WP Linux binary when available."
        ),
        "oltp_cells": {},
    }
    for ref_name, rel in [
        ("writebench_matrix", "bench/baseline/writebench_matrix/summary.json"),
        ("pin_baseline", "bench/baseline/20261229_002419/summary.json"),
    ]:
        p = ROOT / rel
        if p.exists():
            try:
                content = json.loads(p.read_text())
            except Exception:
                content = None
            before[ref_name] = {
                "path": rel,
                "sha256": sha256_file(p),
                "summary": content,
            }
    before_cells = [c for c in run_cells if c["engine"] == "mkddb_before"]
    for c in before_cells:
        wl = c["workload"]
        clients = c["clients"]
        before["oltp_cells"].setdefault(wl, {})[clients] = cell_summary(c)
    if BEFORE_MKDD_SRC.exists():
        before["mkddb_before_binary"] = {
            "path": str(BEFORE_MKDD_SRC),
            "sha256": sha256_file(BEFORE_MKDD_SRC),
        }

    (ARCHIVE_DIR / "environment.json").write_text(json.dumps(env_manifest, indent=2) + "\n")
    (ARCHIVE_DIR / "before.json").write_text(json.dumps(before, indent=2) + "\n")
    (ARCHIVE_DIR / "after.json").write_text(json.dumps(after, indent=2) + "\n")
    combined = {
        "generated_at": utcnow(),
        "before_file": "before.json",
        "after_file": "after.json",
        "cells_dir": "cells",
        "gates": gates,
        "main": main,
        "before_after": before_after,
        "core_scaling": core_scaling,
        "connection_sweep": connection_sweep,
        "hot_row": hot_row,
        "sustained": sustained,
        "churn": churn,
        "crash_recovery": crash,
        "tpcc_hammerdb": tpcc,
    }
    (ARCHIVE_DIR / "summary.json").write_text(json.dumps(combined, indent=2) + "\n")
    # Human-readable scorecard table saved alongside artifacts.
    p = run([sys.executable, str(ROOT / "bench/oltp/scorecard.py"), str(ARCHIVE_DIR)], check=False)
    (ARCHIVE_DIR / "REPORT.txt").write_text(p.stdout + (("\n" + p.stderr) if p.stderr else ""))
    print(p.stdout)
    log(f"archived cells -> {ARCHIVE_DIR}")
    return after


def parse_args():
    ap = argparse.ArgumentParser()
    ap.add_argument("--smoke", action="store_true", help="small fast verification matrix")
    ap.add_argument("--check", action="store_true", help="environment check/build only")
    ap.add_argument("--skip-before", action="store_true", help="skip mkddb_before cells")
    ap.add_argument("--skip-crash", action="store_true", help="skip crash recovery cells")
    ap.add_argument("--skip-churn", action="store_true", help="skip churn cells")
    ap.add_argument("--resume", action="store_true", help="reuse completed cell JSONs and prepared containers")
    ap.add_argument("--no-archive", action="store_true", help="do not write bench/baseline/oltp")
    ap.add_argument("--archive", default=str(ARCHIVE_DIR))
    return ap.parse_args()


def main():
    args = parse_args()
    global ARCHIVE_DIR
    ARCHIVE_DIR = Path(args.archive)
    RESULTS_DIR.mkdir(parents=True, exist_ok=True)
    if CELLS_DIR.exists() and not args.resume:
        shutil.rmtree(CELLS_DIR)
    CELLS_DIR.mkdir(parents=True, exist_ok=True)

    if args.check:
        log("check docker/go/images")
        for req in ("docker", "go"):
            if not shutil.which(req):
                raise SystemExit(f"{req} missing")
        for img in ("mysql:8.4", "postgres:16-alpine"):
            if run(["docker", "image", "inspect", img], check=False).returncode != 0:
                log(f"warn: image {img} not present")
        log("Docker VM CPUs: %d, host CPUs: %d" % (DOCKER_VM_CPUS, HOST_CPUS))
        build_binaries()
        print("OLTP_OK")
        return

    log(f"start OLTP matrix smoke={args.smoke} data_root={DATA_ROOT} archive={ARCHIVE_DIR}")
    log(f"docker VM cpus={DOCKER_VM_CPUS} mem={DOCKER_VM_MEM} host cpus={HOST_CPUS}")
    build_binaries()

    resume = bool(args.resume)
    # Normally create fresh containers for reproducible seeds; --resume reuses
    # existing volumes/containers and completed cell JSON files.
    create_mysql(not resume)
    create_postgres(not resume)
    create_mkddb(ENGINES["mkddb"], not resume)
    mkddb_start(ENGINES["mkddb"], 1)
    ENGINE_STATE["mkddb"]["running"] = True

    use_before = (not args.skip_before) and (not args.smoke) and BEFORE_MKDD_SRC.exists()
    if use_before:
        try:
            create_mkddb(ENGINES["mkddb_before"], not resume)
            mkddb_start(ENGINES["mkddb_before"], 1)
            ENGINE_STATE["mkddb_before"]["running"] = True
        except Exception as exc:  # noqa: BLE001
            log(f"warn: pre-WP mkddb binary failed to start ({exc}); skipping mkddb_before cells")
            use_before = False
    elif not args.skip_before and not args.smoke:
        log(f"warn: pre-WP mkddb binary not found at {BEFORE_MKDD_SRC}; skipping mkddb_before cells")

    runner = Runner(args)

    # Prepare seed datasets.
    engines_for_prepare = ["mysql", "postgres", "mkddb"]
    if use_before:
        engines_for_prepare.append("mkddb_before")
    for key in engines_for_prepare:
        marker = RESULTS_DIR / f"prep_{key}.json"
        if resume and marker.exists():
            log(f"reuse prepared dataset {key}")
            continue
        try:
            runner.prepare_engine(ENGINES[key])
        except Exception as exc:  # noqa: BLE001
            if key == "mkddb_before":
                log(f"warn: mkddb_before prepare failed ({exc}); skipping before cells")
                use_before = False
                continue
            raise

    if args.smoke:
        log("smoke mode: all workloads c=1, short duration, churn+crash")
        for wl in MAIN_WORKLOADS:
            for eng in ("mysql", "postgres", "mkddb"):
                runner.run_cell(
                    ENGINES[eng], wl, 1, 1, "main",
                    f"smoke_{eng}_{wl}_c1.json", duration=0.4, warmup=0.1,
                )
        # Crash recovery uses the already seeded churn table.
        for eng in ("mysql", "postgres", "mkddb"):
            runner.run_crash(ENGINES[eng])
        print("SMOKE_OK")
        return

    # 1. Main matrix: all workloads x c=1/4/16 x engines at 1 CPU / 1 GiB.
    for eng in ("mysql", "postgres", "mkddb"):
        cfg = ENGINES[eng]
        for wl in MAIN_WORKLOADS:
            for clients in MAIN_CLIENTS:
                runner.run_cell(
                    cfg, wl, clients, 1, "main",
                    f"{eng}_{wl}_c{clients}_cores1.json",
                )

    # 2. Pre-WP before cells for representative workloads.
    if use_before:
        for wl in BEFORE_WORKLOADS:
            for clients in MAIN_CLIENTS:
                runner.run_cell(
                    ENGINES["mkddb_before"], wl, clients, 1, "main",
                    f"mkddb_before_{wl}_c{clients}_cores1.json",
                )

    # 3. Core scaling: ycsb_b c=16 at 1/4/8/16 cores (c=1 covered by main).
    for cores in (4, 8, 16):
        for eng in ("mysql", "postgres", "mkddb"):
            cfg = ENGINES[eng]
            runner.run_cell(
                cfg, "ycsb_b", 16, cores, "core_scaling",
                f"core_{eng}_ycsb_b_c16_cores{cores}.json",
                duration=2.0,
            )
    # Ensure mysql/postgres/mkddb are back on 1 CPU quota for later cells.
    for eng in ("mysql", "postgres", "mkddb"):
        set_cores(ENGINES[eng], 1)

    # 4. Connection sweep 1..256 at cores=4 for ycsb_b.
    for clients in SWEEP_CLIENTS:
        for eng in ("mysql", "postgres", "mkddb"):
            cfg = ENGINES[eng]
            set_cores(cfg, 4)
            runner.run_cell(
                cfg, "ycsb_b", clients, 4, "connection_sweep",
                f"conn_{eng}_ycsb_b_c{clients}_cores4.json",
                duration=1.5, warmup=0.3,
            )
    for eng in ("mysql", "postgres", "mkddb"):
        set_cores(ENGINES[eng], 1)
    mkddb_start(ENGINES["mkddb"], 1)
    ENGINE_STATE["mkddb"]["running"] = True

    # 5. Hot-row contention: all clients on 1 hot row.
    for wl in ("ycsb_a", "oltp_update_index"):
        for clients in (4, 16):
            for eng in ("mysql", "postgres", "mkddb"):
                cfg = ENGINES[eng]
                runner.run_cell(
                    cfg, wl, clients, 1, "hot_row",
                    f"hotrow_{eng}_{wl}_hot1_c{clients}_cores1.json",
                    hot_rows=1, duration=2.0,
                )

    # 6. Sustained throughput with checkpoints: 8s ycsb_a c=16 at 1 CPU/1GiB.
    for eng in ("mysql", "postgres", "mkddb"):
        cfg = ENGINES[eng]
        extra = ""
        if eng == "mkddb":
            extra = "--checkpoint-interval 1s --wal-checkpoint-bytes 8388608"
        runner.run_cell(
            cfg, "ycsb_a", 16, 1, "sustained",
            f"sustained_{eng}_ycsb_a_c16_cores1.json",
            duration=8.0, warmup=1.0, extra_flags=extra,
        )
    # Restore mkddb default checkpoint flags.
    mkddb_start(ENGINES["mkddb"], 1, "")
    ENGINE_STATE["mkddb"]["running"] = True

    # 7. Delete/reinsert churn DB size.
    if not args.skip_churn:
        for eng in ("mysql", "postgres", "mkddb"):
            runner.run_churn(ENGINES[eng])

    # 8. Crash recovery (kill -9 + restart + row-count integrity).
    if not args.skip_crash:
        for eng in ("mysql", "postgres", "mkddb"):
            runner.run_crash(ENGINES[eng])

    env_manifest = environment_manifest()
    after = write_archive(runner, env_manifest)
    gates = after["gates"]
    print(json.dumps(gates, indent=2))
    if not (gates["main_zero_errors"] and gates["churn_zero_errors"] and gates["crash_recovery_ok"]):
        raise SystemExit(1)


if __name__ == "__main__":
    main()
