#!/usr/bin/env bash
# Pin one three-suite (ecom, saas, social/heavy) benchmark run to a canonical
# manifest and refuse to mark it matched unless every suite completed with zero
# query errors and zero normalized parity mismatches.
#
# Required environment for the three-suite host run:
#   SAAS_SEED_DIR   directory containing schema.sql and tiny_seed.sql
#   HEAVY_SEED_DIR  directory containing schema.sql and seed.sql
# Optional:
#   MYSQL_ADDR (127.0.0.1:33062), MYSQL_PW (mkddb), CMP_BIN
#   PIN_OUT_ROOT (/private/tmp/world-model-rerun), PIN_TAG (timestamp)
#   RUN_SUITES=1 (default; set 0 to only (re)emit manifest for an existing run)
#   ARCHIVE_DIR (default $REPO_ROOT/bench/baseline/$TAG)
set -euo pipefail

REPO_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$REPO_ROOT"

TAG="${PIN_TAG:-$(date -u +%Y%m%d_%H%M%S)}"
OUT_ROOT="${PIN_OUT_ROOT:-/private/tmp/world-model-rerun}"
OUT="$OUT_ROOT/$TAG"
BIN="$OUT/bin"
MYSQL_ADDR="${MYSQL_ADDR:-127.0.0.1:33062}"
MYSQL_PW="${MYSQL_PW:-mkddb}"
MYSQL_IMAGE="${MYSQL_IMAGE:-mysql:8.4}"
CMP_BIN="${CMP_BIN:-/private/tmp/world-model-rerun/bin/cmp}"
RUN_SUITES="${RUN_SUITES:-1}"
ARCHIVE_DIR="${ARCHIVE_DIR:-$REPO_ROOT/bench/baseline/$TAG}"
: "${SAAS_SEED_DIR:?SAAS_SEED_DIR is required}"
: "${HEAVY_SEED_DIR:?HEAVY_SEED_DIR is required}"

mkdir -p "$BIN" "$OUT"

if [ "$RUN_SUITES" = "1" ]; then
  echo "== build pinned binaries =="
  go build -o "$BIN/mkddb" ./cmd/mkddb
  go build -o "$BIN/heavywrite" ./cmd/heavywrite
  go build -o "$BIN/realecomscale" ./cmd/realecomscale
  if [ ! -x "$CMP_BIN" ]; then
    echo "cmp binary not found or not executable: $CMP_BIN" >&2
    exit 1
  fi
  cp "$CMP_BIN" "$BIN/cmp"
  chmod +x "$BIN/cmp"
fi

snapshot_state() {
  python3 - "$REPO_ROOT" "$BIN" "$MYSQL_ADDR" "$MYSQL_PW" "$MYSQL_IMAGE" "$SAAS_SEED_DIR" "$HEAVY_SEED_DIR" <<'PY'
import hashlib, json, os, subprocess, sys
repo, bindir, mysql_addr, mysql_pw, image, saas_seed, heavy_seed = sys.argv[1:]
def sha256(path):
    h = hashlib.sha256()
    with open(path, 'rb') as f:
        for chunk in iter(lambda: f.read(1 << 20), b''):
            h.update(chunk)
    return h.hexdigest()
def run(cmd, check=False):
    p = subprocess.run(cmd, capture_output=True, text=True)
    return p.returncode, p.stdout.strip(), p.stderr.strip()
state = {"git": {}, "binaries": {}, "corpora": {}, "seeds": {}, "mysql": {}, "env": {}}
state["git"]["head"] = run(["git", "rev-parse", "HEAD"])[1]
state["git"]["status_porcelain"] = run(["git", "status", "--porcelain"])[1].splitlines()
dirty = {}
porc = state["git"]["status_porcelain"]
for line in porc:
    if not line:
        continue
    path = line[3:]
    if " -> " in path:
        path = path.split(" -> ", 1)[1]
    p = os.path.join(repo, path)
    if os.path.isfile(p):
        dirty[path] = sha256(p)
    elif os.path.isdir(p):
        for root, _, files in os.walk(p):
            for fn in sorted(files):
                fp = os.path.join(root, fn)
                rel = os.path.relpath(fp, repo)
                dirty[rel] = sha256(fp)
state["git"]["dirty_file_sha256"] = dirty
for name in ["mkddb", "heavywrite", "realecomscale", "cmp"]:
    p = os.path.join(bindir, name)
    if not os.path.exists(p):
        continue
    gv = subprocess.run(["go", "version", "-m", p], capture_output=True, text=True)
    state["binaries"][name] = {"path": p, "sha256": sha256(p), "go_version_m": gv.stdout}
for name, rel in [("ecom", "../../REALECOMTEST.md"), ("saas", "../../REALTEST.md"), ("heavy", "../../REALHEAVYWRITETEST.md")]:
    p = os.path.abspath(os.path.join(repo, rel))
    state["corpora"][name] = {"path": p, "sha256": sha256(p)}
state["seeds"]["saas"] = {
    "dir": saas_seed,
    "schema.sql": sha256(os.path.join(saas_seed, "schema.sql")),
    "tiny_seed.sql": sha256(os.path.join(saas_seed, "tiny_seed.sql")),
}
state["seeds"]["heavy"] = {
    "dir": heavy_seed,
    "schema.sql": sha256(os.path.join(heavy_seed, "schema.sql")),
    "seed.sql": sha256(os.path.join(heavy_seed, "seed.sql")),
}
# MySQL runtime settings and image digest.
mhost, mport = (mysql_addr.split(':', 1) + ["3306"])[:2]
env = os.environ.copy(); env["MYSQL_PWD"] = mysql_pw
q = "SELECT CONCAT('version=', VERSION()), CONCAT('innodb_flush_log_at_trx_commit=', @@innodb_flush_log_at_trx_commit), CONCAT('sync_binlog=', @@sync_binlog), CONCAT('time_zone=', @@time_zone), CONCAT('sql_mode=', @@sql_mode), CONCAT('autocommit=', @@autocommit), CONCAT('transaction_isolation=', @@transaction_isolation);"
p = subprocess.run(["mysql", "-h", mhost, "-P", mport, "-uroot", "--protocol=tcp", "-N", "-e", q], env=env, capture_output=True, text=True)
if p.returncode == 0 and p.stdout.strip():
    state["mysql"]["runtime"] = dict(item.split('=', 1) for item in p.stdout.strip().split('\t') if '=' in item)
rc, out, _ = run(["docker", "image", "inspect", image, "--format", "{{json .RepoDigests}} {{json .Id}}"])
state["mysql"]["image"] = image
state["mysql"]["image_inspect"] = out if rc == 0 else ""
state["mysql"]["addr"] = mysql_addr
state["mysql"]["flags"] = ["--innodb-flush-log-at-trx-commit=1", "--sync-binlog=1"]
state["mysql"]["client_driver"] = {"protocol": "tcp", "ParseTime": False, "InterpolateParams": True, "realecomscale_clients": 1, "heavywrite_reps": 1}
for k in ["GOMAXPROCS", "GOMEMLIMIT", "GOGC", "GOOS", "GOARCH"]:
    if k in os.environ:
        state["env"][k] = os.environ[k]
state["env"]["go_version"] = run(["go", "version"])[1]
# mkddb runtime settings via a short-lived server on a temp dir.
tmpdir = os.path.join("/tmp", "pin-mkddb-" + str(os.getpid()))
os.makedirs(tmpdir, exist_ok=True)
port = 33391
proc = subprocess.Popen([os.path.join(bindir, "mkddb"), "--db", tmpdir, "serve", "--listen", f"127.0.0.1:{port}", "--query-cache", "0", "--wal-sync", "full", "--backfill-row", "off"], stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
try:
    import time
    for _ in range(100):
        t = subprocess.run(["mysql", "-h127.0.0.1", "-P" + str(port), "-uroot", "--protocol=tcp", "-N", "-e", "SELECT CONCAT('sql_mode=', @@sql_mode), CONCAT('time_zone=', @@time_zone), CONCAT('autocommit=', @@autocommit), CONCAT('transaction_isolation=', @@transaction_isolation), CONCAT('version=', VERSION()), CONCAT('backfill_row=', @@global.backfill_row)"], capture_output=True, text=True)
        if t.returncode == 0 and t.stdout.strip():
            state["mkddb"] = {
                "flags": ["serve", "--query-cache", "0", "--wal-sync", "full", "--backfill-row", "off"],
                "runtime": dict(item.split('=', 1) for item in t.stdout.strip().split('\t') if '=' in item),
                "client_driver": {"protocol": "tcp", "ParseTime": False, "InterpolateParams": True},
            }
            break
        time.sleep(0.1)
finally:
    proc.terminate()
    try: proc.wait(timeout=5)
    except Exception: proc.kill()
    import shutil; shutil.rmtree(tmpdir, ignore_errors=True)
print(json.dumps(state, indent=2, sort_keys=True))
PY
}

PRE_STATE="$(snapshot_state)"

if [ "$RUN_SUITES" = "1" ]; then
  export MYSQL_ADDR MYSQL_PW SAAS_SEED_DIR HEAVY_SEED_DIR
  for name in ecom saas social; do
    echo "== run $name ($TAG) =="
    BIN="$BIN" OUT="$OUT/$name" MKDD_PORT="$([ "$name" = ecom ] && echo 33201 || ([ "$name" = saas ] && echo 33203 || echo 33202))" \
      bash "$REPO_ROOT/bench/baseline/suites/$name.sh" > "$OUT/$name.log" 2>&1
    tail -6 "$OUT/$name.log"
  done

  echo "== parity $TAG =="
  declare -a parity_specs=(
    "ecom 33241 realecom_bench $REPO_ROOT/../../REALECOMTEST.md"
    "saas 33242 saas_bench $REPO_ROOT/../../REALTEST.md"
    "social 33243 social_heavy_bench $REPO_ROOT/../../REALHEAVYWRITETEST.md"
  )
  for spec in "${parity_specs[@]}"; do
    set -- $spec
    name=$1; port=$2; db=$3; md=$4
    "$BIN/mkddb" --db "$OUT/$name/mkddb_db" serve --listen "127.0.0.1:$port" --query-cache 0 --backfill-row off > "$OUT/$name/cmp-server.log" 2>&1 &
    pid=$!
    for _ in $(seq 1 100); do (echo >/dev/tcp/127.0.0.1/$port) >/dev/null 2>&1 && break; sleep 0.1; done
    "$BIN/cmp" -mode reads -md "$md" -a-addr "$MYSQL_ADDR" -a-user root -a-pass "$MYSQL_PW" -a-db "$db" \
      -b-addr "127.0.0.1:$port" -b-user root -b-pass '' -b-db "$db" -timeout 30s > "$OUT/$name/reads_cmp.txt" 2>&1 || true
    "$BIN/cmp" -mode state -a-addr "$MYSQL_ADDR" -a-user root -a-pass "$MYSQL_PW" -a-db "$db" \
      -b-addr "127.0.0.1:$port" -b-user root -b-pass '' -b-db "$db" -timeout 30s > "$OUT/$name/state_cmp.txt" 2>&1 || true
    kill "$pid" 2>/dev/null || true; wait "$pid" 2>/dev/null || true
    tail -1 "$OUT/$name/reads_cmp.txt"
    tail -1 "$OUT/$name/state_cmp.txt"
  done
fi

POST_STATE="$(snapshot_state)"

echo "== verify manifest and emit matched summary =="
python3 - "$TAG" "$OUT" "$POST_STATE" "$PRE_STATE" "$REPO_ROOT" "$ARCHIVE_DIR" <<'PY'
import hashlib, json, os, shutil, sys
tag, out, post_s, pre_s, repo, archive = sys.argv[1:]
post = json.loads(post_s)
pre = json.loads(pre_s)
if post["git"] != pre["git"]:
    print("source/dirty files changed during the run; refusing matched summary", file=sys.stderr)
    sys.exit(1)
for name in pre.get("binaries", {}):
    if post["binaries"].get(name, {}).get("sha256") != pre["binaries"][name]["sha256"]:
        print(f"binary {name} hash changed during the run; refusing matched summary", file=sys.stderr)
        sys.exit(1)
def sha256(path):
    h = hashlib.sha256()
    with open(path, 'rb') as f:
        for chunk in iter(lambda: f.read(1 << 20), b''):
            h.update(chunk)
    return h.hexdigest()

suites = {"ecom": "REALECOMTEST.md", "saas": "REALTEST.md", "social": "REALHEAVYWRITETEST.md"}
reports = {}
parity = {}
suite_status = {}
ok = True
for name in ["ecom", "saas", "social"]:
    d = os.path.join(out, name)
    suite_reports = {}
    for fn in ["mysql_read.json", "mkddb_read.json", "mysql_write.json", "mkddb_write.json",
               "reads_cmp.txt", "state_cmp.txt", "manifest.json"]:
        p = os.path.join(d, fn)
        if os.path.exists(p):
            suite_reports[fn] = {"path": p, "sha256": sha256(p)}
            reports[f"{name}/{fn}"] = suite_reports[fn]
    errors = 0
    mismatches = 0
    for fn in ["mysql_read.json", "mkddb_read.json", "mysql_write.json", "mkddb_write.json"]:
        p = os.path.join(d, fn)
        if not os.path.exists(p):
            errors += 1
            continue
        try:
            r = json.load(open(p))
        except Exception:
            errors += 1
            continue
        if "error_count" in r:
            errors += int(r.get("error_count") or 0)
        if "summary" in r:
            errors += int(r["summary"].get("errors") or 0)
    reads_txt = os.path.join(d, "reads_cmp.txt")
    state_txt = os.path.join(d, "state_cmp.txt")
    for label, p in [("reads", reads_txt), ("state", state_txt)]:
        txt = open(p).read() if os.path.exists(p) else ""
        last = [l for l in txt.splitlines() if l.strip()]
        line = last[-1] if last else ""
        mm = 0
        for tok in line.split():
            if tok.startswith("mismatches="):
                mm = int(tok.split("=", 1)[1])
        parity[f"{name}_{label}"] = {"line": line, "mismatches": mm, "file": p}
        mismatches += mm
    if name == "ecom":
        seed_dir = os.path.join(d, "seed")
        seed_hash = hashlib.sha256()
        if os.path.isdir(seed_dir):
            for root, _, files in os.walk(seed_dir):
                for fn in sorted(files):
                    fp = os.path.join(root, fn)
                    seed_hash.update(os.path.relpath(fp, seed_dir).encode() + b"\0" + bytes.fromhex(sha256(fp)))
        post["seeds"]["ecom"] = {"dir": seed_dir, "tier": "smoke", "tree_sha256": seed_hash.hexdigest()}
    suite_status[name] = {
        "completed_marker": any(m in open(os.path.join(out, name + ".log")).read() for m in ["ECOM_DONE", "REALTEST_DONE", "HEAVY_DONE"]) if os.path.exists(os.path.join(out, name + ".log")) else False,
        "errors": errors,
        "parity_mismatches": mismatches,
        "reports": suite_reports,
    }
    if errors or mismatches or not suite_status[name]["completed_marker"]:
        ok = False
# Summary timings.
def read_total(d):
    if "class_summary" in d:
        return sum(v["total_ms"] for v in d["class_summary"].values())
    return (d.get("summary") or {}).get("total_ms", 0)
base_dir = "/private/tmp/world-model-rerun/baseline"
summary = {"tag": tag, "matched": ok, "suites": {}, "parity": parity, "status": suite_status}
for name in ["ecom", "saas", "social"]:
    d = os.path.join(out, name)
    try:
        mk = json.load(open(os.path.join(d, "mkddb_read.json")))
        my = json.load(open(os.path.join(d, "mysql_read.json")))
        mw = json.load(open(os.path.join(d, "mkddb_write.json")))
        myw = json.load(open(os.path.join(d, "mysql_write.json")))
    except Exception:
        continue
    entry = {
        "mkddb_read_ms": read_total(mk), "mysql_read_ms": read_total(my),
        "read_ratio": read_total(mk) / read_total(my) if read_total(my) else None,
        "mkddb_write_ms": read_total(mw),
        "mysql_write_ms": read_total(myw),
        "explain_ms": mk.get("explain_total_ms", 0),
    }
    summary["suites"][name] = entry
post["tag"] = tag
post["reports"] = reports
post["parity"] = parity
post["suite_status"] = suite_status
post["matched"] = ok
manifest_path = os.path.join(out, "manifest.json")
with open(manifest_path, "w") as f:
    json.dump(post, f, indent=2, sort_keys=True)
    f.write("\n")
summary_path = os.path.join(out, "summary.json")
with open(summary_path, "w") as f:
    json.dump(summary, f, indent=2, sort_keys=True)
    f.write("\n")
if not ok:
    print(json.dumps(summary, indent=2), file=sys.stderr)
    print("refusing matched summary: errors/parity/completion gate failed", file=sys.stderr)
    sys.exit(1)
os.makedirs(archive, exist_ok=True)
for p in [manifest_path, summary_path] + [os.path.join(out, n + ".log") for n in ["ecom", "saas", "social"]]:
    if os.path.exists(p):
        shutil.copy2(p, archive)
for name in ["ecom", "saas", "social"]:
    dst = os.path.join(archive, name)
    os.makedirs(dst, exist_ok=True)
    for fn in ["mysql_read.json", "mkddb_read.json", "mysql_write.json", "mkddb_write.json", "reads_cmp.txt", "state_cmp.txt", "manifest.json"]:
        src = os.path.join(out, name, fn)
        if os.path.exists(src):
            shutil.copy2(src, dst)
print(json.dumps({"matched": ok, "manifest": manifest_path, "summary": summary_path, "archive": archive}, indent=2))
PY
