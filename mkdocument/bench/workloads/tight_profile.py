#!/usr/bin/env python3
"""Tight-memory single-run logging c=1 profile (plan 3 Phase 0).

Seeds a fresh logging_analytics dataset for both engines, then runs 50 warmup +
1000 measured ops at c=1 with GOGC=100 GOMEMLIMIT=900MiB on mkdocumentd. Prints
per-operation mkdocument/MongoDB mean ratios, peak RSS, wall time and disk, and
writes a JSON summary. Optional --pprof captures CPU/heap profiles over the run.

Prerequisites: MongoDB 7.0 single-node replica set at MONGO_URI (default
mongodb://127.0.0.1:27017/?replicaSet=rs0), /tmp/wb and /tmp/mkdocumentd
(or WB_BIN / MKD_BIN).
"""
import argparse, json, os, shutil, signal, subprocess, sys, threading, time, urllib.request
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
WB = os.environ.get('WB_BIN', '/tmp/wb')
MKD = os.environ.get('MKD_BIN', '/tmp/mkdocumentd')
MONGO_URI = os.environ.get('MONGO_URI', 'mongodb://127.0.0.1:27017/?replicaSet=rs0')
MKD_PORT = int(os.environ.get('MKD_PORT', '27310'))
PPROF_PORT = int(os.environ.get('PPROF_PORT', '6060'))
GOGC = os.environ.get('TIGHT_GOGC', '100')
GOMEMLIMIT = os.environ.get('TIGHT_GOMEMLIMIT', '900MiB')
TARGET_OPS = (
    'error_rate_per_minute', 'list_services_and_loggers', 'service_log_tail',
    'http_latency_percentiles_by_endpoint', 'error_message_regex_search',
    'host_metric_range_query', 'request_volume_per_hour_by_service',
    'ingest_metrics_batch',
)


def log(msg):
    print(f"[{time.strftime('%H:%M:%S')}] {msg}", flush=True)


def run(cmd, env=None, timeout=900, check=True):
    e = os.environ.copy()
    if env:
        e.update(env)
    log('RUN: ' + ' '.join(cmd))
    t0 = time.time()
    p = subprocess.run(cmd, env=e, text=True, stdout=subprocess.PIPE,
                       stderr=subprocess.STDOUT, timeout=timeout)
    log(f'  exit={p.returncode} dur={time.time()-t0:.1f}s')
    if p.returncode and check:
        print(p.stdout[-4000:], file=sys.stderr)
        raise SystemExit(f'command failed: {cmd}')
    return p


def wait_ready(logpath, proc, timeout=90):
    t0 = time.time()
    while time.time() - t0 < timeout:
        if proc.poll() is not None:
            raise SystemExit(f'mkdocumentd exited early: {open(logpath).read()}')
        try:
            if 'waiting for connections' in open(logpath).read():
                return time.time() - t0
        except FileNotFoundError:
            pass
        time.sleep(0.1)
    raise SystemExit(f'mkdocumentd not ready: {open(logpath).read()}')


def stop_mk(proc, data_dir):
    if proc and proc.poll() is None:
        proc.terminate()
        try:
            proc.wait(timeout=30)
        except subprocess.TimeoutExpired:
            proc.kill()
            proc.wait(timeout=5)
    for name in ('.mkdocumentd.lock', '.catalog.lock'):
        try:
            os.remove(os.path.join(data_dir, name))
        except FileNotFoundError:
            pass


def rss_kb(pid):
    p = subprocess.run(['ps', '-o', 'rss=', '-p', str(pid)],
                       text=True, stdout=subprocess.PIPE, stderr=subprocess.DEVNULL)
    try:
        return int(p.stdout.strip())
    except ValueError:
        return 0


def capture_pprof(port, outdir, tag, stop_evt, seconds=20):
    url = f'http://127.0.0.1:{port}/debug/pprof/profile?seconds={seconds}'
    try:
        with urllib.request.urlopen(url, timeout=seconds + 10) as resp:
            (outdir / f'{tag}-cpu.pprof').write_bytes(resp.read())
    except Exception as ex:
        log(f'  pprof cpu skipped: {ex}')
    if stop_evt.is_set():
        return
    try:
        with urllib.request.urlopen(f'http://127.0.0.1:{port}/debug/pprof/heap', timeout=15) as resp:
            (outdir / f'{tag}-heap.pprof').write_bytes(resp.read())
    except Exception as ex:
        log(f'  pprof heap skipped: {ex}')


def seed_and_run(tier, engine, db, out, outdir, tag, pprof=False):
    uri = f'mongodb://127.0.0.1:{MKD_PORT}/' if engine == 'mkdocument' else MONGO_URI
    base = [WB, '--workload', 'logging_analytics', '--deployment', 'container',
            '--scale', '0.04', '--seed', '42', '--durability', tier, '--uri', uri, '--db', db]
    cmd = base + ['--mix', 'balanced_observability', '--concurrency', '1',
                  '--warmup', '50', '--runs', '1000', '--skip-seed', '--out', str(out)]
    env = {'GOGC': GOGC, 'GOMEMLIMIT': GOMEMLIMIT} if engine == 'mkdocument' else {}
    peak = {'kb': 0}
    stop_evt = threading.Event()
    t0 = time.time()
    proc = None
    prof_thread = None
    try:
        if engine == 'mkdocument':
            proc = start_mk(tier, pprof)
            sampler = Sampler(proc.pid, peak, stop_evt)
            sampler.start()
        run(base + ['--seed-only'], env=env, timeout=900)
        if proc and pprof:
            prof_thread = threading.Thread(
                target=capture_pprof, args=(PPROF_PORT, outdir, tag, stop_evt), daemon=True)
            prof_thread.start()
        run_start = time.time()
        p = run(cmd, env=env, timeout=900, check=False)
        wall = time.time() - run_start
        if p.returncode != 0:
            raise SystemExit(f'measured run failed ({engine}/{tier}):\n{p.stdout[-4000:]}')
    finally:
        stop_evt.set()
        if prof_thread:
            prof_thread.join(timeout=30)
        if proc:
            stop_mk(proc, mk_dir(tier))
    d = json.load(open(out))
    d['_wall_s'] = wall
    d['_peak_rss_bytes'] = peak['kb'] * 1024 or None
    return d


class Sampler(threading.Thread):
    def __init__(self, pid, peak, stop_evt):
        super().__init__(daemon=True)
        self.pid, self.peak, self.stop_evt = pid, peak, stop_evt

    def run(self):
        while not self.stop_evt.is_set():
            self.peak['kb'] = max(self.peak['kb'], rss_kb(self.pid))
            time.sleep(0.2)


def mk_dir(tier):
    return f'/tmp/plan3-mk-{tier}'


def start_mk(tier, pprof=False):
    subprocess.run(['pkill', '-9', '-f', MKD], stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
    time.sleep(0.15)
    data_dir = mk_dir(tier)
    if os.path.exists(data_dir):
        shutil.rmtree(data_dir)
    os.makedirs(data_dir, exist_ok=True)
    logpath = f'{data_dir}.log'
    logf = open(logpath, 'w')
    cmd = [MKD, '--data-dir', data_dir, '--bind', f'127.0.0.1:{MKD_PORT}',
           '--mode', 'standalone', '--auth', 'disabled', '--durability', tier,
           '--background-maintenance=false']
    if pprof:
        cmd += ['--pprof-addr', f'127.0.0.1:{PPROF_PORT}']
    env = os.environ.copy()
    env.update({'GOGC': GOGC, 'GOMEMLIMIT': GOMEMLIMIT})
    proc = subprocess.Popen(cmd, env=env, stdout=logf, stderr=subprocess.STDOUT)
    ready = wait_ready(logpath, proc)
    log(f'  mk {tier} ready in {ready:.2f}s (pid {proc.pid})')
    return proc


def by_name(d):
    return {r['name']: r for r in d.get('results', [])}


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument('--tier', default='both', choices=['fast', 'balanced', 'both'])
    ap.add_argument('--out', default='/tmp/plan3-tight-profile.json')
    ap.add_argument('--pprof', action='store_true')
    ap.add_argument('--outdir', default='/tmp/plan3-profile-out')
    args = ap.parse_args()
    tiers = ['fast', 'balanced'] if args.tier == 'both' else [args.tier]
    outdir = Path(args.outdir)
    outdir.mkdir(parents=True, exist_ok=True)
    summary = {'profile': {'gogc': GOGC, 'gomemlimit': GOMEMLIMIT}, 'tiers': {}}
    for tier in tiers:
        log(f'=== {tier} ===')
        mk = seed_and_run(tier, 'mkdocument', 'plan3_mk', outdir / f'{tier}-mk.json',
                          outdir, tier, args.pprof)
        mg = seed_and_run(tier, 'mongodb', 'plan3_mongo', outdir / f'{tier}-mongo.json',
                          outdir, tier, False)
        mk_ops, mg_ops = by_name(mk), by_name(mg)
        env_mk = mk['environment']
        row = {
            'mk_wall_s': mk['_wall_s'], 'mongo_wall_s': mg['_wall_s'],
            'mk_server_rss_bytes': int(env_mk.get('server_rss_bytes', 0)),
            'mk_peak_rss_bytes': mk['_peak_rss_bytes'],
            'mk_disk_bytes': int(env_mk.get('server_disk_bytes', 0)),
            'mongo_disk_bytes': int(mg['environment'].get('server_disk_bytes', 0)),
            'ops': {},
        }
        print(f'\n{tier}: wall mk={mk["_wall_s"]:.2f}s mongo={mg["_wall_s"]:.2f}s '
              f'RSS={row["mk_server_rss_bytes"]/1e9:.3f}GB '
              f'peak={((row["mk_peak_rss_bytes"] or 0)/1e9):.3f}GB '
              f'disk={row["mk_disk_bytes"]/1e6:.1f}MB (mongo {row["mongo_disk_bytes"]/1e6:.1f}MB)')
        print(f'{"operation":42s} {"mk ms":>8s} {"mongo ms":>9s} {"ratio":>7s}')
        for name in TARGET_OPS:
            a, b = mk_ops.get(name), mg_ops.get(name)
            if not a or not b:
                continue
            am = a['metrics']['mean_ms']
            bm = b['metrics']['mean_ms']
            ratio = bm / am if am else 0
            row['ops'][name] = {'mk_mean_ms': am, 'mongo_mean_ms': bm, 'ratio': ratio}
            print(f'{name:42s} {am:8.2f} {bm:9.2f} {ratio:7.3f}×')
        summary['tiers'][tier] = row
        print(flush=True)
    Path(args.out).write_text(json.dumps(summary, indent=2, sort_keys=True) + '\n')
    log(f'wrote {args.out}')


if __name__ == '__main__':
    main()
