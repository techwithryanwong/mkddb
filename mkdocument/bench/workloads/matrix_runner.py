#!/usr/bin/env python3
"""Run the 5-run mkdocument vs MongoDB workload matrix.

Build prerequisites: /tmp/wb (`go build -o /tmp/wb ./bench/workloads/cmd/workloadbench`)
and /tmp/mkdocumentd (`go build -o /tmp/mkdocumentd ./cmd/mkdocumentd`), or set
WB_BIN / MKD_BIN. mkdocument runs use a cloned seeded data directory per run so
each measured run starts from identical state; MongoDB is re-seeded per run.
Server/client environment defaults to the recorded host matrix run
(GOGC=400 GOMEMLIMIT=8GiB; see bench/RESULTS.md for the memory caveat).
Set MATRIX_GOGC / MATRIX_GOMEMLIMIT for tight or container profiles; setting
MATRIX_USE_CGROUP_GOMEMLIMIT=1 leaves GOMEMLIMIT unset so the server derives it
from the cgroup limit (needed for 1 vCPU / 1 GiB reference containers).
"""
import argparse, json, os, shutil, signal, subprocess, sys, time
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
WB = os.environ.get('WB_BIN', '/tmp/wb')
MKD = os.environ.get('MKD_BIN', '/tmp/mkdocumentd')
DATE = os.environ.get('MATRIX_DATE', '2027-01-01')
OUTROOT = Path(os.environ.get('MATRIX_OUTROOT', str(ROOT / 'bench/results/workloads' / DATE)))
PRIMARY_MIX = {
    'cms': 'balanced',
    'reddit': 'mixed_session',
    'logging_analytics': 'balanced_observability',
}
ENV = os.environ.copy()
ENV['GOGC'] = os.environ.get('MATRIX_GOGC', '400')
if os.environ.get('MATRIX_USE_CGROUP_GOMEMLIMIT') == '1':
    ENV.pop('GOMEMLIMIT', None)
else:
    ENV['GOMEMLIMIT'] = os.environ.get('MATRIX_GOMEMLIMIT', '8GiB')
MONGO_URI = os.environ.get('MONGO_URI', 'mongodb://127.0.0.1:27017/?replicaSet=rs0')
MKD_PORT = int(os.environ.get('MKD_PORT', '27310'))

def log(msg):
    print(f"[{time.strftime('%H:%M:%S')}] {msg}", flush=True)

def run(cmd, timeout=None, check=True):
    log('RUN: ' + ' '.join(cmd))
    t0 = time.time()
    p = subprocess.run(cmd, env=ENV, text=True, stdout=subprocess.PIPE, stderr=subprocess.STDOUT, timeout=timeout)
    log(f'  exit={p.returncode} dur={time.time()-t0:.1f}s')
    if p.stdout:
        tail = '\n'.join(p.stdout.strip().splitlines()[-4:])
        log('  ' + tail.replace('\n', '\n  '))
    if check and p.returncode != 0:
        raise SystemExit(f'command failed: {cmd}\n{p.stdout}')
    return p

def valid_out(path):
    try:
        d = json.load(open(path))
        e = d.get('environment', {})
        if not e.get('go_version') or not d.get('results'):
            return False
        if str(e.get('runs')) != '1000':
            return False
        for r in d.get('results', []):
            if r.get('notes') or (not r.get('passed') and not r.get('skipped')):
                return False
            if r.get('skipped') and r.get('name') not in ('retention_expiry_sweep',):
                # only retention is expected skipped in logging; cms/reddit rows usually have none
                pass
        # require mix_summary ok
        summary = [r for r in d['results'] if r.get('name') == 'mix_summary']
        if not summary or not summary[0].get('passed'):
            return False
        return True
    except Exception:
        return False

def stop_mk(proc, data_dir):
    if proc and proc.poll() is None:
        proc.terminate()
        try:
            proc.wait(timeout=30)
        except subprocess.TimeoutExpired:
            proc.kill(); proc.wait(timeout=5)
    for name in ('.mkdocumentd.lock', '.catalog.lock'):
        try: os.remove(os.path.join(data_dir, name))
        except FileNotFoundError: pass

def start_mk(data_dir, tier, fresh):
    stop_all_mk()
    if fresh and os.path.exists(data_dir):
        shutil.rmtree(data_dir)
    os.makedirs(data_dir, exist_ok=True)
    for name in ('.mkdocumentd.lock', '.catalog.lock'):
        try: os.remove(os.path.join(data_dir, name))
        except FileNotFoundError: pass
    logpath = data_dir + '.log'
    logf = open(logpath, 'w')
    cmd = [MKD, '--data-dir', data_dir, '--bind', f'127.0.0.1:{MKD_PORT}',
           '--mode', 'standalone', '--auth', 'disabled', '--durability', tier,
           '--background-maintenance=false']
    t0 = time.time()
    proc = subprocess.Popen(cmd, env=ENV, stdout=logf, stderr=subprocess.STDOUT)
    deadline = time.time() + 90
    while time.time() < deadline:
        if proc.poll() is not None:
            raise SystemExit(f'mkdocumentd exited early: {open(logpath).read()}')
        try:
            txt = open(logpath).read()
            if 'waiting for connections' in txt:
                log(f'  mk ready in {time.time()-t0:.2f}s ({data_dir})')
                return proc
        except FileNotFoundError:
            pass
        time.sleep(0.1)
    raise SystemExit(f'mkdocumentd did not start: {open(logpath).read()}')

def stop_all_mk():
    subprocess.run(['pkill', '-9', '-f', MKD], stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
    time.sleep(0.15)

def seed_mk(workload, tier, db):
    run([WB, '--workload', workload, '--deployment', 'container', '--scale', '0.04',
         '--seed-only', '--seed', '42', '--durability', tier,
         '--uri', f'mongodb://127.0.0.1:{MKD_PORT}/', '--db', db], timeout=900)

def seed_mongo(workload, tier, db):
    run([WB, '--workload', workload, '--deployment', 'container', '--scale', '0.04',
         '--seed-only', '--seed', '42', '--durability', tier,
         '--uri', MONGO_URI, '--db', db], timeout=900)

def run_one(workload, tier, conc, run_idx, engine, db):
    mix = PRIMARY_MIX[workload]
    out = OUTROOT / workload / tier / f'c{conc}' / engine / f'run{run_idx}.json'
    if valid_out(out):
        log(f'skip existing {out}')
        return False
    out.parent.mkdir(parents=True, exist_ok=True)
    uri = f'mongodb://127.0.0.1:{MKD_PORT}/' if engine == 'mkdocument' else MONGO_URI
    cmd = [WB, '--workload', workload, '--deployment', 'container', '--scale', '0.04',
           '--mix', mix, '--seed', '42', '--concurrency', str(conc), '--warmup', '50',
           '--runs', '1000', '--skip-seed', '--durability', tier,
           '--uri', uri, '--db', db, '--out', str(out)]
    p = run(cmd, timeout=900, check=False)
    if p.returncode != 0 or not valid_out(out):
        log(f'FAILED {workload} {tier} c{conc} {engine} run{run_idx}')
        try:
            d = json.load(open(out))
            bad = [(r['name'], r.get('notes'), r.get('passed')) for r in d.get('results', []) if r.get('notes') or (not r.get('passed') and not r.get('skipped'))]
            log('  bad: ' + str(bad[:5]))
        except Exception as ex:
            log(f'  no valid output: {ex}')
    return True

def clone_dir(src, dst):
    if os.path.exists(dst):
        shutil.rmtree(dst)
    for extra in ('.mkdocumentd.lock', '.catalog.lock'):
        try: os.remove(os.path.join(src, extra))
        except FileNotFoundError: pass
    subprocess.run(['cp', '-cR', src, dst], check=True)

def main():
    ap = argparse.ArgumentParser()
    ap.add_argument('--workload', required=True)
    ap.add_argument('--tier', required=True)
    ap.add_argument('--engines', default='mkdocument,mongodb')
    ap.add_argument('--conc', default='1,16,64')
    ap.add_argument('--runs', type=int, default=5)
    args = ap.parse_args()
    concs = [int(x) for x in args.conc.split(',')]
    workloads = [args.workload] if args.workload != 'all' else ['cms', 'reddit', 'logging_analytics']
    tiers = [args.tier] if args.tier != 'all' else ['fast', 'balanced']
    engines = args.engines.split(',')
    for w in workloads:
        db = f'final_{w}'
        for tier in tiers:
            needed = any(not valid_out(OUTROOT / w / tier / f'c{c}' / 'mkdocument' / f'run{i}.json') for c in concs for i in range(1, args.runs + 1))
            if 'mkdocument' in engines and needed:
                template = f'/tmp/matrix-template-{w}-{tier}'
                log(f'=== MK template seed {w} {tier} ===')
                proc = start_mk(template, tier, fresh=True)
                try:
                    seed_mk(w, tier, db)
                finally:
                    stop_mk(proc, template)
                log(f'template ready {template}')
                for c in concs:
                    for i in range(1, args.runs + 1):
                        out = OUTROOT / w / tier / f'c{c}' / 'mkdocument' / f'run{i}.json'
                        if valid_out(out):
                            log(f'skip existing {out}')
                            continue
                        work = f'/tmp/matrix-run-{w}-{tier}-c{c}-r{i}'
                        clone_dir(template, work)
                        proc = start_mk(work, tier, fresh=False)
                        try:
                            run_one(w, tier, c, i, 'mkdocument', db)
                        finally:
                            stop_mk(proc, work)
                            shutil.rmtree(work, ignore_errors=True)
            if 'mongodb' in engines:
                log(f'=== MONGO seed/run {w} {tier} ===')
                for c in concs:
                    for i in range(1, args.runs + 1):
                        out = OUTROOT / w / tier / f'c{c}' / 'mongodb' / f'run{i}.json'
                        if valid_out(out):
                            log(f'skip existing {out}')
                            continue
                        seed_mongo(w, tier, db)
                        run_one(w, tier, c, i, 'mongodb', db)
    log('DONE')

if __name__ == '__main__':
    main()
