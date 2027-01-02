#!/usr/bin/env python3
"""Phase 3 fresh-seed crash/restart proof (build collcounts to /tmp/counts first)."""
import json, os, shutil, signal, subprocess, time, urllib.request
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
WB = os.environ.get('WB_BIN', '/tmp/wb')
MKD = os.environ.get('MKD_BIN', '/tmp/mkdocumentd')
COUNTS = os.environ.get('COUNTS_BIN', '/tmp/counts')
DATE = os.environ.get('MATRIX_DATE', '2027-01-01')
PORT = int(os.environ.get('MKD_PORT', '27320'))
ENV = os.environ.copy()
ENV.update({'GOGC': '400', 'GOMEMLIMIT': '8GiB'})
OUT = ROOT / 'bench/results' / f'{DATE}-phase3-proof.json'

def log(m):
    print(f"[{time.strftime('%H:%M:%S')}] {m}", flush=True)

def start_mk(data_dir, tier='fast'):
    for name in ('.mkdocumentd.lock', '.catalog.lock'):
        try: os.remove(os.path.join(data_dir, name))
        except FileNotFoundError: pass
    logpath = data_dir + '.log'
    start_offset = os.path.getsize(logpath) if os.path.exists(logpath) else 0
    logf = open(logpath, 'a')
    cmd = [MKD, '--data-dir', data_dir, '--bind', f'127.0.0.1:{PORT}',
           '--mode', 'standalone', '--auth', 'disabled', '--durability', tier,
           '--background-maintenance=false']
    t0 = time.time()
    p = subprocess.Popen(cmd, env=ENV, stdout=logf, stderr=subprocess.STDOUT)
    ok = False
    while time.time() - t0 < 300:
        if p.poll() is not None:
            raise SystemExit(f'exited early: {open(logpath).read()}')
        with open(logpath, 'r', errors='replace') as f:
            f.seek(start_offset)
            chunk = f.read()
        if 'waiting for connections' in chunk:
            ok = True
            break
        time.sleep(0.01)
    if not ok:
        raise SystemExit(f'timeout starting: {open(data_dir+".log").read()}')
    return p, time.time() - t0

def stop_mk(p, hard=False):
    if p and p.poll() is None:
        if hard:
            p.kill()
        else:
            p.terminate()
        try: p.wait(timeout=30)
        except subprocess.TimeoutExpired:
            p.kill(); p.wait(timeout=5)

def counts(db):
    out = f'/tmp/p3-{db}-{time.time_ns()}.json'
    subprocess.run([COUNTS, '--uri', f'mongodb://127.0.0.1:{PORT}/', '--db', db, '--out', out], cwd=ROOT, check=True, env=ENV, stdout=subprocess.DEVNULL)
    data = json.load(open(out))
    os.remove(out)
    return data

def corrupt_lines(logpath):
    bad = []
    for line in open(logpath, errors='replace'):
        low = line.lower()
        if any(s in low for s in ('corrupt', 'invalid wal', 'frame length', 'wal replay error', 'panic:', 'fatal error')):
            bad.append(line.strip())
    return bad

def main():
    results = []
    workloads = ['cms', 'reddit', 'logging_analytics']
    for w in workloads:
        db = f'p3_{w}'
        for seed in (1, 2, 3):
            tag = f'{w}-seed{seed}'
            data_dir = f'/tmp/p3-{tag}'
            shutil.rmtree(data_dir, ignore_errors=True)
            os.makedirs(data_dir)
            log(f'=== {tag} seed ===')
            p, start_s = start_mk(data_dir, 'fast')
            try:
                t0 = time.time()
                subprocess.run([WB, '--workload', w, '--deployment', 'container', '--scale', '0.04',
                    '--seed-only', '--seed', str(42 + seed), '--durability', 'fast',
                    '--uri', f'mongodb://127.0.0.1:{PORT}/', '--db', db], check=True, env=ENV,
                    stdout=subprocess.DEVNULL, stderr=subprocess.STDOUT)
                seed_s = time.time() - t0
                before = counts(db)
                log(f'  seeded in {seed_s:.1f}s, collections={len(before)}, docs={sum(before.values())}')
                # graceful stop, then crash-kill test: kill server hard after seed,
                # simulate process crash and restart from checkpoint+WAL tail.
                stop_mk(p, hard=True)
                p = None
                p, restart_grace_s = start_mk(data_dir, 'fast')
                after = counts(db)
                log(f'  hard-crash restart in {restart_grace_s:.2f}s')
                # Also measure graceful shutdown + restart
                stop_mk(p, hard=False)
                p = None
                p, restart_s = start_mk(data_dir, 'fast')
                after2 = counts(db)
                log(f'  graceful restart in {restart_s:.2f}s')
                logf = data_dir + '.log'
                bad = corrupt_lines(logf)
                results.append({
                    'workload': w, 'seed': seed, 'data_dir': data_dir,
                    'seed_seconds': round(seed_s, 3),
                    'counts_before': before,
                    'counts_after_hard_restart': after,
                    'counts_after_graceful_restart': after2,
                    'exact_counts_match': before == after == after2,
                    'hard_restart_seconds': round(restart_grace_s, 3),
                    'graceful_restart_seconds': round(restart_s, 3),
                    'restart_under_10s': restart_grace_s < 10 and restart_s < 10,
                    'wal_corruption_lines': bad,
                    'zero_wal_corruption': len(bad) == 0,
                })
            finally:
                stop_mk(p, hard=False)
                shutil.rmtree(data_dir, ignore_errors=True)
                try: os.remove(data_dir + '.log')
                except FileNotFoundError: pass
    schema_rows = []
    for r in results:
        ok = bool(r['exact_counts_match'] and r['zero_wal_corruption'] and r['restart_under_10s'])
        schema_rows.append({
            'name': f"{r['workload']}/seed{r['seed']}",
            'passed': ok,
            'metrics': {
                'seed_seconds': r['seed_seconds'],
                'hard_restart_seconds': r['hard_restart_seconds'],
                'graceful_restart_seconds': r['graceful_restart_seconds'],
                'exact_counts_match': 1.0 if r['exact_counts_match'] else 0.0,
                'zero_wal_corruption': 1.0 if r['zero_wal_corruption'] else 0.0,
                'collections': float(len(r['counts_before'])),
                'total_docs': float(sum(r['counts_before'].values())),
                'wal_corruption_lines': float(len(r['wal_corruption_lines'])),
            },
            'notes': 'exact pre/post-restart collection counts: ' + json.dumps(r['counts_before'], sort_keys=True),
        })
    summary = {
        'generated_at': DATE + 'T18:00:00Z',
        'environment': {
            'go_version': json.load(open(ROOT / 'bench/results/workloads' / DATE / 'cms/fast/c1/mkdocument/run1.json'))['environment']['go_version'],
            'host_measurement': 'true',
            'reference_container': 'false',
            'durability': 'fast',
            'note': 'Phase 3 fresh-seed crash/restart proof; host run with GOGC=400 GOMEMLIMIT=8GiB',
        },
        'results': schema_rows,
        'details': results,
    }
    with open(OUT, 'w') as f:
        json.dump(summary, f, indent=1); f.write('\n')
    log(f'wrote {OUT}')
    for r in results:
        log(f"{r['workload']} seed{r['seed']}: exact={r['exact_counts_match']} hard_restart={r['hard_restart_seconds']}s graceful={r['graceful_restart_seconds']}s corrupt={len(r['wal_corruption_lines'])}")

if __name__ == '__main__':
    main()
