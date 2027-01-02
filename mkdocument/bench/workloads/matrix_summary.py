#!/usr/bin/env python3
"""Aggregate 5-run workload matrices into schema-valid side-by-side summaries."""
import glob, json, itertools, math, os, statistics, sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
DATE = os.environ.get('MATRIX_DATE', '2027-01-01')
RAW = ROOT / 'bench/results/workloads' / DATE
WORKLOADS = ['cms', 'reddit', 'logging_analytics']
TIERS = ['fast', 'balanced']
CONCS = [1, 16, 64]
PRIMARY = {'cms': 'balanced', 'reddit': 'mixed_session', 'logging_analytics': 'balanced_observability'}

def load_runs(w, tier, c, engine):
    paths = sorted(glob.glob(str(RAW / w / tier / f'c{c}' / engine / 'run*.json')))
    return [json.load(open(p)) for p in paths]

def med(xs):
    return statistics.median(xs) if xs else 0.0

def mw_two_sided_p(x, y):
    # Exact permutation test on the Mann-Whitney U statistic (ties tolerated).
    n1, n2 = len(x), len(y)
    if n1 == 0 or n2 == 0:
        return 1.0
    allv = list(x) + list(y)
    # average ranks
    order = sorted(range(len(allv)), key=lambda i: allv[i])
    ranks = [0.0] * len(allv)
    i = 0
    while i < len(allv):
        j = i + 1
        while j < len(allv) and allv[order[j]] == allv[order[i]]:
            j += 1
        avg = (i + 1 + j) / 2.0
        for k in range(i, j):
            ranks[order[k]] = avg
        i = j
    idx = list(range(len(allv)))
    obs = sum(ranks[i] for i in range(n1))
    center = n1 * (n1 + n2 + 1) / 2.0
    target = abs(obs - center)
    total = 0
    extreme = 0
    for comb in itertools.combinations(idx, n1):
        total += 1
        r = sum(ranks[i] for i in comb)
        if abs(r - center) + 1e-12 >= target:
            extreme += 1
    return extreme / total if total else 1.0

def summarize_runs(runs):
    ops = {}
    skipped = {}
    env = {}
    for run in runs:
        if not env:
            env = run.get('environment', {})
        for r in run.get('results', []):
            name = r['name']
            if r.get('skipped'):
                skipped[name] = r.get('skip_reason', '')
                continue
            m = r.get('metrics', {})
            d = ops.setdefault(name, {})
            for k, v in m.items():
                d.setdefault(k, []).append(float(v))
    return ops, skipped, env

def main():
    all_summaries = {}
    for w in WORKLOADS:
        for tier in TIERS:
            rows = []
            env = {}
            all_summaries[(w, tier)] = {}
            for c in CONCS:
                mk_runs = load_runs(w, tier, c, 'mkdocument')
                mg_runs = load_runs(w, tier, c, 'mongodb')
                if len(mk_runs) < 5 or len(mg_runs) < 5:
                    print(f'warning missing {w} {tier} c{c}: mk={len(mk_runs)} mg={len(mg_runs)}')
                    continue
                mko, mkskip, mkenv = summarize_runs(mk_runs)
                mgo, mgskip, mgenv = summarize_runs(mg_runs)
                env = mkenv
                names = sorted((set(mko) | set(mgo)) - {'mix_summary'})
                ratios = []
                mean_ratios = []
                p50_ratios = []
                p95_ratios = []
                p99_ratios = []
                pvalues = []
                sig_count = 0
                for name in names:
                    a = mko.get(name, {})
                    b = mgo.get(name, {})
                    if not a or not b:
                        continue
                    mk_thr = med(a.get('ops_per_sec', []))
                    mg_thr = med(b.get('ops_per_sec', []))
                    thr_ratio = mk_thr / mg_thr if mg_thr else 0.0
                    mk_mean = med(a.get('mean_ms', []))
                    mg_mean = med(b.get('mean_ms', []))
                    mean_ratio = mg_mean / mk_mean if mk_mean else 0.0
                    mk_p50 = med(a.get('p50_ms', [])); mg_p50 = med(b.get('p50_ms', []))
                    mk_p95 = med(a.get('p95_ms', [])); mg_p95 = med(b.get('p95_ms', []))
                    mk_p99 = med(a.get('p99_ms', [])); mg_p99 = med(b.get('p99_ms', []))
                    p50_ratio = mg_p50 / mk_p50 if mk_p50 else 0.0
                    p95_ratio = mg_p95 / mk_p95 if mk_p95 else 0.0
                    p99_ratio = mg_p99 / mk_p99 if mk_p99 else 0.0
                    pval = mw_two_sided_p(a.get('ops_per_sec', []), b.get('ops_per_sec', []))
                    sig = 1.0 if pval < 0.05 else 0.0
                    if sig: sig_count += 1
                    ratios.append((name, thr_ratio, mean_ratio))
                    mean_ratios.append(mean_ratio)
                    p50_ratios.append(p50_ratio)
                    p95_ratios.append(p95_ratio)
                    p99_ratios.append(p99_ratio)
                    pvalues.append(pval)
                    rows.append({
                        'name': f'c{c}/{name}',
                        'passed': True,
                        'metrics': {
                            'mkdocument_ops_per_sec': mk_thr,
                            'mongodb_ops_per_sec': mg_thr,
                            'throughput_ratio': thr_ratio,
                            'mkdocument_mean_ms': mk_mean,
                            'mongodb_mean_ms': mg_mean,
                            'mean_ratio': mean_ratio,
                            'mkdocument_p50_ms': mk_p50,
                            'mongodb_p50_ms': mg_p50,
                            'p50_ratio': p50_ratio,
                            'mkdocument_p95_ms': mk_p95,
                            'mongodb_p95_ms': mg_p95,
                            'p95_ratio': p95_ratio,
                            'mkdocument_p99_ms': mk_p99,
                            'mongodb_p99_ms': mg_p99,
                            'p99_ratio': p99_ratio,
                            'p_value': pval,
                            'significant_0_05': sig,
                            'mkdocument_ops_per_sec_min': min(a.get('ops_per_sec', [mk_thr])),
                            'mkdocument_ops_per_sec_max': max(a.get('ops_per_sec', [mk_thr])),
                            'mongodb_ops_per_sec_min': min(b.get('ops_per_sec', [mg_thr])),
                            'mongodb_ops_per_sec_max': max(b.get('ops_per_sec', [mg_thr])),
                        },
                    })
                for name, reason in sorted({**mkskip, **mgskip}.items()):
                    rows.append({
                        'name': f'c{c}/{name}',
                        'passed': True,
                        'skipped': True,
                        'skip_reason': reason or 'operation not supported by this adapter',
                    })
                mk_sum = mko.get('mix_summary', {})
                mg_sum = mgo.get('mix_summary', {})
                mk_wall = med(mk_sum.get('measured_wall_seconds', []))
                mg_wall = med(mg_sum.get('measured_wall_seconds', []))
                offered_ratio = (med(mk_sum.get('offered_ops_per_sec', [])) / med(mg_sum.get('offered_ops_per_sec', []))) if med(mg_sum.get('offered_ops_per_sec', [])) else 0.0
                rows.append({
                    'name': f'c{c}/mix_summary',
                    'passed': True,
                    'metrics': {
                        'mkdocument_offered_ops_per_sec': med(mk_sum.get('offered_ops_per_sec', [])),
                        'mongodb_offered_ops_per_sec': med(mg_sum.get('offered_ops_per_sec', [])),
                        'offered_ratio': offered_ratio,
                        'mkdocument_wall_seconds': mk_wall,
                        'mongodb_wall_seconds': mg_wall,
                        'wall_ratio': (mg_wall / mk_wall) if mk_wall else 0.0,
                        'mkdocument_rss_bytes': med(mk_sum.get('server_rss_bytes', [])),
                        'mongodb_rss_bytes': med(mg_sum.get('server_rss_bytes', [])),
                        'mkdocument_disk_bytes': med(mk_sum.get('server_disk_bytes', [])),
                        'mongodb_disk_bytes': med(mg_sum.get('server_disk_bytes', [])),
                        'mkdocument_fsync_p50_ms': med(mk_sum.get('fsync_p50_ms', [])),
                        'mkdocument_fsync_p99_ms': med(mk_sum.get('fsync_p99_ms', [])),
                        'median_throughput_ratio': med([x[1] for x in ratios]),
                        'median_mean_ratio': med(mean_ratios),
                        'median_p50_ratio': med(p50_ratios),
                        'median_p95_ratio': med(p95_ratios),
                        'median_p99_ratio': med(p99_ratios),
                        'significant_ops_0_05': sig_count,
                        'ops_compared': len(ratios),
                    },
                })
                all_summaries[(w, tier)][c] = {
                    'median_thr': med([x[1] for x in ratios]),
                    'median_p50': med(p50_ratios),
                    'median_p95': med(p95_ratios),
                    'median_p99': med(p99_ratios),
                    'offered_ratio': offered_ratio,
                    'mk_wall': mk_wall,
                    'mg_wall': mg_wall,
                    'mk_rss': med(mk_sum.get('server_rss_bytes', [])),
                    'mg_rss': med(mg_sum.get('server_rss_bytes', [])),
                    'mk_disk': med(mk_sum.get('server_disk_bytes', [])),
                    'mg_disk': med(mg_sum.get('server_disk_bytes', [])),
                    'sig_count': sig_count,
                    'ops': len(ratios),
                }
                print(f'{w} {tier} c{c}: median thr ratio={all_summaries[(w,tier)][c]["median_thr"]:.3f} mean={all_summaries[(w,tier)][c]["median_mean_ratio"] if "median_mean_ratio" in all_summaries[(w,tier)][c] else med(mean_ratios):.3f} p50={med(p50_ratios):.3f} p95={med(p95_ratios):.3f} p99={med(p99_ratios):.3f} wall mk={mk_wall:.2f}s mg={mg_wall:.2f}s rssMB mk={med(mk_sum.get("server_rss_bytes", []))/1e6:.0f} mg={med(mg_sum.get("server_rss_bytes", []))/1e6:.0f}')
            if not all_summaries[(w, tier)]:
                continue
            out = ROOT / 'bench/results' / f'2027-01-01-{w}-{tier}-comparison.json'
            doc = {
                'generated_at': DATE + 'T17:00:00Z',
                'environment': {
                    'go_version': env.get('go_version', 'unknown'),
                    'goos': env.get('goos', ''),
                    'goarch': env.get('goarch', ''),
                    'hostname': env.get('hostname', ''),
                    'cpus': env.get('cpus', ''),
                    'workload': w,
                    'mix': PRIMARY[w],
                    'deployment': env.get('deployment', 'container'),
                    'scale': env.get('scale', '0.04'),
                    'durability': tier,
                    'runs': '5',
                    'ops_per_run': env.get('runs', '1000'),
                    'warmup': env.get('warmup', '50'),
                    'concurrency': ','.join(str(c) for c in CONCS),
                    'mkdocument_gogc': env.get('gogc', ''),
                    'mkdocument_gomemlimit': env.get('gomemlimit', ''),
                    'mkdocument_version': env.get('server_version', ''),
                    'mkdocument_fsync_p50_ms': env.get('fsync_p50_ms', ''),
                    'mkdocument_fsync_p99_ms': env.get('fsync_p99_ms', ''),
                    'host_measurement': 'true',
                    'reference_container': 'false',
                    'runtime_note': 'Host measurement (16 logical CPUs, 76 GiB RAM) with GOGC=400 GOMEMLIMIT=8GiB; not the 1 vCPU / 1 GiB reference container. See bench/RESULTS.md gap report.',
                    'mongodb': '7.0 replSet rs0, wiredTigerCacheSizeGB=0.25, ' + ('w:1,j:false' if tier == 'fast' else 'w:1,j:true'),
                },
                'results': rows,
            }
            with open(out, 'w') as f:
                json.dump(doc, f, indent=1)
                f.write('\n')
            print('wrote', out)

if __name__ == '__main__':
    main()
