#!/usr/bin/env python3
"""Readable OLTP scorecard from bench/oltp/run_matrix.py cell JSON files.

Usage:
  python3 bench/oltp/scorecard.py [DIR] [--main-only]

DIR defaults to bench/baseline/oltp.  The script scans DIR/**/*.json for cell
reports (run, churn, crash) and prints tables for the main matrix, core scaling,
connection sweep, hot-row contention, sustained checkpoint throughput,
delete/reinsert DB size churn, crash recovery, and engine resource metrics.
Ratios are mkddb/MySQL time-per-op (or mean latency), so < 1.0x means mkddb is
faster, matching the writebench matrix convention.
"""
import argparse
import glob
import json
import math
import os
import statistics
import sys


def load(path):
    with open(path) as f:
        return json.load(f)


def fmt(v, nd=2):
    if v is None:
        return "-"
    if isinstance(v, float):
        if math.isnan(v) or math.isinf(v):
            return "-"
        return f"{v:,.{nd}f}"
    return str(v)


def med(xs):
    xs = [x for x in xs if x is not None]
    return statistics.median(xs) if xs else None


def ratio(a, b):
    if a is None or b is None or b == 0:
        return None
    return a / b


def is_run_cell(d):
    return (
        isinstance(d, dict)
        and "engine" in d
        and "workload" in d
        and "clients" in d
        and ("throughput_ops_sec" in d or "latency_ms" in d)
        and d.get("action", "run") == "run"
    )


def cell_ms(d):
    if d is None:
        return None
    m = d.get("mean_ms_per_op")
    if m is None:
        m = (d.get("latency_ms") or {}).get("mean")
    return m


def lat(d, key):
    return (d.get("latency_ms") or {}).get(key)


def print_main(run_cells, engines):
    by = {}
    for d in run_cells:
        if d.get("profile", "main") != "main":
            continue
        by[(d["workload"], d["clients"], d["engine"])] = d
    workloads = sorted({k[0] for k in by})
    clients = sorted({k[1] for k in by})
    if not workloads:
        return
    print("\n== Main OLTP matrix (1 CPU / 1 GiB, duration per cell) ==")
    hdr = (
        f"{'workload':20} {'c':>4} {'engine':13} {'ops/s':>10} {'mean ms':>8} "
        f"{'p50':>7} {'p95':>8} {'p99':>8} {'p999':>8} {'err':>4} {'rss MB':>7} "
        f"{'alloc B/op':>10} {'gc ms':>7}"
    )
    print(hdr)
    print("-" * len(hdr))
    for wl in workloads:
        for c in clients:
            row_engines = [e for e in engines if (wl, c, e) in by]
            for eng in row_engines:
                d = by[(wl, c, eng)]
                allo = d.get("driver_alloc_bytes_per_op")
                gcms = d.get("driver_gc_pause_ms")
                if eng in ("mkddb", "mkddb_before"):
                    if d.get("engine_alloc_bytes_per_op") is not None:
                        allo = d["engine_alloc_bytes_per_op"]
                    if d.get("engine_gc_pause_ms") is not None:
                        gcms = d["engine_gc_pause_ms"]
                print(
                    f"{wl:20} {c:4} {eng:13} {fmt(d.get('throughput_ops_sec'),0):>10} "
                    f"{fmt(cell_ms(d),3):>8} {fmt(lat(d,'p50'),3):>7} {fmt(lat(d,'p95'),3):>8} "
                    f"{fmt(lat(d,'p99'),3):>8} {fmt(lat(d,'p999'),3):>8} "
                    f"{int(d.get('errors',0)):4} {fmt(d.get('peak_rss_mb'),1):>7} "
                    f"{fmt(allo,1):>10} {fmt(gcms,2):>7}"
                )
    # Gate matrix: mkddb / MySQL mean-ms-per-op ratio, lower is better.
    print("\n== Main matrix ratio (mkddb mean_ms_per_op / MySQL mean_ms_per_op, <1.0x better) ==")
    header = f"{'workload':20}" + "".join(f"{'c='+str(c):>9}" for c in clients)
    print(header)
    for wl in workloads:
        line = f"{wl:20}"
        for c in clients:
            mk = by.get((wl, c, "mkddb"))
            my = by.get((wl, c, "mysql"))
            r = ratio(cell_ms(mk), cell_ms(my))
            line += f"{fmt(r,2)+'x' if r is not None else '-':>9}"
        print(line)
    # Before/after comparison for mkddb_before cells if present.
    if any("mkddb_before" in k for k in by):
        print("\n== Before/after mkddb (pre-WP binary vs current build) ==")
        bh = (
            f"{'workload':20} {'c':>4} {'before ops/s':>13} {'after ops/s':>12} "
            f"{'before p99':>10} {'after p99':>10} {'before mean':>11} {'after mean':>10} "
            f"{'after/before':>12}"
        )
        print(bh)
        print("-" * len(bh))
        for wl in workloads:
            for c in clients:
                b = by.get((wl, c, "mkddb_before"))
                a = by.get((wl, c, "mkddb"))
                if not b or not a:
                    continue
                print(
                    f"{wl:20} {c:4} {fmt(b.get('throughput_ops_sec'),0):>13} "
                    f"{fmt(a.get('throughput_ops_sec'),0):>12} {fmt(lat(b,'p99'),3):>10} "
                    f"{fmt(lat(a,'p99'),3):>10} {fmt(cell_ms(b),3):>11} "
                    f"{fmt(cell_ms(a),3):>10} {fmt(ratio(cell_ms(a), cell_ms(b)),2)+'x':>12}"
                )


def print_core(run_cells, engines):
    by = {}
    for d in run_cells:
        if d.get("profile") == "core_scaling":
            by[(d.get("cores"), d.get("engine"))] = d
    if not by:
        return
    cores = sorted({k[0] for k in by})
    print("\n== Core scaling (ycsb_b, c=16) ==")
    h = f"{'cores':>5} {'engine':9} {'ops/s':>10} {'p50 ms':>8} {'p99 ms':>8} {'p999 ms':>8} {'err':>4}"
    print(h)
    print("-" * len(h))
    for c in cores:
        for eng in engines:
            d = by.get((c, eng))
            if not d:
                continue
            print(
                f"{c:5} {eng:9} {fmt(d.get('throughput_ops_sec'),0):>10} "
                f"{fmt(lat(d,'p50'),3):>8} {fmt(lat(d,'p99'),3):>8} "
                f"{fmt(lat(d,'p999'),3):>8} {int(d.get('errors',0)):4}"
            )
    def core_ratio(c):
        mk = by.get((c, "mkddb"))
        my = by.get((c, "mysql"))
        if not mk or not my or mk.get("errors", 0) or my.get("errors", 0):
            return None
        return ratio(cell_ms(mk), cell_ms(my))

    print("mkddb/MySQL mean-ms ratio by cores: " + "  ".join(
        f"{c}: " + (f"{fmt(core_ratio(c),2)}x" if core_ratio(c) is not None else "n/a (error/timeout)")
        for c in cores
    ))


def print_conn(run_cells, engines):
    by = {}
    for d in run_cells:
        if d.get("profile") == "connection_sweep":
            by[(d.get("clients"), d.get("engine"))] = d
    if not by:
        return
    clients = sorted({k[0] for k in by})
    print("\n== Connection sweep (ycsb_b, 4 CPU quota) ==")
    h = f"{'conns':>6} {'engine':9} {'ops/s':>10} {'p50 ms':>8} {'p99 ms':>8} {'p999 ms':>8} {'err':>4}"
    print(h)
    print("-" * len(h))
    for c in clients:
        for eng in engines:
            d = by.get((c, eng))
            if not d:
                continue
            print(
                f"{c:6} {eng:9} {fmt(d.get('throughput_ops_sec'),0):>10} "
                f"{fmt(lat(d,'p50'),3):>8} {fmt(lat(d,'p99'),3):>8} "
                f"{fmt(lat(d,'p999'),3):>8} {int(d.get('errors',0)):4}"
            )


def print_hot(run_cells, engines):
    cells = [d for d in run_cells if d.get("profile") == "hot_row"]
    if not cells:
        return
    cells.sort(key=lambda d: (d.get("workload", ""), d.get("clients", 0), d.get("engine", "")))
    print("\n== Hot-row contention (hot_rows=1) ==")
    h = f"{'workload':20} {'c':>4} {'engine':9} {'ops/s':>10} {'p50 ms':>8} {'p99 ms':>8} {'p999 ms':>8} {'err':>4}"
    print(h)
    print("-" * len(h))
    for d in cells:
        print(
            f"{d['workload']:20} {d['clients']:4} {d['engine']:9} "
            f"{fmt(d.get('throughput_ops_sec'),0):>10} {fmt(lat(d,'p50'),3):>8} "
            f"{fmt(lat(d,'p99'),3):>8} {fmt(lat(d,'p999'),3):>8} "
            f"{int(d.get('errors',0)):4}"
        )


def print_sustained(run_cells, engines):
    cells = [d for d in run_cells if d.get("profile") == "sustained"]
    if not cells:
        return
    cells.sort(key=lambda d: (d.get("engine", "")))
    print("\n== Sustained throughput with checkpoints enabled ==")
    h = f"{'engine':9} {'workload':12} {'c':>3} {'dur s':>6} {'ops/s':>10} {'p50 ms':>8} {'p99 ms':>8} {'p999 ms':>8} {'err':>4} buckets_ops_sec"
    print(h)
    print("-" * len(h))
    for d in cells:
        buckets = d.get("buckets_ops_sec") or []
        bstr = ",".join(f"{b:.0f}" for b in buckets)
        print(
            f"{d['engine']:9} {d.get('workload',''):12} {d.get('clients',0):3} "
            f"{fmt(d.get('duration_s'),1):>6} {fmt(d.get('throughput_ops_sec'),0):>10} "
            f"{fmt(lat(d,'p50'),3):>8} {fmt(lat(d,'p99'),3):>8} "
            f"{fmt(lat(d,'p999'),3):>8} {int(d.get('errors',0)):4} {bstr}"
        )


def print_churn(churn_cells):
    if not churn_cells:
        return
    print("\n== Delete/reinsert churn DB size ==")
    h = f"{'engine':9} {'rows':>6} {'cycles':>6} {'deleted':>8} {'inserted':>8} {'size before':>12} {'size after':>12} {'growth %':>9} {'err':>4}"
    print(h)
    print("-" * len(h))
    for d in sorted(churn_cells, key=lambda x: x.get("engine", "")):
        print(
            f"{d.get('engine',''):9} {int(d.get('churn_rows',0)):6} {int(d.get('cycles',0)):6} "
            f"{int(d.get('deleted',0)):8} {int(d.get('inserted',0)):8} "
            f"{fmt(d.get('db_size_before_bytes'),0):>12} {fmt(d.get('db_size_after_bytes'),0):>12} "
            f"{fmt(d.get('db_growth_pct'),2):>9} {int(d.get('errors',0)):4}"
        )


def print_crash(crash_cells):
    if not crash_cells:
        return
    print("\n== Crash recovery (kill -9, restart, row-count integrity) ==")
    h = f"{'engine':9} {'recovery s':>11} {'rows before':>12} {'rows after':>11} {'ok':>5}"
    print(h)
    print("-" * len(h))
    for d in sorted(crash_cells, key=lambda x: x.get("engine", "")):
        print(
            f"{d.get('engine',''):9} {fmt(d.get('recovery_seconds'),3):>11} "
            f"{int(d.get('rows_before',0)):12} {int(d.get('rows_after',0)):11} "
            f"{str(d.get('ok')):>5}"
        )


def print_resources(run_cells, engines):
    print("\n== Engine resource summary (main matrix) ==")
    h = f"{'engine':13} {'peak RSS MB':>11} {'engine alloc B/op':>18} {'engine gc ms':>12} {'driver allocs/op':>17} {'driver gc ms':>12}"
    print(h)
    print("-" * len(h))
    for eng in engines:
        cells = [d for d in run_cells if d.get("profile", "main") == "main" and d.get("engine") == eng]
        if not cells:
            continue
        rss = max((d.get("peak_rss_mb") or 0) for d in cells)
        ealloc = med([d.get("engine_alloc_bytes_per_op") for d in cells])
        egc = med([d.get("engine_gc_pause_ms") for d in cells])
        dalloc = med([d.get("driver_allocs_per_op") for d in cells])
        dgc = med([d.get("driver_gc_pause_ms") for d in cells])
        print(
            f"{eng:13} {fmt(rss,1):>11} {fmt(ealloc,0):>18} {fmt(egc,2):>12} "
            f"{fmt(dalloc,0):>17} {fmt(dgc,2):>12}"
        )


def print_legacy(legacy):
    print("\n== Legacy report table ==")
    print(f"{'report':40} {'engine':8} {'clients':>8} {'wall_ms':>10} {'p50':>8} {'p99':>8} {'p999':>8}")
    for name, d in legacy:
        engine = d.get("engine", "?")
        clients = d.get("clients", 0)
        wall = d.get("wall_median_ms", d.get("wall_ms", 0))
        p50 = d.get("stmt_p50_ms", 0)
        p99 = d.get("stmt_p99_ms", 0)
        p999 = d.get("stmt_p999_ms", 0)
        print(f"{name:40} {engine:8} {clients:8} {wall:10.1f} {p50:8.2f} {p99:8.2f} {p999:8.2f}")


def dump_json_summary(run_cells, churn_cells, crash_cells, engines, out):
    summary = {"engines": engines, "cells": [], "churn": churn_cells, "crash": crash_cells}
    for d in run_cells:
        summary["cells"].append({
            k: d.get(k) for k in (
                "engine", "workload", "clients", "cores", "hot_rows", "profile",
                "throughput_ops_sec", "mean_ms_per_op", "latency_ms", "errors",
                "peak_rss_mb", "driver_allocs_per_op", "engine_alloc_bytes_per_op",
                "engine_gc_pause_ms", "driver_gc_pause_ms",
            )
        })
    json.dump(summary, out, indent=2)
    out.write("\n")


def main():
    default_dir = os.path.join(os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__)))), "bench", "baseline", "oltp")
    ap = argparse.ArgumentParser()
    ap.add_argument("dir", nargs="?", default=default_dir, help="directory with OLTP cell JSON reports")
    ap.add_argument("--main-only", action="store_true")
    ap.add_argument("--json", action="store_true", help="emit JSON instead of tables")
    args = ap.parse_args()

    paths = []
    if os.path.isdir(args.dir):
        paths = sorted(glob.glob(os.path.join(args.dir, "**", "*.json"), recursive=True))
    elif os.path.isfile(args.dir):
        paths = [args.dir]
    run_cells, churn_cells, crash_cells, legacy = [], [], [], []
    for p in paths:
        try:
            d = load(p)
        except Exception:
            continue
        if is_run_cell(d):
            run_cells.append(d)
        elif isinstance(d, dict) and d.get("action") == "churn":
            churn_cells.append(d)
        elif isinstance(d, dict) and d.get("action") == "crash":
            crash_cells.append(d)
        elif isinstance(d, dict) and ("wall_median_ms" in d or "wall_ms" in d) and "workload" not in d and "action" not in d:
            legacy.append((os.path.basename(p), d))
    engines = []
    for e in ("mysql", "postgres", "mkddb", "mkddb_before"):
        if any(d.get("engine") == e for d in run_cells):
            engines.append(e)
    if args.json:
        dump_json_summary(run_cells, churn_cells, crash_cells, engines, sys.stdout)
        return
    if not run_cells and not churn_cells and not crash_cells:
        if legacy:
            print_legacy(legacy)
        else:
            print("no OLTP reports found in", args.dir)
        return
    print(f"OLTP scorecard dir={args.dir} run_cells={len(run_cells)} churn={len(churn_cells)} crash={len(crash_cells)}")
    if run_cells:
        print_main(run_cells, engines)
        if not args.main_only:
            print_core(run_cells, engines)
            print_conn(run_cells, engines)
            print_hot(run_cells, engines)
            print_sustained(run_cells, engines)
        print_resources(run_cells, engines)
    if not args.main_only:
        print_churn(churn_cells)
        print_crash(crash_cells)
    # Metadata/gates from after.json/summary.json when present.
    for meta_name in ("summary.json", "after.json"):
        mp = os.path.join(args.dir, meta_name)
        if not os.path.exists(mp):
            continue
        try:
            meta = load(mp)
        except Exception:
            continue
        gates = meta.get("gates")
        if gates:
            print(f"\n== Gates ({meta_name}) ==")
            print(
                f"main cells present={gates.get('main_ratio_cells_present')}/"
                f"{gates.get('main_expected_ratio_cells')} "
                f"all_ratios_lt_1={gates.get('main_all_ratios_lt_1_vs_mysql_at_c_1_4_16')} "
                f"zero_errors={gates.get('main_zero_errors')} "
                f"crash_ok={gates.get('crash_recovery_ok')}"
            )
            fails = gates.get("main_ratio_failures") or []
            if fails:
                print("ratio >= 1.0x cells:")
                for f in fails:
                    print(
                        f"  {f['workload']} c={f['clients']} "
                        f"mean-ratio={fmt(f.get('ratio_ms_per_op'),3)} "
                        f"throughput-ratio={fmt(f.get('throughput_ratio'),3)}"
                    )
            tpcc = meta.get("tpcc_hammerdb")
            if tpcc:
                print(f"TPC-C HammerDB: available={tpcc.get('available')} status={tpcc.get('status')} {tpcc.get('reason') or ''}")
        break


if __name__ == "__main__":
    main()
