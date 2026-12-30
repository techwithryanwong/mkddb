#!/usr/bin/env python3
"""Aggregate matched writebench cell reports into summary/scorecard artifacts.

Reads the merged per-cell JSON files produced by container_protocol.sh
(<suite>_<engine>_<mode>_c<clients>.json), validates the 36-cell grid
(3 suites x 2 modes x 3 client counts x 2 engines, 3 trials each, 0 statement
errors), records the mkddb_write_* SHOW STATUS counter profile per cell, checks
the same-table coalescing probe at c=4/16, and optionally archives the results
and before/after summary JSON under bench/baseline/post_wp_matrix/.
"""
import argparse
import json
import os
import shutil
import statistics
import sys

SUITES_DEFAULT = ["ecom", "saas", "heavy"]
ENGINES_DEFAULT = ["mysql", "mkddb"]
MODES_DEFAULT = ["autocommit", "batch"]
CLIENTS_DEFAULT = [1, 4, 16]

DERIVED_COUNTER_KEYS = [
    "wal_append_ms",
    "wal_append_mb",
    "wal_apply_ms",
    "wal_sync_ms",
    "wal_sync_calls",
    "wal_sync_max_ms",
    "wal_sync_mb",
    "commit_ms",
    "commit_count",
    "commit_tables",
    "tables_per_commit",
    "lock_wait_ms",
    "index_ms",
    "fk_ms",
    "wal_sync_calls_per_commit",
]


def load(path):
    with open(path) as f:
        return json.load(f)


def med(xs):
    xs = [x for x in xs if x is not None]
    if not xs:
        return None
    return statistics.median(xs)


def pct(part, whole):
    if not whole:
        return None
    return round(100.0 * part / whole, 2)


def cell_filename(suite, engine, mode, clients):
    return f"{suite}_{engine}_{mode}_c{clients}.json"


def read_cell(results_dir, suite, engine, mode, clients, expected_trials):
    path = os.path.join(results_dir, cell_filename(suite, engine, mode, clients))
    if not os.path.exists(path):
        return None, {
            "path": path, "ok": False, "error": "missing", "trials": 0,
            "errors": 0, "wall_min_ms": None, "wall_median_ms": None,
            "wall_max_ms": None, "report": None,
        }
    try:
        d = load(path)
    except Exception as exc:  # noqa: BLE001
        return None, {
            "path": path, "ok": False, "error": f"invalid json: {exc}",
            "trials": 0, "errors": 0, "wall_min_ms": None,
            "wall_median_ms": None, "wall_max_ms": None, "report": None,
        }
    trials = d.get("trials") or []
    errors = sum(int(t.get("errors", 0) or 0) for t in trials)
    errors += int(d.get("total_errors", 0) or 0) if not trials else 0
    walls = [float(t.get("wall_ms", 0.0)) for t in trials]
    ok = (
        len(trials) >= expected_trials
        and errors == 0
        and all(w > 0 for w in walls)
    )
    err = None
    if len(trials) < expected_trials:
        err = f"trials={len(trials)} < {expected_trials}"
    elif errors:
        err = f"errors={errors}"
    elif not walls or any(w <= 0 for w in walls):
        err = "zero wall_ms"
    info = {
        "path": path,
        "ok": ok,
        "error": err,
        "trials": len(trials),
        "errors": errors,
        "wall_min_ms": min(walls) if walls else None,
        "wall_median_ms": med(walls),
        "wall_max_ms": max(walls) if walls else None,
        "report": d,
    }
    return d, info


def counter_profile(trials):
    """Return per-cell median derived counters and raw mkddb_write_* deltas."""
    derived_lists = {k: [] for k in DERIVED_COUNTER_KEYS}
    raw_lists = {}
    walls = []
    p50s = []
    p99s = []
    for t in trials:
        walls.append(float(t.get("wall_ms", 0.0)))
        p50s.append(float(t.get("stmt_p50_ms", 0.0)))
        p99s.append(float(t.get("stmt_p99_ms", 0.0)))
        sd = t.get("status_delta") or {}
        if not sd:
            continue
        for k in DERIVED_COUNTER_KEYS:
            if k in sd and sd[k] is not None:
                derived_lists[k].append(float(sd[k]))
        for k, v in (sd.get("raw_counters") or {}).items():
            raw_lists.setdefault(k, []).append(float(v))
    derived = {k: med(v) for k, v in derived_lists.items() if v}
    raw = {k: med(v) for k, v in sorted(raw_lists.items()) if v}
    wall = med(walls) or 0.0
    shares = {}
    if wall > 0:
        for k in ["wal_sync_ms", "commit_ms", "wal_apply_ms", "wal_append_ms",
                  "lock_wait_ms", "index_ms", "fk_ms"]:
            if derived.get(k) is not None:
                shares[k + "_pct_wall"] = pct(derived[k], wall)
    return {
        "wall_median_ms": wall,
        "stmt_p50_ms_median": med(p50s),
        "stmt_p99_ms_median": med(p99s),
        "status_median": derived,
        "status_shares_pct_wall": shares,
        "raw_counter_median": raw,
    }


def coalesce_summary(trials):
    probe_ratios = []
    probe_commits = []
    probe_syncs = []
    cell_ratios = []
    for t in trials:
        p = t.get("coalesce_probe") or {}
        if p:
            if p.get("commit_count"):
                ratio = float(p.get("wal_sync_calls", 0)) / float(p["commit_count"])
                probe_ratios.append(ratio)
            probe_commits.append(float(p.get("commit_count", 0)))
            probe_syncs.append(float(p.get("wal_sync_calls", 0)))
        sd = t.get("status_delta") or {}
        if sd.get("commit_count"):
            cell_ratios.append(
                float(sd.get("wal_sync_calls", 0)) / float(sd["commit_count"])
            )
    return {
        "probe_sync_per_commit_median": med(probe_ratios),
        "probe_sync_per_commit_min": min(probe_ratios) if probe_ratios else None,
        "probe_sync_per_commit_max": max(probe_ratios) if probe_ratios else None,
        "probe_sync_calls_median": med(probe_syncs),
        "probe_commit_count_median": med(probe_commits),
        "cell_sync_per_commit_median": med(cell_ratios),
        "probe_ok": bool(probe_ratios) and all(r < 1.0 for r in probe_ratios),
    }


def fmt(v, nd=2):
    if v is None:
        return "-"
    if isinstance(v, float):
        return f"{v:,.{nd}f}"
    return str(v)


def render_report(summary, suites, clients, modes, trials_expected, before_path):
    lines = []
    lines.append("# Post-WP matched writebench matrix")
    lines.append("")
    meta = summary["meta"]
    lines.append(f"- Generated: {meta['generated_at']}")
    lines.append(f"- Results dir: `{meta['results_dir']}`")
    lines.append(f"- Before summary: `{meta.get('before_summary_path')}`")
    lines.append(f"- Cells complete: {meta['complete_cells']}/{meta['expected_cells']}")
    lines.append(f"- Total statement errors: {meta['total_errors']}")
    lines.append(f"- All cells have >= {trials_expected} trials and 0 errors: {meta['all_cells_ok']}")
    lines.append(f"- Coalescing probe wal_sync_calls/commit_count < 1 at c>=4: {meta['coalesce_ok']}")
    lines.append(f"- All mkddb/MySQL ratios < 1.0x: {meta['all_ratios_lt_1']}")
    lines.append("")
    lines.append("## Wall median (ms), after vs before")
    lines.append("")
    lines.append("| Suite | Mode | c | MySQL ms | mkddb ms | mkddb/MySQL | Before ratio | Delta |")
    lines.append("|---|---|---:|---:|---:|---:|---:|---:|")
    for suite in suites:
        for mode in modes:
            for c in clients:
                cell = f"{mode}_c{c}"
                s = summary.get(suite, {}).get(cell, {})
                mk = (s.get("mkddb") or {}).get("wall_median_ms")
                my = (s.get("mysql") or {}).get("wall_median_ms")
                ratio = s.get("ratio")
                comp = (summary.get("comparison", {}).get(suite, {}).get(cell) or {})
                before = comp.get("before_ratio")
                delta = comp.get("delta_pct")
                delta_s = f"{delta:+.1f}%" if delta is not None else "-"
                lines.append(
                    f"| {suite} | {mode} | {c} | {fmt(my, 1)} | {fmt(mk, 1)} | "
                    f"{fmt(ratio, 2)}x | {fmt(before, 2)}x | {delta_s} |"
                )
    lines.append("")
    lines.append("## Coalescing probe (same-table, wal_sync_calls / commit_count)")
    lines.append("")
    lines.append("| Suite | Mode | c | probe median | probe range | cell median | probe < 1 |")
    lines.append("|---|---|---:|---:|---|---:|---|")
    for suite in suites:
        for mode in modes:
            for c in clients:
                if c < 4:
                    continue
                cell = f"{mode}_c{c}"
                cs = summary.get("coalesce", {}).get(suite, {}).get(cell)
                if not cs:
                    lines.append(f"| {suite} | {mode} | {c} | - | - | - | NO |")
                    continue
                lo = cs.get("probe_sync_per_commit_min")
                hi = cs.get("probe_sync_per_commit_max")
                lines.append(
                    f"| {suite} | {mode} | {c} | "
                    f"{fmt(cs.get('probe_sync_per_commit_median'), 3)} | "
                    f"{fmt(lo, 3)}-{fmt(hi, 3)} | "
                    f"{fmt(cs.get('cell_sync_per_commit_median'), 3)} | "
                    f"{'yes' if cs.get('probe_ok') else 'NO'} |"
                )
    lines.append("")
    lines.append("## mkddb_write_* counter profile (median across trials)")
    lines.append("")
    lines.append(
        "Per-cell medians of the `SHOW STATUS LIKE 'mkddb_write_%'` deltas. "
        "`commit_ms` is the durable barrier wait/window; `wal_sync_ms` is fsync "
        "time; `wal_apply_ms` is WAL apply to `.fdb`/history; `lock_wait_ms` is "
        "lock-manager wait. Full raw counter deltas are in each cell JSON "
        "(`trials[].status_delta.raw_counters`) and in `summary.json`."
    )
    lines.append("")
    lines.append(
        "| Suite | Mode | c | wall ms | sync ms (%) | commit ms (%) | apply ms (%) | "
        "append ms (%) | lock ms (%) | idx ms | fk ms | tables/cmt | sync/commit |"
    )
    lines.append("|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|")
    for suite in suites:
        for mode in modes:
            for c in clients:
                cell = f"{mode}_c{c}"
                cp = summary.get("counters", {}).get(suite, {}).get(cell)
                if not cp:
                    lines.append(f"| {suite} | {mode} | {c} | - | - | - | - | - | - | - | - | - | - |")
                    continue
                sd = cp.get("status_median") or {}
                sh = cp.get("status_shares_pct_wall") or {}
                lines.append(
                    f"| {suite} | {mode} | {c} | {fmt(cp.get('wall_median_ms'), 1)} | "
                    f"{fmt(sd.get('wal_sync_ms'), 1)} ({fmt(sh.get('wal_sync_ms_pct_wall'), 1)}%) | "
                    f"{fmt(sd.get('commit_ms'), 1)} ({fmt(sh.get('commit_ms_pct_wall'), 1)}%) | "
                    f"{fmt(sd.get('wal_apply_ms'), 1)} ({fmt(sh.get('wal_apply_ms_pct_wall'), 1)}%) | "
                    f"{fmt(sd.get('wal_append_ms'), 1)} ({fmt(sh.get('wal_append_ms_pct_wall'), 1)}%) | "
                    f"{fmt(sd.get('lock_wait_ms'), 1)} ({fmt(sh.get('lock_wait_ms_pct_wall'), 1)}%) | "
                    f"{fmt(sd.get('index_ms'), 1)} | {fmt(sd.get('fk_ms'), 1)} | "
                    f"{fmt(sd.get('tables_per_commit'), 2)} | "
                    f"{fmt(sd.get('wal_sync_calls_per_commit'), 3)} |"
                )
    lines.append("")
    lines.append("## Notes / handoff")
    lines.append("")
    lines.append(
        "- Any cell with mkddb/MySQL >= 1.0x is handed off with its counter "
        "profile above to WP-B (concurrency/WAL barrier) and WP-A (statement "
        "execution) as required by T16a."
    )
    lines.append(
        "- Main-cell c>=4 `sync/commit` stays ~1.0 because shared-topology "
        "clients operate on disjoint table copies with per-table WAL files; the "
        "same-table coalescing probe is the direct group-commit assertion and "
        "must be < 1 at c=4/16."
    )
    lines.append("")
    return "\n".join(lines)


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--results", required=True, help="directory with merged cell JSONs")
    ap.add_argument("--out", default=None, help="output directory (default: results)")
    ap.add_argument("--archive", default=None, help="archive directory for full passing grid")
    ap.add_argument("--before", default=None, help="before summary.json path")
    ap.add_argument("--trials", type=int, default=3)
    ap.add_argument("--suites", default=",".join(SUITES_DEFAULT))
    ap.add_argument("--engines", default=",".join(ENGINES_DEFAULT))
    ap.add_argument("--modes", default=",".join(MODES_DEFAULT))
    ap.add_argument("--clients", default=",".join(str(c) for c in CLIENTS_DEFAULT))
    ap.add_argument("--strict", action="store_true", help="exit 1 when grid/gates incomplete")
    ap.add_argument("--no-archive-partial", action="store_true",
                    help="skip archiving unless the full grid passes")
    args = ap.parse_args()

    suites = [s for s in args.suites.split(",") if s]
    engines = [e for e in args.engines.split(",") if e]
    modes = [m for m in args.modes.split(",") if m]
    clients = [int(c) for c in args.clients.split(",") if c]
    out_dir = args.out or args.results
    os.makedirs(out_dir, exist_ok=True)

    before = None
    if args.before and os.path.exists(args.before):
        before = load(args.before)

    summary = {}
    cell_status = {}
    coalesce = {}
    counters = {}
    comparison = {}
    missing_cells = []
    total_errors = 0
    complete = 0
    expected = len(suites) * len(modes) * len(clients) * len(engines)
    all_cells_ok = True
    coalesce_ok = True
    all_ratios_lt_1 = True

    reports = {}
    for suite in suites:
        summary[suite] = {}
        cell_status[suite] = {}
        coalesce[suite] = {}
        counters[suite] = {}
        comparison[suite] = {}
        for mode in modes:
            for c in clients:
                cell = f"{mode}_c{c}"
                summary[suite][cell] = {}
                cell_status[suite][cell] = {}
                for eng in engines:
                    d, info = read_cell(args.results, suite, eng, mode, c, args.trials)
                    reports[(suite, eng, mode, c)] = info.get("report")
                    cell_status[suite][cell][eng] = {
                        k: info[k] for k in ("path", "ok", "error", "trials", "errors")
                    }
                    if d is not None:
                        complete += 1
                    else:
                        missing_cells.append(cell_filename(suite, eng, mode, c))
                    total_errors += int(info.get("errors", 0) or 0)
                    if not info.get("ok"):
                        all_cells_ok = False
                    if eng in summary[suite][cell] or d is not None:
                        summary[suite][cell][eng] = {
                            "errors": int(info.get("errors", 0) or 0),
                            "wall_min_ms": info.get("wall_min_ms"),
                            "wall_median_ms": info.get("wall_median_ms"),
                            "wall_max_ms": info.get("wall_max_ms"),
                        }
                    if eng == "mkddb" and d is not None:
                        trials = d.get("trials") or []
                        counters[suite][cell] = counter_profile(trials)
                        cs = coalesce_summary(trials)
                        if c >= 4 and not cs.get("probe_ok"):
                            cs["probe_ok"] = False
                            coalesce_ok = False
                        coalesce[suite][cell] = cs
                mk = (summary[suite][cell].get("mkddb") or {}).get("wall_median_ms")
                my = (summary[suite][cell].get("mysql") or {}).get("wall_median_ms")
                ratio = (mk / my) if (mk and my) else None
                if ratio is not None:
                    summary[suite][cell]["ratio"] = ratio
                    if ratio >= 1.0:
                        all_ratios_lt_1 = False
                before_ratio = ((before or {}).get(suite, {}).get(cell) or {}).get("ratio")
                delta_pct = None
                if ratio is not None and before_ratio:
                    delta_pct = (ratio / before_ratio - 1.0) * 100.0
                comparison[suite][cell] = {
                    "after_ratio": ratio,
                    "before_ratio": before_ratio,
                    "delta_pct": delta_pct,
                }

    import datetime
    meta = {
        "generated_at": datetime.datetime.now(datetime.timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
        "results_dir": os.path.abspath(args.results),
        "before_summary_path": os.path.abspath(args.before) if args.before else None,
        "expected_cells": expected,
        "complete_cells": complete,
        "expected_trials": args.trials,
        "missing_cells": sorted(set(missing_cells)),
        "total_errors": total_errors,
        "all_cells_ok": all_cells_ok,
        "coalesce_ok": coalesce_ok,
        "all_ratios_lt_1": all_ratios_lt_1,
        "suite_modes": modes,
        "clients": clients,
        "engines": engines,
    }
    summary["meta"] = meta
    summary["cells"] = cell_status
    summary["coalesce"] = coalesce
    summary["counters"] = counters
    summary["comparison"] = comparison

    summary_path = os.path.join(out_dir, "summary.json")
    with open(summary_path, "w") as f:
        json.dump(summary, f, indent=2, sort_keys=True)
        f.write("\n")

    report = render_report(summary, suites, clients, modes, args.trials, args.before)
    report_path = os.path.join(out_dir, "REPORT.md")
    with open(report_path, "w") as f:
        f.write(report)

    gates_ok = (
        complete == expected
        and total_errors == 0
        and all_cells_ok
        and coalesce_ok
    )
    print(
        f"cells={complete}/{expected} errors={total_errors} "
        f"all_cells_ok={all_cells_ok} coalesce_ok={coalesce_ok} "
        f"all_ratios_lt_1={all_ratios_lt_1}"
    )

    if args.archive:
        if gates_ok and (complete == expected or not args.no_archive_partial):
            os.makedirs(args.archive, exist_ok=True)
            for suite in suites:
                for mode in modes:
                    for c in clients:
                        for eng in engines:
                            src = os.path.join(args.results, cell_filename(suite, eng, mode, c))
                            if os.path.exists(src):
                                shutil.copy2(src, args.archive)
            for name in ["env.json"]:
                src = os.path.join(args.results, name)
                if os.path.exists(src):
                    shutil.copy2(src, args.archive)
            if args.before and os.path.exists(args.before):
                shutil.copy2(args.before, os.path.join(args.archive, "before_summary.json"))
            shutil.copy2(summary_path, args.archive)
            shutil.copy2(report_path, args.archive)
            print(f"archived={args.archive}")
        else:
            print(
                "archive skipped: grid incomplete or gates failed "
                f"(cells={complete}/{expected}, errors={total_errors}, "
                f"all_cells_ok={all_cells_ok}, coalesce_ok={coalesce_ok})",
                file=sys.stderr,
            )

    if args.strict and not gates_ok:
        sys.exit(1)


if __name__ == "__main__":
    main()
