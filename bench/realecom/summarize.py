#!/usr/bin/env python3
"""Summarize REALECOM reports by class, ratio, and correctness gates."""
import glob
import json
import os
import statistics
import sys


def load(path):
    with open(path) as f:
        return json.load(f)


def ratio(a, b):
    return (a / b) if b > 0 else 0.0


def main(out_dir):
    summary = {"workloads": {}, "gates": {}, "correctness": {}}
    mismatches = 0
    for mpath in sorted(glob.glob(os.path.join(out_dir, "mkddb-*.json"))):
        name = os.path.basename(mpath)[len("mkddb-"):-len(".json")]
        mypath = os.path.join(out_dir, "mysql-" + name + ".json")
        if not os.path.exists(mypath):
            continue
        m, b = load(mpath), load(mypath)
        classes = {}
        for cls, cs in m.get("class_summary", {}).items():
            bc = b.get("class_summary", {}).get(cls, {})
            classes[cls] = {
                "mkddb_total_ms": cs.get("total_ms"),
                "mysql_total_ms": bc.get("total_ms"),
                "total_ratio": round(ratio(cs.get("total_ms", 0.0), bc.get("total_ms", 0.0)), 2),
                "mkddb_p95_ms": cs.get("p95_ms"),
                "mysql_p95_ms": bc.get("p95_ms"),
            }
        entry = {
            "engine": m.get("engine"),
            "workload": m.get("workload"),
            "clients": m.get("clients"),
            "mkddb_wall_ms": m.get("wall_ms"),
            "mysql_wall_ms": b.get("wall_ms"),
            "mkddb_qps": m.get("throughput_qps"),
            "mysql_qps": b.get("throughput_qps"),
            "overall_ratio": round(ratio(m.get("wall_ms", 0.0), b.get("wall_ms", 0.0)), 2),
            "classes": classes,
            "baseline_mismatches": m.get("baseline_mismatches", []),
        }
        summary["workloads"][name] = entry
        mismatches += len(entry["baseline_mismatches"])
    for p in sorted(glob.glob(os.path.join(out_dir, "*-read-c*.json")) +
                    glob.glob(os.path.join(out_dir, "*-write*.json"))):
        r = load(p)
        for q in r.get("queries", []):
            if q.get("error"):
                unmatched = summary["correctness"].setdefault("errors", [])
                unmatched.append({"file": os.path.basename(p), "id": q["id"], "error": q["error"]})
    summary["correctness"]["mismatches"] = mismatches
    reads = list(glob.glob(os.path.join(out_dir, "mkddb-read-*.json")))
    writes = list(glob.glob(os.path.join(out_dir, "mkddb-write*.json")))
    summary["gates"] = {
        "no_baseline_mismatches": mismatches == 0,
        "no_query_errors": "errors" not in summary["correctness"],
        "read_c1_overall": next((w["overall_ratio"] for w in summary["workloads"].values()
                                 if w["workload"] == "read" and w["clients"] == 1), None),
        "write_c1_overall": next((w["overall_ratio"] for w in summary["workloads"].values()
                                  if w["workload"] == "write" and w["clients"] == 1), None),
        "correlated_c1_class_ratio": next((w["classes"].get("correlated_scalar_aggregate", {}).get("total_ratio")
                                           for w in summary["workloads"].values()
                                           if w["workload"] == "read" and w["clients"] == 1), None),
    }
    out = os.path.join(out_dir, "summary.json")
    with open(out, "w") as f:
        json.dump(summary, f, indent=2)
        f.write("\n")
    print(json.dumps(summary["gates"], indent=2))
    print("wrote", out)


if __name__ == "__main__":
    main(sys.argv[1] if len(sys.argv) > 1 else "bench/realecom/results")
