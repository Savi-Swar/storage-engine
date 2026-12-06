"""Summarise a fillbench run (scripts/fillbench.sh) into summary.json.

Reads <dir>/fill.jsonl (one record per run from `ycsb --workload fill*`) and
<dir>/slot/*.json (one sidecar per timed step). For each workload, value size
and engine it reports the runs' median, min and max of writes/s, write
amplification (engine counters; the OS's per-process count beside it) and
space amplification, and this engine against RocksDB as a ratio of medians.

A throughput gap is called only when the two engines' min-max ranges do not
overlap. Runs whose step did not meet the quiet gate, or ran while the lock
was not HARD, are counted and named, not dropped.

usage: python3 -I scripts/fillbench_summary.py <dir>
"""

from __future__ import annotations

import glob
import json
import os
import statistics
import sys

METRICS = {
    "writes_per_sec": lambda r: r["load"]["writes_per_sec"],
    "write_amplification": lambda r: r["write_amplification"],
    "process_write_amplification": lambda r: r.get("process_write_amplification"),
    "space_amplification": lambda r: r["space_amplification"],
}


def step_name(r: dict) -> str:
    return f"{r['workload']}-{r['value_size']}-{r['engine']}-r{r['seed']}"


def spread(values: list[float]) -> dict:
    return {
        "median": statistics.median(values),
        "min": min(values),
        "max": max(values),
        "values": values,
    }


def summarise(rows: list[dict], slots: list[dict]) -> dict:
    by_step = {s["step"]: s for s in slots}
    cells: dict = {}
    for r in rows:
        key = (r["workload"], r["value_size"])
        cells.setdefault(key, {}).setdefault(r["engine"], []).append(r)
    out = {"cells": [], "runs": len(rows), "flagged_runs": []}
    commits = sorted({r.get("commit") or "unknown" for r in rows})
    out["commits"] = commits
    for r in rows:
        s = by_step.get(step_name(r))
        if s is None:
            out["flagged_runs"].append({"step": step_name(r), "why": "no slot record"})
        elif s.get("bg_work") or not s.get("quiet_gate_met", False):
            why = (
                "bg_work"
                if s.get("bg_work")
                else f"quiet gate not met (start load {s.get('start_load1')})"
            )
            out["flagged_runs"].append({"step": step_name(r), "why": why})
    for (wl, vs), engines in sorted(cells.items()):
        cell = {"workload": wl, "value_size": vs, "records": None, "engines": {}}
        for engine, rs in sorted(engines.items()):
            cell["records"] = rs[0]["records"]
            m = {"runs": len(rs)}
            for name, get in METRICS.items():
                vals = [get(r) for r in rs]
                if all(v is not None for v in vals):
                    m[name] = spread(vals)
            cell["engines"][engine] = m
        lsm, rocks = cell["engines"].get("lsm"), cell["engines"].get("rocksdb")
        if lsm and rocks:
            ratios = {}
            for name in METRICS:
                if name in lsm and name in rocks:
                    ratios[name] = lsm[name]["median"] / rocks[name]["median"]
            cell["lsm_over_rocksdb"] = ratios
            a, b = lsm["writes_per_sec"], rocks["writes_per_sec"]
            overlap = a["min"] <= b["max"] and b["min"] <= a["max"]
            if overlap:
                cell["throughput"] = "within noise (ranges overlap)"
            else:
                cell["throughput"] = (
                    "lsm faster" if a["min"] > b["max"] else "rocksdb faster"
                )
        out["cells"].append(cell)
    return out


def read(directory: str) -> tuple[list[dict], list[dict]]:
    with open(os.path.join(directory, "fill.jsonl")) as f:
        rows = [json.loads(line) for line in f if line.strip()]
    slots = []
    for p in sorted(glob.glob(os.path.join(directory, "slot", "*.json"))):
        with open(p) as f:
            slots.append(json.load(f))
    return rows, slots


def main(argv: list[str]) -> int:
    if len(argv) != 1:
        print(__doc__.strip().splitlines()[-1])
        return 2
    rows, slots = read(argv[0])
    s = summarise(rows, slots)
    with open(os.path.join(argv[0], "summary.json"), "w") as f:
        json.dump(s, f, indent=1, sort_keys=True)
        f.write("\n")
    for c in s["cells"]:
        line = f"{c['workload']} {c['value_size']} B:"
        for e, m in c["engines"].items():
            w = m["writes_per_sec"]
            line += f" {e} {w['median']:.0f} w/s ({w['min']:.0f}-{w['max']:.0f}), wa {m['write_amplification']['median']:.2f}, sa {m['space_amplification']['median']:.2f};"
        print(line, c.get("throughput", ""))
    for f in s["flagged_runs"]:
        print(f"flagged: {f['step']}: {f['why']}")
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
