"""Summarise a fillbench run (scripts/fillbench.sh) into summary.json.

Reads <dir>/fill.jsonl (one record per run from `ycsb --workload fill*`) and
<dir>/slot/*.json (one sidecar per timed step). For each workload, value size
and engine it reports the runs' median, min and max of writes/s, write
amplification (engine counters; the OS's per-process count beside it) and
space amplification, and this engine against RocksDB as a ratio of medians.

A throughput gap is called only when both engines have at least MIN_RUNS runs,
the same number each, and their min-max ranges do not overlap. Runs are
flagged, never dropped, when their step missed the quiet gate, ran without
our HARD lock (bg_work), ran with the gate not met (HOLD_LOCK), failed, grew swap past the limit, or has no slot
record; so are duplicate runs, slot records with no run, and a mix of commits.
A run whose step lost AC power or changed thermal or performance warning
state is flagged and also left out of the medians, ranges and gap calls (it
is not a headline number); each engine's `excluded` says how many.

usage: python3 -I scripts/fillbench_summary.py <dir>
"""

from __future__ import annotations

import glob
import json
import os
import statistics
import sys
from collections import Counter

MIN_RUNS = 3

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
    out = {"cells": [], "runs": len(rows), "flagged_runs": [], "flags": []}
    flag = out["flagged_runs"].append
    commits = sorted({r.get("commit") or "unknown" for r in rows})
    out["commits"] = commits
    if len(commits) > 1:
        out["flags"].append(f"runs from {len(commits)} commits: {', '.join(commits)}")
    names = Counter(step_name(r) for r in rows)
    for name, n in sorted(names.items()):
        if n > 1:
            flag({"step": name, "why": f"duplicate: {n} runs with this name"})
    for name in sorted(set(by_step) - set(names)):
        flag(
            {
                "step": name,
                "why": f"slot record with no run (exit code {by_step[name].get('exit_code')})",
            }
        )
    for r in rows:
        s = by_step.get(step_name(r))
        if s is None:
            flag({"step": step_name(r), "why": "no slot record"})
            continue
        if s.get("bg_work"):
            flag({"step": step_name(r), "why": "bg_work"})
        if not s.get("quiet_gate_met", False):
            flag(
                {
                    "step": step_name(r),
                    "why": f"quiet gate not met (start load {s.get('start_load1')})",
                }
            )
        if s.get("gate_met") is False:
            flag(
                {
                    "step": step_name(r),
                    "why": f"ran with the gate not met ({s.get('gate_busy')})",
                }
            )
        if s.get("exit_code", 0) != 0:
            flag({"step": step_name(r), "why": f"exit code {s['exit_code']}"})
        if s.get("swap_growth_ok") is False:
            flag(
                {"step": step_name(r), "why": f"swap grew {s.get('swap_growth_mb')} MB"}
            )
    unsteady = set()
    for r in rows:
        s = by_step.get(step_name(r))
        if s and (s.get("therm_changed") or s.get("ac_lost")):
            unsteady.add(id(r))
            why = "thermal or performance state changed" if s.get("therm_changed") else "AC power lost"
            flag({"step": step_name(r), "why": f"{why} during the step (left out of the medians)"})
    for (wl, vs), engines in sorted(cells.items()):
        cell = {"workload": wl, "value_size": vs, "records": None, "engines": {}}
        for engine, all_rs in sorted(engines.items()):
            cell["records"] = all_rs[0]["records"]
            rs = [r for r in all_rs if id(r) not in unsteady]
            m = {"runs": len(rs), "excluded": len(all_rs) - len(rs)}
            if not rs:
                cell["engines"][engine] = m
                continue
            for name, get in METRICS.items():
                vals = [get(r) for r in rs]
                if all(v is not None for v in vals):
                    m[name] = spread(vals)
            cell["engines"][engine] = m
        lsm, rocks = cell["engines"].get("lsm"), cell["engines"].get("rocksdb")
        if lsm and rocks and lsm["runs"] and rocks["runs"]:
            ratios = {}
            for name in METRICS:
                if name in lsm and name in rocks:
                    ratios[name] = lsm[name]["median"] / rocks[name]["median"]
            cell["lsm_over_rocksdb"] = ratios
            a, b = lsm["writes_per_sec"], rocks["writes_per_sec"]
            overlap = a["min"] <= b["max"] and b["min"] <= a["max"]
            if lsm["runs"] < MIN_RUNS or lsm["runs"] != rocks["runs"]:
                cell["throughput"] = (
                    f"not called: {lsm['runs']} lsm and {rocks['runs']} rocksdb runs "
                    f"(need {MIN_RUNS} or more each, the same number)"
                )
            elif overlap:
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
            if "writes_per_sec" not in m:
                line += f" {e} no steady runs ({m['excluded']} excluded);"
                continue
            w = m["writes_per_sec"]
            line += f" {e} {w['median']:.0f} w/s ({w['min']:.0f}-{w['max']:.0f}), wa {m['write_amplification']['median']:.2f}, sa {m['space_amplification']['median']:.2f};"
        print(line, c.get("throughput", ""))
    for f in s["flagged_runs"]:
        print(f"flagged: {f['step']}: {f['why']}")
    for f in s["flags"]:
        print(f"flagged: {f}")
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
