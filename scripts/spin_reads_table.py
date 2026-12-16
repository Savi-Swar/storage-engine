#!/usr/bin/env python3
"""Summarise one job of the spin-handoff read and synced-write A/B
(results/fillbench/2026-12-16-spin-handoff/job-reads.sh).

B is the engine at main, C this branch's, both built on the same runner
from the same harness. Rows are rows/r<round>-<first>-<b|c>-<cell>.json:
cell A is YCSB A, B is YCSB B, Y a synced fillrandom with the write path
timed. <first> is the binary that ran first in the round. runs.tsv has
every exit code.

Per cell and per run order (b_first, c_first) this gives each binary's
figures (median, min, max, spread) and the median of the paired
per-round ratios C / B:
- A and B: ops/s, read p99 and update p99 of the run phase;
- Y: writes/s, process CPU per write, and C's spin shares.

The job's noise floors (prediction-reads.md): ops_floor is the widest
spread of one binary's ops/s (writes/s for Y) within one order, over
every cell; p99_floor the same of the read p99 over A and B.
"""

import csv
import json
import re
import statistics
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))
import spin_fill_table as sft

ROW = re.compile(r"^r(\d+)-([bc])-([bc])-(A|B|Y)\.json$")
CELLS = ("A", "B", "Y")
ORDERS = ("b_first", "c_first")
FIGURES = {
    "A": ("ops", "read_p99", "update_p99"),
    "B": ("ops", "read_p99", "update_p99"),
    "Y": ("ops", "cpu"),
}


def figures(cell, r):
    """The figures of one row, after checking it ran what it says."""
    if cell == "Y":
        if r["sync"] is not True or r["workload"] != "fillrandom":
            raise ValueError("a Y row is not a synced fillrandom")
        if r["verified"]["rows"] != r["records"]:
            raise ValueError(f"verified {r['verified']['rows']} of {r['records']}")
        m = sft.measures(r)
        return {"ops": r["load"]["writes_per_sec"], "cpu": m["cpu"]}, sft.spin(r)
    if r["workload"] != cell.lower() or r["sync"] is not False:
        raise ValueError(f"a {cell} row ran {r['workload']}, sync {r['sync']}")
    if r["settle_l0_empty"] is not True:
        raise ValueError(f"a {cell} row did not start with an empty L0")
    po = r["run"]["per_op"]
    done = sum(v["count"] for v in po.values())
    if done != r["ops"]:
        raise ValueError(f"a {cell} row did {done} of {r['ops']} operations")
    return {
        "ops": r["run"]["ops_per_sec"],
        "read_p99": po["read"]["p99_us"],
        "update_p99": po["update"]["p99_us"],
    }, None


def load(job):
    job = Path(job)
    with open(job / "runs.tsv") as f:
        failed = [r["run"] for r in csv.DictReader(f, delimiter="\t") if r["rc"] != "0"]
    rows = []
    for p in sorted((job / "rows").glob("*.json")):
        m = ROW.match(p.name)
        if not m:
            raise ValueError(f"unexpected file {p.name}")
        fig, spin = figures(m[4], json.loads(p.read_text()))
        rows.append(
            {
                "round": int(m[1]),
                "order": m[2] + "_first",
                "bin": m[3],
                "cell": m[4],
                "figures": fig,
                "spin": spin,
            }
        )
    return {"failed": failed, "rows": rows}


def summarise(data):
    out = {"failed_runs": data["failed"], "cells": {}}
    ops_floor = p99_floor = 0.0
    for c in CELLS:
        out["cells"][c] = {}
        for o in ORDERS:
            rs = [r for r in data["rows"] if r["cell"] == c and r["order"] == o]
            if not rs:
                out["cells"][c][o] = None
                continue
            cell = {"per_bin": {}, "c_over_b": {}}
            for k in FIGURES[c]:
                per_bin = {
                    b: sft.spread([r["figures"][k] for r in rs if r["bin"] == b])
                    for b in "bc"
                }
                cell["per_bin"][k] = per_bin
                cell["c_over_b"][k] = statistics.median(
                    sft.paired(rs, lambda r, k=k: r["figures"][k])
                )
                widest = max(per_bin["b"]["spread"], per_bin["c"]["spread"])
                if k == "ops":
                    ops_floor = max(ops_floor, widest)
                if k == "read_p99":
                    p99_floor = max(p99_floor, widest)
            if c == "Y":
                cs = [r["spin"] for r in rs if r["bin"] == "c"]
                if any(x is None for x in cs):
                    raise ValueError(f"a timed C row in {o} has no spin counters")
                cell["spin_c"] = {
                    k: statistics.median(x[k] for x in cs) for k in sft.SPIN
                }
            out["cells"][c][o] = cell
    out["ops_floor"] = ops_floor
    out["p99_floor"] = p99_floor
    return out


def text(s):
    lines = [
        (
            f"failed runs {len(s['failed_runs'])}, ops floor {s['ops_floor']:.1%}, "
            f"read p99 floor {s['p99_floor']:.1%}"
        )
    ]
    for c, cell in s["cells"].items():
        for o, v in cell.items():
            if not v:
                continue
            parts = []
            for k, x in v["c_over_b"].items():
                pb = v["per_bin"][k]
                parts.append(
                    f"{k} B {pb['b']['median']:.4g} C {pb['c']['median']:.4g} C/B {x:.3f}"
                )
            line = f"{c} {o:>7}: " + "; ".join(parts)
            if "spin_c" in v:
                line += "; C spun " + ", ".join(
                    f"{k} {x:.3f}" for k, x in v["spin_c"].items()
                )
            lines.append(line)
    return "\n".join(lines)


def main(argv):
    as_text = "--text" in argv
    args = [a for a in argv if a != "--text"]
    if len(args) != 1:
        print(__doc__, file=sys.stderr)
        return 2
    s = summarise(load(args[0]))
    print(text(s) if as_text else json.dumps(s, indent=1, sort_keys=True))
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
