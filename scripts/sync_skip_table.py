#!/usr/bin/env python3
"""Summarise one job of the sync-skip A/B
(results/fillbench/2026-12-16-sync-skip/job.sh).

Three engines, all built on the same runner from the same harness:
B is main (the spin handoff, followers spin for every write), C this
branch (synced followers do not spin), P the build before the spin
handoff. Rows are rows/r<round>-<perm>-<bin>-<cell>.json, where <perm>
is the order the round ran its engines in (e.g. "bcp"). Cell Y is a
synced fillrandom with the write path timed and runs all three; R
(fillrandom) and S (fillseq) are unsynced and run B and C only.
runs.tsv has every exit code.

For each pair, C against B (every cell) and C against P (Y), and each
run order of that pair (which of the two ran first in the round), this
gives each engine's figures (median, min, max, spread) and the median of
the paired per-round ratios:
- Y: writes/s, process CPU per write, and B's and C's spin shares;
- R and S: writes/s.

The job's noise floors (prediction.md): ops_floor is the widest spread
of one engine's writes/s over the runs of one order of one pair, over
every cell; cpu_floor the same of Y's CPU per write.
"""

import csv
import json
import re
import statistics
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))
import spin_fill_table as sft

ROW = re.compile(r"^r(\d+)-([bcp]{3})-([bcp])-(Y|R|S)\.json$")
CELLS = ("Y", "R", "S")
WORKLOAD = {"Y": "fillrandom", "R": "fillrandom", "S": "fillseq"}
PAIRS = {"Y": (("c", "b"), ("c", "p")), "R": (("c", "b"),), "S": (("c", "b"),)}
FIGURES = {"Y": ("ops", "cpu"), "R": ("ops",), "S": ("ops",)}


def figures(cell, r):
    """The figures of one row, after checking it ran what it says."""
    if r["workload"] != WORKLOAD[cell] or r["sync"] is not (cell == "Y"):
        raise ValueError(f"a {cell} row ran {r['workload']}, sync {r['sync']}")
    if r["verified"]["rows"] != r["records"]:
        raise ValueError(f"verified {r['verified']['rows']} of {r['records']}")
    fig = {"ops": r["load"]["writes_per_sec"]}
    if cell == "Y":
        fig["cpu"] = sft.measures(r)["cpu"]
        return fig, sft.spin(r)
    return fig, None


def load(job):
    job = Path(job)
    with open(job / "runs.tsv") as f:
        failed = [r["run"] for r in csv.DictReader(f, delimiter="\t") if r["rc"] != "0"]
    rows = []
    for p in sorted((job / "rows").glob("*.json")):
        m = ROW.match(p.name)
        if not m:
            raise ValueError(f"unexpected file {p.name}")
        if sorted(m[2]) != ["b", "c", "p"]:
            raise ValueError(f"{p.name}: {m[2]} is not an order of b, c and p")
        if m[4] != "Y" and m[3] == "p":
            raise ValueError(f"{p.name}: P runs only the synced cell")
        fig, spin = figures(m[4], json.loads(p.read_text()))
        rows.append(
            {
                "round": int(m[1]),
                "perm": m[2],
                "bin": m[3],
                "cell": m[4],
                "figures": fig,
                "spin": spin,
            }
        )
    return {"failed": failed, "rows": rows}


def first_of(perm, pair):
    """Which engine of the pair ran first in a round."""
    return min(pair, key=perm.index)


def ratios(rs, pair, k):
    """Per-round ratios pair[0] / pair[1] of figure k."""
    by = {}
    for r in rs:
        by.setdefault(r["round"], {})[r["bin"]] = r["figures"][k]
    a, b = pair
    return [by[n][a] / by[n][b] for n in sorted(by) if {a, b} <= set(by[n])]


def summarise(data):
    out = {"failed_runs": data["failed"], "cells": {}}
    ops_floor = cpu_floor = 0.0
    for c in CELLS:
        out["cells"][c] = {}
        for pair in PAIRS[c]:
            name = f"{pair[0]}_over_{pair[1]}"
            out["cells"][c][name] = {}
            for first in pair:
                o = f"{first}_first"
                rs = [
                    r
                    for r in data["rows"]
                    if r["cell"] == c
                    and r["bin"] in pair
                    and first_of(r["perm"], pair) == first
                ]
                if not rs:
                    out["cells"][c][name][o] = None
                    continue
                v = {"per_bin": {}, "ratio": {}}
                for k in FIGURES[c]:
                    per_bin = {
                        b: sft.spread([r["figures"][k] for r in rs if r["bin"] == b])
                        for b in pair
                    }
                    v["per_bin"][k] = per_bin
                    v["ratio"][k] = statistics.median(ratios(rs, pair, k))
                    widest = max(x["spread"] for x in per_bin.values())
                    if k == "ops":
                        ops_floor = max(ops_floor, widest)
                    if k == "cpu":
                        cpu_floor = max(cpu_floor, widest)
                if c == "Y":
                    v["spin"] = {}
                    for b in pair:
                        sp = [r["spin"] for r in rs if r["bin"] == b]
                        if b == "p":
                            if any(x is not None for x in sp):
                                raise ValueError("a P row has spin counters")
                            continue
                        if any(x is None for x in sp):
                            raise ValueError(f"a timed {b} row has no spin counters")
                        v["spin"][b] = {
                            k: statistics.median(x[k] for x in sp) for k in sft.SPIN
                        }
                out["cells"][c][name][o] = v
    out["ops_floor"] = ops_floor
    out["cpu_floor"] = cpu_floor
    return out


def text(s):
    lines = [
        (
            f"failed runs {len(s['failed_runs'])}, ops floor {s['ops_floor']:.1%}, "
            f"cpu floor {s['cpu_floor']:.1%}"
        )
    ]
    for c, pairs in s["cells"].items():
        for name, orders in pairs.items():
            for o, v in orders.items():
                if not v:
                    continue
                a, b = name.split("_over_")
                parts = [
                    f"{k} {b.upper()} {v['per_bin'][k][b]['median']:.4g} "
                    f"{a.upper()} {v['per_bin'][k][a]['median']:.4g} "
                    f"{a.upper()}/{b.upper()} {x:.3f}"
                    for k, x in v["ratio"].items()
                ]
                line = f"{c} {name} {o:>7}: " + "; ".join(parts)
                for bin_, sp in v.get("spin", {}).items():
                    line += f"; {bin_.upper()} spun " + ", ".join(
                        f"{k} {x:.3f}" for k, x in sp.items()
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
