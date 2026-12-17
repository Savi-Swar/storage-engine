#!/usr/bin/env python3
"""Summarise one job of YCSB A, E or F against RocksDB at 4 and 8 client
threads (results/2026-12-17-aef-at-vcpus/job.sh).

Rows are rows/r<round>-<first>-<engine>-<cell>.json as in
scripts/h2h_reads_table.py: engine o is RocksDB with its statistics off, l
this engine; <first> the engine that ran first in the round. Cells A4, A8,
E4, E8, F4 and F8 are YCSB A, E and F at 4 and 8 client threads, 1,000,000
records of 1000 B, each run phase starting on an empty L0. ops.txt has the
operation count of every run phase of the job (each workload has its own);
runs.tsv has every exit code. These cells are kept out of
h2h_reads_table.py, whose tuples and output the committed score scripts of
earlier runs depend on.

Figures, each from the row's run phase:
- every cell: rate (ops/s);
- A: read_p99 and update_p99;
- E: scan_p99 and insert_p99;
- F: read_p99 and rmw_p99 (one read-modify-write is timed as a whole: the
  read and the write that follows it).
A row without one of its workload's histograms is refused.

Per cell and per run order this gives each engine's figures (median, min,
max, spread) and the paired per-round ratios this engine / RocksDB with
their median. Each cell has its own noise floor per figure: the widest
spread of one engine within one order of that cell. A verdict needs both
orders beyond the floor (h2h_reads_table.verdict).

within_1_5x, per cell: RocksDB's ops/s is at most 1.5 times this engine's,
that is the median paired ratio this engine / RocksDB is at least 1 / 1.5,
in both orders. It is a bound on the ratio alone and does not use the floor.

usage: python3 -I scripts/h2h_aef_table.py [--text] <dir>
"""

import csv
import json
import re
import statistics
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))
import h2h_reads_table as hr
import h2h_table as h

AEF_CELLS = ("A4", "A8", "E4", "E8", "F4", "F8")
ROW = re.compile(r"^r(\d+)-([ol])-([ol])-(A4|A8|E4|E8|F4|F8)\.json$")
ORDERS = h.ORDERS
# A latency figure -> the run.per_op histogram it is the p99 of, and its
# name in a verdict.
P99S = {
    "read_p99": ("read", "read"),
    "update_p99": ("update", "update"),
    "insert_p99": ("insert", "insert"),
    "scan_p99": ("scan", "scan"),
    "rmw_p99": ("rmw", "read-modify-write"),
}
FIGURES = {
    "A": ("rate", "read_p99", "update_p99"),
    "E": ("rate", "scan_p99", "insert_p99"),
    "F": ("rate", "read_p99", "rmw_p99"),
}
WITHIN = 1.5
SHORT = 30.0


def figures(cell, engine, r, ops):
    """The figures of one row, after checking it ran what it says (the
    checks of scripts/h2h_reads_table.figures, with `ops` operations)."""
    want = "rocksdb" if engine == "o" else "lsm"
    threads = int(cell[1:])
    if r["engine"] != want or r["threads"] != threads:
        raise ValueError(f"a {cell} row ran {r['engine']} on {r['threads']} threads")
    if engine == "o" and r.get("rocksdb_stats") != "off":
        raise ValueError(
            f"a RocksDB {cell} row ran with statistics {r.get('rocksdb_stats')}"
        )
    if (r["workload"], r["records"], r["ops"], r["value_size"]) != (
        cell[0].lower(),
        1_000_000,
        ops,
        1000,
    ):
        raise ValueError(
            f"a {cell} row ran {r['workload']} {r['records']} {r['ops']} {r['value_size']}"
        )
    if r["settle_l0_empty"] is not True:
        raise ValueError(f"a {cell} row did not start its run phase with an empty L0")
    po = r["run"]["per_op"]
    done = sum(v["count"] for v in po.values())
    if done != ops:
        raise ValueError(f"a {cell} row did {done} of {ops} operations")
    out = {"rate": r["run"]["ops_per_sec"], "run_secs": r["run"]["secs"]}
    for k in FIGURES[cell[0]][1:]:
        hist = P99S[k][0]
        if hist not in po:
            raise ValueError(f"a {cell} row has no {hist} histogram")
        out[k] = po[hist]["p99_us"]
    return out


def load(job):
    job = Path(job)
    ops_file = job / "ops.txt"
    if not ops_file.exists():
        raise ValueError(f"{job} has no ops.txt")
    ops = int(ops_file.read_text())
    with open(job / "runs.tsv") as f:
        failed = [r["run"] for r in csv.DictReader(f, delimiter="\t") if r["rc"] != "0"]
    rows = []
    for p in sorted((job / "rows").glob("*.json")):
        m = ROW.match(p.name)
        if not m:
            raise ValueError(f"unexpected file {p.name}")
        rows.append(
            {
                "round": int(m[1]),
                "order": m[2] + "_first",
                "engine": m[3],
                "cell": m[4],
                "figures": figures(m[4], m[3], json.loads(p.read_text()), ops),
            }
        )
    return {"failed": failed, "rows": rows, "ops": ops}


def words(k):
    """The two verdicts of figure k that are not "no difference"."""
    if k == "rate":
        return {"higher": "this engine faster", "lower": "RocksDB faster"}
    name = P99S[k][1]
    return {
        "higher": f"this engine's {name} p99 higher",
        "lower": f"this engine's {name} p99 lower",
    }


def within(by_order):
    """Whether RocksDB's ops/s is at most WITHIN times this engine's in both
    orders; by_order is the rate ratio this engine / RocksDB per order."""
    return all(by_order[o] >= 1 / WITHIN for o in ORDERS)


def secs(rows):
    s = [r["figures"]["run_secs"] for r in rows]
    return {"min": min(s), "max": max(s), "under_30": sum(x < SHORT for x in s)}


def summarise(data):
    out = {"failed_runs": data["failed"], "ops": data["ops"], "cells": {}}
    if data["rows"]:
        out["run_secs"] = secs(data["rows"])
    for c in AEF_CELLS:
        rs_c = [r for r in data["rows"] if r["cell"] == c]
        if not rs_c:
            continue
        figs = FIGURES[c[0]]
        cell = {"orders": {}, "floors": {k: 0.0 for k in figs}, "run_secs": secs(rs_c)}
        for o in ORDERS:
            rs = [r for r in rs_c if r["order"] == o]
            v = {"per_engine": {}, "l_over_o": {}, "l_over_o_rounds": {}}
            for k in figs:
                v["per_engine"][k] = {
                    e: h.spread([r["figures"][k] for r in rs if r["engine"] == e])
                    for e in "ol"
                }
                ratios = h.paired(rs, k)
                v["l_over_o_rounds"][k] = ratios
                v["l_over_o"][k] = statistics.median(ratios)
                cell["floors"][k] = max(
                    cell["floors"][k],
                    *(x["spread"] for x in v["per_engine"][k].values()),
                )
            cell["orders"][o] = v
        by = {k: {o: cell["orders"][o]["l_over_o"][k] for o in ORDERS} for k in figs}
        cell["verdicts"] = {
            k: hr.verdict(by[k], cell["floors"][k], **words(k)) for k in figs
        }
        cell["within_1_5x"] = {
            "holds": within(by["rate"]),
            "rocksdb_over_this": {o: 1 / by["rate"][o] for o in ORDERS},
        }
        out["cells"][c] = cell
    return out


def text(s):
    lines = [
        f"failed runs {len(s['failed_runs'])}; {s['ops']:,} operations per run phase"
    ]
    if "run_secs" in s:
        t = s["run_secs"]
        lines[0] += (
            f"; run phases {t['min']:.1f} to {t['max']:.1f} s, {t['under_30']} under 30 s"
        )
    for c, cell in s["cells"].items():
        w = cell["within_1_5x"]
        x = " and ".join(f"{w['rocksdb_over_this'][o]:.2f}x" for o in ORDERS)
        lines.append(
            f"{c}: within 1.5x of RocksDB: {'yes' if w['holds'] else 'NO'} (RocksDB's ops/s {x} this engine's)"
        )
        figs = FIGURES[c[0]]
        for k in figs:
            label = "ops/s" if k == "rate" else f"{P99S[k][1]} p99"
            lines.append(
                f"  {label}: floor {cell['floors'][k]:.1%}; {cell['verdicts'][k]}"
            )
        for o in ORDERS:
            v = cell["orders"][o]
            parts = []
            for k in figs:
                label = "ops/s" if k == "rate" else f"{P99S[k][1]} p99"
                pe = v["per_engine"][k]
                parts.append(
                    f"{label} RocksDB {pe['o']['median']:.4g} this {pe['l']['median']:.4g} ratio {v['l_over_o'][k]:.3f}"
                )
            lines.append(f"  {o:>7}: " + "; ".join(parts))
    return "\n".join(lines)


def main(argv):
    as_text = "--text" in argv
    args = [a for a in argv if a != "--text"]
    if len(args) != 1:
        print(__doc__.strip().splitlines()[-1], file=sys.stderr)
        return 2
    s = summarise(load(args[0]))
    print(text(s) if as_text else json.dumps(s, indent=1, sort_keys=True))
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
