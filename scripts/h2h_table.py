#!/usr/bin/env python3
"""Summarise one job of the Dec 16 head-to-head against RocksDB
(results/fillbench/2026-12-16-rocksdb-h2h/job.sh).

Engines: o RocksDB with its statistics off, l this engine. Rows are
rows/r<round>-<first>-<o|l>-<cell>.json, <first> the engine that ran first
in the round; runs.tsv has every exit code. Cells:
- S1, R1: fillseq and fillrandom, 8,000,000 records of 100 B;
- S2, R2: fillseq and fillrandom, 1,000,000 records of 1000 B;
- A, B: YCSB A and B, 1,000,000 records of 1000 B, 1,000,000 operations,
  run phase started on an empty L0.

Per cell and per run order (o_first, l_first) this gives each engine's
figures (median, min, max, spread) and the median of the paired
per-round ratios l / o, this engine over RocksDB:
- fills: writes/s, and write amplification by the operating system's
  per-process count (the same count for both engines);
- YCSB: ops/s and the read p99 of the run phase.

The job's noise floor (prediction.md) is the widest spread of one
engine's writes/s or ops/s within one order, over every cell the job ran.

usage: python3 -I scripts/h2h_table.py [--text] <dir>
"""

import csv
import json
import re
import statistics
import sys
from pathlib import Path

ROW = re.compile(r"^r(\d+)-([ol])-([ol])-(S1|R1|S2|R2|A|B)\.json$")
CELLS = ("S1", "R1", "S2", "R2", "A", "B")
ORDERS = ("o_first", "l_first")
FILLS = {
    "S1": ("fillseq", 8_000_000, 100),
    "R1": ("fillrandom", 8_000_000, 100),
    "S2": ("fillseq", 1_000_000, 1000),
    "R2": ("fillrandom", 1_000_000, 1000),
}
FIGURES = {
    **{c: ("rate", "write_amp") for c in FILLS},
    "A": ("rate", "read_p99"),
    "B": ("rate", "read_p99"),
}


def spread(values):
    """Median, min, max, and (max - min) / median."""
    m = statistics.median(values)
    return {
        "median": m,
        "min": min(values),
        "max": max(values),
        "spread": (max(values) - min(values)) / m,
    }


def figures(cell, engine, r):
    """The figures of one row, after checking it ran what it says."""
    want = "rocksdb" if engine == "o" else "lsm"
    if r["engine"] != want or r["threads"] != 8:
        raise ValueError(f"a {cell} row ran {r['engine']} on {r['threads']} threads")
    if engine == "o" and r.get("rocksdb_stats") != "off":
        raise ValueError(
            f"a RocksDB {cell} row ran with statistics {r.get('rocksdb_stats')}"
        )
    if cell in FILLS:
        wl, n, vs = FILLS[cell]
        if (r["workload"], r["records"], r["value_size"]) != (wl, n, vs):
            raise ValueError(
                f"a {cell} row ran {r['workload']} {r['records']} x {r['value_size']}"
            )
        if r["verified"]["rows"] != n:
            raise ValueError(f"a {cell} row verified {r['verified']['rows']} of {n}")
        return {
            "rate": r["load"]["writes_per_sec"],
            "write_amp": r["process_write_amplification"],
        }
    if (r["workload"], r["records"], r["ops"], r["value_size"]) != (
        cell.lower(),
        1_000_000,
        1_000_000,
        1000,
    ):
        raise ValueError(f"a {cell} row ran {r['workload']} {r['records']} {r['ops']}")
    if r["settle_l0_empty"] is not True:
        raise ValueError(f"a {cell} row did not start its run phase with an empty L0")
    po = r["run"]["per_op"]
    done = sum(v["count"] for v in po.values())
    if done != r["ops"]:
        raise ValueError(f"a {cell} row did {done} of {r['ops']} operations")
    return {"rate": r["run"]["ops_per_sec"], "read_p99": po["read"]["p99_us"]}


def load(job):
    job = Path(job)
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
                "figures": figures(m[4], m[3], json.loads(p.read_text())),
            }
        )
    return {"failed": failed, "rows": rows}


def paired(rows, k):
    """Per round, this engine's figure over RocksDB's, in round order."""
    by = {}
    for r in rows:
        by.setdefault(r["round"], {})[r["engine"]] = r["figures"][k]
    return [by[n]["l"] / by[n]["o"] for n in sorted(by) if {"o", "l"} <= set(by[n])]


def summarise(data):
    out = {"failed_runs": data["failed"], "cells": {}}
    floor = 0.0
    for c in CELLS:
        rs_c = [r for r in data["rows"] if r["cell"] == c]
        if not rs_c:
            continue
        out["cells"][c] = {}
        for o in ORDERS:
            rs = [r for r in rs_c if r["order"] == o]
            if not rs:
                out["cells"][c][o] = None
                continue
            cell = {"per_engine": {}, "l_over_o": {}, "l_over_o_rounds": {}}
            for k in FIGURES[c]:
                cell["per_engine"][k] = {
                    e: spread([r["figures"][k] for r in rs if r["engine"] == e])
                    for e in "ol"
                }
                ratios = paired(rs, k)
                cell["l_over_o_rounds"][k] = ratios
                cell["l_over_o"][k] = statistics.median(ratios)
                if k == "rate":
                    floor = max(
                        floor,
                        cell["per_engine"][k]["o"]["spread"],
                        cell["per_engine"][k]["l"]["spread"],
                    )
            out["cells"][c][o] = cell
    out["noise_floor"] = floor
    return out


def text(s):
    lines = [
        f"noise floor (widest spread of one engine's rate in one order): {100 * s['noise_floor']:.1f}%"
    ]
    for c, by in s["cells"].items():
        for o in ORDERS:
            cell = by.get(o)
            if cell is None:
                lines.append(f"{c} {o}: no rows")
                continue
            pe = cell["per_engine"]["rate"]
            figs = ", ".join(f"{k} l/o {v:.3f}" for k, v in cell["l_over_o"].items())
            lines.append(
                f"{c} {o}: RocksDB {pe['o']['median']:.0f}/s, this engine {pe['l']['median']:.0f}/s; {figs}"
            )
    if s["failed_runs"]:
        lines.append(f"failed runs: {', '.join(s['failed_runs'])}")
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
