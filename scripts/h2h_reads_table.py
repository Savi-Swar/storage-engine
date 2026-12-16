#!/usr/bin/env python3
"""Summarise one job of the read-heavy YCSB head-to-head against RocksDB
with RocksDB's hardware CRC32C
(results/2026-12-16-rocksdb-reads-hwcrc/job.sh).

Rows are rows/r<round>-<first>-<engine>-<cell>.json: engine o is RocksDB
with its statistics off, l this engine; <first> the engine that ran first
in the round; cells B, C and D are YCSB B, C and D, 1,000,000 records of
1000 B and 1,000,000 operations, each starting its run phase on an empty
L0. runs.tsv has every exit code. Rows are checked as scripts/h2h_table.py
checks its YCSB rows.

Per cell and per run order this gives each engine's ops/s and read p99
(median, min, max, spread) and the median of the paired per-round ratios
this engine / RocksDB. Each cell has its own noise floors (the protocol
note in results/fillbench/2026-12-16-sync-skip/outcome.md): rate_floor is
the widest spread of one engine's ops/s within one order of that cell,
p99_floor the same of its read p99. A verdict needs both orders beyond
the cell's floor.
"""

import csv
import json
import re
import statistics
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))
import h2h_table as h

ROW = re.compile(r"^r(\d+)-([ol])-([ol])-(B|C|D)\.json$")
CELLS = ("B", "C", "D")
ORDERS = h.ORDERS
FIGURES = ("rate", "read_p99")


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
                "figures": h.figures(m[4], m[3], json.loads(p.read_text())),
            }
        )
    return {"failed": failed, "rows": rows}


def verdict(by_order, floor, higher="this engine faster", lower="RocksDB faster"):
    v = [by_order[o] for o in ORDERS]
    if all(x > 1 + floor for x in v):
        return higher
    if all(x < 1 - floor for x in v):
        return lower
    return "no difference beyond the noise"


def summarise(data):
    out = {"failed_runs": data["failed"], "cells": {}}
    for c in CELLS:
        rs_c = [r for r in data["rows"] if r["cell"] == c]
        if not rs_c:
            continue
        cell = {"orders": {}, "floors": {k: 0.0 for k in FIGURES}}
        for o in ORDERS:
            rs = [r for r in rs_c if r["order"] == o]
            v = {"per_engine": {}, "l_over_o": {}, "l_over_o_rounds": {}}
            for k in FIGURES:
                v["per_engine"][k] = {
                    e: h.spread([r["figures"][k] for r in rs if r["engine"] == e])
                    for e in "ol"
                }
                ratios = h.paired(rs, k)
                v["l_over_o_rounds"][k] = ratios
                v["l_over_o"][k] = statistics.median(ratios)
                cell["floors"][k] = max(
                    cell["floors"][k], *(x["spread"] for x in v["per_engine"][k].values())
                )
            cell["orders"][o] = v
        by = lambda k: {o: cell["orders"][o]["l_over_o"][k] for o in ORDERS}
        cell["verdicts"] = {
            "rate": verdict(by("rate"), cell["floors"]["rate"]),
            "read_p99": verdict(
                by("read_p99"),
                cell["floors"]["read_p99"],
                higher="this engine's read p99 higher",
                lower="this engine's read p99 lower",
            ),
        }
        out["cells"][c] = cell
    return out


def text(s):
    lines = [f"failed runs {len(s['failed_runs'])}"]
    for c, cell in s["cells"].items():
        f = cell["floors"]
        lines.append(
            f"{c}: floors rate {f['rate']:.1%}, read p99 {f['read_p99']:.1%}; "
            f"{cell['verdicts']['rate']}; {cell['verdicts']['read_p99']}"
        )
        for o, v in cell["orders"].items():
            pe = v["per_engine"]
            lines.append(
                f"  {o:>7}: ops/s RocksDB {pe['rate']['o']['median']:.4g} this "
                f"{pe['rate']['l']['median']:.4g} ratio {v['l_over_o']['rate']:.3f}; "
                f"read p99 RocksDB {pe['read_p99']['o']['median']:.4g} this "
                f"{pe['read_p99']['l']['median']:.4g} ratio {v['l_over_o']['read_p99']:.3f}"
            )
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
