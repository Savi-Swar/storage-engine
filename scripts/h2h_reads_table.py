#!/usr/bin/env python3
"""Summarise one job of the read-heavy YCSB head-to-head against RocksDB
with RocksDB's hardware CRC32C
(results/2026-12-16-rocksdb-reads-hwcrc/job.sh).

Rows are rows/r<round>-<first>-<engine>-<cell>.json: engine o is RocksDB
with its statistics off, l this engine; <first> the engine that ran first
in the round; cells B, C and D are YCSB B, C and D, 1,000,000 records of
1000 B and 1,000,000 operations, each starting its run phase on an empty
L0. runs.tsv has every exit code. Rows are checked as scripts/h2h_table.py
checks its YCSB rows, except that a job folder with an ops.txt ran that many
operations per run instead of 1,000,000
(results/2026-12-16-rocksdb-reads-hwcrc-long/job.sh); each row's run phase
length in seconds is kept as run_secs. Cells C4 and C8 are YCSB C at 4
and 8 client threads (results/2026-12-16-c-at-vcpus/job.sh), and B4, B8,
D4 and D8 YCSB B and D likewise (results/2026-12-16-bd-at-vcpus/job.sh);
B, C and D run 8.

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

ROW = re.compile(r"^r(\d+)-([ol])-([ol])-(B|C|D|C4|C8|B4|B8|D4|D8)\.json$")
CELLS = ("B", "C", "D")
# YCSB C at 4 and 8 client threads; kept apart from CELLS, which the
# committed score scripts iterate over.
THREAD_CELLS = ("C4", "C8")
# YCSB B and D at 4 and 8 client threads, also kept apart.
BD_CELLS = ("B4", "B8", "D4", "D8")
ORDERS = h.ORDERS
FIGURES = ("rate", "read_p99")


def figures(cell, engine, r, ops):
    """The figures of one row, after checking it ran what it says (the YCSB
    checks of scripts/h2h_table.figures, with `ops` operations)."""
    want = "rocksdb" if engine == "o" else "lsm"
    threads = int(cell[1:]) if len(cell) > 1 else 8
    if r["engine"] != want or r["threads"] != threads:
        raise ValueError(f"a {cell} row ran {r['engine']} on {r['threads']} threads")
    if engine == "o" and r.get("rocksdb_stats") != "off":
        raise ValueError(f"a RocksDB {cell} row ran with statistics {r.get('rocksdb_stats')}")
    if (r["workload"], r["records"], r["ops"], r["value_size"]) != (cell[0].lower(), 1_000_000, ops, 1000):
        raise ValueError(f"a {cell} row ran {r['workload']} {r['records']} {r['ops']} {r['value_size']}")
    if r["settle_l0_empty"] is not True:
        raise ValueError(f"a {cell} row did not start its run phase with an empty L0")
    po = r["run"]["per_op"]
    done = sum(v["count"] for v in po.values())
    if done != ops:
        raise ValueError(f"a {cell} row did {done} of {ops} operations")
    return {"rate": r["run"]["ops_per_sec"], "read_p99": po["read"]["p99_us"], "run_secs": r["run"]["secs"]}


def load(job):
    job = Path(job)
    ops_file = job / "ops.txt"
    ops = int(ops_file.read_text()) if ops_file.exists() else 1_000_000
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


def verdict(by_order, floor, higher="this engine faster", lower="RocksDB faster"):
    v = [by_order[o] for o in ORDERS]
    if all(x > 1 + floor for x in v):
        return higher
    if all(x < 1 - floor for x in v):
        return lower
    return "no difference beyond the noise"


def summarise(data):
    out = {"failed_runs": data["failed"], "cells": {}}
    secs = [r["figures"]["run_secs"] for r in data["rows"]]
    if data.get("ops", 1_000_000) != 1_000_000:
        out["ops"] = data["ops"]
        out["run_secs"] = {"min": min(secs), "max": max(secs)}
    for c in CELLS + THREAD_CELLS + BD_CELLS:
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
