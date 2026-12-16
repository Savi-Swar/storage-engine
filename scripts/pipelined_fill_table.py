#!/usr/bin/env python3
"""Summarise one job of the pipelined-commit fill A/B
(results/fillbench/2026-12-16-pipelined-commit/job.sh).

B is the engine before the change, C after it, both built on the same
runner. Rows are rows/r<round>-<first>-<b|c>-<cell>.json: cell R is
fillrandom, Rt fillrandom with the write path timed, S fillseq. <first>
is the binary that ran first in the round. runs.tsv has every exit code.

Per cell and per run order (b_first, c_first) and overall, this gives:
- each binary's writes/s (median, min, max);
- the median of the paired per-round ratios C / B;
- the flushes.

For Rt it also gives, per write, each measure below as the median
paired ratio C / B and as each binary's median in ns. They come straight
from the engine's counters, not from write_path_split.py, because in C
the memtable inserts run outside the writer lock:
- wall: load seconds over records;
- serial: time the writer lock is held for a group (wp_group_ns);
- gap: wall - serial, the time per write the lock is not doing a group;
- wal: encode and write call;
- mem: memtable inserts, wherever they run;
- cpu: the process's CPU time;
- group: records per group commit (a count, not ns).

The noise floor is the widest (max - min) / median of one binary's
writes/s in one untimed cell (R or S) and one order.

Usage: pipelined_fill_table.py [--text] <job dir>
"""

import csv
import json
import re
import statistics
import sys
from pathlib import Path

ORDERS = ("b_first", "c_first")
CELLS = ("R", "Rt", "S")
FLOOR_CELLS = ("R", "S")
MEASURES = ("wall", "serial", "gap", "wal", "mem", "cpu", "group")
ROW = re.compile(r"^r(\d+)-([bc])-([bc])-(R|Rt|S)\.json$")


def spread(values):
    m = statistics.median(values)
    return {
        "median": m,
        "min": min(values),
        "max": max(values),
        "n": len(values),
        "spread": (max(values) - min(values)) / m,
    }


def measures(r):
    """Per-write measures of one timed row."""
    s = r["engine_stats"]
    n = r["records"]
    if s["wp_groups"] != s["group_commits"]:
        raise ValueError(f"{s['wp_groups']} timed groups of {s['group_commits']}")
    if s["wp_groups"] == 0:
        raise ValueError("the write path was not timed")
    wall = r["load"]["secs"] * 1e9 / n
    serial = s["wp_group_ns"] / n
    return {
        "wall": wall,
        "serial": serial,
        "gap": wall - serial,
        "wal": s["wp_wal_ns"] / n,
        "mem": s["wp_mem_ns"] / n,
        "cpu": r["load"]["cpu"]["process_secs"] * 1e9 / n,
        "group": n / s["group_commits"],
    }


def load(job):
    job = Path(job)
    with open(job / "runs.tsv") as f:
        failed = [r["run"] for r in csv.DictReader(f, delimiter="\t") if r["rc"] != "0"]
    rows = []
    for p in sorted((job / "rows").glob("*.json")):
        m = ROW.match(p.name)
        if not m:
            raise ValueError(f"unexpected file {p.name}")
        r = json.loads(p.read_text())
        if r["verified"]["rows"] != r["records"]:
            raise ValueError(
                f"{p.name} verified {r['verified']['rows']} of {r['records']}"
            )
        rows.append(
            {
                "round": int(m[1]),
                "order": m[2] + "_first",
                "bin": m[3],
                "cell": m[4],
                "writes_per_sec": r["load"]["writes_per_sec"],
                "flushes": r["engine_stats"]["flushes"],
                "measures": measures(r) if m[4] == "Rt" else None,
            }
        )
    return {"failed": failed, "rows": rows}


def paired(rows, value):
    by = {}
    for r in rows:
        by.setdefault(r["round"], {})[r["bin"]] = value(r)
    return [by[k]["c"] / by[k]["b"] for k in sorted(by) if {"b", "c"} <= set(by[k])]


def summarise(data):
    out = {"failed_runs": data["failed"], "cells": {}}
    widest = 0.0
    for c in CELLS:
        out["cells"][c] = {}
        for scope in ("all",) + ORDERS:
            rs = [
                r
                for r in data["rows"]
                if r["cell"] == c and scope in ("all", r["order"])
            ]
            if not rs:
                out["cells"][c][scope] = None
                continue
            per_bin = {
                b: spread([r["writes_per_sec"] for r in rs if r["bin"] == b])
                for b in "bc"
            }
            cell = {
                "writes_per_sec": per_bin,
                "c_over_b": statistics.median(
                    paired(rs, lambda r: r["writes_per_sec"])
                ),
                "flushes": {
                    b: sorted({r["flushes"] for r in rs if r["bin"] == b}) for b in "bc"
                },
            }
            if c == "Rt":
                cell["measures_c_over_b"] = {
                    k: statistics.median(paired(rs, lambda r, k=k: r["measures"][k]))
                    for k in MEASURES
                }
                cell["measures"] = {
                    b: {
                        k: statistics.median(
                            [r["measures"][k] for r in rs if r["bin"] == b]
                        )
                        for k in MEASURES
                    }
                    for b in "bc"
                }
            if scope != "all" and c in FLOOR_CELLS:
                widest = max(widest, per_bin["b"]["spread"], per_bin["c"]["spread"])
            out["cells"][c][scope] = cell
    out["noise_floor"] = widest
    return out


def text(s):
    lines = [
        f"failed runs {len(s['failed_runs'])}, fill noise floor {s['noise_floor']:.1%}"
    ]
    for c, cell in s["cells"].items():
        for scope, v in cell.items():
            if not v:
                continue
            w = v["writes_per_sec"]
            line = (
                f"{c:>2} {scope:>7}: B {w['b']['median'] / 1e3:.1f}k/s, C {w['c']['median'] / 1e3:.1f}k/s,"
                f" C/B {v['c_over_b']:.3f}, flushes {v['flushes']}"
            )
            if "measures_c_over_b" in v:
                line += "; C/B " + ", ".join(
                    f"{k} {x:.3f}" for k, x in v["measures_c_over_b"].items()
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
