#!/usr/bin/env python3
"""Summarise one job of the write-path split
(results/fillbench/2026-12-15-write-path-split/job.sh).

Each timed fill row's engine_stats holds the write path's timers
(src/db.rs, `Db::time_write_path`). Per write, in ns, over the load:

- wall: the load's wall time / records;
- wal: the WAL write inside each group, of which wal_encode is encoding
  the records and wal_write the write call;
- mem: the memtable inserts inside each group;
- stall: time stalled for flushes or a deep L0 (inside the group);
- other: the rest of the time the writer lock was held (group - wal -
  mem - stall: the stall check, rotation, bookkeeping);
- gap: wall - group, the time the writer lock was not doing a group's
  work: hand-off from one leader to the next and clients not yet back;
- wake (overlaps the next group): the leader handing results to its
  followers after releasing the lock;
- lock_wait (overlaps): leaders waiting for the writer lock.

The serial parts wal + mem + stall + other + gap add up to wall. The
untimed arm's writes/s over the timed arm's, paired by round, is what
the timers cost.

Usage: write_path_split.py [--text] <job dir>
"""

import csv
import json
import re
import statistics
import sys
from pathlib import Path

ORDERS = ("t_first", "u_first")
CELLS = ("R", "N", "S")
PARTS = ("wal", "mem", "stall", "other", "gap")
ROW = re.compile(r"^r(\d+)-([tu])-([tu])-([RNS])\.json$")


def split(row):
    """Per-write figures (ns) of one timed row."""
    s, n = row["engine_stats"], row["records"]
    wall = row["load"]["secs"] * 1e9
    group = s["wp_group_ns"]
    stall = s["stall_micros"] * 1e3
    if s["wp_groups"] != s["group_commits"] or not s["wp_groups"]:
        raise ValueError(f"timed groups {s['wp_groups']} of {s['group_commits']}")
    out = {
        "wall": wall / n,
        "wal": s["wp_wal_ns"] / n,
        "wal_encode": s["wp_wal_encode_ns"] / n,
        "wal_write": (s["wp_wal_ns"] - s["wp_wal_encode_ns"]) / n,
        "mem": s["wp_mem_ns"] / n,
        "stall": stall / n,
        "other": (group - s["wp_wal_ns"] - s["wp_mem_ns"] - stall) / n,
        "gap": (wall - group) / n,
        "wake": s["wp_wake_ns"] / n,
        "lock_wait": s["wp_lock_wait_ns"] / n,
        "group_size": n / s["wp_groups"],
        "busy": group / wall,
    }
    return out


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
                "arm": m[3],
                "cell": m[4],
                "writes_per_sec": r["load"]["writes_per_sec"],
                "split": split(r) if m[3] == "t" else None,
            }
        )
    return {"failed": failed, "rows": rows}


def median_of(values):
    return statistics.median(values) if values else None


def summarise(data):
    out = {"failed_runs": data["failed"], "cells": {}}
    for c in CELLS:
        cell = {}
        for scope in ("all",) + ORDERS:
            rs = [
                r
                for r in data["rows"]
                if r["cell"] == c and scope in ("all", r["order"])
            ]
            timed = [r for r in rs if r["arm"] == "t"]
            if not timed:
                cell[scope] = None
                continue
            figures = {
                k: median_of([r["split"][k] for r in timed]) for k in timed[0]["split"]
            }
            by_round = {}
            for r in rs:
                by_round.setdefault(r["round"], {})[r["arm"]] = r["writes_per_sec"]
            cost = [v["u"] / v["t"] for v in by_round.values() if {"t", "u"} <= set(v)]
            cell[scope] = {
                "rounds": len(timed),
                "per_write_ns": figures,
                "biggest": max(PARTS, key=lambda k: figures[k]),
                "untimed_over_timed": median_of(cost),
            }
        out["cells"][c] = cell
    return out


def text(s):
    lines = [f"failed runs {len(s['failed_runs'])}"]
    for c, cell in s["cells"].items():
        for scope, v in cell.items():
            if not v:
                continue
            f = v["per_write_ns"]
            parts = ", ".join(f"{k} {f[k]:.0f}" for k in PARTS)
            cost = v["untimed_over_timed"]
            lines.append(
                f"{c} {scope:>7}: wall {f['wall']:.0f} ns = {parts}; (wal: encode {f['wal_encode']:.0f}, write {f['wal_write']:.0f}); wake {f['wake']:.0f}, "
                f"group {f['group_size']:.2f}, busy {f['busy']:.2f}; biggest {v['biggest']}; "
                f"untimed/timed {cost:.3f}"
                if cost
                else f"{c} {scope}: no pair"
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
