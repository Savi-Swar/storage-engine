#!/usr/bin/env python3
"""Summarise one job of the spin-then-park handoff fill A/B
(results/fillbench/2026-12-16-spin-handoff/job.sh).

B is the engine before the change, C after it, both built on the same
runner. Rows are rows/r<round>-<first>-<b|c>-<cell>.json: cell R is
fillrandom, Rt fillrandom with the write path timed, S fillseq. <first>
is the binary that ran first in the round. runs.tsv has every exit code.

Per cell and per run order (b_first, c_first) and overall, this gives:
- each binary's writes/s (median, min, max);
- the median of the paired per-round ratios C / B;
- the flushes.

For Rt it also gives, per write, each measure below as the median
paired ratio C / B and as each binary's median in ns (group and
gap_share are ratios, not ns). They come straight from the engine's
counters:
- wall: load seconds over records;
- serial: time the writer lock is held for a group (wp_group_ns);
- gap: wall - serial, the time per write the lock is not doing a group;
- wal: encode and write call;
- mem: memtable inserts, wherever they run;
- cpu: the process's CPU time;
- group: records per group commit (a count, not ns);
- wake: the leader handing results to its followers after it releases
  the lock (wp_wake_ns; overlaps the next group, so not part of wall);
- lock_wait: a leader waiting for the writer lock (wp_lock_wait_ns);
- gap_share: gap / wall.

For Rt it also gives C's spin shares, the median over each order's
timed C runs (B has no such counters):
- follower: of the followers, the share whose result arrived while they
  spun (hs_follower_spun / (hs_follower_spun + hs_follower_parked));
- leader: of the leaders, the share that took the writer lock while
  spinning (hs_leader_spun / (hs_leader_spun + hs_leader_parked)).

The noise floor is the widest (max - min) / median of one binary's
writes/s in one untimed cell (R or S) and one order.

Usage: spin_fill_table.py [--text] <job dir>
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
MEASURES = (
    "wall",
    "serial",
    "gap",
    "wal",
    "mem",
    "cpu",
    "group",
    "wake",
    "lock_wait",
    "gap_share",
)
SPIN = {
    "follower": ("hs_follower_spun", "hs_follower_parked"),
    "leader": ("hs_leader_spun", "hs_leader_parked"),
}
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
        "wake": s["wp_wake_ns"] / n,
        "lock_wait": s["wp_lock_wait_ns"] / n,
        "gap_share": (wall - serial) / wall,
    }


def spin(r):
    """C's spin shares in one timed row; None for B, which has no such
    counters. A row that has them must have counted every group: each
    group has one leader, and its other writes are followers."""
    s = r["engine_stats"]
    if "hs_leader_spun" not in s:
        return None
    leaders = s["hs_leader_spun"] + s["hs_leader_parked"]
    followers = s["hs_follower_spun"] + s["hs_follower_parked"]
    if leaders != s["group_commits"] or leaders + followers != r["records"]:
        raise ValueError(
            f"{leaders} leaders and {followers} followers for "
            f"{s['group_commits']} groups of {r['records']} writes"
        )
    return {
        k: s[a] / (s[a] + s[b]) if s[a] + s[b] else 0.0 for k, (a, b) in SPIN.items()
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
                "spin": spin(r) if m[4] == "Rt" else None,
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
                cs = [r["spin"] for r in rs if r["bin"] == "c"]
                if any(x is None for x in cs):
                    raise ValueError(f"a timed C row in {scope} has no spin counters")
                cell["spin_c"] = {k: statistics.median(x[k] for x in cs) for k in SPIN}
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
