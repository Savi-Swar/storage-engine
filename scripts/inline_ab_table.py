#!/usr/bin/env python3
"""Summarise one A/B job of the inline-key change
(results/fillbench/2026-12-14-inline-key/job.sh).

B is the engine before the change, C after it, both built on the same
runner. The job writes, per round:
- mem/r<round>-<first>-<b|c>.jsonl: one membench round (src/bin/membench.rs);
- rows/r<round>-<first>-<b|c>-<cell>.json: one ycsb fill of this engine,
  cell R fillrandom, N fillrandom --no-compaction, S fillseq;
- runs.tsv: every run's exit code.
<first> is the binary that ran first in the round (b or c).

For each membench arm and fill cell, per run order (b_first, c_first) and
overall: each binary's median, min and max, and the median of the paired
per-round ratios C / B. Fills also give flushes and write amplification.
The noise floor is the widest (max - min) / median of one binary in one
cell or arm and one order.

Usage: inline_ab_table.py [--text] <job dir>
"""

import csv
import json
import re
import statistics
import sys
from pathlib import Path

ORDERS = ("b_first", "c_first")
ARMS = ("seq", "rand", "alloc")
CELLS = ("R", "N", "S")
MEM = re.compile(r"^r(\d+)-([bc])-([bc])\.jsonl$")
ROW = re.compile(r"^r(\d+)-([bc])-([bc])-([RNS])\.json$")


def spread(values):
    m = statistics.median(values)
    return {
        "median": m,
        "min": min(values),
        "max": max(values),
        "n": len(values),
        "spread": (max(values) - min(values)) / m,
    }


def load(job):
    job = Path(job)
    with open(job / "runs.tsv") as f:
        failed = [r["run"] for r in csv.DictReader(f, delimiter="\t") if r["rc"] != "0"]
    mem, fill = [], []
    for p in sorted((job / "mem").glob("*.jsonl")):
        m = MEM.match(p.name)
        if not m:
            raise ValueError(f"unexpected file {p.name}")
        rd, first, b = int(m[1]), m[2], m[3]
        for line in p.read_text().splitlines():
            if line.strip():
                r = json.loads(line)
                mem.append(
                    {
                        "round": rd,
                        "order": first + "_first",
                        "bin": b,
                        "arm": r["arm"],
                        "insert_ns": r["insert_ns"],
                        "seek_ns": r["seek_ns"],
                    }
                )
    for p in sorted((job / "rows").glob("*.json")):
        m = ROW.match(p.name)
        if not m:
            raise ValueError(f"unexpected file {p.name}")
        r = json.loads(p.read_text())
        if r["verified"]["rows"] != r["records"]:
            raise ValueError(
                f"{p.name} verified {r['verified']['rows']} of {r['records']}"
            )
        fill.append(
            {
                "round": int(m[1]),
                "order": m[2] + "_first",
                "bin": m[3],
                "cell": m[4],
                "writes_per_sec": r["load"]["writes_per_sec"],
                "flushes": r["engine_stats"]["flushes"],
                "write_amp": r["write_amplification"],
            }
        )
    return {"failed": failed, "mem": mem, "fill": fill}


def paired(rows, key, value):
    """C / B per round, for rows of one arm or cell."""
    by = {}
    for r in rows:
        by.setdefault(r["round"], {})[r["bin"]] = r[value]
    return [
        by[rd]["c"] / by[rd]["b"]
        for rd in sorted(by)
        if {"b", "c"} <= set(by[rd]) and by[rd]["b"]
    ]


def scope(rows, name):
    return rows if name == "all" else [r for r in rows if r["order"] == name]


def summarise(data):
    out = {"failed_runs": data["failed"], "membench": {}, "fill": {}}
    widest = 0.0
    for name in ("all",) + ORDERS:
        out["membench"][name] = {}
        for arm in ARMS:
            rs = [r for r in scope(data["mem"], name) if r["arm"] == arm]
            if not rs:
                out["membench"][name][arm] = None
                continue
            cell = {}
            for v in ("insert_ns", "seek_ns"):
                if any(r[v] is None for r in rs):
                    continue
                per_bin = {b: spread([r[v] for r in rs if r["bin"] == b]) for b in "bc"}
                ratios = paired(rs, "arm", v)
                cell[v] = {
                    "b": per_bin["b"],
                    "c": per_bin["c"],
                    "c_over_b": spread(ratios) if ratios else None,
                }
                if name != "all" and v == "insert_ns":
                    widest = max(widest, per_bin["b"]["spread"], per_bin["c"]["spread"])
            out["membench"][name][arm] = cell
        out["fill"][name] = {}
        for c in CELLS:
            rs = [r for r in scope(data["fill"], name) if r["cell"] == c]
            if not rs:
                out["fill"][name][c] = None
                continue
            per_bin = {
                b: spread([r["writes_per_sec"] for r in rs if r["bin"] == b])
                for b in "bc"
            }
            ratios = paired(rs, "cell", "writes_per_sec")
            out["fill"][name][c] = {
                "writes_per_sec": {"b": per_bin["b"], "c": per_bin["c"]},
                "c_over_b": spread(ratios) if ratios else None,
                "flushes": {
                    b: sorted({r["flushes"] for r in rs if r["bin"] == b}) for b in "bc"
                },
                "write_amp": {
                    b: statistics.median([r["write_amp"] for r in rs if r["bin"] == b])
                    for b in "bc"
                },
            }
            if name != "all":
                widest = max(widest, per_bin["b"]["spread"], per_bin["c"]["spread"])
    out["noise_floor"] = widest
    return out


def text(s):
    lines = [f"failed runs {len(s['failed_runs'])}, noise floor {s['noise_floor']:.1%}"]
    for name in ("all",) + ORDERS:
        for arm in ARMS:
            m = s["membench"][name][arm]
            if m and "insert_ns" in m and m["insert_ns"]["c_over_b"]:
                i = m["insert_ns"]
                lines.append(
                    f"{name:>8} membench {arm:>5}: insert B {i['b']['median']:.0f} ns, C {i['c']['median']:.0f} ns, C/B {i['c_over_b']['median']:.3f}"
                )
        for c in CELLS:
            f = s["fill"][name][c]
            if f and f["c_over_b"]:
                w = f["writes_per_sec"]
                lines.append(
                    f"{name:>8} fill {c}: B {w['b']['median'] / 1e3:.1f}k/s, C {w['c']['median'] / 1e3:.1f}k/s, C/B {f['c_over_b']['median']:.3f}, flushes {f['flushes']}"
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
