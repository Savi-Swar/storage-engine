"""Split the fillrandom gap to RocksDB into the write path and compaction.

Reads the folder a run of results/fillbench/2026-12-14-gap-split/job.sh
leaves (runs.tsv and rows/<run>.json) and prints summary.json.

Cells: R fillrandom, N fillrandom with no compaction, S fillseq.
Engines: o RocksDB, l this engine. Each round runs every cell on both
engines, one right after the other; `first` is the engine that went first
in that round.

Per round, from that round's own pair of runs:

  T = o/l writes/s in R   the gap as measured
  W = o/l writes/s in N   the gap with compaction off: the write path's part
  C = T / W               the rest: what compaction costs this engine beyond
                          what it costs RocksDB
  K = o/l writes/s in S   the same write path on keys in order

so log T = log W + log C, and `write_path_share` is log W / log T on the
medians. Every ratio is given over all rounds and for each run order on
its own; a claim has to hold in both orders.

usage: python3 -I scripts/fillgap_table.py [--text] <dir>
"""

import json
import math
import re
import statistics
import sys
from pathlib import Path

CELLS = ("R", "N", "S")
ENGINES = ("o", "l")
ORDERS = ("o", "l")


def stall_secs(row):
    """Seconds writers were stalled, from the engine's own count; None if unknown."""
    s = row.get("engine_stats") or {}
    if "stall_micros" in s:
        return s["stall_micros"] / 1e6
    m = re.search(r"Cumulative stall: (\d+):(\d+):([\d.]+) H:M:S", s.get("dbstats") or "")
    if not m:
        return None
    return int(m[1]) * 3600 + int(m[2]) * 60 + float(m[3])


def figures(row):
    """The figures of one run that the tables use."""
    load = row["load"]
    n = row["records"]
    cpu = load.get("cpu") or {}
    per_write = lambda k: cpu[k] / n * 1e6 if k in cpu else None
    return {
        "writes_per_sec": load["writes_per_sec"],
        "load_secs": load["secs"],
        "client_cpu_us_per_write": per_write("client_secs"),
        "background_cpu_us_per_write": per_write("background_secs"),
        "cores_busy": cpu["process_secs"] / load["secs"] if "process_secs" in cpu else None,
        "write_amplification": row.get("process_write_amplification"),
        "stall_secs": stall_secs(row),
        "p50_us": load["latency"]["p50_us"],
        "p99_us": load["latency"]["p99_us"],
    }


def load_runs(d):
    """Every line of runs.tsv, with its row's figures if the run left one."""
    d = Path(d)
    lines = (d / "runs.tsv").read_text().splitlines()
    head = lines[0].split("\t")
    runs = []
    for line in lines[1:]:
        r = dict(zip(head, line.split("\t")))
        r["round"], r["rc"] = int(r["round"]), int(r["rc"])
        f = d / "rows" / f"{r['run']}.json"
        rows = [json.loads(x) for x in f.read_text().splitlines() if x.strip()] if f.exists() else []
        r["rows"] = len(rows)
        if r["rc"] == 0 and len(rows) == 1:
            row = rows[0]
            r["figures"] = figures(row)
            r["machine"] = row.get("machine")
            r["commit"] = row.get("commit")
            r["compaction"] = (row.get("settings") or {}).get("compaction")
            r["verified_rows"] = (row.get("verified") or {}).get("rows")
            r["records"] = row.get("records")
        runs.append(r)
    return runs


def spread(values):
    v = [x for x in values if x is not None]
    if not v:
        return None
    return {"median": statistics.median(v), "min": min(v), "max": max(v), "n": len(v)}


def problems(runs):
    """Why a run is not used, by run name."""
    out = {}
    for r in runs:
        if r["rc"] != 0:
            out[r["run"]] = f"exit code {r['rc']}"
        elif r["rows"] != 1:
            out[r["run"]] = f"{r['rows']} rows"
        elif r["verified_rows"] != r["records"]:
            out[r["run"]] = f"verified {r['verified_rows']} of {r['records']} rows"
        elif r["compaction"] != ("off" if r["cell"] == "N" else "on"):
            out[r["run"]] = f"cell {r['cell']} ran with compaction {r['compaction']}"
    return out


def summarise(runs):
    bad = problems(runs)
    good = [r for r in runs if r["run"] not in bad]
    by = {(r["round"], r["engine"], r["cell"]): r for r in good}
    rounds = sorted({r["round"] for r in runs})
    first = {r["round"]: r["first"] for r in runs}

    cells = {}
    for c in CELLS:
        cells[c] = {}
        for e in ENGINES:
            rs = [r for r in good if r["cell"] == c and r["engine"] == e]
            keys = rs[0]["figures"].keys() if rs else []
            cells[c][e] = {
                k: {
                    "all": spread(r["figures"][k] for r in rs),
                    **{f"{o}_first": spread(r["figures"][k] for r in rs if r["first"] == o) for o in ORDERS},
                }
                for k in keys
            }

    def ratio(rd, cell):
        o, l = by.get((rd, "o", cell)), by.get((rd, "l", cell))
        if not o or not l:
            return None
        return o["figures"]["writes_per_sec"] / l["figures"]["writes_per_sec"]

    per_round = []
    for rd in rounds:
        t, w, k = ratio(rd, "R"), ratio(rd, "N"), ratio(rd, "S")
        per_round.append(
            {"round": rd, "first": first[rd], "T": t, "W": w, "C": t / w if t and w else None, "K": k}
        )

    def share(t, w):
        # Only meaningful when there is a gap to split.
        if not t or not w or abs(math.log(t["median"])) < 0.02:
            return None
        return math.log(w["median"]) / math.log(t["median"])

    ratios = {}
    for scope in ("all",) + tuple(f"{o}_first" for o in ORDERS):
        rows = [p for p in per_round if scope == "all" or p["first"] == scope[0]]
        s = {x: spread(p[x] for p in rows) for x in ("T", "W", "C", "K")}
        s["write_path_share"] = share(s["T"], s["W"])
        ratios[scope] = s

    # Run-to-run noise: the widest (max - min) / median of writes/s among the
    # runs of one cell, engine and run order.
    floors = [
        (v["max"] - v["min"]) / v["median"]
        for c in CELLS
        for e in ENGINES
        for o in ORDERS
        for v in [cells[c][e].get("writes_per_sec", {}).get(f"{o}_first")]
        if v and v["n"] >= 2
    ]
    machines = sorted({json.dumps(r["machine"], sort_keys=True) for r in good if r.get("machine")})
    cpus = sorted({json.loads(m).get("cpu") for m in machines})
    return {
        "runs": len(runs),
        "used": len(good),
        "not_used": bad,
        "rounds": len(rounds),
        "commits": sorted({r["commit"] for r in good if r.get("commit")}),
        "cpu": cpus,
        "cells": cells,
        "per_round": per_round,
        "ratios": ratios,
        "noise_floor": {"widest_spread_of_one_cell_engine_order": max(floors) if floors else None},
    }


def text(s):
    f = lambda v, n=2: "n/a" if v is None else f"{v:.{n}f}"
    sp = lambda v, n=2: "n/a" if not v else f"{f(v['median'], n)} ({f(v['min'], n)} to {f(v['max'], n)})"
    out = [f"runs {s['runs']}, used {s['used']}, not used {s['not_used']}", f"cpu {s['cpu']}"]
    out.append("cell engine  writes/s k (o first | l first)   client us/write  background us/write  cores  write amp  stall s")
    for c in CELLS:
        for e in ENGINES:
            x = s["cells"][c][e]
            if not x:
                continue
            k = lambda v: None if not v else {a: b / 1000 if a != "n" else b for a, b in v.items()}
            w = x["writes_per_sec"]
            out.append(
                f"{c}    {e}       {sp(k(w['all']), 1)}  ({f(k(w['o_first'])['median'], 1) if w['o_first'] else 'n/a'} | "
                f"{f(k(w['l_first'])['median'], 1) if w['l_first'] else 'n/a'})   "
                f"{sp(x['client_cpu_us_per_write']['all'])}  {sp(x['background_cpu_us_per_write']['all'])}  "
                f"{sp(x['cores_busy']['all'])}  {sp(x['write_amplification']['all'])}  {sp(x['stall_secs']['all'], 3)}"
            )
    for scope, r in s["ratios"].items():
        out.append(
            f"{scope}: T {sp(r['T'], 3)}  W {sp(r['W'], 3)}  C {sp(r['C'], 3)}  K {sp(r['K'], 3)}  "
            f"write-path share {f(r['write_path_share'])}"
        )
    out.append(f"noise floor {f(s['noise_floor']['widest_spread_of_one_cell_engine_order'], 3)}")
    return "\n".join(out)


def main(argv):
    args = [a for a in argv[1:] if a != "--text"]
    if len(args) != 1:
        sys.exit(__doc__.strip().splitlines()[-1])
    s = summarise(load_runs(args[0]))
    print(text(s) if "--text" in argv else json.dumps(s, indent=1, sort_keys=True))


if __name__ == "__main__":
    main(sys.argv)
