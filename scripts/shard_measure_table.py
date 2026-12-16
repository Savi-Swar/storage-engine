#!/usr/bin/env python3
"""Summarise one job of the block-cache shard measurement
(results/2026-12-16-shard-e-measure/job.sh).

Rows are rows/r<round>-<first>-s<16|64>-<cell>.json, cell E8, E4 or C8;
runs.tsv has every exit code. Each row is checked to have run this
engine with cache-stats on, the arm's shard count, the cell's workload,
thread and operation counts, 1,000,000 records of 1000 B and an empty
L0 at the start of the run phase.

Per arm and run order: the median and spread of each figure. Per order:
the median of the paired per-round ratios s64 / s16. A figure's floor is
its widest spread, (max - min) / median, of one arm within one order.

Figures per run (run phase only):
  rate               ops/s
  p99_<op>           each operation's p99 in us (scan, insert for E; read for C)
  blocks_per_scan    block-cache lookups by scans / scans (E)
  scan_hit_rate      block-cache hits / lookups by scans (E)
  point_hit_rate     the same for point reads (C)
  evictions_per_op   block-cache evictions / operations
  contended_per_1k   block-cache lookups and inserts that found the shard
                     lock held, per 1,000 cache calls, all sources
  wait_ns_per_op     the waits after those, summed, per operation
  compaction_share   block-cache lookups by compaction / all lookups
  runq_ns_per_op     client threads' run-queue wait per operation
  runq_share         run-queue wait / (on-CPU + run-queue wait), clients
  shard_evict_spread (max - min) / mean of evictions across shards
"""

import csv
import json
import re
import statistics
import sys
from pathlib import Path

ROW = re.compile(r"^r(\d+)-(s16|s64)-s(16|64)-(E8|E4|C8)\.json$")
CELLS = {"E8": ("e", 8, 3_000_000), "E4": ("e", 4, 3_000_000), "C8": ("c", 8, 40_000_000)}
ORDERS = ("s16_first", "s64_first")
SOURCES = ("other", "point", "scan", "compaction")


def spread(values):
    m = statistics.median(values)
    return {"median": m, "min": min(values), "max": max(values), "spread": (max(values) - min(values)) / m if m else 0.0}


def figures(cell, shards, r):
    wl, threads, ops = CELLS[cell]
    if r["engine"] != "lsm" or r["cache_stats"] is not True:
        raise ValueError(f"a {cell} row ran {r['engine']}, cache_stats {r.get('cache_stats')}")
    if r["block_cache_shards"] != shards:
        raise ValueError(f"a s{shards} row ran {r['block_cache_shards']} shards")
    if (r["workload"], r["threads"], r["ops"], r["records"], r["value_size"]) != (wl, threads, ops, 1_000_000, 1000):
        raise ValueError(f"a {cell} row ran {r['workload']} {r['threads']} {r['ops']} {r['records']} {r['value_size']}")
    if r["settle_l0_empty"] is not True:
        raise ValueError(f"a {cell} row did not start its run phase with an empty L0")
    run = r["run"]
    po = run["per_op"]
    if sum(v["count"] for v in po.values()) != ops:
        raise ValueError(f"a {cell} row did not do {ops} operations")
    c = run["cache_stats"]["block"]
    if c["shards"] != shards:
        raise ValueError(f"a s{shards} row's cache had {c['shards']} shards")
    tot = lambda k, i: sum(s[k][i] for s in c["per_shard"])
    lookups = [tot("lookups", i) for i in range(4)]
    hits = [tot("hits", i) for i in range(4)]
    inserts = [tot("inserts", i) for i in range(4)]
    calls = sum(lookups) + sum(inserts)
    ev = [s["evictions"] for s in c["per_shard"]]
    f = {
        "rate": run["ops_per_sec"],
        "evictions_per_op": sum(ev) / ops,
        "contended_per_1k": 1000 * sum(c["contended"]) / calls if calls else 0.0,
        "wait_ns_per_op": sum(c["contended_wait_ns"]) / ops,
        "compaction_share": lookups[3] / sum(lookups) if sum(lookups) else 0.0,
        "shard_evict_spread": (max(ev) - min(ev)) / statistics.mean(ev) if statistics.mean(ev) else 0.0,
    }
    if wl == "e":
        scans = po["scan"]["count"]
        f.update(
            p99_scan=po["scan"]["p99_us"],
            p99_insert=po["insert"]["p99_us"],
            blocks_per_scan=lookups[2] / scans,
            scan_hit_rate=hits[2] / lookups[2],
        )
    else:
        f.update(p99_read=po["read"]["p99_us"], point_hit_rate=hits[1] / lookups[1])
    s = run.get("client_sched")
    if s:
        f["runq_ns_per_op"] = s["runqueue_wait_ns"] / ops
        f["runq_share"] = s["runqueue_wait_ns"] / (s["cpu_ns"] + s["runqueue_wait_ns"])
    return f


def load(job):
    job = Path(job)
    with open(job / "runs.tsv") as fh:
        failed = [r["run"] for r in csv.DictReader(fh, delimiter="\t") if r["rc"] != "0"]
    rows = []
    for p in sorted((job / "rows").glob("*.json")):
        m = ROW.match(p.name)
        if not m:
            raise ValueError(f"unexpected file {p.name}")
        rows.append({
            "round": int(m[1]),
            "order": m[2] + "_first",
            "arm": "s" + m[3],
            "cell": m[4],
            "figures": figures(m[4], int(m[3]), json.loads(p.read_text())),
        })
    cells = {r["cell"] for r in rows}
    if len(cells) > 1:
        raise ValueError(f"one job ran cells {sorted(cells)}")
    return {"failed": failed, "rows": rows}


def summarise(data):
    rows = data["rows"]
    out = {"failed_runs": data["failed"], "cell": rows[0]["cell"] if rows else None, "orders": {}, "floors": {}}
    keys = sorted(set.intersection(*(set(r["figures"]) for r in rows))) if rows else []
    for o in ORDERS:
        rs = [r for r in rows if r["order"] == o]
        if not rs:
            continue
        v = {"per_arm": {}, "s64_over_s16": {}, "s64_over_s16_rounds": {}}
        for k in keys:
            v["per_arm"][k] = {a: spread([r["figures"][k] for r in rs if r["arm"] == a]) for a in ("s16", "s64")}
            by = {}
            for r in rs:
                by.setdefault(r["round"], {})[r["arm"]] = r["figures"][k]
            ratios = [by[n]["s64"] / by[n]["s16"] for n in sorted(by) if {"s16", "s64"} <= set(by[n]) and by[n]["s16"]]
            v["s64_over_s16_rounds"][k] = ratios
            v["s64_over_s16"][k] = statistics.median(ratios) if ratios else None
            out["floors"][k] = max(out["floors"].get(k, 0.0), *(x["spread"] for x in v["per_arm"][k].values()))
        out["orders"][o] = v
    return out


def text(s):
    lines = [f"cell {s['cell']}, failed runs {len(s['failed_runs'])}"]
    for k in sorted(s["floors"]):
        parts = []
        for o, v in s["orders"].items():
            pa = v["per_arm"][k]
            r = v["s64_over_s16"][k]
            parts.append(f"{o}: s16 {pa['s16']['median']:.4g} s64 {pa['s64']['median']:.4g} ratio {r:.3f}" if r is not None else f"{o}: n/a")
        lines.append(f"  {k:<20} floor {s['floors'][k]:.1%}; " + "; ".join(parts))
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
