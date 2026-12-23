#!/usr/bin/env python3
"""Score the amplification row's jobs (prediction.md in this directory).

usage: python3 -I score.py <scored dir> [--json <out file>] [--commit <sha>]

<scored dir> holds one folder per job attempt, each as job.sh left it:
job.txt ("<workload> <index>"), runs.tsv, and rows/<size>-<config>.json
with one JSON line per run. Folder names are free; the workload and index
come from job.txt, so a second attempt of a job is just another folder.

Rules applied, as prediction.md states them:
- ratio: one run of this engine over RocksDB's run at the same size in the
  same attempt, on run.after_settle.process_write_amplification (write) and
  run.after_settle.space_amplification (space);
- cell: (configuration, workload, size), 16 of them; its ratios are every
  ratio of every attempt;
- a cell passes on a figure when it has a ratio from each of the 6 job
  indexes and every one of its ratios is at most 1.20; a ratio above 1.20
  makes it "fail", a missing index without one makes it "incomplete";
- the row is met only when all 16 cells pass on both figures.
Checks (flagged, still counted), for each run of this engine after the
settle: process count over its own count in [0.995, 1.005]; bytes outside
the tree's levels under 60 MB (60,000,000 bytes).

Rows are refused (RowError) unless they are the run their file name and
job.txt say: engine, workload, operations, 1,000,000 records of 1,000 B,
8 client threads, seed = job index, this engine's compaction configuration,
RocksDB with statistics off, one JSON line. With --commit, an attempt whose
commit.txt is not that SHA is listed under "commit_mismatch" (reported; it
does not change the verdict).

Reported, not scored (under "reported"; the verdict code does not read it):
per run, load-phase write amplification; for this engine after the settle,
compactions, trivial moves, write stalls and stall time, and bytes by
output level (engine_stats.compaction_by_level, copied as the row has it);
for RocksDB after the settle, its own cfstats and dbstats tables
(compaction per level and write stalls, as text). Whether a miss at 1M
comes from compaction granularity is decided in the outcome from these;
this script does not decide it.
"""

import json
import sys
from pathlib import Path
from statistics import median

BAR = 1.20
INDEXES = set(range(1, 7))
WORKLOADS = ("a", "f")
SIZES = (10_000_000, 1_000_000)
LSM = {
    "lsm-1-rr": (1, "rr"),
    "lsm-1-min": (1, "min"),
    "lsm-4-rr": (4, "rr"),
    "lsm-4-min": (4, "min"),
}
CONFIGS = (*LSM, "rocksdb")
FIGURES = {
    "write": "process_write_amplification",
    "space": "space_amplification",
}
CHECK_PROC = (0.995, 1.005)
CHECK_OFFTREE = 60_000_000


class RowError(Exception):
    """A row that does not match the run its file name says it is."""


def read_row(path, wl, size, cfg, idx):
    lines = [l for l in path.read_text().splitlines() if l.strip()]
    if len(lines) != 1:
        raise RowError(f"{path}: {len(lines)} lines, want 1")
    r = json.loads(lines[0])
    want_engine = "rocksdb" if cfg == "rocksdb" else "lsm"
    got = (r.get("engine"), r.get("workload"), r.get("ops"), r.get("records"))
    if got != (want_engine, wl, size, 1_000_000):
        raise RowError(f"{path}: engine/workload/ops/records {got}")
    setup = (r.get("value_size"), r.get("threads"), r.get("seed"))
    if setup != (1000, 8, idx):
        raise RowError(f"{path}: value_size/threads/seed {setup}, want (1000, 8, {idx})")
    if cfg == "rocksdb" and r.get("rocksdb_stats") != "off":
        raise RowError(f"{path}: rocksdb_stats {r.get('rocksdb_stats')!r}")
    if cfg in LSM:
        threads, pick = LSM[cfg]
        if (r.get("compaction_threads"), r.get("compaction_pick")) != (threads, pick):
            raise RowError(
                f"{path}: compaction {r.get('compaction_threads')} {r.get('compaction_pick')}"
            )
    if "after_settle" not in r.get("run", {}):
        raise RowError(f"{path}: no run.after_settle")
    return r


def read_attempt(d):
    wl, idx = d.joinpath("job.txt").read_text().split()
    idx = int(idx)
    if wl not in WORKLOADS or idx not in INDEXES:
        raise RowError(f"{d}: job.txt says {wl} {idx}")
    positions = {}
    tsv = d / "runs.tsv"
    if tsv.exists():
        for line in tsv.read_text().splitlines()[1:]:
            f = line.split("\t")
            positions[(int(f[0]), f[1])] = int(f[2])
    rows = {}
    for size in SIZES:
        for cfg in CONFIGS:
            p = d / "rows" / f"{size}-{cfg}.json"
            if p.exists() and p.stat().st_size > 0:
                rows[(size, cfg)] = read_row(p, wl, size, cfg, idx)
    c = d / "commit.txt"
    commit = c.read_text().strip() if c.exists() else None
    return {
        "name": d.name,
        "workload": wl,
        "index": idx,
        "rows": rows,
        "positions": positions,
        "commit": commit,
    }


def offtree(r):
    s = r["run"]["after_settle"]
    return s["disk_bytes"] - sum(level[1] for level in s["engine_stats"]["levels"])


def checks(r):
    s = r["run"]["after_settle"]
    proc = s["process_bytes_written_total"] / s["bytes_written_total"]
    off = offtree(r)
    flags = []
    if not CHECK_PROC[0] <= proc <= CHECK_PROC[1]:
        flags.append(f"process/own {proc:.4f}")
    if off >= CHECK_OFFTREE:
        flags.append(f"off-tree {off:,} B")
    return {"process_over_own": proc, "offtree_bytes": off, "flags": flags}


def verdict(ratios):
    vals = [x["ratio"] for x in ratios]
    have = {x["index"] for x in ratios}
    if any(not v <= BAR for v in vals):  # a NaN ratio cannot pass
        status = "fail"
    elif have != INDEXES:
        status = "incomplete"
    else:
        status = "pass"
    return {
        "status": status,
        "n": len(vals),
        "missing_indexes": sorted(INDEXES - have),
        "median": median(vals) if vals else None,
        "min": min(vals) if vals else None,
        "max": max(vals) if vals else None,
        "above_bar": sum(not v <= BAR for v in vals),
    }


def reported(r):
    """Report-only figures of one run; the verdict never reads them."""
    es = r["run"]["after_settle"].get("engine_stats", {})
    out = {"load_write_amplification": r["load"]["write_amplification"]}
    if r["engine"] == "lsm":
        for k in ("compactions", "trivial_moves", "stalls", "stall_micros", "compaction_by_level"):
            out[k] = es.get(k)
    else:
        out["cfstats"] = es.get("cfstats")
        out["dbstats"] = es.get("dbstats")
    return out


def score(attempts, commit=None):
    cells = {
        (cfg, wl, size): {fig: [] for fig in FIGURES}
        for cfg in LSM
        for wl in WORKLOADS
        for size in SIZES
    }
    unpaired, flagged, end_of_run, per_run = [], [], [], []
    for a in attempts:
        for size in SIZES:
            for cfg in CONFIGS:
                if (size, cfg) in a["rows"]:
                    per_run.append(
                        {
                            "attempt": a["name"],
                            "workload": a["workload"],
                            "index": a["index"],
                            "size": size,
                            "config": cfg,
                            **reported(a["rows"][(size, cfg)]),
                        }
                    )
        for size in SIZES:
            rock = a["rows"].get((size, "rocksdb"))
            for cfg in LSM:
                mine = a["rows"].get((size, cfg))
                if mine is None:
                    continue
                c = checks(mine)
                if c["flags"]:
                    flagged.append(
                        {"attempt": a["name"], "size": size, "config": cfg, **c}
                    )
                if rock is None:
                    unpaired.append({"attempt": a["name"], "size": size, "config": cfg})
                    continue
                for fig, field in FIGURES.items():
                    cells[(cfg, a["workload"], size)][fig].append(
                        {
                            "attempt": a["name"],
                            "index": a["index"],
                            "ratio": mine["run"]["after_settle"][field]
                            / rock["run"]["after_settle"][field],
                            "rocksdb_position": a["positions"].get((size, "rocksdb")),
                        }
                    )
                end_of_run.append(
                    {
                        "attempt": a["name"],
                        "workload": a["workload"],
                        "size": size,
                        "config": cfg,
                        "write": mine["run"]["process_write_amplification"]
                        / rock["run"]["process_write_amplification"],
                        "space": mine["run"]["space_amplification"]
                        / rock["run"]["space_amplification"],
                    }
                )
    out_cells = []
    for (cfg, wl, size), figs in cells.items():
        out_cells.append(
            {
                "config": cfg,
                "workload": wl,
                "size": size,
                **{fig: {**verdict(r), "ratios": r} for fig, r in figs.items()},
            }
        )
    met = all(c[fig]["status"] == "pass" for c in out_cells for fig in FIGURES)
    by_figure_size = {
        f"{fig} {size}": all(
            c[fig]["status"] == "pass" for c in out_cells if c["size"] == size
        )
        for fig in FIGURES
        for size in SIZES
    }
    return {
        "row_met": met,
        "passes_by_figure_and_size": by_figure_size,
        "attempts": [
            {
                "name": a["name"],
                "workload": a["workload"],
                "index": a["index"],
                "runs": len(a["rows"]),
                "commit": a.get("commit"),
            }
            for a in attempts
        ],
        "commit_mismatch": [
            a["name"] for a in attempts if commit is not None and a.get("commit") != commit
        ],
        "cells": out_cells,
        "unpaired": unpaired,
        "flagged": flagged,
        "end_of_run": end_of_run,
        "reported": per_run,
    }


def table(s):
    lines = [
        "| config | wl | size | write: status, median (min to max), n | space: status, median (min to max), n |",
        "|---|---|---|---|---|",
    ]
    for c in s["cells"]:

        def f(v):
            if v["median"] is None:
                return f"{v['status']}, no ratios"
            return f"{v['status']}, {v['median']:.3f} ({v['min']:.3f} to {v['max']:.3f}), {v['n']}"

        lines.append(
            f"| {c['config']} | {c['workload']} | {c['size']:,} | {f(c['write'])} | {f(c['space'])} |"
        )
    lines.append("")
    lines.append(f"row met: {s['row_met']}")
    return "\n".join(lines)


def main(argv):
    if not argv or argv[0].startswith("-"):
        print(__doc__.splitlines()[2], file=sys.stderr)
        return 2
    root = Path(argv[0])
    attempts = [
        read_attempt(d)
        for d in sorted(root.iterdir())
        if d.is_dir() and (d / "job.txt").exists()
    ]
    s = score(attempts, argv[argv.index("--commit") + 1] if "--commit" in argv else None)
    if "--json" in argv:
        Path(argv[argv.index("--json") + 1]).write_text(json.dumps(s, indent=1) + "\n")
    print(table(s))
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
