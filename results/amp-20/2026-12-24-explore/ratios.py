#!/usr/bin/env python3
"""Tables for the Dec 24 amp-20 retry exploration (README.md here).

usage: python3 -I ratios.py [<this directory>]

Each job folder holds rows/r<rep>-<config>.json, one ycsb row per file.
A ratio is this engine's figure over RocksDB's in the same rep of the same
job, after the settle: run.after_settle.process_write_amplification and
run.after_settle.space_amplification, as the Dec 23 scorer reads them.
Round 1 ran reps 1 to 3 at 1,000,000 operations; rounds 2 and 3 ran rep 0
at 10,000,000 and reps 1 to 6 at 1,000,000.
"""

import json
import sys
from pathlib import Path

BAR = 1.20


def row(job, rep, cfg):
    p = job / "rows" / f"r{rep}-{cfg}.json"
    return json.loads(p.read_text()) if p.exists() else None


def figures(r):
    s = r["run"]["after_settle"]
    return s["process_write_amplification"], s["space_amplification"]


def cpu(job):
    for line in (job / "machine.txt").read_text().splitlines():
        if "Model name" in line:
            return line.split(":", 1)[1].strip()
    return "?"


def configs(job):
    return sorted(
        {p.name.split("-", 1)[1][: -len(".json")] for p in (job / "rows").iterdir()} - {"rocksdb"}
    )


def reps(job):
    return sorted({int(p.name.split("-", 1)[0][1:]) for p in (job / "rows").iterdir()})


def ratios(job, cfg, which):
    """({rep: write ratio}, {rep: space ratio}) for reps at `which` operations."""
    w, s = {}, {}
    for rep in reps(job):
        mine, rock = row(job, rep, cfg), row(job, rep, "rocksdb")
        if mine is None or rock is None or mine["ops"] != which:
            continue
        (mw, ms), (rw, rs) = figures(mine), figures(rock)
        w[rep], s[rep] = mw / rw, ms / rs
    return w, s


def l1_merges(r):
    """Level-1 picks of one traced run: (picks, merges, input GB, next-level GB
    read, merges made while some file could have moved down free)."""
    picks = [p for p in r["run"]["after_settle"]["engine_stats"].get("picks") or [] if p["level"] == 1]
    merges = [p for p in picks if not p["trivial"]]
    return (
        len(picks),
        len(merges),
        sum(p["input_bytes"] for p in merges) / 1e9,
        sum(p["parent_bytes"] for p in merges) / 1e9,
        sum(1 for p in merges if p["best_overlap_ratio"] == 0),
    )


def main(argv):
    root = Path(argv[0]) if argv else Path(__file__).resolve().parent
    jobs = sorted(d for d in root.iterdir() if (d / "rows").is_dir())
    print("| job | commit | CPU | config | write at 10M | space at 10M | write at 1M, each rep | above 1.20 | space at 1M, max |")
    print("|---|---|---|---|---|---|---|---|---|")
    totals = {}
    for job in jobs:
        commit = (job / "commit.txt").read_text().strip()[:7]
        for cfg in configs(job):
            w10, s10 = ratios(job, cfg, 10_000_000)
            w1, s1 = ratios(job, cfg, 1_000_000)
            key = (job.name.split("-")[0], cfg)
            t = totals.setdefault(key, {"n": 0, "above": 0, "max": 0.0, "w10": [], "smax": 0.0})
            t["n"] += len(w1)
            t["above"] += sum(v > BAR for v in w1.values())
            t["max"] = max([t["max"], *w1.values()])
            t["w10"] += list(w10.values())
            t["smax"] = max([t["smax"], *s1.values(), *s10.values()])
            print(
                f"| {job.name} | `{commit}` | {cpu(job)} | {cfg} | "
                f"{' '.join(f'{v:.3f}' for v in w10.values()) or '-'} | "
                f"{' '.join(f'{v:.3f}' for v in s10.values()) or '-'} | "
                f"{' '.join(f'{v:.3f}' for v in w1.values())} | "
                f"{sum(v > BAR for v in w1.values())} of {len(w1)} | {max(s1.values()):.3f} |"
            )
    print()
    print("| round | config | 1M write ratios above 1.20 | 1M write, max | 10M write, each job | space, max of all |")
    print("|---|---|---|---|---|---|")
    for (rnd, cfg), t in sorted(totals.items()):
        print(
            f"| {rnd} | {cfg} | {t['above']} of {t['n']} | {t['max']:.3f} | "
            f"{' '.join(f'{v:.3f}' for v in t['w10']) or '-'} | {t['smax']:.3f} |"
        )
    print()
    print("| job | CPU | config | write amp at 10M | RocksDB's | L1 picks | L1 merges | input GB | next-level GB read | merges with a free move open | stalls |")
    print("|---|---|---|---|---|---|---|---|---|---|---|")
    for job in jobs:
        rock = row(job, 0, "rocksdb")
        if rock is None:
            continue
        for cfg in configs(job):
            r = row(job, 0, cfg)
            if r is None or not r["run"]["after_settle"]["engine_stats"].get("picks"):
                continue
            n, m, gin, gpar, free = l1_merges(r)
            print(
                f"| {job.name} | {cpu(job)} | {cfg} | {figures(r)[0]:.2f} | {figures(rock)[0]:.2f} | "
                f"{n} | {m} | {gin:.2f} | {gpar:.2f} | {free} | "
                f"{r['run']['after_settle']['engine_stats'].get('stalls')} |"
            )
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
