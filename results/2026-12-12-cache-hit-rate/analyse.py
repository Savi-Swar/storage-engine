"""Summarise the hit-rate and syscall dispatches into summary.json and score
the prediction on the tail dispatch. Run: python3 -I analyse.py"""

import json
import pathlib
import re
import statistics

here = pathlib.Path(__file__).parent
H = "44d1daa558b657180e23b1bad4f597c894272b6a"
runs = []
for log in sorted(here.glob("runner-*/run-*.txt")):
    t = log.read_text()
    assert "\nCOMPLETE\n" in t, log
    assert f"commit base {H}" in t, f"{log}: not built at {H}"
    model = re.search(r"^Model name:\s*(.+)$", t, re.M)[1].strip()
    cls = re.search(r"^CLASS (\w+): base C read p99 ([\d.]+) us", t, re.M)
    hit = [dict(kv.split("=") for kv in m[1].split()) for m in re.finditer(r"^HIT (.+)$", t, re.M)]
    sc = {}
    for m in re.finditer(r"^SYSCALLS (.+)$", t, re.M):
        d = dict(kv.split("=") for kv in m[1].split())
        arm = d.pop("arm")
        sc[arm] = {k: float(v) for k, v in d.items()}
    assert len(hit) == 4 and set(sc) == {"base", "m", "clock"}, log
    runs.append({
        "run": log.stem.split("-")[1], "dir": log.parent.name, "model": model,
        "class": cls[1], "base_c_p99_round1_us": float(cls[2]),
        "hit": hit, "syscalls": sc,
    })


def med(r, wl, key):
    return statistics.median(float(h[key]) for h in r["hit"] if h["wl"] == wl)


tail = [r for r in runs if r["class"] == "tail"]
assert tail, "no tail dispatch"
r = tail[0]
s = r["syscalls"]
c_hit, e_hit = med(r, "c", "hit_rate"), med(r, "e", "hit_rate")
lpr, mpr = med(r, "c", "lookups_per_read"), med(r, "c", "misses_per_read")
cells = [
    ("C hit rate, main", "50% to 90%", c_hit, 0.5 <= c_hit <= 0.9),
    ("C lookups per read, main", "1.5 to 3", lpr, 1.5 <= lpr <= 3),
    ("E hit rate at least C's", ">= C", e_hit, e_hit >= c_hit),
    ("C sched_yield per kop, main", ">= 10", s["base"]["sched_yield_per_kop"], s["base"]["sched_yield_per_kop"] >= 10),
    ("C sched_yield per kop, m", "< 1", s["m"]["sched_yield_per_kop"], s["m"]["sched_yield_per_kop"] < 1),
    ("C futex per kop, m over main", ">= 2x", s["m"]["futex_per_kop"] / s["base"]["futex_per_kop"],
     s["m"]["futex_per_kop"] / s["base"]["futex_per_kop"] >= 2),
    ("C sched_yield per kop, clock over main", "0.2x to 1.0x",
     s["clock"]["sched_yield_per_kop"] / s["base"]["sched_yield_per_kop"],
     0.2 <= s["clock"]["sched_yield_per_kop"] / s["base"]["sched_yield_per_kop"] <= 1.0),
]
decision = {
    "c_misses_per_read": mpr,
    "clock_yield_over_main": s["clock"]["sched_yield_per_kop"] / s["base"]["sched_yield_per_kop"],
    "next_is_clock_vs_clock_stdmx": mpr >= 0.1 and s["clock"]["sched_yield_per_kop"] / s["base"]["sched_yield_per_kop"] >= 0.2,
    "reading_wrong_c_hardly_misses": mpr < 0.02,
}
out = {
    "commit": H, "scored_on": r["run"], "runs": runs,
    "cells": [{"measure": m, "predicted": p, "measured": round(v, 4), "held": h} for m, p, v, h in cells],
    "held": sum(h for *_, h in cells), "of": len(cells), "decision": decision,
}
(here / "summary.json").write_text(json.dumps(out, indent=1) + "\n")
for m, p, v, h in cells:
    print(f"{'held  ' if h else 'missed'} {m}: predicted {p}, measured {v:.4g}")
print(f"{out['held']} of {out['of']} held; decision {decision}")
for x in runs:
    print(x["run"], x["model"], x["class"], {a: (v["futex_per_kop"], v["sched_yield_per_kop"], v["p99_read"]) for a, v in x["syscalls"].items()})
