"""Score the Dec 16 head-to-head against RocksDB (prediction.md) from the
six jobs' rows, and write scored.json next to this file.

Per job and cell: the median ratio this engine / RocksDB in each run
order (scripts/h2h_table.py), and a verdict by prediction.md's rule:
"this engine faster" when both orders are above 1 by more than the job's
noise floor, "RocksDB faster" when both are below 1 by more than it,
otherwise "no difference beyond the noise".

usage: python3 -I results/fillbench/2026-12-16-rocksdb-h2h/score.py
"""

import json
import sys
from pathlib import Path

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE.parents[2] / "scripts"))
import h2h_table as h

# Offload run id: the runner's CPU, from its machine.txt.
JOBS = {
    "49744197641": "AMD EPYC 7763 64-Core Processor",
    "49744235552": "Intel(R) Xeon(R) 6975P-C",
    "49745097471": "Intel(R) Xeon(R) 6975P-C",
    "49744216531": "Intel(R) Xeon(R) 6975P-C",
    "49744253992": "AMD EPYC 9V74 80-Core Processor",
    "49746643869": "AMD EPYC 9V74 80-Core Processor",
}
ORDERS = h.ORDERS

# prediction.md's ranges: (cell, figure, low, high).
RANGES = {
    "P1": ("S1", "rate", 1.6, 4.0),
    "P2": ("R1", "rate", 1.0, 3.0),
    "P3": ("S2", "rate", 1.2, 3.0),
    "P4": ("R2", "rate", 0.8, 2.2),
    "P6": ("A", "rate", 1.1, 2.4),
    "P7": ("B", "rate", 0.9, 1.6),
    "P8": (("A", "B"), "read_p99", 1.3, 10.0),
    "P9": (("S1", "R1", "S2", "R2"), "write_amp", 1.0, 1.7),
}


def cpu(job):
    text = (HERE / "runner" / job / "machine.txt").read_text()
    line = next(x for x in text.splitlines() if x.startswith("Model name:"))
    return " ".join(line.split(":", 1)[1].split())


def verdict(by_order, floor):
    v = [by_order[o] for o in ORDERS]
    if all(x > 1 + floor for x in v):
        return "this engine faster"
    if all(x < 1 - floor for x in v):
        return "RocksDB faster"
    return "no difference beyond the noise"


def score():
    jobs = {}
    for j in JOBS:
        s = h.summarise(h.load(HERE / "runner" / j))
        rc = json.loads((HERE / "runner" / j / "offload.json").read_text())["rc"]
        cells = {}
        for c, by in s["cells"].items():
            ratios = {
                k: {o: by[o]["l_over_o"][k] for o in ORDERS} for k in h.FIGURES[c]
            }
            cells[c] = {
                "l_over_o": ratios,
                "verdict": verdict(ratios["rate"], s["noise_floor"]),
                "rates": {
                    e: {o: by[o]["per_engine"]["rate"][e]["median"] for o in ORDERS}
                    for e in "ol"
                },
            }
        jobs[j] = {
            "cpu": cpu(j),
            "job_rc": rc,
            "failed_runs": s["failed_runs"],
            "noise_floor": s["noise_floor"],
            "cells": cells,
        }

    def figs(cell_set, k):
        cs = (cell_set,) if isinstance(cell_set, str) else cell_set
        return [
            v
            for j in jobs.values()
            for c in cs
            if c in j["cells"]
            for v in j["cells"][c]["l_over_o"][k].values()
        ]

    held = {}
    for n, (cs, k, lo, hi) in RANGES.items():
        v = figs(cs, k)
        held[n] = {"min": min(v), "max": max(v), "held": lo <= min(v) and max(v) <= hi}
    held["P10"] = {
        "max": max(j["noise_floor"] for j in jobs.values()),
        "held": all(j["noise_floor"] < 0.10 for j in jobs.values()),
    }
    by_cell = {}
    for c in h.CELLS:
        vs = {j: jobs[j]["cells"][c]["verdict"] for j in jobs if c in jobs[j]["cells"]}
        by_cell[c] = {
            "verdicts": vs,
            "agree": len(set(vs.values())) == 1,
            "min": min(figs(c, "rate")),
            "max": max(figs(c, "rate")),
        }
    return {"jobs": jobs, "predictions": held, "cells": by_cell}


def main():
    s = score()
    for j, cpu_name in JOBS.items():
        if s["jobs"][j]["cpu"] != cpu_name:
            raise ValueError(f"job {j} ran on {s['jobs'][j]['cpu']}, not {cpu_name}")
    (HERE / "scored.json").write_text(json.dumps(s, indent=1, sort_keys=True) + "\n")
    for n, p in s["predictions"].items():
        print(n, p)
    for c, v in s["cells"].items():
        print(c, f"{v['min']:.3f} to {v['max']:.3f}", v["verdicts"])
    return 0


if __name__ == "__main__":
    sys.exit(main())
