"""Score the read rerun with 40,000,000-operation run phases (prediction.md
in this directory) from its six runner jobs, one cell each, and write
scored.json next to this file.

Per job: this engine / RocksDB, the median of each run order's paired
rounds, the cell's own floors and verdicts (scripts/h2h_reads_table.py),
the run phases' lengths, and L1 to L8 as the addendum states them. L5
compares each cell with the short run's median ratio in that cell
(../2026-12-16-rocksdb-reads-hwcrc/scored.json).

usage: python3 -I results/2026-12-16-rocksdb-reads-hwcrc-long/score.py
"""

import json
import statistics
import sys
from pathlib import Path

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE.parents[1] / "scripts"))
import h2h_reads_table as hr

COMMIT = "724226725656be8d04bdbf2e9f33319b9d4c5478"
OPS = 40_000_000
SHORT = HERE.parent / "2026-12-16-rocksdb-reads-hwcrc/scored.json"
# Offload run id: (cell, the runner's CPU as lscpu prints it in machine.txt).
JOBS = {
    "49798925338": ("B", "Intel(R) Xeon(R) 6975P-C"),
    "49798962348": ("B", "INTEL(R) XEON(R) PLATINUM 8573C"),
    "49799001889": ("C", "Intel(R) Xeon(R) 6975P-C"),
    "49799040358": ("C", "Intel(R) Xeon(R) 6975P-C"),
    "49799077404": ("D", "AMD EPYC 9V74 80-Core Processor"),
    "49799114564": ("D", "AMD EPYC 9V45 96-Core Processor"),
}
RATE = {"B": (0.95, 1.35), "C": (0.75, 1.00), "D": (0.95, 1.35)}
P99 = {"B": (2, 8), "C": (6, 20), "D": (1.5, 8)}
NEAR_SHORT = 0.15
MIN_SECS = 30.0
FLOOR_UNDER = 0.15


def inside(x, lo_hi):
    return lo_hi[0] <= x <= lo_hi[1]


def short_medians():
    d = json.loads(SHORT.read_text())
    return {
        c: statistics.median(o["rate"] for j in d["jobs"].values() for o in j["cells"][c]["orders"].values())
        for c in hr.CELLS
    }


def machine_cpu(d):
    for line in (d / "machine.txt").read_text().splitlines():
        if line.startswith("Model name:"):
            return line.split(":", 1)[1].strip()
    raise ValueError(f"{d}: no Model name in machine.txt")


def check_job(d, cell, cpu):
    """Refuse a job folder that is not what JOBS says it is."""
    if machine_cpu(d) != cpu:
        raise ValueError(f"{d.name} ran on {machine_cpu(d)}, not {cpu}")
    if (d / "cells.txt").read_text().split() != [cell]:
        raise ValueError(f"{d.name} ran cells {(d / 'cells.txt').read_text().split()}, not {cell}")
    if int((d / "ops.txt").read_text()) != OPS:
        raise ValueError(f"{d.name} ran {(d / 'ops.txt').read_text().strip()} operations")
    commits = {json.loads(p.read_text())["commit"] for p in (d / "rows").glob("*.json")}
    if commits != {COMMIT}:
        raise ValueError(f"{d.name}: rows ran {sorted(commits)}")


def score_job(d, cell, cpu, short):
    check_job(d, cell, cpu)
    data = hr.load(d)
    s = hr.summarise(data)
    off = json.loads((d / "offload.json").read_text())
    c = s["cells"][cell]
    orders = {o: {k: v["l_over_o"][k] for k in ("rate", "read_p99")} for o, v in c["orders"].items()}
    rate = [orders[o]["rate"] for o in hr.ORDERS]
    p99 = [orders[o]["read_p99"] for o in hr.ORDERS]
    secs = sorted(r["figures"]["run_secs"] for r in data["rows"])
    hw = "Fast CRC32 supported: Supported on x86" in (d / "rocksdb/log-lines.txt").read_text()
    lo, hi = RATE[cell]
    return {
        "cell": cell,
        "cpu": cpu,
        "job_rc": off["rc"],
        "commit": off["commit"],
        "failed_runs": s["failed_runs"],
        "orders": orders,
        "floors": c["floors"],
        "verdicts": c["verdicts"],
        "run_secs": {"min": secs[0], "max": secs[-1], "under_30": len([x for x in secs if x < MIN_SECS])},
        "predictions": {
            "L1_L2_L3": all(lo <= x <= hi for x in rate) and (cell != "C" or c["verdicts"]["rate"] == "RocksDB faster"),
            "L4": all(inside(x, P99[cell]) for x in p99) and c["verdicts"]["read_p99"] == "this engine's read p99 higher",
            "L5": all(abs(x - short[cell]) <= NEAR_SHORT for x in rate),
            "L6": secs[0] >= MIN_SECS,
            "L7": c["floors"]["rate"] < FLOOR_UNDER,
            "L8": hw,
        },
    }


def score(root=HERE / "runner", jobs=JOBS):
    short = short_medians()
    out = {j: score_job(root / j, *jobs[j], short) for j in jobs}
    return {
        "commit": COMMIT,
        "ops": OPS,
        "short_medians": short,
        "jobs": out,
        "all_runs_passed": all(j["job_rc"] == 0 and not j["failed_runs"] and j["commit"] == COMMIT for j in out.values()),
    }


if __name__ == "__main__":
    (HERE / "scored.json").write_text(json.dumps(score(), indent=1, sort_keys=True) + "\n")
    print("wrote scored.json")
