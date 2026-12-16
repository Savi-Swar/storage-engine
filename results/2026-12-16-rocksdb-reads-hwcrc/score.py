"""Score the read-heavy YCSB head-to-head against RocksDB with its hardware
CRC32C (prediction.md in this directory) from its three runner jobs, and
write scored.json next to this file.

Per job and cell: this engine / RocksDB, the median of each run order's
paired rounds, the cell's own floors and verdicts
(scripts/h2h_reads_table.py), and P1 to P8 as the prediction states them.
For context only, each engine's median ops/s and read p99 over all six
rounds, and the same figures from the Dec 11 run
(../2026-12-11-read-path-runner/runner/summary.json), which differed in
more than RocksDB's build (prediction.md lists how).

usage: python3 -I results/2026-12-16-rocksdb-reads-hwcrc/score.py
"""

import json
import statistics
import sys
from pathlib import Path

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE.parents[1] / "scripts"))
import h2h_reads_table as hr

COMMIT = "f26c94f3a589fc2e563a1643fb9a25f0c472aeee"
# Offload run id: the runner's CPU as lscpu prints it (machine.txt).
JOBS = {
    "49791077835": "Intel(R) Xeon(R) 6975P-C",
    "49791112677": "Intel(R) Xeon(R) 6975P-C",
    "49791147300": "Intel(R) Xeon(R) 6975P-C",
}
# The prediction's ranges, inclusive.
RATE = {"B": (1.05, 1.40), "C": (0.70, 1.00), "D": (1.00, 1.35)}
P99 = {"B": (3, 7), "C": (6, 15), "D": (4, 10)}
FLOOR_UNDER = 0.15
DEC11 = HERE.parent / "2026-12-11-read-path-runner/runner/summary.json"


def inside(x, lo_hi):
    return lo_hi[0] <= x <= lo_hi[1]


def cpu(job):
    for line in (HERE / "runner" / job / "machine.txt").read_text().splitlines():
        if line.startswith("Model name:"):
            return line.split(":", 1)[1].strip()
    raise ValueError(f"{job}: no Model name in machine.txt")


def rows_commit(job):
    got = {json.loads(p.read_text())["commit"] for p in (HERE / "runner" / job / "rows").glob("*.json")}
    if got != {COMMIT}:
        raise ValueError(f"{job}: rows ran {sorted(got)}")
    return COMMIT


def hw_crc(job):
    t = (HERE / "runner" / job / "rocksdb/log-lines.txt").read_text()
    return "Fast CRC32 supported: Supported on x86" in t


def score_job(job):
    if cpu(job) != JOBS[job]:
        raise ValueError(f"{job} ran on {cpu(job)}, not {JOBS[job]}")
    rows_commit(job)
    s = hr.summarise(hr.load(HERE / "runner" / job))
    off = json.loads((HERE / "runner" / job / "offload.json").read_text())
    cells, p = {}, {}
    for c, cell in s["cells"].items():
        orders = {o: {k: v["l_over_o"][k] for k in ("rate", "read_p99")} for o, v in cell["orders"].items()}
        cells[c] = {"orders": orders, "floors": cell["floors"], "verdicts": cell["verdicts"]}
    rate = lambda c: [cells[c]["orders"][o]["rate"] for o in hr.ORDERS]
    p99 = lambda c: [cells[c]["orders"][o]["read_p99"] for o in hr.ORDERS]
    p["P1"] = all(inside(x, RATE["B"]) for x in rate("B"))
    p["P2"] = all(inside(x, RATE["C"]) and x < 1 for x in rate("C"))
    p["P3"] = all(inside(x, RATE["D"]) for x in rate("D"))
    p["P4"] = {c: all(inside(x, P99[c]) for x in p99(c)) for c in hr.CELLS}
    p["P5"] = all(cells[c]["verdicts"]["read_p99"] == "this engine's read p99 higher" for c in hr.CELLS)
    p["P7"] = all(cells[c]["floors"]["rate"] < FLOOR_UNDER for c in hr.CELLS)
    p["P8"] = hw_crc(job)
    return {
        "cpu": JOBS[job],
        "job_rc": off["rc"],
        "commit": off["commit"],
        "failed_runs": s["failed_runs"],
        "cells": cells,
        "predictions": p,
    }


def medians():
    """Each engine's median ops/s and read p99 per cell over every job's rows."""
    out = {}
    for c in hr.CELLS:
        out[c] = {}
        for e, name in (("o", "rocksdb"), ("l", "lsm")):
            rs = [r for j in JOBS for r in hr.load(HERE / "runner" / j)["rows"] if r["cell"] == c and r["engine"] == e]
            out[c][name] = {k: statistics.median(r["figures"][k] for r in rs) for k in ("rate", "read_p99")}
    return out


def dec11():
    w = json.loads(DEC11.read_text())["workloads"]
    return {
        c: {
            "lsm_over_rocksdb": {"rate": w[c.lower()]["throughput"]["all"], "read_p99": w[c.lower()]["read_p99"]["all"]},
            "rocksdb": {"rate": w[c.lower()]["rocksdb"]["ops_per_sec_median"], "read_p99": w[c.lower()]["rocksdb"]["read_p99_us_median"]},
            "lsm": {"rate": w[c.lower()]["lsm"]["ops_per_sec_median"], "read_p99": w[c.lower()]["lsm"]["read_p99_us_median"]},
        }
        for c in hr.CELLS
    }


def score():
    jobs = {j: score_job(j) for j in JOBS}
    verdicts_c = [jobs[j]["cells"]["C"]["verdicts"]["rate"] for j in jobs]
    return {
        "commit": COMMIT,
        "jobs": jobs,
        "P6": verdicts_c.count("RocksDB faster") >= 1 and "this engine faster" not in verdicts_c,
        "all_runs_passed": all(j["job_rc"] == 0 and not j["failed_runs"] for j in jobs.values()),
        "medians": medians(),
        "dec11": dec11(),
    }


if __name__ == "__main__":
    out = json.dumps(score(), indent=1, sort_keys=True)
    (HERE / "scored.json").write_text(out + "\n")
    print(out[:0] + "wrote scored.json")
