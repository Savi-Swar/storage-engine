#!/usr/bin/env python3
"""Score YCSB B and D at threads = vCPUs against RocksDB (prediction.md:
C's "gap mostly vanishes" rule and R1-R7) from runner/<job>/.

  python3 -I results/2026-12-16-bd-at-vcpus/score.py > scored.json

Each job is checked against its files: the commit (offload.json and every
row), the CPU model and 4 vCPUs (machine.txt), the workload's two cells,
40,000,000 operations, RocksDB's hardware CRC32C line, exit codes, and the
committed summary.json against one rebuilt from the rows.
"""

import json
import sys
from pathlib import Path

HERE = Path(__file__).resolve().parent
ROOT = HERE.parents[1]
sys.path.insert(0, str(ROOT / "scripts"))
import h2h_reads_table as hr  # noqa: E402

COMMIT = "ebe31791e54c701b906f39d7faa6f7a01f2f2775"
SIX = "Intel(R) Xeon(R) 6975P-C"
# job -> (workload, CPU model)
JOBS = {
    "49898032217": ("B", SIX),
    "49898126161": ("D", SIX),
    "49904278745": ("B", "AMD EPYC 9V45 96-Core Processor"),
    "49904370061": ("D", "AMD EPYC 9V74 80-Core Processor"),
}
OPS = 40_000_000
HIGHER = "this engine's read p99 higher"
NOISE = "no difference beyond the noise"


def machine(job, key):
    for line in (job / "machine.txt").read_text().splitlines():
        if line.startswith(key):
            return line.split(":", 1)[1].strip()
    raise ValueError(f"{job}: no {key}")


def check_job(root, jid, w, cpu):
    job = Path(root) / jid
    if json.loads((job / "offload.json").read_text())["commit"] != COMMIT:
        raise ValueError(f"{jid}: offload ran another commit")
    if machine(job, "Model name:") != cpu:
        raise ValueError(f"{jid}: CPU {machine(job, 'Model name:')}, expected {cpu}")
    if machine(job, "CPU(s):") != "4":
        raise ValueError(f"{jid}: not 4 vCPUs")
    if (job / "cells.txt").read_text().split() != [f"{w}4", f"{w}8"]:
        raise ValueError(f"{jid}: cells {(job / 'cells.txt').read_text()!r}")
    if int((job / "ops.txt").read_text()) != OPS:
        raise ValueError(f"{jid}: ops {(job / 'ops.txt').read_text()!r}")
    if "Fast CRC32 supported: Supported on x86" not in (job / "rocksdb" / "log-lines.txt").read_text():
        raise ValueError(f"{jid}: RocksDB without hardware CRC32C")
    data = hr.load(job)
    if data["failed"] or len(data["rows"]) != 24:
        raise ValueError(f"{jid}: {len(data['rows'])} rows, failed {data['failed']}")
    for p in (job / "rows").glob("*.json"):
        if json.loads(p.read_text())["commit"] != COMMIT:
            raise ValueError(f"{jid}: {p.name} ran another commit")
    s = hr.summarise(data)
    if json.loads(json.dumps(s)) != json.loads((job / "summary.json").read_text()):
        raise ValueError(f"{jid}: summary.json differs from the rows")
    return data, s


def ratios(s, cell, k):
    return [s["cells"][cell]["orders"][o]["l_over_o"][k] for o in hr.ORDERS]


def gap_rule(s, w):
    """None when W8 has no read-p99 gap to lose; else whether it mostly vanishes."""
    if s["cells"][f"{w}8"]["verdicts"]["read_p99"] != HIGHER:
        return None
    g4 = ratios(s, f"{w}4", "read_p99")
    g8 = ratios(s, f"{w}8", "read_p99")
    return all((a - 1) < 0.25 * (b - 1) for a, b in zip(g4, g8))


def score(root=HERE / "runner", jobs=JOBS):
    out = {"commit": COMMIT, "jobs": {}}
    for jid, (w, cpu) in jobs.items():
        data, s = check_job(root, jid, w, cpu)
        secs = sorted(r["figures"]["run_secs"] for r in data["rows"])
        out["jobs"][jid] = {
            "workload": w,
            "cpu": cpu,
            "cells": {
                c: {
                    "floors": s["cells"][c]["floors"],
                    "verdicts": s["cells"][c]["verdicts"],
                    "rate": ratios(s, c, "rate"),
                    "read_p99": ratios(s, c, "read_p99"),
                    "medians": {
                        o: {
                            e: {k: s["cells"][c]["orders"][o]["per_engine"][k][e]["median"] for k in hr.FIGURES}
                            for e in "ol"
                        }
                        for o in hr.ORDERS
                    },
                }
                for c in (f"{w}4", f"{w}8")
            },
            "gap_mostly_vanishes": gap_rule(s, w),
            "run_secs": {"min": secs[0], "max": secs[-1], "under_30": sum(x < 30 for x in secs)},
        }
    out["predictions"] = predictions(out["jobs"])
    return out


def predictions(J):
    """R1-R7 from the per-job figures."""

    def of(w, six=None):
        return [j for j in J if J[j]["workload"] == w and (six is None or (J[j]["cpu"] == SIX) == six)]

    def cell(j, n):
        return J[j]["cells"][f"{J[j]['workload']}{n}"]

    q = {}
    q["R1"] = {j: cell(j, 8)["verdicts"]["read_p99"] == HIGHER and all(r > 4 for r in cell(j, 8)["read_p99"]) for j in of("B", True)}
    q["R2"] = {j: J[j]["gap_mostly_vanishes"] is True for j in of("B") if J[j]["cpu"] == SIX or J[j]["gap_mostly_vanishes"] is not None}
    q["R3"] = {j: all(r < 1.5 for r in cell(j, 4)["read_p99"]) for j in of("B")}
    q["R4"] = {j: cell(j, 4)["verdicts"]["rate"] != "RocksDB faster" for j in of("B")}
    q["R5"] = {j: cell(j, 4)["verdicts"]["read_p99"] == NOISE for j in of("D")}
    q["R6"] = {j: cell(j, 4)["verdicts"]["rate"] != "RocksDB faster" for j in of("D")}
    q["R7"] = {j: True for j in J}  # check_job refuses any failed run
    return q


if __name__ == "__main__":
    print(json.dumps(score(), indent=1, sort_keys=True))
