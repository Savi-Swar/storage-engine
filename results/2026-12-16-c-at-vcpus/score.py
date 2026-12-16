#!/usr/bin/env python3
"""Score YCSB C at threads = vCPUs against RocksDB (prediction.md: the
"gap mostly vanishes" rule and Q1-Q5) from runner/<job>/.

  python3 -I results/2026-12-16-c-at-vcpus/score.py > scored.json

Each job is checked against its files: the commit (offload.json and every
row), the CPU model and 4 vCPUs (machine.txt), cells C4 and C8, 40,000,000
operations, RocksDB's hardware CRC32C line, exit codes, and the committed
summary.json against one rebuilt from the rows.
"""

import json
import sys
from pathlib import Path

HERE = Path(__file__).resolve().parent
ROOT = HERE.parents[1]
sys.path.insert(0, str(ROOT / "scripts"))
import h2h_reads_table as hr  # noqa: E402

COMMIT = "2f222e3dff7e7bfa229b01604b89c822d527f7dd"
SIX = "Intel(R) Xeon(R) 6975P-C"
JOBS = {
    "49840427726": "INTEL(R) XEON(R) PLATINUM 8573C",
    "49840530263": SIX,
}
OPS = 40_000_000


def machine(job, key):
    for line in (job / "machine.txt").read_text().splitlines():
        if line.startswith(key):
            return line.split(":", 1)[1].strip()
    raise ValueError(f"{job}: no {key}")


def check_job(root, jid, cpu):
    job = Path(root) / jid
    if json.loads((job / "offload.json").read_text())["commit"] != COMMIT:
        raise ValueError(f"{jid}: offload ran another commit")
    if machine(job, "Model name:") != cpu:
        raise ValueError(f"{jid}: CPU {machine(job, 'Model name:')}, expected {cpu}")
    if machine(job, "CPU(s):") != "4":
        raise ValueError(f"{jid}: not 4 vCPUs")
    if (job / "cells.txt").read_text().split() != ["C4", "C8"]:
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


def gap_rule(s):
    """None when C8 has no read-p99 gap to lose; else whether it mostly vanishes."""
    if s["cells"]["C8"]["verdicts"]["read_p99"] != "this engine's read p99 higher":
        return None
    g4 = ratios(s, "C4", "read_p99")
    g8 = ratios(s, "C8", "read_p99")
    return all((a - 1) < 0.25 * (b - 1) for a, b in zip(g4, g8))


def score(root=HERE / "runner", jobs=JOBS):
    out = {"commit": COMMIT, "jobs": {}}
    for jid, cpu in jobs.items():
        data, s = check_job(root, jid, cpu)
        secs = sorted(r["figures"]["run_secs"] for r in data["rows"])
        out["jobs"][jid] = {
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
                for c in hr.THREAD_CELLS
            },
            "gap_mostly_vanishes": gap_rule(s),
            "run_secs": {"min": secs[0], "max": secs[-1], "under_30": sum(x < 30 for x in secs)},
        }
    out["predictions"], out["decision"] = predictions(out["jobs"])
    return out


def predictions(J):
    """Q1-Q5 and control's branch, from the per-job figures."""
    six = [j for j in J if J[j]["cpu"] == SIX]
    other = [j for j in J if J[j]["cpu"] != SIX]
    q = {}
    q["Q1"] = {
        j: J[j]["cells"]["C8"]["verdicts"] == {"rate": "RocksDB faster", "read_p99": "this engine's read p99 higher"}
        and all(r > 8 for r in J[j]["cells"]["C8"]["read_p99"])
        for j in six
    }
    q["Q2"] = {j: J[j]["gap_mostly_vanishes"] is True for j in six}
    q["Q3"] = {j: all(r < 3 for r in J[j]["cells"]["C4"]["read_p99"]) for j in six}
    q["Q4"] = {
        j: all(a < b for s6 in six for a, b in zip(J[j]["cells"]["C8"]["read_p99"], J[s6]["cells"]["C8"]["read_p99"]))
        and all(a <= b for a, b in zip(J[j]["cells"]["C4"]["read_p99"], J[j]["cells"]["C8"]["read_p99"]))
        for j in other
    }
    q["Q5"] = {j: True for j in J}  # check_job refuses any failed run
    decision = (
        "the gap mostly vanishes: an oversubscription effect, no candidate"
        if six and all(J[j]["gap_mostly_vanishes"] is True for j in six)
        else "the gap remains: step 2"
    )
    return q, decision


if __name__ == "__main__":
    print(json.dumps(score(), indent=1, sort_keys=True))
