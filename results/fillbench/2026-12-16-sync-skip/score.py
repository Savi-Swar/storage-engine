#!/usr/bin/env python3
"""Score the sync-skip A/B against prediction.md (Q1 to Q9 and the merge
rule), per job and per run order. Reads runner/<job>/ (rows, runs.tsv,
the job's log) and prints scored.json.

Usage: python3 -I results/fillbench/2026-12-16-sync-skip/score.py
"""

import json
import re
import sys
from pathlib import Path

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE.parents[2] / "scripts"))
import sync_skip_table as sst

COMMIT = "8b13253da4d66d4556bb082534cb53141b136c01"
JOBS = {
    "49787421897": "AMD EPYC 7763 64-Core Processor",
    "49787459011": "Intel(R) Xeon(R) 6975P-C",
    "49787494943": "Intel(R) Xeon(R) 6973P-C",
}
RANGES = {
    "Q1": (0.35, 0.55),
    "Q2": (1.10, 1.70),
    "Q3": (0.85, 1.05),
    "Q4": (0.95, 1.30),
    "Q5": (0.0, 0.001),
    "Q6": (0.30, 0.55),
    "Q7": (0.95, 1.05),
}


def inside(x, q):
    lo, hi = RANGES[q]
    return lo <= x <= hi


def cpu(job):
    m = re.search(r"^Model name:\s+(.+)$", (job / "machine.txt").read_text(), re.M)
    return m[1].strip()


def job_report(job):
    log = (job / "offload-log.txt").read_text()
    rc = int(re.search(r"^--- rc=(\d+)", log, re.M)[1])
    tests = re.search(r"^test result: ok\. (\d+) passed; 0 failed", log, re.M)
    rows = [json.loads(p.read_text()) for p in sorted((job / "rows").glob("*.json"))]
    if {r["commit"] for r in rows} != {COMMIT}:
        raise ValueError(f"{job.name}: a row is not from {COMMIT}")
    return rc, bool(tests) and int(tests[1]) >= 6


def score_job(job):
    s = sst.summarise(sst.load(job))
    rc, tests = job_report(job)
    y = s["cells"]["Y"]
    orders = {}
    for o in ("b_first", "c_first"):
        cb = y["c_over_b"][o]
        po = "c_first" if o == "c_first" else "p_first"
        cp = y["c_over_p"][po]
        r = s["cells"]["R"]["c_over_b"][o]["ratio"]["ops"]
        sq = s["cells"]["S"]["c_over_b"][o]["ratio"]["ops"]
        orders[o] = {
            "Y_cpu_c_over_b": cb["ratio"]["cpu"],
            "Y_cpu_c_over_p": cp["ratio"]["cpu"],
            "Y_ops_c_over_b": cb["ratio"]["ops"],
            "Y_ops_c_over_p": cp["ratio"]["ops"],
            "Y_follower_spun_c": cb["spin"]["c"]["follower"],
            "Y_leader_spun_c": cb["spin"]["c"]["leader"],
            "Y_leader_spun_b": cb["spin"]["b"]["leader"],
            "R_ops_c_over_b": r,
            "S_ops_c_over_b": sq,
        }
    verdicts = {}
    gate_fails = []
    for o, v in orders.items():
        verdicts[o] = {
            "Q1": inside(v["Y_cpu_c_over_b"], "Q1"),
            "Q2": inside(v["Y_cpu_c_over_p"], "Q2"),
            "Q3": inside(v["Y_ops_c_over_b"], "Q3"),
            "Q4": inside(v["Y_ops_c_over_p"], "Q4"),
            "Q5": inside(v["Y_follower_spun_c"], "Q5"),
            "Q6": inside(v["Y_leader_spun_c"], "Q6"),
            "Q7": inside(v["R_ops_c_over_b"], "Q7") and inside(v["S_ops_c_over_b"], "Q7"),
        }
        if v["Y_cpu_c_over_b"] > 1 - s["cpu_floor"]:
            gate_fails.append(f"{o}: Y CPU per write not lower beyond the floor")
        for k in ("Y_ops_c_over_b", "R_ops_c_over_b", "S_ops_c_over_b"):
            if v[k] < 1 - s["ops_floor"]:
                gate_fails.append(f"{o}: {k} below 1 - ops floor")
    if s["failed_runs"] or rc != 0:
        gate_fails.append("a run failed")
    if not tests:
        gate_fails.append("C's tests did not pass")
    return {
        "cpu": cpu(job),
        "job_rc": rc,
        "tests_passed": tests,
        "failed_runs": s["failed_runs"],
        "ops_floor": s["ops_floor"],
        "cpu_floor": s["cpu_floor"],
        "Q8": s["ops_floor"] < 0.20,
        "Q9": s["cpu_floor"] < 0.10,
        "orders": orders,
        "verdicts": verdicts,
        "gate_fails": gate_fails,
    }


def score():
    jobs = {}
    for job, want in JOBS.items():
        j = score_job(HERE / "runner" / job)
        if j["cpu"] != want:
            raise ValueError(f"{job} ran on {j['cpu']}, not {want}")
        jobs[job] = j
    return {"jobs": jobs, "gate_holds": not any(j["gate_fails"] for j in jobs.values())}


if __name__ == "__main__":
    print(json.dumps(score(), indent=1, sort_keys=True))
