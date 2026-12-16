#!/usr/bin/env python3
"""Score the spin handoff's read and synced-write A/B against
prediction-reads.md.

Reads each job's runner-reads/<id>/summary.json (scripts/spin_reads_table.py
on its rows) and its test logs, and writes scored-reads.json: each job's
CPU, the figures each prediction reads per run order, the verdicts, and
the merge gate.
"""

import json
import re
from pathlib import Path

HERE = Path(__file__).resolve().parent
JOBS = ("49726705970", "49726721848", "49726737812")
ORDERS = ("b_first", "c_first")
# Prediction: (figure, low, high). Figures are C / B except follower_spun.
RANGES = {
    "R1": ("A_ops", 0.95, 1.20),
    "R2": ("A_read_p99", 0.85, 1.25),
    "R3": ("A_update_p99", 0.60, 1.10),
    "R4": ("B_ops", 0.97, 1.05),
    "R5": ("B_read_p99", 0.90, 1.15),
    "R6": ("Y_ops", 0.90, 1.10),
    "R7": ("Y_follower_spun", 0.00, 0.30),
    "R8": ("Y_cpu", 1.00, 1.60),
}


def cpu(run_dir):
    text = (run_dir / "machine.txt").read_text()
    return re.search(r"^Model name:\s+(.+)$", text, re.MULTILINE).group(1).strip()


def log_says_passed(log):
    results = [line for line in log.splitlines() if line.startswith("test result:")]
    return bool(results) and all(
        line.startswith("test result: ok.") for line in results
    )


def figures(s, order):
    c = s["cells"]
    out = {}
    for cell in ("A", "B", "Y"):
        for k, v in c[cell][order]["c_over_b"].items():
            out[f"{cell}_{k}"] = v
    out["Y_follower_spun"] = c["Y"][order]["spin_c"]["follower"]
    out["Y_leader_spun"] = c["Y"][order]["spin_c"]["leader"]
    return out


def verdicts(x, ops_floor, p99_floor):
    v = {k: lo <= x[name] <= hi for k, (name, lo, hi) in RANGES.items()}
    v["R9"] = ops_floor < 0.10
    v["R10"] = p99_floor < 0.25
    return v


def gate(job):
    """The merge gate on one job: every run exited 0 and C's tests
    passed; in both orders, A and B lose no ops/s and gain no read p99
    beyond the job's floors, and Y loses no writes/s beyond the ops/s
    floor. Returns the failing checks; empty means it holds."""
    fails = []
    if not job["tests_passed"]:
        fails.append("tests")
    if job["job_rc"] != 0 or job["failed_runs"]:
        fails.append("runs")
    for o, x in job["orders"].items():
        for cell in ("A", "B", "Y"):
            if x[f"{cell}_ops"] < 1 - job["ops_floor"]:
                fails.append(f"{o} {cell} ops")
        for cell in ("A", "B"):
            if x[f"{cell}_read_p99"] > 1 + job["p99_floor"]:
                fails.append(f"{o} {cell} read p99")
    return fails


def score():
    jobs = {}
    for run_id in JOBS:
        d = HERE / "runner-reads" / run_id
        s = json.loads((d / "summary.json").read_text())
        orders = {o: figures(s, o) for o in ORDERS}
        job = {
            "cpu": cpu(d),
            "job_rc": json.loads((d / "offload.json").read_text())["rc"],
            "failed_runs": s["failed_runs"],
            "tests_passed": all(
                log_says_passed((d / "logs" / f).read_text())
                for f in ("tests-c.txt", "tests-c-sync.txt")
            ),
            "ops_floor": s["ops_floor"],
            "p99_floor": s["p99_floor"],
            "orders": orders,
        }
        job["verdicts"] = {
            o: verdicts(orders[o], s["ops_floor"], s["p99_floor"]) for o in ORDERS
        }
        job["gate_fails"] = gate(job)
        jobs[run_id] = job
    return {"jobs": jobs, "gate_holds": all(not j["gate_fails"] for j in jobs.values())}


def main():
    out = score()
    (HERE / "scored-reads.json").write_text(
        json.dumps(out, indent=1, sort_keys=True) + "\n"
    )
    print("gate holds:", out["gate_holds"])
    for run_id, j in out["jobs"].items():
        print(
            run_id,
            j["cpu"],
            f"ops floor {j['ops_floor']:.4f} p99 floor {j['p99_floor']:.4f}",
            "fails",
            j["gate_fails"],
        )
        for o in ORDERS:
            print(" ", o, {k: round(v, 3) for k, v in j["orders"][o].items()})
            print(" ", o, j["verdicts"][o])


if __name__ == "__main__":
    main()
