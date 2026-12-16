#!/usr/bin/env python3
"""Score the spin-handoff A/B jobs against prediction.md.

Reads each A/B job's runner/<id>/summary.json (scripts/spin_fill_table.py
on its rows) and tests' logs, and the local checks recorded in
local-checks.json, and writes scored.json: each job's CPU, the figures
each prediction reads per run order, the gates, the verdicts and the
merge rule.
"""

import json
import re
from pathlib import Path

HERE = Path(__file__).resolve().parent
JOBS = ("49722489223", "49722505757", "49722521188")
ORDERS = ("b_first", "c_first")
# Prediction number: (figure, low, high). R, S and the measures are C / B;
# gap_share and the spin shares are C's own.
RANGES = {
    "1": ("R", 1.05, 1.30),
    "2": ("gap", 0.30, 0.80),
    "3": ("gap_share_c", 0.08, 0.22),
    "4": ("wake", 0.10, 0.50),
    "5": ("serial", 0.90, 1.20),
    "6": ("cpu", 1.10, 1.80),
    "7": ("group", 0.80, 1.25),
    "8": ("S", 1.05, 1.40),
    "9": ("follower_spun", 0.50, 1.00),
    "10": ("leader_spun", 0.70, 1.00),
}


def cpu(run_dir):
    text = (run_dir / "machine.txt").read_text()
    return re.search(r"^Model name:\s+(.+)$", text, re.MULTILINE).group(1).strip()


def log_says_passed(log):
    """Whether cargo's test output has a result line and every one is ok."""
    results = [line for line in log.splitlines() if line.startswith("test result:")]
    return bool(results) and all(
        line.startswith("test result: ok.") for line in results
    )


def figures(s, order):
    c = s["cells"]
    rt = c["Rt"][order]
    out = {"R": c["R"][order]["c_over_b"], "S": c["S"][order]["c_over_b"]}
    out.update(rt["measures_c_over_b"])
    out["gap_share_c"] = rt["measures"]["c"]["gap_share"]
    out["follower_spun"] = rt["spin_c"]["follower"]
    out["leader_spun"] = rt["spin_c"]["leader"]
    return out


def verdicts(x, floor):
    v = {k: lo <= x[name] <= hi for k, (name, lo, hi) in RANGES.items()}
    v["11"] = floor < 0.09
    return v


def gates(jobs, local):
    """G1 C's tests on every A/B runner; G2 the simulator's scenarios and
    negative controls (local); G3 the spin path's negative control
    (local, caught in at least 1 of 10 runs); G4 every A/B run exited 0
    with its rows verified."""
    return {
        "G1": all(j["tests_passed"] for j in jobs.values()),
        "G2": local["sim_scenarios_clean"] and local["sim_controls_caught"],
        "G3": local["spin_control_caught"] >= 1,
        "G4": all(j["job_rc"] == 0 and not j["failed_runs"] for j in jobs.values()),
    }


def merges(jobs, g):
    """The rule: every gate holds; in both orders on every job, R's C / B
    is above 1.0 and its gain larger than the job's fill noise floor, and
    S is not below 1.0 by more than it."""
    if not all(g.values()):
        return False
    for j in jobs.values():
        for o in j["orders"].values():
            if not (o["R"] > 1.0 and o["R"] - 1 > j["noise_floor"]):
                return False
            if 1 - o["S"] > j["noise_floor"]:
                return False
    return True


def score(local):
    jobs = {}
    for run_id in JOBS:
        d = HERE / "runner" / run_id
        s = json.loads((d / "summary.json").read_text())
        orders = {o: figures(s, o) for o in ORDERS}
        jobs[run_id] = {
            "cpu": cpu(d),
            "job_rc": json.loads((d / "offload.json").read_text())["rc"],
            "failed_runs": s["failed_runs"],
            "tests_passed": all(
                log_says_passed((d / "logs" / f).read_text())
                for f in ("tests-c.txt", "tests-c-crash.txt")
            ),
            "noise_floor": s["noise_floor"],
            "orders": orders,
            "verdicts": {o: verdicts(orders[o], s["noise_floor"]) for o in ORDERS},
        }
    g = gates(jobs, local)
    return {"jobs": jobs, "local": local, "gates": g, "merges": merges(jobs, g)}


def main():
    out = score(json.loads((HERE / "local-checks.json").read_text()))
    (HERE / "scored.json").write_text(json.dumps(out, indent=1, sort_keys=True) + "\n")
    print("gates:", out["gates"])
    print("merges:", out["merges"])
    for run_id, j in out["jobs"].items():
        print(run_id, j["cpu"], f"floor {j['noise_floor']:.4f}")
        for o in ORDERS:
            print(" ", o, {k: round(v, 3) for k, v in j["orders"][o].items()})
            print(" ", o, j["verdicts"][o])


if __name__ == "__main__":
    main()
