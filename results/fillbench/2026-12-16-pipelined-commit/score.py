#!/usr/bin/env python3
"""Score the pipelined-commit A/B and checks jobs against prediction.md.

Reads each A/B job's runner/<id>/summary.json (scripts/pipelined_fill_table.py
on its rows), its tests' logs, each checks job's steps.tsv and the
campaign summary, and writes scored.json: each job's CPU, the figures
each prediction reads per run order, the gates, the verdicts and the
merge rule.
"""

import json
import re
from pathlib import Path

HERE = Path(__file__).resolve().parent
CAMPAIGN = HERE.parents[1] / "evidence" / "campaigns" / "pipelined-1h-linear-skew"
COMMIT = "9051401e099e57f7d74b6a72b0bc1f0fd4b91ccb"
JOBS = ("49692223704", "49692243281", "49692262984")
CHECKS = {"miri": "49692282152", "loom-nc": "49692301464"}
ORDERS = ("b_first", "c_first")
# Prediction 1 to 8: (figure, low, high), all C / B.
RANGES = {
    "1": ("R", 1.15, 1.60),
    "2": ("serial", 0.30, 0.60),
    "3": ("gap", 1.00, 2.00),
    "4": ("wal", 0.85, 1.25),
    "5": ("mem", 0.90, 1.50),
    "6": ("cpu", 0.80, 1.15),
    "7": ("group", 0.55, 1.10),
    "8": ("S", 0.90, 1.40),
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


def steps(run_dir):
    """checks-job.sh's steps.tsv: step name to exit code."""
    lines = (run_dir / "steps.tsv").read_text().splitlines()[1:]
    return {name: int(rc) for name, rc, _ in (line.split("\t") for line in lines)}


def figures(s, order):
    c = s["cells"]
    out = {"R": c["R"][order]["c_over_b"], "S": c["S"][order]["c_over_b"]}
    out.update(c["Rt"][order]["measures_c_over_b"])
    return out


def verdicts(x, floor):
    v = {k: lo <= x[name] <= hi for k, (name, lo, hi) in RANGES.items()}
    v["9"] = floor < 0.08
    return v


def gates(jobs, checks, campaign):
    """G1 C's tests on every A/B runner; G2 Miri; G3 loom (and the stress
    test's negative control, run in the same job); G4 the campaign; G5
    every A/B run exited 0 with its rows verified."""
    return {
        "G1": all(j["tests_passed"] for j in jobs.values()),
        "G2": checks["miri"].get("miri") == 0,
        "G3": checks["loom-nc"].get("loom") == 0,
        "G3_stress_negative_control": checks["loom-nc"].get("stress-negative-control")
        == 0,
        "G4": campaign["linearizable"] and campaign["control_caught"],
        "G5": all(j["job_rc"] == 0 and not j["failed_runs"] for j in jobs.values()),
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


def campaign_result(c):
    """G4 from the campaign's summary.json: C's commit, linear-skew, an
    hour of load, every chunk linearizable and decided (no anomalous,
    failed, unknown or invalid chunk, no killed job), and the negative
    control caught."""
    clean = not any(
        c[k]
        for k in (
            "anomalous_chunks",
            "failed_chunks",
            "unknown_chunks",
            "invalid_chunks",
            "killed_jobs",
        )
    )
    return {
        "run_id": c["run_id"],
        "chunks": c["chunks"],
        "load_hours": c["load_hours"],
        "linearizable": c["commit"] == COMMIT
        and c["mode"] == "linear-skew"
        and c["load_hours"] >= 1.0
        and clean,
        "control_caught": bool(c["negative_control"]["caught"]),
    }


def score(campaign_summary):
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
    checks = {k: steps(HERE / "runner" / v) for k, v in CHECKS.items()}
    campaign = campaign_result(campaign_summary)
    g = gates(jobs, checks, campaign)
    return {
        "jobs": jobs,
        "checks": checks,
        "campaign": campaign,
        "gates": g,
        "merges": merges(jobs, g),
    }


def main():
    out = score(json.loads((CAMPAIGN / "summary.json").read_text()))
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
