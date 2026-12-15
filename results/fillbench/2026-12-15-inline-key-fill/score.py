#!/usr/bin/env python3
"""Score the inline-key fill A/B jobs against prediction.md.

Reads each job's runner/<id>/summary.json (scripts/inline_fill_table.py
on its rows) and writes scored.json: each job's CPU, the figures each
prediction reads per run order, the verdicts and the merge rule.

Each job exited 1 because its last step, the summary, failed to import
(fixed after the runs; the summaries here are from the fixed script).
Prediction 7 is about C's tests, the runs' exit codes and the rows, so
it reads runs.tsv (through the summary) and the tests' log, not the
job's exit code, which is kept in scored.json as `job_rc`.
"""

import json
import re
from pathlib import Path

HERE = Path(__file__).resolve().parent
JOBS = ("49615513661", "49615537966", "49615567687")
ORDERS = ("b_first", "c_first")


def cpu(run_id):
    text = (HERE / "runner" / run_id / "machine.txt").read_text()
    return re.search(r"^Model name:\s+(.+)$", text, re.MULTILINE).group(1).strip()


def log_says_passed(log):
    """Whether cargo's test output has a result line and every one is ok."""
    results = [line for line in log.splitlines() if line.startswith("test result:")]
    return bool(results) and all(
        line.startswith("test result: ok.") for line in results
    )


def job_passed(failed_runs, tests_log):
    """Prediction 7: C's tests passed and no run failed (every row that
    exists verified its rows, or the summary would have refused it)."""
    return not failed_runs and log_says_passed(tests_log)


def figures(s, order):
    c = s["cells"]
    return {
        "R": c["R"][order]["c_over_b"],
        "mem": c["Rt"][order]["parts_c_over_b"]["mem"],
        "wal": c["Rt"][order]["parts_c_over_b"]["wal"],
        "S": c["S"][order]["c_over_b"],
        "same_flushes": all(
            c[k][order]["flushes"]["b"] == c[k][order]["flushes"]["c"]
            and len(c[k][order]["flushes"]["b"]) == 1
            for k in ("R", "Rt", "S")
        ),
    }


def verdicts(x, floor, passed):
    within = lambda v, lo, hi: lo <= v <= hi
    return {
        "1": within(x["R"], 1.04, 1.20),
        "2": within(x["mem"], 0.70, 0.95),
        "3": within(x["wal"], 0.90, 1.10),
        "4": within(x["S"], 1.00, 1.20),
        "5": x["same_flushes"],
        "6": floor < 0.08,
        "7": passed,
    }


def merges(jobs):
    """The rule: 7 holds; in both orders on every job, R's C / B is above
    1.0 and its gain larger than the job's fill noise floor, and S is not
    below 1.0 by more than it."""
    for j in jobs.values():
        if not all(v["7"] for v in j["verdicts"].values()):
            return False
        for o in j["orders"].values():
            if not (o["R"] > 1.0 and o["R"] - 1 > j["noise_floor"]):
                return False
            if 1 - o["S"] > j["noise_floor"]:
                return False
    return True


def score():
    jobs = {}
    for run_id in JOBS:
        d = HERE / "runner" / run_id
        s = json.loads((d / "summary.json").read_text())
        passed = job_passed(s["failed_runs"], (d / "logs" / "tests-c.txt").read_text())
        orders = {o: figures(s, o) for o in ORDERS}
        jobs[run_id] = {
            "cpu": cpu(run_id),
            "job_rc": json.loads((d / "offload.json").read_text())["rc"],
            "noise_floor": s["noise_floor"],
            "orders": orders,
            "verdicts": {
                o: verdicts(orders[o], s["noise_floor"], passed) for o in ORDERS
            },
        }
    return {"jobs": jobs, "merges": merges(jobs)}


def main():
    out = score()
    (HERE / "scored.json").write_text(json.dumps(out, indent=1, sort_keys=True) + "\n")
    print("merges:", out["merges"])
    for run_id, j in out["jobs"].items():
        print(run_id, j["cpu"], f"floor {j['noise_floor']:.4f}")
        for o in ORDERS:
            print(
                " ",
                o,
                {
                    k: round(v, 3) if isinstance(v, float) else v
                    for k, v in j["orders"][o].items()
                },
            )
            print(" ", o, j["verdicts"][o])


if __name__ == "__main__":
    main()
