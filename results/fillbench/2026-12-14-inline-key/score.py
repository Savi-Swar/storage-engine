#!/usr/bin/env python3
"""Score the inline-key A/B jobs against prediction.md.

Reads each job's runner/<id>/summary.json (scripts/inline_ab_table.py on
its runs) and writes scored.json: each job's CPU, the figures each
prediction reads per run order, each prediction's verdict, and what the
merge rule in prediction.md says.
"""

import json
import re
from pathlib import Path

HERE = Path(__file__).resolve().parent
JOBS = ("49338869689", "49338901733", "49338933402")
ORDERS = ("b_first", "c_first")
CELLS = ("R", "N", "S")


def cpu(run_id):
    text = (HERE / "runner" / run_id / "machine.txt").read_text()
    return re.search(r"^Model name:\s+(.+)$", text, re.MULTILINE).group(1).strip()


def log_says_passed(log):
    """Whether cargo's test output has a result line and every one is ok."""
    results = [line for line in log.splitlines() if line.startswith("test result:")]
    return bool(results) and all(
        line.startswith("test result: ok.") for line in results
    )


def job_passed(rc, failed_runs, tests_log, miri_log):
    """Prediction 9's parts: the job exited 0, no run failed, and C's
    tests and Miri passed."""
    return (
        rc == 0
        and not failed_runs
        and log_says_passed(tests_log)
        and log_says_passed(miri_log)
    )


def figures(s, order):
    m, f = s["membench"][order], s["fill"][order]
    return {
        "rand_insert": m["rand"]["insert_ns"]["c_over_b"]["median"],
        "rand_seek": m["rand"]["seek_ns"]["c_over_b"]["median"],
        "seq_insert": m["seq"]["insert_ns"]["c_over_b"]["median"],
        **{f"fill_{c}": f[c]["c_over_b"]["median"] for c in CELLS},
        "same_flushes": all(
            f[c]["flushes"]["b"] == f[c]["flushes"]["c"]
            and len(f[c]["flushes"]["b"]) == 1
            for c in CELLS
        ),
        "write_amp_gap": max(
            abs(f[c]["write_amp"]["c"] / f[c]["write_amp"]["b"] - 1) for c in CELLS
        ),
    }


def verdicts(x, passed):
    within = lambda v, lo, hi: lo <= v <= hi
    return {
        "1": within(x["rand_insert"], 0.55, 0.90),
        "2": within(x["rand_seek"], 0.50, 0.90),
        "3": within(x["seq_insert"], 0.70, 1.05),
        "4": within(x["fill_R"], 1.02, 1.15),
        "5": within(x["fill_N"], 1.02, 1.15),
        "6": within(x["fill_S"], 0.97, 1.10),
        "7": x["same_flushes"],
        "8": x["write_amp_gap"] <= 0.02,
        "9": passed,
    }


def merges(jobs):
    """The merge rule: 9 holds on every job; in both orders on every job,
    fill R's gain is above 1.0 and larger than the job's noise floor, and
    fill S is not below 1.0 by more than it."""
    for j in jobs.values():
        if not all(v["9"] for v in j["verdicts"].values()):
            return False
        for o in j["orders"].values():
            if not (o["fill_R"] > 1.0 and o["fill_R"] - 1 > j["noise_floor"]):
                return False
            if 1 - o["fill_S"] > j["noise_floor"]:
                return False
    return True


def score():
    jobs = {}
    for run_id in JOBS:
        d = HERE / "runner" / run_id
        s = json.loads((d / "summary.json").read_text())
        rc = json.loads((d / "offload.json").read_text())["rc"]
        logs = d / "logs"
        passed = job_passed(
            rc,
            s["failed_runs"],
            (logs / "tests-c.txt").read_text(),
            (logs / "miri.txt").read_text(),
        )
        orders = {o: figures(s, o) for o in ORDERS}
        jobs[run_id] = {
            "cpu": cpu(run_id),
            "rc": rc,
            "noise_floor": s["noise_floor"],
            "orders": orders,
            "verdicts": {o: verdicts(orders[o], passed) for o in ORDERS},
        }
    return {"jobs": jobs, "merges": merges(jobs)}


def main():
    out = score()
    (HERE / "scored.json").write_text(json.dumps(out, indent=1, sort_keys=True) + "\n")
    print("merges:", out["merges"])
    for run_id, j in out["jobs"].items():
        print(run_id, j["cpu"], f"noise floor {j['noise_floor']:.3f}")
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
