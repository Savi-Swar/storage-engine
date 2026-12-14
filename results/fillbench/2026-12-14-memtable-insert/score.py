#!/usr/bin/env python3
"""Score the memtable insert benchmark's jobs against prediction.md.

Reads each job's runner/<id>/summary.json (scripts/membench_table.py on its
rows) and writes scored.json: each job's CPU, its figures per run order,
and each prediction's verdict per order, then what the decision rule picks.
"""

import json
import re
from pathlib import Path

HERE = Path(__file__).resolve().parent
JOBS = ("49335524925", "49335556258", "49335589371")
ORDERS = ("seq_first", "alloc_first")
# F: what random keys add to a write in the fill, from the gap split
# (../2026-12-14-gap-split/scored.json), by the CPU it measured.
F_US = {"Intel(R) Xeon(R) 6975P-C": 2.43, "AMD EPYC 9V45 96-Core Processor": 1.90}


def cpu(run_id):
    text = (HERE / "runner" / run_id / "machine.txt").read_text()
    return re.search(r"^Model name:\s+(.+)$", text, re.MULTILINE).group(1).strip()


def log_says_passed(log):
    """Whether cargo's test output has a result line and every one is ok."""
    results = [line for line in log.splitlines() if line.startswith("test result:")]
    return bool(results) and all(
        line.startswith("test result: ok.") for line in results
    )


def job_passed(rc, tests_log):
    """Prediction 7's two halves: the job exited 0 and its tests passed."""
    return rc == 0 and log_says_passed(tests_log)


def figures(s, order):
    a, r = s["arms"][order], s["ratios"][order]
    return {
        "E_us": r["E_ns"] / 1000,
        "search_share": r["search_share"],
        "alloc_over_rand": r["alloc_over_rand"],
        "seq_insert_ns": a["seq"]["insert_ns"]["median"],
        "rand_insert_ns": a["rand"]["insert_ns"]["median"],
    }


def verdicts(f, f_us, noise_floor, passed):
    """Each prediction for one job and one order; None where not scored."""
    within = lambda v, lo, hi: v is not None and lo <= v <= hi
    return {
        "1": within(f["E_us"], 0.3, 2.5),
        "2": within(f["search_share"], 0.8, 1.6),
        "3": f["alloc_over_rand"] < 0.15,
        "4": f["seq_insert_ns"] < 300,
        "5": None if f_us is None else within(f["E_us"] / f_us, 0.2, 0.8),
        "6": noise_floor < 0.20,
        "7": passed,
    }


def decide(jobs):
    """The rule in prediction.md, over every job and order."""
    every = [o for j in jobs.values() for o in j["orders"].values()]
    search = all(
        o["search_share"] is not None and o["search_share"] >= 0.6 and o["E_us"] >= 0.3
        for o in every
    ) and all(
        o["E_us"] / j["F_us"] >= 0.2
        for j in jobs.values()
        if j["F_us"] is not None
        for o in j["orders"].values()
    )
    alloc = all(o["alloc_over_rand"] >= 0.3 for o in every)
    if search:
        return "key bytes inside the node"
    if alloc:
        return "fewer allocations per insert"
    return "no change"


def score():
    jobs = {}
    for run_id in JOBS:
        d = HERE / "runner" / run_id
        s = json.loads((d / "summary.json").read_text())
        rc = json.loads((d / "offload.json").read_text())["rc"]
        passed = job_passed(rc, (d / "bench-tests.txt").read_text())
        c = cpu(run_id)
        orders = {o: figures(s, o) for o in ORDERS}
        jobs[run_id] = {
            "cpu": c,
            "F_us": F_US.get(c),
            "rc": rc,
            "noise_floor": s["noise_floor"],
            "orders": orders,
            "verdicts": {
                o: verdicts(orders[o], F_US.get(c), s["noise_floor"], passed)
                for o in ORDERS
            },
        }
    return {"jobs": jobs, "decision": decide(jobs)}


def main():
    out = score()
    (HERE / "scored.json").write_text(json.dumps(out, indent=1, sort_keys=True) + "\n")
    print("decision:", out["decision"])
    for run_id, j in out["jobs"].items():
        print(run_id, j["cpu"], {o: v for o, v in j["verdicts"].items()})


if __name__ == "__main__":
    main()
