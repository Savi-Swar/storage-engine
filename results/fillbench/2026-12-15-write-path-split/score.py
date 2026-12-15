#!/usr/bin/env python3
"""Read the write-path split's jobs by plan.md and write scored.json.

plan.md step 1 drops a job whose timers cost more than 5% (untimed /
timed above 1.05 in either order). It does not say in which cell; both
readings are scored: "R" (the cell step 2 reads) and "any" (any cell).
Step 2 picks the part that is largest in cell R in both orders on every
job used.
"""

import json
import re
from pathlib import Path

HERE = Path(__file__).resolve().parent
JOBS = ("49611744038", "49611771524", "49611798285")
ORDERS = ("t_first", "u_first")
CELLS = ("R", "N", "S")
LIMIT = 1.05


def cpu(run_id):
    text = (HERE / "runner" / run_id / "machine.txt").read_text()
    return re.search(r"^Model name:\s+(.+)$", text, re.MULTILINE).group(1).strip()


def timers_ok(s, cells):
    return all(
        s["cells"][c][o]["untimed_over_timed"] <= LIMIT for c in cells for o in ORDERS
    )


def usable(job):
    """A job is read only if it exited 0 and none of its runs failed."""
    return job["rc"] == 0 and not job["failed_runs"]


def pick(jobs, used):
    """The part largest in cell R in both orders on every job used."""
    if not used:
        return None
    picks = {jobs[j]["biggest_R"][o] for j in used for o in ORDERS}
    return picks.pop() if len(picks) == 1 else None


def score():
    jobs = {}
    for run_id in JOBS:
        d = HERE / "runner" / run_id
        s = json.loads((d / "summary.json").read_text())
        rc = json.loads((d / "offload.json").read_text())["rc"]
        jobs[run_id] = {
            "cpu": cpu(run_id),
            "rc": rc,
            "failed_runs": s["failed_runs"],
            "biggest_R": {o: s["cells"]["R"][o]["biggest"] for o in ORDERS},
            "R_per_write_ns": {o: s["cells"]["R"][o]["per_write_ns"] for o in ORDERS},
            "timers_cost": {
                c: {o: s["cells"][c][o]["untimed_over_timed"] for o in ORDERS}
                for c in CELLS
            },
            "timers_ok": {"R": timers_ok(s, ("R",)), "any": timers_ok(s, CELLS)},
        }
    ok = {j for j, v in jobs.items() if usable(v)}
    readings = {}
    for reading in ("R", "any"):
        used = sorted(j for j in ok if jobs[j]["timers_ok"][reading])
        readings[reading] = {"jobs_used": used, "pick": pick(jobs, used)}
    return {
        "jobs": jobs,
        "readings": readings,
        "largest_in_R_on_every_job_and_order": pick(jobs, sorted(ok)),
    }


def main():
    out = score()
    (HERE / "scored.json").write_text(json.dumps(out, indent=1, sort_keys=True) + "\n")
    for k, v in out["readings"].items():
        print(f"reading {k}: jobs {v['jobs_used']} pick {v['pick']}")
    print("largest in R everywhere:", out["largest_in_R_on_every_job_and_order"])


if __name__ == "__main__":
    main()
