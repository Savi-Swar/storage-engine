"""Score the 500k writes/s A/B (prediction.md in this directory).

Usage: python3 -I score.py JOB_DIR [JOB_DIR ...] > scored.json

Each JOB_DIR is one job's output from job.sh: runs.tsv, rows/<run>.json,
machine.txt, builds.txt, and offload.json's rc as job_rc.txt if present.
Every job given is counted; the caller passes every job that ran
(prediction.md, "Jobs", and its addendum of Dec 22).

Addendum rules applied here: a job whose C failed (job exit 100 or 101,
a C run that exited non-zero, or fewer C runs than ROUNDS per cell)
fails merge rules 1 and 2 and does not meet the row; a failed B run's
pair and run are left out; a P holds only if inside its range in every
job-and-order cell.
"""

import json
import statistics
import sys
from pathlib import Path

TARGET = 500_000
ROUNDS = 6
TROUNDS = 2
# The pinned scored set (prediction.md, addendum of Dec 22).
C_SHA = "ee3197085a7c9da56132564d4e6a152135048a00"
B_SHA = "f5da017361e529f365e5811b2bdbf5db3b383346"
SAME_WORK = ("flushes", "stalls", "stall_micros", "group_commits", "write_amplification")
RANGES = {
    "P1": (1.25, 1.80),
    "P2": (0.25, 0.55),
    "P3": (0.40, 1.00),
    "P4": (0.80, 1.60),
    "P5": (0.70, 1.20),
    "P6": (0.85, 1.30),
}
P7_JOBS = (3, 6)


def row(job: Path, name: str) -> dict:
    with open(job / "rows" / f"{name}.json") as f:
        return json.loads(f.readline())


def runs(job: Path) -> list[dict]:
    lines = (job / "runs.tsv").read_text().splitlines()
    head = lines[0].split("\t")
    return [dict(zip(head, ln.split("\t"))) for ln in lines[1:] if ln.strip()]


def spread(xs: list[float]) -> float:
    return (max(xs) - min(xs)) / statistics.median(xs)


def cpu(job: Path) -> str:
    for ln in (job / "machine.txt").read_text().splitlines():
        if ln.startswith("Model name:"):
            return ln.split(":", 1)[1].strip()
    return "unknown"


def per_write(r: dict, field: str) -> float:
    return r["engine_stats"][field] / r["records"]


def failed_before_runs(job: Path) -> dict:
    """A job that stopped before writing runs.tsv (job.sh exit 100 or 101,
    or anything else): C failed there, by the addendum."""
    rc = (job / "job_rc.txt").read_text().strip() if (job / "job_rc.txt").exists() else None
    return {
        "job": job.name,
        "cpu": cpu(job) if (job / "machine.txt").exists() else "unknown",
        "job_rc": rc,
        "c_failed": True,
        "stopped_early": True,
        "row_met_here": False,
        "merge_rule_1": False,
        "merge_rule_2": False,
        "failed_runs": ["(no runs.tsv)"],
        "predictions": {p: {"B first": None, "C first": None} for p in RANGES},
    }


def score_job(job: Path) -> dict:
    if not (job / "runs.tsv").exists():
        return failed_before_runs(job)
    rs = runs(job)
    bad = [r["run"] for r in rs if r["rc"] != "0"]
    plain = [r for r in rs if r["timed"] == "0"]
    timed = [r for r in rs if r["timed"] == "1"]
    rate: dict[tuple, float] = {}
    cpu_pw: dict[tuple, float] = {}
    for r in plain:
        if r["rc"] != "0":
            continue
        x = row(job, r["run"])
        key = (int(r["round"]), r["first"], r["build"], r["cell"])
        rate[key] = x["load"]["writes_per_sec"]
        cpu_pw[key] = x["load"]["cpu"]["process_secs"] / x["records"]
    rounds = sorted({int(r["round"]) for r in plain})
    first = {int(r["round"]): r["first"] for r in plain}

    def rates(build: str, cell: str) -> list[float]:
        return [v for (rd, f, b, c), v in rate.items() if b == build and c == cell]

    floor = max(spread(rates("b", "R")), spread(rates("b", "S")))

    def ratio(cell: str, rd: int, src=rate) -> float | None:
        c = src.get((rd, first[rd], "c", cell))
        b = src.get((rd, first[rd], "b", cell))
        return c / b if c is not None and b else None

    by_order: dict[str, dict] = {}
    for order in ("b", "c"):
        rds = [rd for rd in rounds if first[rd] == order]
        def med(vals):
            vals = [v for v in vals if v is not None]
            return statistics.median(vals) if vals else None

        by_order["B first" if order == "b" else "C first"] = {
            "rounds": rds,
            "R": med([ratio("R", rd) for rd in rds]),
            "S": med([ratio("S", rd) for rd in rds]),
            "cpu_per_write_R": med([ratio("R", rd, cpu_pw) for rd in rds]),
        }

    # Timed rounds: the serial split. One pair per order with TROUNDS=2.
    tsplit: dict[str, dict] = {}
    for r in timed:
        if r["rc"] != "0":
            continue
        x = row(job, r["run"])
        es = x["engine_stats"]
        key = ("B first" if r["first"] == "b" else "C first", r["build"])
        tsplit[key] = {
            "held_ns": per_write(x, "wp_group_ns"),
            "mem_ns": per_write(x, "wp_mem_ns"),
            "wal_ns": per_write(x, "wp_wal_ns"),
            "per_group": x["records"] / es["wp_groups"],
        }
    for order, d in by_order.items():
        b, c = tsplit.get((order, "b")), tsplit.get((order, "c"))
        if b and c:
            d["held"] = c["held_ns"] / b["held_ns"]
            d["per_group"] = c["per_group"] / b["per_group"]
            d["mem"] = c["mem_ns"] / b["mem_ns"]
        d["timed_b"], d["timed_c"] = b, c

    c_r = rates("c", "R")
    b_r = rates("b", "R")
    c_ok = {c: len(rates("c", c)) for c in ("R", "S")}
    job_rc = (job / "job_rc.txt").read_text().strip() if (job / "job_rc.txt").exists() else None
    builds = dict(ln.split() for ln in (job / "builds.txt").read_text().splitlines() if ln.strip())
    builds_match = builds.get("C") == C_SHA and builds.get("B") == B_SHA
    # A job stopped before all its runs (in any round, B's or C's) counts
    # as stopped: 2 builds x 2 cells x ROUNDS plain runs, 2 x TROUNDS timed.
    stopped_early = len(plain) < 4 * ROUNDS or len(timed) < 2 * TROUNDS
    c_failed = (
        job_rc in ("100", "101")
        or any(r["rc"] != "0" for r in rs if r["build"] == "c")
        or min(c_ok.values()) < ROUNDS
        or stopped_early
        or not builds_match
    )
    # An order with no pair has no ratio, and fails the rule.
    merge1 = not c_failed and all(
        d["R"] is not None and d["R"] >= 1 + floor for d in by_order.values()
    )
    merge2 = not c_failed and all(
        d["S"] is not None and d["S"] >= 1 - floor for d in by_order.values()
    )
    same_work = {}
    for b in ("b", "c"):
        xs = [row(job, r["run"]) for r in plain if r["rc"] == "0" and r["build"] == b and r["cell"] == "R"]
        same_work[b] = {
            "verified_rows": sorted({x["verified"]["rows"] for x in xs}),
            **{k: [x["engine_stats"][k] for x in xs] for k in SAME_WORK},
        }
    preds = {}
    for p, key in (
        ("P1", "R"),
        ("P2", "held"),
        ("P3", "per_group"),
        ("P4", "mem"),
        ("P5", "cpu_per_write_R"),
        ("P6", "S"),
    ):
        lo, hi = RANGES[p]
        preds[p] = {
            o: (lo <= d[key] <= hi) if d.get(key) is not None else None
            for o, d in by_order.items()
        }
    return {
        "job": job.name,
        "cpu": cpu(job),
        "builds": (job / "builds.txt").read_text().split(),
        "failed_runs": bad,
        "noise_floor": floor,
        "b_R_median": statistics.median(b_r),
        "c_R_median": statistics.median(c_r) if c_r else None,
        "c_R_lowest": min(c_r) if c_r else None,
        "c_R_runs": len(c_r),
        "c_failed": c_failed,
        "stopped_early": stopped_early,
        "builds_match": builds_match,
        "job_rc": job_rc,
        "row_met_here": not c_failed and statistics.median(c_r) >= TARGET,
        "same_work_R": same_work,
        "orders": by_order,
        "merge_rule_1": merge1,
        "merge_rule_2": merge2,
        "predictions": preds,
    }


def main(dirs: list[str]) -> dict:
    jobs = [score_job(Path(d)) for d in dirs]
    met = sum(j["row_met_here"] for j in jobs)
    held = {}
    for p in RANGES:
        cells = [v for j in jobs for v in j["predictions"][p].values()]
        held[p] = {"held": len(cells) == 2 * len(jobs) and all(v is True for v in cells),
                   "cells_inside": sum(v is True for v in cells), "cells": len(cells)}
    return {
        "jobs": jobs,
        "row_met": len(jobs) == 6
        and all(j["row_met_here"] for j in jobs)
       ,
        "jobs_at_target": met,
        "P7": P7_JOBS[0] <= met <= P7_JOBS[1],
        "predictions": held,
        "merge_rules_1_2": len(jobs) == 6
        and all(j["merge_rule_1"] and j["merge_rule_2"] for j in jobs)
       ,
        "failed_runs": {j["job"]: j["failed_runs"] for j in jobs if j["failed_runs"]},
        "note": "C merges only if merge_rules_1_2 holds and every gate G1-G6 passes (prediction.md).",
    }


if __name__ == "__main__":
    json.dump(main(sys.argv[1:]), sys.stdout, indent=1)
    print()
