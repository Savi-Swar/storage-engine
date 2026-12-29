"""Score the Dec 29 leader-spin change (prediction.md here).

Usage: python3 -I score.py --commit C_SHA JOB_DIR [JOB_DIR ...] > scored.json

The jobs are runs of results/fillbench/2026-12-22-fill-500k/job.sh,
unchanged. That folder's score.py, unchanged, reads them: the row's verdict
(every job's C fillrandom median at least 500k), the per-job noise floor,
the per-order pairs, Dec 22's merge rules 1 and 2 (reported here, not this
change's merge rule) and the rules for failed and partial jobs. This file
sets what this prediction sets:

- B is main 343b756, C the commit given with --commit (a full SHA).
- The ranges of P1 to P6, P7 and P8.
- The merge rule, M1 and M2, over every paired round of the six jobs.
- Each CPU model's median paired fillrandom ratio (reported, no verdict).
"""

import argparse
import importlib.util
import json
import statistics
import sys
from pathlib import Path

HERE = Path(__file__).resolve().parent
_spec = importlib.util.spec_from_file_location(
    "fill500k_score", HERE.parent / "2026-12-22-fill-500k" / "score.py"
)
base = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(base)

B_SHA = "343b756689a924f36a9a2608f1c3b983cf66b1e9"
RANGES = {
    "P1": (0.97, 1.17),
    "P2": (0.85, 1.20),
    "P3": (0.80, 1.10),
    "P4": (0.85, 1.15),
    "P5": (0.83, 1.03),
    "P6": (0.92, 1.10),
}
P7_JOBS = (0, 3)
P8_RANGE = (400_000, 480_000)
JOBS = 6
# M1: every paired fillrandom round of the six jobs, pooled.
M1_MEDIAN = 1.02
M1_ABOVE = 27  # of 36 rounds, C/B above 1
M1_ROUNDS = JOBS * base.ROUNDS
# M2: every paired fillseq round, pooled.
M2_MEDIAN = 0.98


def paired(job: Path, cell: str) -> list[float]:
    """C/B for `cell` in each plain round of a job, the two runs of a round
    back to back; a round missing either run has no pair."""
    if not (job / "runs.tsv").exists():
        return []
    rate = {}
    for r in base.runs(job):
        if r["timed"] != "0" or r["rc"] != "0" or r["cell"] != cell:
            continue
        rate[(int(r["round"]), r["build"])] = base.row(job, r["run"])["load"][
            "writes_per_sec"
        ]
    rounds = sorted({rd for rd, _ in rate})
    return [
        rate[(rd, "c")] / rate[(rd, "b")]
        for rd in rounds
        if (rd, "c") in rate and (rd, "b") in rate
    ]


def score(dirs, commit):
    if len(commit) != 40 or any(c not in "0123456789abcdef" for c in commit):
        raise SystemExit(f"--commit wants a full SHA, got {commit!r}")
    base.B_SHA, base.C_SHA = B_SHA, commit
    base.RANGES, base.P7_JOBS = RANGES, P7_JOBS
    out = base.main(dirs)
    jobs = out["jobs"]
    out["c_sha"], out["b_sha"] = commit, B_SHA
    whole = len(jobs) == JOBS and not any(j["c_failed"] for j in jobs)

    medians = [j.get("c_R_median") for j in jobs]
    lowest = min(medians) if whole else None
    out["P8"] = {
        "lowest_c_R_median": lowest,
        "range": list(P8_RANGE),
        "held": lowest is not None and P8_RANGE[0] <= lowest <= P8_RANGE[1],
    }

    r_pairs = {Path(d).name: paired(Path(d), "R") for d in dirs}
    s_pairs = {Path(d).name: paired(Path(d), "S") for d in dirs}
    rs = [x for v in r_pairs.values() for x in v]
    ss = [x for v in s_pairs.values() for x in v]
    m1 = (
        whole
        and len(rs) == M1_ROUNDS
        and statistics.median(rs) >= M1_MEDIAN
        and sum(x > 1 for x in rs) >= M1_ABOVE
    )
    m2 = whole and len(ss) == M1_ROUNDS and statistics.median(ss) >= M2_MEDIAN
    out["merge"] = {
        "M1": {
            "held": m1,
            "rounds": len(rs),
            "median": statistics.median(rs) if rs else None,
            "above_1": sum(x > 1 for x in rs),
            "needs": f"all {JOBS} jobs whole, {M1_ROUNDS} rounds, median >= {M1_MEDIAN}, above 1 in >= {M1_ABOVE}",
        },
        "M2": {
            "held": m2,
            "rounds": len(ss),
            "median": statistics.median(ss) if ss else None,
            "needs": f"all {JOBS} jobs whole, {M1_ROUNDS} rounds, median >= {M2_MEDIAN}",
        },
        "pairs_R": r_pairs,
        "pairs_S": s_pairs,
        "c_merges_by_rule": m1 and m2,
    }
    out["dec22_rules_in_every_job"] = all(
        j["merge_rule_1"] and j["merge_rule_2"] for j in jobs
    )

    by_model: dict[str, list[float]] = {}
    for j in jobs:
        by_model.setdefault(j["cpu"], []).extend(r_pairs.get(j["job"], []))
    out["by_cpu_model"] = {
        m: {
            "jobs": sum(j["cpu"] == m for j in jobs),
            "rounds": len(v),
            "median_R": statistics.median(v) if v else None,
            "min_R": min(v) if v else None,
            "max_R": max(v) if v else None,
        }
        for m, v in sorted(by_model.items())
    }
    return out


def main(argv=None):
    ap = argparse.ArgumentParser()
    ap.add_argument("--commit", required=True)
    ap.add_argument("jobs", nargs="+")
    a = ap.parse_args(argv)
    json.dump(score(a.jobs, a.commit), sys.stdout, indent=1, default=str)
    print()


if __name__ == "__main__":
    main()
