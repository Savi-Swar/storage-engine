"""Score the Dec 24 retry of the 500k writes/s row (prediction.md here).

Usage: python3 -I score.py --commit C_SHA JOB_DIR [JOB_DIR ...] > scored.json

The jobs are runs of results/fillbench/2026-12-22-fill-500k/job.sh,
unchanged, and they are scored by that folder's score.py, unchanged: the
row's verdict, the noise floor, the pairs, merge rules 1 and 2, and the
rules for failed and partial jobs are all its. This file only sets what
the retry's prediction sets:

- B is main a70ddcd, and C is the commit given with --commit: the full
  SHA of the PR head the jobs were dispatched at. A job whose builds.txt
  names another B or C has failed C, as on Dec 22.
- The ranges of P1 to P6 and of P7.
- P8, the lowest of the six jobs' C fillrandom medians.
- The secondary claim: the row's bar on Intel Xeon 6975P-C runners only.
  It is "not tested" if no job landed on one. It never makes the row met.
"""

import argparse
import importlib.util
import json
import sys
from pathlib import Path

HERE = Path(__file__).resolve().parent
_spec = importlib.util.spec_from_file_location(
    "fill500k_score", HERE.parent / "2026-12-22-fill-500k" / "score.py"
)
base = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(base)

B_SHA = "a70ddcdd0a77807340b192a0465fbd395a40b035"
RANGES = {
    "P1": (1.18, 1.45),
    "P2": (0.35, 0.55),
    "P3": (0.90, 1.05),
    "P4": (0.14, 0.30),
    "P5": (0.68, 0.88),
    "P6": (0.95, 1.20),
}
P7_JOBS = (0, 3)
P8_RANGE = (385_000, 430_000)
JOBS = 6
# The secondary claim's scope: the CPU model as lscpu names it.
SECONDARY_CPU = "6975P-C"


def score(dirs, commit):
    if len(commit) != 40 or any(c not in "0123456789abcdef" for c in commit):
        raise SystemExit(f"--commit wants a full SHA, got {commit!r}")
    base.B_SHA, base.C_SHA = B_SHA, commit
    base.RANGES, base.P7_JOBS = RANGES, P7_JOBS
    out = base.main(dirs)
    jobs = out["jobs"]
    out["c_sha"], out["b_sha"] = commit, B_SHA

    medians = [j.get("c_R_median") for j in jobs]
    whole = len(jobs) == JOBS and all(m is not None for m in medians)
    lowest = min(medians) if whole else None
    out["P8"] = {
        "lowest_c_R_median": lowest,
        "range": list(P8_RANGE),
        "held": lowest is not None and P8_RANGE[0] <= lowest <= P8_RANGE[1],
    }

    scoped = [j for j in jobs if SECONDARY_CPU in j["cpu"]]
    if not scoped:
        status = "not tested"
    elif all(j["row_met_here"] for j in scoped):
        status = "met"
    else:
        status = "not met"
    out["secondary"] = {
        "claim": f"C's fillrandom median is at least {base.TARGET:,} in every job on an Intel Xeon {SECONDARY_CPU}",
        "jobs": [j["job"] for j in scoped],
        "status": status,
        "wording": {
            "met": f"met on Intel Xeon {SECONDARY_CPU} runners ({len(scoped)} of {len(jobs)} jobs)",
            "not met": f"not met on Intel Xeon {SECONDARY_CPU} runners",
            "not tested": f"not tested: no job landed on an Intel Xeon {SECONDARY_CPU}",
        }[status],
    }
    out["note"] = (
        "C merges only if merge_rules_1_2 holds and gates G1 and G2 pass (prediction.md). "
        "The secondary claim is reported in its own words and never as the row."
    )
    return out


def main(argv):
    ap = argparse.ArgumentParser()
    ap.add_argument("--commit", required=True, help="C: the full SHA the jobs were dispatched at")
    ap.add_argument("dirs", nargs="+")
    a = ap.parse_args(argv)
    json.dump(score(a.dirs, a.commit), sys.stdout, indent=1)
    print()


if __name__ == "__main__":
    main(sys.argv[1:])
