"""Pick study scorer: applies prediction.md in this directory as written.

Usage: python3 -I score.py <scored dir> [--json out.json]

<scored dir> holds one folder per job attempt (any name), each with
rows/*.json written by job.sh. Every row of every attempt counts. A row's
file name is <pos>-lsm-4-<rr|min>-<base|less>.json.

Per run (after the settle, `run.after_settle.engine_stats`):
- L2 parent bytes: `compaction_by_level[2].read_parent_bytes`, checked
  against the pick trace's merging picks from L1;
- over-picks: merging picks from L1 made when L1, less its bytes already
  in flight, was under its target (strict), and how many were exactly at
  it;
- write amplification: `run.after_settle.process_write_amplification`.

Per cell (workload x configuration, 4 cells), over all attempts:
- R = L2 parent bytes of every change run / those of every base run;
- the noise check: the first base run of each attempt against its second,
  R_AA = their sums' ratio, which must lie in [NOISE_LO, NOISE_HI];
- C2 met: complete, R defined, noise check passes, R <= R_BAR;
- C3: per attempt, mean write amplification of its change runs over its
  base runs; met if the median over attempts is <= 1.00.
C1: no over-pick in any change run.
"""

import json
import statistics
import sys
from pathlib import Path

GB = 1e9
R_BAR = 0.90
NOISE_LO, NOISE_HI = 0.90, 1 / 0.90
INDEXES = (1, 2, 3, 4, 5, 6)
CONFIGS = ("lsm-4-rr", "lsm-4-min")
WORKLOADS = ("a", "f")


class RowError(Exception):
    pass


def run_of(path):
    """One row: its identity and the figures scored."""
    path = Path(path)
    parts = path.stem.split("-")  # pos, lsm, 4, pick, arm
    if (
        len(parts) != 5
        or parts[1:3] != ["lsm", "4"]
        or parts[4] not in ("base", "less")
    ):
        raise RowError(f"{path}: name is not <pos>-lsm-4-<pick>-<arm>")
    pos, pick, arm = int(parts[0]), parts[3], parts[4]
    r = json.loads(path.read_text())
    want = {
        "engine": "lsm",
        "compaction_threads": 4,
        "compaction_pick": pick,
        "score_less_in_flight": arm == "less",
        "records": 1_000_000,
        "ops": 1_000_000,
        "value_size": 1000,
        "threads": 8,
    }
    for k, v in want.items():
        if r.get(k) != v:
            raise RowError(f"{path}: {k} is {r.get(k)!r}, want {v!r}")
    if r.get("workload") not in WORKLOADS:
        raise RowError(f"{path}: workload {r.get('workload')!r}")
    a = r["run"]["after_settle"]
    s = a["engine_stats"]
    picks = s.get("picks") or []
    if not picks:
        raise RowError(f"{path}: no pick trace")
    merging = [p for p in picks if p["level"] == 1 and not p["trivial"]]
    c2 = s["compaction_by_level"][2]
    parent = sum(p["parent_bytes"] for p in merging)
    if len(merging) != c2["compactions"] or parent != c2["read_parent_bytes"]:
        raise RowError(f"{path}: the trace does not match compaction_by_level[2]")
    left = [p["level_size"] - p["level_in_flight"] - p["level_target"] for p in merging]
    return {
        "file": str(path),
        "workload": r["workload"],
        "seed": r["seed"],
        "config": f"lsm-4-{pick}",
        "arm": arm,
        "pos": pos,
        "merges_into_l2": len(merging),
        "l2_parent_bytes": parent,
        "over_picks": sum(1 for x in left if x < 0),
        "at_target_picks": sum(1 for x in left if x == 0),
        "write_amplification": a["process_write_amplification"],
    }


def attempts(scored):
    """{attempt name: [runs]} for every folder with rows."""
    out = {}
    for d in sorted(Path(scored).iterdir()):
        rows = sorted((d / "rows").glob("*.json")) if d.is_dir() else []
        if rows:
            out[d.name] = [run_of(p) for p in rows]
    return out


def score(atts):
    """The verdicts, from {attempt: [runs]}."""
    runs = [r for rs in atts.values() for r in rs]
    cells = {}
    for wl in WORKLOADS:
        for cfg in CONFIGS:
            cell = [r for r in runs if r["workload"] == wl and r["config"] == cfg]
            per_att = {}
            for name, rs in atts.items():
                mine = sorted(
                    (r for r in rs if r["workload"] == wl and r["config"] == cfg),
                    key=lambda r: r["pos"],
                )
                if mine:
                    per_att[name] = mine
            # Complete: every job index has an attempt with 2 base and 2 change runs.
            full = {
                rs[0]["seed"]
                for rs in per_att.values()
                if sum(r["arm"] == "base" for r in rs) == 2
                and sum(r["arm"] == "less" for r in rs) == 2
                and len({r["seed"] for r in rs}) == 1
            }
            complete = all(i in full for i in INDEXES)
            base = sum(r["l2_parent_bytes"] for r in cell if r["arm"] == "base")
            less = sum(r["l2_parent_bytes"] for r in cell if r["arm"] == "less")
            ratio = less / base if base else None
            first = second = 0
            wa = []
            for rs in per_att.values():
                b = [r for r in rs if r["arm"] == "base"]
                c = [r for r in rs if r["arm"] == "less"]
                if len(b) == 2:
                    first += b[0]["l2_parent_bytes"]
                    second += b[1]["l2_parent_bytes"]
                if b and c:
                    wa.append(
                        statistics.mean(r["write_amplification"] for r in c)
                        / statistics.mean(r["write_amplification"] for r in b)
                    )
            if first == 0 and second == 0:
                r_aa, noise_ok = None, False
            elif second == 0:
                r_aa, noise_ok = float("inf"), False
            else:
                r_aa = first / second
                noise_ok = NOISE_LO <= r_aa <= NOISE_HI
            if not complete:
                c2 = "incomplete"
            elif ratio is None:
                c2 = "inconclusive: no L2 reads in the base arm"
            elif not noise_ok:
                c2 = "inconclusive: base-arm noise outside [0.90, 1.11]"
            else:
                c2 = "met" if ratio <= R_BAR else "not met"
            wa_med = statistics.median(wa) if wa else None
            cells[f"{wl}/{cfg}"] = {
                "complete": complete,
                "runs": len(cell),
                "base_l2_parent_gb": base / GB,
                "less_l2_parent_gb": less / GB,
                "R": ratio,
                "R_AA": r_aa,
                "C2": c2,
                "wa_ratio_median": wa_med,
                "wa_ratios": wa,
                "C3": "incomplete"
                if not complete
                else ("met" if wa_med <= 1.0 else "not met"),
                "runs_merging_into_l2": {
                    arm: sum(
                        1 for r in cell if r["arm"] == arm and r["merges_into_l2"] > 0
                    )
                    for arm in ("base", "less")
                },
                "over_picks": {
                    arm: sum(r["over_picks"] for r in cell if r["arm"] == arm)
                    for arm in ("base", "less")
                },
            }
    less_over = sum(r["over_picks"] for r in runs if r["arm"] == "less")
    at_target = sum(r["at_target_picks"] for r in runs if r["arm"] == "less")
    c2_all = all(c["C2"] == "met" for c in cells.values())
    return {
        "C1": "met" if less_over == 0 and runs else "not met",
        "C1_over_picks_in_change_runs": less_over,
        "C1_at_target_picks_in_change_runs": at_target,
        "cells": cells,
        "C2_all_cells": "met" if c2_all else "not met",
        "attempts": {k: len(v) for k, v in atts.items()},
    }


def main():
    out = score(attempts(sys.argv[1]))
    print(json.dumps(out, indent=1))
    if "--json" in sys.argv:
        Path(sys.argv[sys.argv.index("--json") + 1]).write_text(
            json.dumps(out, indent=1) + "\n"
        )


if __name__ == "__main__":
    main()
