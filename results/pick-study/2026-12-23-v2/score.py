"""Pick study v2 scorer: applies prediction.md in this directory as written.

Usage: python3 -I score.py <scored dir> [--json out.json]

<scored dir> holds one folder per job attempt (any name), each with
commit.txt and rows/*.json written by job.sh. A row's file name is
<pos>-<a|f>-lsm-4-<rr|min>-<base|less>.json; load-*.json rows are not
runs.

Unit: one loaded database (workload x job index x configuration), with 2
base and 2 change runs on copies of it. A unit counts only from an
attempt that has all 4 of its runs; if two attempts have it, the first in
name order counts.

Per run (`run.after_settle.engine_stats`, which counts from the open of
the loaded copy: the run phase and its settle, not the load):
- L2 parent bytes: summed over the pick trace's merging picks from L1,
  checked against `compaction_by_level[2]`;
- over-picks: merging picks from L1 made when L1 less its bytes in flight
  was under its target (strict);
- write amplification: `run.after_settle.process_write_amplification`
  (the run's logical writes only).

Claims, per workload w (a, f), over that workload's complete units:
- C2-w: eligible units are those in which any of the 4 runs merged into
  L2 (a rule that treats both arms alike, so with no effect the arms stay
  exchangeable and the sign test keeps its level). d = mean change L2
  parent bytes - mean base, per unit; R = the sum over eligible units of
  the change means / the sum of the base means. Inconclusive if fewer
  than MIN_ELIGIBLE eligible units. Met if the one-sided exact sign test
  on d gives p <= ALPHA and R <= R_BAR; else not met. How many eligible
  units have base runs differing by more than BASE_SPREAD of their mean
  is reported, not gated.
- C3-w: every complete unit; d = mean change write amplification - mean
  base, r = their ratio. Met if the sign test on d gives p <= ALPHA and
  the mean of r <= WA_BAR.
- C1: no over-pick in any change run, with at least C1_MIN_PICKS picks
  from L1 (trivial or merging) recorded in change runs; fewer is vacuous.
Every claim of a workload is incomplete unless all N_INDEXES job indexes
have a complete unit for both configurations.
`all`: every claim met.

Addendum of 2026-12-23 (prediction.md, before any scored job): `all` and
`all_c2_c3` are "not called" when any claim they cover is incomplete,
inconclusive or vacuous, and "not met" only when every such claim is
decided and one is not met; C2-w and C3-w are inconclusive when their
sign test has fewer than MIN_NONZERO nonzero differences (p cannot reach
ALPHA); each cell also reports merging runs per arm and over-picks per
arm, which no verdict reads.
"""

import json
import math
import statistics
import sys
from pathlib import Path

N_INDEXES = 24
CONFIGS = ("lsm-4-rr", "lsm-4-min")
WORKLOADS = ("a", "f")
R_BAR = 0.90
WA_BAR = 1.00
ALPHA = 0.05
MIN_ELIGIBLE = 6
BASE_SPREAD = 0.10
C1_MIN_PICKS = 20
MIN_NONZERO = 5
UNDECIDED = ("incomplete", "inconclusive", "vacuous")
CLAIMS_SIMULATED = ("C2-a", "C2-f", "C3-a", "C3-f")
SCORE_TOL = 1e-9


class RowError(Exception):
    pass


def run_of(path):
    """One row: its identity and the figures scored."""
    path = Path(path)
    parts = path.stem.split("-")  # pos, wl, lsm, 4, pick, arm
    if (
        len(parts) != 6
        or not parts[0].isdigit()
        or parts[1] not in WORKLOADS
        or parts[2:4] != ["lsm", "4"]
        or parts[4] not in ("rr", "min")
        or parts[5] not in ("base", "less")
    ):
        raise RowError(f"{path}: name is not <pos>-<a|f>-lsm-4-<rr|min>-<base|less>")
    pos, wl, pick, arm = int(parts[0]), parts[1], parts[4], parts[5]
    r = json.loads(path.read_text())
    want = {
        "engine": "lsm",
        "workload": wl,
        "existing": True,
        "load": None,
        "compaction_threads": 4,
        "compaction_pick": pick,
        "score_less_in_flight": arm == "less",
        "records": 1_000_000,
        "ops": 1_000_000,
        "value_size": 1000,
        "threads": 8,
    }
    for k, v in want.items():
        if k not in r or r[k] != v:
            raise RowError(f"{path}: {k} is {r.get(k)!r}, want {v!r}")
    if not isinstance(r.get("seed"), int) or not 1 <= r["seed"] <= N_INDEXES:
        raise RowError(f"{path}: seed {r.get('seed')!r}")
    a = r["run"]["after_settle"]
    s = a["engine_stats"]
    picks = s.get("picks") or []
    if not picks:
        raise RowError(f"{path}: no pick trace")
    for p in picks:
        less = p["level_in_flight"] if arm == "less" else 0
        want_score = (p["level_size"] - less) / p["level_target"]
        if abs(p["score"] - want_score) > SCORE_TOL:
            raise RowError(f"{path}: a pick's score is not the {arm} arm's: {p}")
    merging = [p for p in picks if p["level"] == 1 and not p["trivial"]]
    c2 = s["compaction_by_level"][2]
    parent = sum(p["parent_bytes"] for p in merging)
    if len(merging) != c2["compactions"] or parent != c2["read_parent_bytes"]:
        raise RowError(f"{path}: the trace does not match compaction_by_level[2]")
    return {
        "file": str(path),
        "workload": r["workload"],
        "index": r["seed"],
        "config": f"lsm-4-{pick}",
        "arm": arm,
        "pos": pos,
        "l1_picks": sum(1 for p in picks if p["level"] == 1),
        "merges_into_l2": len(merging),
        "l2_parent_bytes": parent,
        "over_picks": sum(
            1 for p in merging if p["level_size"] - p["level_in_flight"] < p["level_target"]
        ),
        "write_amplification": a["process_write_amplification"],
    }


def attempts(scored):
    """{attempt name: [runs]} for every folder with rows."""
    out = {}
    for d in sorted(Path(scored).iterdir()):
        rows = sorted(p for p in (d / "rows").glob("*.json") if not p.name.startswith("load-"))
        if d.is_dir() and rows:
            if not (d / "commit.txt").exists():
                raise RowError(f"{d}: no commit.txt")
            out[d.name] = [run_of(p) for p in rows]
    return out


def units_of(atts):
    """The complete units: the first attempt (name order) with all 4 runs."""
    units = {}
    for name in sorted(atts):
        groups = {}
        for r in atts[name]:
            groups.setdefault((r["workload"], r["index"], r["config"]), []).append(r)
        for key, rs in sorted(groups.items()):
            base = [r for r in rs if r["arm"] == "base"]
            less = [r for r in rs if r["arm"] == "less"]
            if len(base) == 2 and len(less) == 2 and len(rs) == 4 and key not in units:
                units[key] = {
                    "workload": key[0], "index": key[1], "config": key[2],
                    "attempt": name, "base": base, "less": less,
                }
    return [units[k] for k in sorted(units)]


def sign_test_p(d):
    """One-sided exact sign test: P(at least k of n nonzero d below 0) under p = 1/2."""
    nz = [x for x in d if x != 0]
    n, k = len(nz), sum(1 for x in nz if x < 0)
    if n == 0:
        return 1.0
    return sum(math.comb(n, j) for j in range(k, n + 1)) / 2**n


def _mean(rs, key):
    return statistics.fmean(r[key] for r in rs)


def verdicts(units, indexes=range(1, N_INDEXES + 1)):
    """C2-w and C3-w for each workload, and all_c2_c3, from complete units."""
    out = {"cells": {}}
    for wl in WORKLOADS:
        mine = [u for u in units if u["workload"] == wl]
        have = {(u["index"], u["config"]) for u in mine}
        complete = all((i, c) in have for i in indexes for c in CONFIGS)
        elig = [u for u in mine if any(r["l2_parent_bytes"] > 0 for r in u["base"] + u["less"])]
        d2 = [_mean(u["less"], "l2_parent_bytes") - _mean(u["base"], "l2_parent_bytes") for u in elig]
        base_sum = sum(_mean(u["base"], "l2_parent_bytes") for u in elig)
        less_sum = sum(_mean(u["less"], "l2_parent_bytes") for u in elig)
        m2 = less_sum / base_sum if base_sum > 0 else None
        wide = sum(
            1
            for u in elig
            if abs(u["base"][0]["l2_parent_bytes"] - u["base"][1]["l2_parent_bytes"])
            > BASE_SPREAD * _mean(u["base"], "l2_parent_bytes")
        )
        p2 = sign_test_p(d2)
        if not complete:
            c2 = "incomplete"
        elif len(elig) < MIN_ELIGIBLE or sum(1 for x in d2 if x != 0) < MIN_NONZERO:
            c2 = "inconclusive"
        else:
            c2 = "met" if p2 <= ALPHA and m2 is not None and m2 <= R_BAR else "not met"
        r3 = [_mean(u["less"], "write_amplification") / _mean(u["base"], "write_amplification") for u in mine]
        d3 = [_mean(u["less"], "write_amplification") - _mean(u["base"], "write_amplification") for u in mine]
        p3 = sign_test_p(d3)
        m3 = statistics.fmean(r3) if r3 else None
        if not complete:
            c3 = "incomplete"
        elif sum(1 for x in d3 if x != 0) < MIN_NONZERO:
            c3 = "inconclusive"
        else:
            c3 = "met" if p3 <= ALPHA and m3 <= WA_BAR else "not met"
        out[f"C2-{wl}"], out[f"C3-{wl}"] = c2, c3
        out["cells"][wl] = {
            "complete": complete, "units": len(mine), "eligible": len(elig),
            "eligible_by_config": {c: sum(u["config"] == c for u in elig) for c in CONFIGS},
            "base_spread_over_bar": wide, "c2_R": m2, "c2_p": p2, "c2_d": d2,
            "c3_mean_r": m3, "c3_p": p3,
            "merging_runs": {
                arm: sum(1 for u in mine for r in u[arm] if r["l2_parent_bytes"] > 0) for arm in ("base", "less")
            },
            "over_picks": {arm: sum(r.get("over_picks", 0) for u in mine for r in u[arm]) for arm in ("base", "less")},
        }
    out["all_c2_c3"] = _overall([out[k] for k in CLAIMS_SIMULATED])
    return out


def _overall(vs):
    """met if every claim met; not called if any is undecided; else not met."""
    if all(v == "met" for v in vs):
        return "met"
    if any(v in UNDECIDED for v in vs):
        return "not called"
    return "not met"
    return out


def score(atts):
    units = units_of(atts)
    v = verdicts(units)
    change = [r for u in units for r in u["less"]]
    over = sum(r["over_picks"] for r in change)
    l1 = sum(r["l1_picks"] for r in change)
    complete = all(v["cells"][wl]["complete"] for wl in WORKLOADS)
    if not complete:
        v["C1"] = "incomplete"
    elif over:
        v["C1"] = "not met"
    elif l1 < C1_MIN_PICKS:
        v["C1"] = "vacuous"
    else:
        v["C1"] = "met"
    v["c1_over_picks"], v["c1_l1_picks"] = over, l1
    v["all"] = _overall([v["C1"]] + [v[k] for k in CLAIMS_SIMULATED])
    v["attempts_used"] = sorted({u["attempt"] for u in units})
    return v


def main(argv):
    if len(argv) not in (2, 4) or (len(argv) == 4 and argv[2] != "--json"):
        sys.exit(__doc__)
    v = score(attempts(argv[1]))
    text = json.dumps(v, indent=1, sort_keys=True)
    print(text)
    if len(argv) == 4:
        Path(argv[3]).write_text(text + "\n")


if __name__ == "__main__":
    main(sys.argv)
