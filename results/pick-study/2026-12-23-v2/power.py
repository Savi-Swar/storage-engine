"""Power of the v2 rules, simulated from the base-only pilot (../2026-12-23-pilot).

Usage: python3 -I power.py [--sims N] [--indexes K] [--seed S]

Model, per workload (a, f) and job index: one loaded database per
configuration (lsm-4-rr, lsm-4-min), drawn from that cell's pilot
databases; 2 base and 2 change runs on copies of it.
- A base run: one of that database's pilot runs (L2 parent bytes, write
  amplification, logical bytes written), with pessimistic noise the
  pilot did not show: each run flips mode with probability FLIP (its L2
  parent bytes go to 0 if the database merged into L2, or to a merging
  database's value of the same cell if it did not) and its L2 parent
  bytes get a multiplicative jitter of sd JITTER.
- A change run: the same, then L2 parent bytes times the effect factor;
  its write amplification falls by the L2 parent bytes removed over the
  run's logical bytes written (a merge rewrites the parent bytes it reads).
FLIP = 0.06: the pilot saw 0 flips in 48 runs on 16 databases (about the
95% upper bound). JITTER = 0.11: the largest within-database spread of
any figure in the pilot (write amplification, one extra pick); L2
parent bytes themselves did not vary within a database.

The claims are scored by score.py's own functions, so this is the
scorer's arithmetic, not a copy of it.
"""

import argparse
import json
import random
import sys
from pathlib import Path

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE))
import score  # noqa: E402

FLIP = 0.06
JITTER = 0.11
PILOT = HERE.parent / "2026-12-23-pilot"


def pilot_dbs():
    """{(workload, config): [[(l2_parent, wa, logical_written), ...] per db]}"""
    out = {}
    for wl in score.WORKLOADS:
        by_db = {}
        for p in sorted((PILOT / wl / "rows").glob("*-base*.json")):
            r = json.loads(p.read_text())
            a = r["run"]["after_settle"]
            s = a["engine_stats"]
            par = sum(
                q["parent_bytes"] for q in s["picks"] if q["level"] == 1 and not q["trivial"]
            )
            cfg = f"lsm-4-{r['compaction_pick']}"
            by_db.setdefault((cfg, r["seed"]), []).append(
                (par, a["process_write_amplification"], r["run"]["logical_bytes_written_total"])
            )
        for (cfg, _), runs in sorted(by_db.items()):
            out.setdefault((wl, cfg), []).append(runs)
    return out


def sim_run(rng, db, merging_values, factor):
    par, wa, logical = rng.choice(db)
    if rng.random() < FLIP:
        par = 0 if par > 0 else (rng.choice(merging_values) if merging_values else 0)
    par *= max(0.0, rng.gauss(1.0, JITTER))
    cut = par * (1 - factor)
    return {"l2_parent_bytes": par * factor, "write_amplification": wa - cut / logical}


def simulate(dbs, factor, indexes, rng):
    """One study: score.score_dbs's verdicts."""
    units = []
    for wl in score.WORKLOADS:
        for i in range(1, indexes + 1):
            for cfg in score.CONFIGS:
                pool = dbs[(wl, cfg)]
                db = rng.choice(pool)
                merging = [r[0] for d in pool for r in d if r[0] > 0]
                base = [sim_run(rng, db, merging, 1.0) for _ in range(2)]
                less = [sim_run(rng, db, merging, factor) for _ in range(2)]
                units.append({"workload": wl, "config": cfg, "index": i, "base": base, "less": less})
    return score.verdicts(units, indexes=range(1, indexes + 1))


def main():
    global FLIP, JITTER
    ap = argparse.ArgumentParser()
    ap.add_argument("--sims", type=int, default=4000)
    ap.add_argument("--indexes", type=int, default=score.N_INDEXES)
    ap.add_argument("--seed", type=int, default=20261223)
    ap.add_argument("--flip", type=float, default=FLIP)
    ap.add_argument("--jitter", type=float, default=JITTER)
    a = ap.parse_args()
    FLIP, JITTER = a.flip, a.jitter
    rng = random.Random(a.seed)
    dbs = pilot_dbs()
    out = {"sims": a.sims, "indexes": a.indexes, "flip": FLIP, "jitter": JITTER, "seed": a.seed}
    for name, factor in (("no_effect", 1.0), ("cut_0.65", 0.65)):
        tally = {}
        for _ in range(a.sims):
            v = simulate(dbs, factor, a.indexes, rng)
            for k in score.CLAIMS_SIMULATED + ("all_c2_c3",):
                tally[k] = tally.get(k, 0) + (v[k] == "met")
        out[name] = {k: round(n / a.sims, 4) for k, n in sorted(tally.items())}
    print(json.dumps(out, indent=1))


if __name__ == "__main__":
    main()
