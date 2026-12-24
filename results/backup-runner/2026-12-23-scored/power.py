"""Power statement for the backup runner measurement, simulated from the
exploratory run (results/backup-runner/2026-12-23-explore, 2 runners, one
cold bench each).

Model, per simulated study of RUNNERS runners x ROUNDS rounds:
  log rate = log(centre) + runner effect N(0, s_run) + round effect N(0, s_round),
  separately for backup and restore; the plain-copy ceiling ratio, the
  last-quarter drift ratio and the per-round checks drawn per round.
The exploratory run fixes the centres; it is too small to fix the spreads
(2 runners, 1 cold round each), so each spread is set well above what it
showed and the grid reports power at more than one value.

Usage: python3 -I power.py > power.json
"""

import json
import math
import random
import statistics
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).parent))
import score  # noqa: E402

SEED = 20261223
SIMS = 4000

# Centres from the exploratory cold benches (score.py's figures on them).
CENTRE = {
    "backup": statistics.mean([175.38, 176.62]),
    "restore": statistics.mean([173.77, 172.09]),
    "ratio_backup": statistics.mean([0.996, 1.001]),
    "ratio_restore": statistics.mean([0.987, 0.976]),
    "drift_backup": statistics.mean([1.124, 1.044]),
    "drift_restore": statistics.mean([1.178, 1.146]),
}
# Spreads the exploratory run showed (for the record; the grid uses larger ones).
SHOWN = {
    "runner_backup_rel": abs(175.38 - 176.62) / 176.0,
    "runner_restore_rel": abs(173.77 - 172.09) / 173.0,
    "ceiling_spread": [0.013, 0.046],
    "drift_sd": statistics.stdev([1.124, 1.044, 1.178, 1.146]),
}

GRID = [
    # (s_run, s_round, s_ratio, s_drift, centre shift on log rate)
    {"name": "assumed", "s_run": 0.10, "s_round": 0.05, "s_ratio": 0.04, "s_drift": 0.10, "shift": 0.0},
    {"name": "noisy", "s_run": 0.20, "s_round": 0.08, "s_ratio": 0.06, "s_drift": 0.15, "shift": 0.0},
    {"name": "slower disks", "s_run": 0.10, "s_round": 0.05, "s_ratio": 0.04, "s_drift": 0.10, "shift": math.log(0.80)},
    {"name": "faster disks", "s_run": 0.10, "s_round": 0.05, "s_ratio": 0.04, "s_drift": 0.10, "shift": math.log(1.25)},
]


def one_study(rng, p):
    rounds = []
    for j in range(score.RUNNERS):
        u = {s: rng.gauss(0, p["s_run"]) for s in ("backup", "restore")}
        for k in range(score.ROUNDS):
            r = {"attempt": f"r{j}"}
            for s in ("backup", "restore"):
                r[f"{s}_mib_s"] = math.exp(math.log(CENTRE[s]) + p["shift"] + u[s] + rng.gauss(0, p["s_round"]))
                r[f"{s}_over_ceiling"] = rng.gauss(CENTRE[f"ratio_{s}"], p["s_ratio"])
                r[f"{s}_last_quarter_mib_s"] = r[f"{s}_mib_s"] * rng.gauss(CENTRE[f"drift_{s}"], p["s_drift"])
            rounds.append(r)
    mb = statistics.median(r["backup_mib_s"] for r in rounds)
    ms = statistics.median(r["restore_mib_s"] for r in rounds)
    c7 = []
    for j in range(score.RUNNERS):
        mine = [r for r in rounds if r["attempt"] == f"r{j}"]
        for s in ("backup", "restore"):
            c7.append(min(r[f"{s}_mib_s"] for r in mine) / max(r[f"{s}_mib_s"] for r in mine))
    proj = score.projection(rounds)
    return {
        "C1": score.C1_BAND[0] <= mb <= score.C1_BAND[1],
        "C2": score.C2_BAND[0] <= ms <= score.C2_BAND[1],
        "C3": all(r["backup_over_ceiling"] >= score.C3_MIN and r["restore_over_ceiling"] >= score.C3_MIN for r in rounds),
        "C6": all(
            r[f"{s}_last_quarter_mib_s"] >= score.C6_MIN * r[f"{s}_mib_s"] for r in rounds for s in ("backup", "restore")
        ),
        "C7": all(x >= score.C7_MIN for x in c7),
        "proj_backup": proj["backup"],
    }


def run():
    rng = random.Random(SEED)
    out = {"seed": SEED, "sims": SIMS, "centre": CENTRE, "shown": SHOWN, "grid": []}
    for p in GRID:
        res = [one_study(rng, p) for _ in range(SIMS)]
        row = dict(p)
        for c in ("C1", "C2", "C3", "C6", "C7"):
            row[f"P_{c}"] = round(sum(x[c] for x in res) / SIMS, 4)
        row["P_C1_C2_C3_C6_C7"] = round(sum(all(x[c] for c in ("C1", "C2", "C3", "C6", "C7")) for x in res) / SIMS, 4)
        pb = sorted(x["proj_backup"] for x in res)
        row["proj_backup_minutes_p05_p50_p95"] = [round(pb[int(q * (SIMS - 1))], 1) for q in (0.05, 0.5, 0.95)]
        row["P_proj_backup_under_30"] = sum(x < score.TARGET_MINUTES for x in pb) / SIMS
        out["grid"].append(row)
    return out


if __name__ == "__main__":
    print(json.dumps(run(), indent=1, sort_keys=True))
