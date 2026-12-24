"""Power of the v2 rules at other true cuts (addendum of 2026-12-23).

Usage: python3 -I power_cuts.py [--sims N] [--seed S] > power-cuts.json

power.py's model and simulate(), unchanged, at true cuts x0.65, x0.75,
x0.85 and x0.90 and FLIP 0.06 and 0.15. Reports the share of studies in
which all four C2/C3 claims are met.
"""

import argparse
import json
import random
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))
import power  # noqa: E402

CUTS = (0.65, 0.75, 0.85, 0.90)
FLIPS = (0.06, 0.15)


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--sims", type=int, default=2000)
    ap.add_argument("--seed", type=int, default=20261223)
    a = ap.parse_args()
    dbs = power.pilot_dbs()
    out = {"sims": a.sims, "seed": a.seed, "jitter": power.JITTER, "all_c2_c3_met": {}}
    for flip in FLIPS:
        power.FLIP = flip
        for cut in CUTS:
            rng = random.Random(a.seed)
            met = sum(
                power.simulate(dbs, cut, power.score.N_INDEXES, rng)["all_c2_c3"] == "met"
                for _ in range(a.sims)
            )
            out["all_c2_c3_met"][f"flip {flip}, cut x{cut:.2f}"] = round(met / a.sims, 4)
    print(json.dumps(out, indent=1))


if __name__ == "__main__":
    main()
