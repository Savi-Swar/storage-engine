"""The figures the predictions in prediction.md are scored on, from each
job's summary.json (scripts/fillgap_table.py). Writes scored.json here.

usage: python3 -I results/fillbench/2026-12-14-gap-split/score.py
"""

import json
from pathlib import Path

HERE = Path(__file__).resolve().parent
JOBS = {"49309774822": "8555400", "49312449275": "c0c63c9"}


def med(s, cell, engine, key, scope="all"):
    return s["cells"][cell][engine][key][scope]["median"]


def job(run_id):
    s = json.loads((HERE / "runner" / run_id / "summary.json").read_text())
    w = lambda c, e, scope="all": med(s, c, e, "writes_per_sec", scope)
    out = {
        "cpu": s["cpu"],
        "commits": s["commits"],
        "runs": s["runs"],
        "used": s["used"],
        "noise_floor": s["noise_floor"]["widest_spread_of_one_cell_engine_order"],
        "ratios": s["ratios"],
        "rounds_with_T_above_1": sum(1 for p in s["per_round"] if p["T"] and p["T"] > 1),
        "writes_per_sec": {c: {e: {k: w(c, e, k) for k in ("all", "o_first", "l_first")} for e in "ol"} for c in "RNS"},
        # Prediction 4: what turning compaction off gains each engine.
        "N_over_R": {e: {k: w("N", e, k) / w("R", e, k) for k in ("all", "o_first", "l_first")} for e in "ol"},
        # Prediction 5: what key order alone costs each engine.
        "N_over_S": {e: {k: w("N", e, k) / w("S", e, k) for k in ("all", "o_first", "l_first")} for e in "ol"},
        # Prediction 6.
        "cores_busy_in_R": {e: s["cells"]["R"][e]["cores_busy"]["all"] for e in "ol"},
        # Prediction 7: the largest stall of any run.
        "max_stall_secs": {e: max(s["cells"][c][e]["stall_secs"]["all"]["max"] for c in "RN") for e in "ol"},
        "client_cpu_us_per_write": {c: {e: med(s, c, e, "client_cpu_us_per_write") for e in "ol"} for c in "RNS"},
        "background_cpu_us_per_write": {c: {e: med(s, c, e, "background_cpu_us_per_write") for e in "ol"} for c in "RNS"},
        "write_amplification": {c: {e: med(s, c, e, "write_amplification") for e in "ol"} for c in "RNS"},
        # Wall time per write, and what random keys add to it with compaction off.
        "wall_us_per_write": {c: {e: 1e6 / w(c, e) for e in "ol"} for c in "RNS"},
    }
    out["random_keys_add_us_per_write"] = {
        e: out["wall_us_per_write"]["N"][e] - out["wall_us_per_write"]["S"][e] for e in "ol"
    }
    return out


def main():
    scored = {run_id: job(run_id) for run_id in JOBS}
    (HERE / "scored.json").write_text(json.dumps(scored, indent=1, sort_keys=True) + "\n")
    for run_id, j in scored.items():
        r = lambda v, n=3: round(v, n)
        print(run_id, j["cpu"])
        for k in ("N_over_R", "N_over_S"):
            print(" ", k, {e: {a: r(b) for a, b in v.items()} for e, v in j[k].items()})
        print("  cores in R", {e: r(v["median"], 2) for e, v in j["cores_busy_in_R"].items()}, "noise", r(j["noise_floor"]),
              "T>1 rounds", j["rounds_with_T_above_1"], "stall", j["max_stall_secs"])
        print("  wall us/write", {c: {e: r(v, 2) for e, v in x.items()} for c, x in j["wall_us_per_write"].items()},
              "random adds", {e: r(v, 2) for e, v in j["random_keys_add_us_per_write"].items()})
        print("  client cpu", {c: {e: r(v, 2) for e, v in x.items()} for c, x in j["client_cpu_us_per_write"].items()})


if __name__ == "__main__":
    main()
