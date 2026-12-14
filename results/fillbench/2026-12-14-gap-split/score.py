"""The figures the predictions in prediction.md are scored on, from each
job's summary.json (scripts/fillgap_table.py). Writes scored.json here.

usage: python3 -I results/fillbench/2026-12-14-gap-split/score.py
"""

import json
from pathlib import Path

HERE = Path(__file__).resolve().parent
JOBS = {"49309774822": "8555400", "49312449275": "c0c63c9"}
STOPPED = "49309743564"


def med(s, cell, engine, key, scope="all"):
    return s["cells"][cell][engine][key][scope]["median"]


def job(run_id):
    return figures(json.loads((HERE / "runner" / run_id / "summary.json").read_text()))


def figures(s):
    w = lambda c, e, scope="all": med(s, c, e, "writes_per_sec", scope)
    out = {
        "cpu": s["cpu"],
        "commits": s["commits"],
        "runs": s["runs"],
        "used": s["used"],
        "noise_floor": s["noise_floor"]["widest_spread_of_one_cell_engine_order"],
        "ratios": s["ratios"],
        "rounds_with_T_above_1": sum(1 for p in s["per_round"] if p["T"] and p["T"] > 1),
        "per_round_T": [p["T"] for p in s["per_round"]],
        "writes_per_sec": {c: {e: {k: w(c, e, k) for k in ("all", "o_first", "l_first")} for e in "ol"} for c in "RNS"},
        # Prediction 4: what turning compaction off gains each engine.
        "N_over_R": {e: {k: w("N", e, k) / w("R", e, k) for k in ("all", "o_first", "l_first")} for e in "ol"},
        # Prediction 5: what key order alone costs each engine.
        "N_over_S": {e: {k: w("N", e, k) / w("S", e, k) for k in ("all", "o_first", "l_first")} for e in "ol"},
        # Prediction 6.
        "cores_busy_in_R": {e: s["cells"]["R"][e]["cores_busy"]["all"] for e in "ol"},
        # Prediction 7: the largest stall of any run.
        "max_stall_secs": {e: max(s["cells"][c][e]["stall_secs"]["all"]["max"] for c in "RN") for e in "ol"},
        "min_load_secs": {e: min(s["cells"][c][e]["load_secs"]["all"]["min"] for c in "RN") for e in "ol"},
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


# Prediction 1's range for T's median, by CPU.
T_RANGE = {"Intel(R) Xeon(R) 6975P-C": (1.2, 1.6), "AMD EPYC 9V45 96-Core Processor": (0.95, 1.35)}
ORDERS = ("o_first", "l_first")


def verdicts(j, tests_passed):
    """Whether each prediction in prediction.md held for one job, from its
    scored figures. A prediction with two parts has one verdict per part,
    keyed by the words outcome.md uses for it."""
    within = lambda v, lo, hi: lo <= v <= hi
    r = j["ratios"]
    (cpu,) = j["cpu"]
    lo, hi = T_RANGE[cpu]
    one = {
        # Above 1.0 in every round is part of the Xeon's prediction only.
        "all": within(r["all"]["T"]["median"], lo, hi)
        and (not cpu.startswith("Intel") or j["rounds_with_T_above_1"] == len(j["per_round_T"]))
    }
    return {
        "1": one,
        "2": {"all": within(r["all"]["K"]["median"], 0.55, 0.90)},
        "3": {
            "C": all(within(r[o]["C"]["median"], 0.85, 1.15) for o in ORDERS),
            # The prediction is about a gap: RocksDB ahead, and the write
            # path holding 0.7 or more of it, in each order.
            "the gap": all(r[o]["T"]["median"] > 1 and r[o]["write_path_share"] >= 0.7 for o in ORDERS),
        },
        "4": {
            "this engine": within(j["N_over_R"]["l"]["all"], 1.0, 1.2),
            "RocksDB": within(j["N_over_R"]["o"]["all"], 1.0, 1.2),
        },
        "5": {
            "this engine": within(j["N_over_S"]["l"]["all"], 0.40, 0.65),
            "RocksDB": within(j["N_over_S"]["o"]["all"], 0.70, 1.0),
        },
        "6": {
            "this engine": j["cores_busy_in_R"]["l"]["median"] < 2.5,
            "RocksDB": j["cores_busy_in_R"]["o"]["median"] > 3.0,
        },
        "7": {
            "this engine": j["max_stall_secs"]["l"] == 0,
            "RocksDB": j["max_stall_secs"]["o"] < 0.01 * j["min_load_secs"]["o"],
        },
        "8": {"all": j["noise_floor"] < 0.20},
        "9": {"all": tests_passed and j["runs"] == j["used"] == 36},
    }


def log_says_passed(log):
    """Whether cargo's test output has a result line and every one is ok."""
    results = [l for l in log.splitlines() if l.startswith("test result:")]
    return bool(results) and all(l.startswith("test result: ok.") for l in results)


def tests_passed(run_id):
    """Whether the bench's tests passed on the runner, from its own output."""
    return log_says_passed((HERE / "runner" / run_id / "bench-tests.txt").read_text())


def score_all():
    scored = {run_id: job(run_id) for run_id in JOBS}
    for run_id, j in scored.items():
        j["verdicts"] = verdicts(j, tests_passed(run_id))
    # The job that stopped at its tests ran nothing else: only prediction 9
    # can be scored for it.
    scored[STOPPED] = {
        "rc": json.loads((HERE / "runner" / STOPPED / "offload.json").read_text())["rc"],
        "verdicts": {"9": {"all": tests_passed(STOPPED) and (HERE / "runner" / STOPPED / "rows").exists()}},
    }
    return scored


def main():
    scored = score_all()
    (HERE / "scored.json").write_text(json.dumps(scored, indent=1, sort_keys=True) + "\n")
    for run_id, j in scored.items():
        print(run_id, "verdicts", j["verdicts"])
        if run_id == STOPPED:
            continue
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
