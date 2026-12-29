#!/usr/bin/env python3
"""Prints every figure outcome.md states, from scored.json and scored/.

Written after the scored jobs returned. It scores nothing: score.py did
that. Run from the repository root: python3 -I <this file>.
"""

import json
import os
import statistics

HERE = os.path.dirname(os.path.abspath(__file__))
ORDERS = ("B first", "C first")
RANGES_P2 = (0.85, 1.20)
CELLS = (("P1", "R"), ("P2", "held"), ("P3", "per_group"), ("P4", "mem"), ("P5", "cpu_per_write_R"), ("P6", "S"))


def main():
    with open(os.path.join(HERE, "scored.json")) as f:
        d = json.load(f)
    jobs = d["jobs"]
    out = {
        "row_met": d["row_met"],
        "jobs_at_target": d["jobs_at_target"],
        "b_R_median": [min(j["b_R_median"] for j in jobs), max(j["b_R_median"] for j in jobs)],
        "c_R_median": [min(j["c_R_median"] for j in jobs), max(j["c_R_median"] for j in jobs)],
        "at_target": {j["job"]: (j["cpu"], round(j["c_R_median"])) for j in jobs if j["row_met_here"]},
        "under_target": sorted(round(j["c_R_median"]) for j in jobs if not j["row_met_here"]),
        "cpus": {j["job"]: j["cpu"] for j in jobs},
        "noise_floor": [min(j["noise_floor"] for j in jobs), max(j["noise_floor"] for j in jobs)],
        "M1": {k: d["merge"]["M1"][k] for k in ("held", "rounds", "median", "above_1")},
        "M2": {k: d["merge"]["M2"][k] for k in ("held", "rounds", "median")},
        "pairs_R_range": [
            min(r for v in d["merge"]["pairs_R"].values() for r in v),
            max(r for v in d["merge"]["pairs_R"].values() for r in v),
        ],
        "pairs_S_range": [
            min(r for v in d["merge"]["pairs_S"].values() for r in v),
            max(r for v in d["merge"]["pairs_S"].values() for r in v),
        ],
        "c_merges_by_rule": d["merge"]["c_merges_by_rule"],
        "dec22_rules_in_every_job": d["dec22_rules_in_every_job"],
        "dec22_rules_by_job": {j["job"]: [j["merge_rule_1"], j["merge_rule_2"]] for j in jobs},
        "predictions": {},
        "P7": d["P7"],
        "P8": d["P8"],
        "by_cpu_model": d["by_cpu_model"],
        "groups": {},
    }
    for p, k in CELLS:
        vals = [j["orders"][o][k] for j in jobs for o in ORDERS]
        out["predictions"][p] = {
            "held": d["predictions"][p]["held"],
            "inside": d["predictions"][p]["cells_inside"],
            "min": min(vals),
            "max": max(vals),
        }
    # Rounds alternate: odd rounds (index 0, 2, 4 of a job's pairs) ran B first.
    for name, parity in (("B first", 0), ("C first", 1)):
        rs = [r for v in d["merge"]["pairs_R"].values() for i, r in enumerate(v) if i % 2 == parity]
        out.setdefault("pairs_R_by_order", {})[name] = {
            "rounds": len(rs),
            "median": statistics.median(rs),
            "above_1": sum(r > 1 for r in rs),
        }
    out["timed_b_held_ns"] = sorted(j["orders"][o]["timed_b"]["held_ns"] for j in jobs for o in ORDERS)
    out["job_rows"] = []
    for j in jobs:
        run = open(os.path.join(HERE, "scored", j["job"], "offload_run.txt")).read().split()[2]
        out["job_rows"].append(
            {
                "job": j["job"],
                "run": run,
                "cpu": " ".join(j["cpu"].split()[:3]),
                "floor": j["noise_floor"],
                "b": j["b_R_median"],
                "c": j["c_R_median"],
                "at_target": j["row_met_here"],
                "rules": [j["merge_rule_1"], j["merge_rule_2"]],
            }
        )
    both = [j["noise_floor"] for j in jobs if j["merge_rule_1"] and j["merge_rule_2"]]
    r1_failed = [j["noise_floor"] for j in jobs if not j["merge_rule_1"]]
    out["floors_rules_held"] = [min(both), max(both)] if both else None
    out["floors_rule1_failed"] = [min(r1_failed), max(r1_failed)] if r1_failed else None
    p2 = sorted(j["orders"][o]["held"] for j in jobs for o in ORDERS)
    lo, hi = RANGES_P2
    outside = [v for v in p2 if not lo <= v <= hi]
    out["P2_outside"] = {"cells": len(outside), "min": min(outside), "max": max(outside)}
    # The one P2 cell inside its range: its job, order and the B timed held ns of both orders.
    for j in jobs:
        for o in ORDERS:
            if lo <= j["orders"][o]["held"] <= hi:
                other = [x for x in ORDERS if x != o][0]
                out["P2_inside"] = {
                    "job": j["job"],
                    "order": o,
                    "value": j["orders"][o]["held"],
                    "b_held_ns": j["orders"][o]["timed_b"]["held_ns"],
                    "c_held_ns": j["orders"][o]["timed_c"]["held_ns"],
                    "b_held_ns_other_order": j["orders"][other]["timed_b"]["held_ns"],
                }
    for who in ("timed_b", "timed_c"):
        g = [j["orders"][o][who]["per_group"] for j in jobs for o in ORDERS]
        out["groups"][who] = {"min": min(g), "max": max(g), "median": statistics.median(g)}
    return out


if __name__ == "__main__":
    json.dump(main(), __import__("sys").stdout, indent=1)
    print()
