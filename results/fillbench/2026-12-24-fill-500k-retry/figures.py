#!/usr/bin/env python3
"""Prints every figure outcome.md states, from scored.json and scored/.

Written after the scored jobs returned. It scores nothing: score.py did
that. Run from the repository root: python3 -I <this file>.
"""
import json
import os

HERE = os.path.dirname(os.path.abspath(__file__))
ORDERS = ("B first", "C first")
CELLS = (
    ("P1", "R"),
    ("P6", "S"),
    ("P2", "held"),
    ("P3", "per_group"),
    ("P4", "mem"),
    ("P5", "cpu_per_write_R"),
)


def load():
    with open(os.path.join(HERE, "scored.json")) as f:
        return json.load(f)


def run_id(job):
    with open(os.path.join(HERE, "scored", job, "offload_run.txt")) as f:
        return f.readline().split()[2]


def rows(job, build, cell):
    out = []
    d = os.path.join(HERE, "scored", job, "rows")
    for name in sorted(os.listdir(d)):
        r, _first, b, c = name[:-5].split("-")[:4]
        if b == build and c == cell and not name[:-5].endswith("timed"):
            with open(os.path.join(d, name)) as f:
                out.append(json.load(f))
    return out


def figures():
    d = load()
    out = {"jobs": [], "cells": [], "stalls": [], "timed": {}, "cpu_models": {}}
    for j in d["jobs"]:
        out["jobs"].append(
            {
                "job": j["job"],
                "run": run_id(j["job"]),
                "cpu": j["cpu"],
                "floor_pct": round(100 * j["noise_floor"], 1),
                "b": round(j["b_R_median"]),
                "c": round(j["c_R_median"]),
                "c_lowest": round(j["c_R_lowest"]),
                "rc": j["job_rc"],
                "at_target": j["row_met_here"],
                "rule1": j["merge_rule_1"],
                "rule2": j["merge_rule_2"],
            }
        )
        for o in ORDERS:
            c = j["orders"][o]
            out["cells"].append(
                {"job": j["job"], "order": o, **{p: round(c[k], 3) for p, k in CELLS}}
            )
        sw = j["same_work_R"]
        out["stalls"].append(
            {
                "job": j["job"],
                **{
                    b + "_" + k: v
                    for b in "bc"
                    for k, v in (
                        ("stalls", sum(sw[b]["stalls"])),
                        ("secs", round(sum(sw[b]["stall_micros"]) / 1e6, 2)),
                    )
                },
            }
        )
        out["cpu_models"].setdefault(j["cpu"], []).append(j["job"])
    for b in "bc":
        t = [j["orders"][o]["timed_" + b] for j in d["jobs"] for o in ORDERS]
        sw = [j["same_work_R"][b] for j in d["jobs"]]
        out["timed"][b] = {
            "held_us": [round(min(x["held_ns"] for x in t) / 1e3, 2), round(max(x["held_ns"] for x in t) / 1e3, 2)],
            "mem_us": [round(min(x["mem_ns"] for x in t) / 1e3, 2), round(max(x["mem_ns"] for x in t) / 1e3, 2)],
            "wal_us": [round(min(x["wal_ns"] for x in t) / 1e3, 2), round(max(x["wal_ns"] for x in t) / 1e3, 2)],
            "per_group": [round(min(x["per_group"] for x in t), 2), round(max(x["per_group"] for x in t), 2)],
            "flushes": sorted({f for s in sw for f in s["flushes"]}),
            "verified": sorted({v for s in sw for v in s["verified_rows"]}),
            "wa": [round(min(w for s in sw for w in s["write_amplification"]), 2), round(max(w for s in sw for w in s["write_amplification"]), 2)],
            "group_commits_m": [round(min(g for s in sw for g in s["group_commits"]) / 1e6, 2), round(max(g for s in sw for g in s["group_commits"]) / 1e6, 2)],
        }
    out["wal_c_over_b"] = {
        j["job"] + " " + o: round(j["orders"][o]["timed_c"]["wal_ns"] / j["orders"][o]["timed_b"]["wal_ns"], 3)
        for j in d["jobs"]
        for o in ORDERS
    }
    out["wal_above_mem_on_c"] = all(
        j["orders"][o]["timed_c"]["wal_ns"] > j["orders"][o]["timed_c"]["mem_ns"] for j in d["jobs"] for o in ORDERS
    )
    out["rules_per_order"] = [
        j["orders"][o]["R"] >= 1 + j["noise_floor"] and j["orders"][o]["S"] >= 1 - j["noise_floor"]
        for j in d["jobs"]
        for o in ORDERS
    ]
    out["runs"] = sum(
        1
        for j in d["jobs"]
        for line in open(os.path.join(HERE, "scored", j["job"], "runs.tsv")).read().splitlines()[1:]
    )
    out["runs_rc0"] = sum(
        1
        for j in d["jobs"]
        for line in open(os.path.join(HERE, "scored", j["job"], "runs.tsv")).read().splitlines()[1:]
        if line.split("\t")[6] == "0"
    )
    out["c_range"] = [min(x["c"] for x in out["jobs"]), max(x["c"] for x in out["jobs"])]
    out["b_range"] = [min(x["b"] for x in out["jobs"]), max(x["b"] for x in out["jobs"])]
    out["floor_range"] = [min(x["floor_pct"] for x in out["jobs"]), max(x["floor_pct"] for x in out["jobs"])]
    for p, _k in CELLS:
        v = [c[p] for c in out["cells"]]
        out[p + "_range"] = [min(v), max(v)]
    out["predictions"] = {
        p: [d["predictions"][p]["cells_inside"], d["predictions"][p]["cells"], d["predictions"][p]["held"]]
        for p in ("P1", "P2", "P3", "P4", "P5", "P6")
    }
    out["P7"] = [d["jobs_at_target"], d["P7"]]
    out["P8"] = [round(d["P8"]["lowest_c_R_median"]), d["P8"]["held"]]
    out["row_met"] = d["row_met"]
    out["merge_rules_1_2"] = d["merge_rules_1_2"]
    out["secondary"] = d["secondary"]["wording"]
    return out


if __name__ == "__main__":
    print(json.dumps(figures(), indent=1))
