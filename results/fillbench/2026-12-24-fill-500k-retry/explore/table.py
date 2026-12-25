#!/usr/bin/env python3
"""Tables for the Dec 24 exploration behind the 500k retry (README.md here).

usage: python3 -I table.py [<this directory>] [--json]

Each folder is one run of results/fillbench/2026-12-22-fill-500k/job.sh
with ROUNDS=4 TROUNDS=2: rows/<run>.json, runs.tsv, machine.txt and
builds.txt (B and C's commits). A ratio is C over B in the same round and
cell, as the Dec 22 scorer pairs them. Nothing here is scored.
"""

import json
import statistics
import sys
from pathlib import Path

# What each C was, by commit.
NAMES = {
    "70db451e03b06368fb85863509e5000c1d061b0f": "batched insert",
    "666932e53370f781fded3ff30f2446973454d7c5": "WAL helper thread",
    "306464c9c1dfdd4481e0bc5c48acc82b8718598d": "leader keeps the lock",
    "fca6b23b35aca1abb80ca50275089b47f46c25ff": "leader keeps it with 4 queued",
    "5fb5a9ae49403bd8d6f4cc2c9f061d4b32df6543": "insert hints",
    "a70ddcdd0a77807340b192a0465fbd395a40b035": "main",
}


def runs(job):
    lines = (job / "runs.tsv").read_text().splitlines()
    head = lines[0].split("\t")
    return [dict(zip(head, ln.split("\t"))) for ln in lines[1:] if ln.strip()]


def row(job, name):
    with open(job / "rows" / f"{name}.json") as f:
        return json.loads(f.readline())


def cpu(job):
    for ln in (job / "machine.txt").read_text().splitlines():
        if ln.startswith("Model name:"):
            return ln.split(":", 1)[1].strip()
    return "unknown"


def job_table(job):
    builds = dict(ln.split() for ln in (job / "builds.txt").read_text().splitlines() if ln.strip())
    rs = runs(job)
    out = {
        "job": job.name,
        "cpu": cpu(job),
        "b": NAMES[builds["B"]],
        "c": NAMES[builds["C"]],
        "failed_runs": [r["run"] for r in rs if r["rc"] != "0"],
    }
    rate, cpw = {}, {}
    for r in rs:
        if r["timed"] == "0" and r["rc"] == "0":
            x = row(job, r["run"])
            key = (int(r["round"]), r["build"], r["cell"])
            rate[key] = x["load"]["writes_per_sec"]
            cpw[key] = x["load"]["cpu"]["process_secs"] / x["records"]
    rounds = sorted({k[0] for k in rate})
    for cell in "RS":
        b = [rate[(rd, "b", cell)] for rd in rounds]
        c = [rate[(rd, "c", cell)] for rd in rounds]
        out[cell] = {
            "b_median": statistics.median(b),
            "c_median": statistics.median(c),
            "b_spread": (max(b) - min(b)) / statistics.median(b),
            "ratios": [rate[(rd, "c", cell)] / rate[(rd, "b", cell)] for rd in rounds],
        }
    out["cpu_per_write_R"] = [cpw[(rd, "c", "R")] / cpw[(rd, "b", "R")] for rd in rounds]
    timed = {}
    for r in rs:
        if r["timed"] == "1" and r["rc"] == "0":
            x = row(job, r["run"])
            es, n = x["engine_stats"], x["records"]
            c = x["load"]["cpu"]
            timed.setdefault(r["build"], []).append(
                {
                    "held_us": es["wp_group_ns"] / n / 1e3,
                    "mem_us": es["wp_mem_ns"] / n / 1e3,
                    "wal_us": es["wp_wal_ns"] / n / 1e3,
                    "per_group": n / es["wp_groups"],
                    "held_share": es["wp_group_ns"] / 1e9 / x["load"]["secs"],
                    "cpu_cores": c["process_secs"] / x["load"]["secs"],
                    "client_cpu_us": c["client_secs"] / n * 1e6,
                    "background_cpu_us": c["background_secs"] / n * 1e6,
                }
            )
    out["timed"] = {
        b: {k: [t[k] for t in ts] for k in ts[0]} for b, ts in sorted(timed.items())
    }
    return out


def rng(xs, spec=".2f"):
    lo, hi = min(xs), max(xs)
    return format(lo, spec) if format(lo, spec) == format(hi, spec) else f"{lo:{spec}} to {hi:{spec}}"


def main(argv):
    as_json = "--json" in argv
    args = [a for a in argv if a != "--json"]
    here = Path(args[0]) if args else Path(__file__).resolve().parent
    jobs = [job_table(d) for d in sorted(here.iterdir()) if (d / "runs.tsv").exists()]
    if as_json:
        json.dump(jobs, sys.stdout, indent=1)
        print()
        return
    print("| Offload run | CPU | C | B | R: B median | R: C median | R: C/B per round | S: C/B per round | B spread (R, S) |")
    print("| --- | --- | --- | --- | --- | --- | --- | --- | --- |")
    for j in jobs:
        print(
            f"| {j['job']} | {j['cpu']} | {j['c']} | {j['b']} | {j['R']['b_median']:,.0f} | {j['R']['c_median']:,.0f} "
            f"| {', '.join(f'{x:.3f}' for x in j['R']['ratios'])} | {', '.join(f'{x:.3f}' for x in j['S']['ratios'])} "
            f"| {j['R']['b_spread']:.1%}, {j['S']['b_spread']:.1%} |"
        )
    print()
    print("| Offload run | Build | Lock held per write, µs | of it memtable | of it WAL write | Writes per group | Lock held, share of the run | CPUs busy | Client CPU per write, µs | Background CPU per write, µs |")
    print("| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |")
    for j in jobs:
        for b, t in j["timed"].items():
            print(
                f"| {j['job']} | {j[b]} | {rng(t['held_us'])} | {rng(t['mem_us'])} | {rng(t['wal_us'])} | {rng(t['per_group'])} "
                f"| {rng([100 * x for x in t['held_share']], '.0f')}% | {rng(t['cpu_cores'])} | {rng(t['client_cpu_us'])} | {rng(t['background_cpu_us'])} |"
            )
    print()
    print("| Offload run | C | R: CPU per write, C/B per round |")
    print("| --- | --- | --- |")
    for j in jobs:
        print(f"| {j['job']} | {j['c']} | {', '.join(f'{x:.3f}' for x in j['cpu_per_write_R'])} |")


if __name__ == "__main__":
    main(sys.argv[1:])
