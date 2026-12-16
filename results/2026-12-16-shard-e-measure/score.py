#!/usr/bin/env python3
"""Score the shard measurement (prediction.md, P1-P9) from runner/<job>/.

  python3 -I results/2026-12-16-shard-e-measure/score.py [root] > scored.json

Each job's cell and CPU model are checked against its cell.txt and
machine.txt, its runs against runs.tsv, its rows against the cell (through
scripts/shard_measure_table.py), and its committed summary.json against the
one rebuilt here. A ratio "rises" or "falls" only if it is past 1 by more
than the figure's floor in both orders.
"""

import json
import sys
from pathlib import Path

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE.parents[1] / "scripts"))
import shard_measure_table as sm  # noqa: E402

COMMIT = "032a2309288bef92a888434fc7f1729be68d2245"
SIX = "Intel(R) Xeon(R) 6975P-C"
JOBS = {
    "49812470106": ("E8", SIX),
    "49812563402": ("E8", "AMD EPYC 9V74 80-Core Processor"),
    "49812653828": ("E4", SIX),
    "49812748295": ("E4", "AMD EPYC 7763 64-Core Processor"),
    "49812839610": ("C8", "AMD EPYC 7763 64-Core Processor"),
    "49815047292": ("C8", "AMD EPYC 7763 64-Core Processor"),
}


def model(job):
    for line in (job / "machine.txt").read_text().splitlines():
        if line.startswith("Model name:"):
            return line.split(":", 1)[1].strip()
    raise ValueError(f"{job}: no CPU model")


def run_phase_compactions(job):
    out = []
    for p in sorted((job / "rows").glob("*.json")):
        r = json.loads(p.read_text())
        a, e = r["load"]["engine_stats_after_settle"], r["engine_stats"]
        out.append(e["compactions"] - a["compactions"] + e["trivial_moves"] - a["trivial_moves"])
    return out


def check_job(root, jid, cell, cpu):
    job = Path(root) / jid
    got_cell = (job / "cell.txt").read_text().split()[0]
    if got_cell != cell:
        raise ValueError(f"{jid}: cell {got_cell}, expected {cell}")
    got_cpu = model(job)
    if cpu is not None and got_cpu != cpu:
        raise ValueError(f"{jid}: CPU {got_cpu}, expected {cpu}")
    data = sm.load(job)
    if json.loads((job / "offload.json").read_text())["commit"] != COMMIT:
        raise ValueError(f"{jid}: offload ran another commit")
    for p in (job / "rows").glob("*.json"):
        if json.loads(p.read_text())["commit"] != COMMIT:
            raise ValueError(f"{jid}: {p.name} ran another commit")
    s = sm.summarise(data)
    if len(data["rows"]) != 12 or data["failed"]:
        raise ValueError(f"{jid}: {len(data['rows'])} rows, failed {data['failed']}")
    committed = json.loads((job / "summary.json").read_text())
    if json.dumps(committed, sort_keys=True) != json.dumps(json.loads(json.dumps(s)), sort_keys=True):
        raise ValueError(f"{jid}: summary.json differs from the rows")
    return got_cpu, s


def ratios(s, k):
    return [s["orders"][o]["s64_over_s16"][k] for o in sm.ORDERS]


def rises(s, k):
    f = s["floors"][k]
    return all(r > 1 + f for r in ratios(s, k))


def falls(s, k):
    f = s["floors"][k]
    return all(r < 1 - f for r in ratios(s, k))


def arm_medians(s, k):
    return {o: {a: s["orders"][o]["per_arm"][k][a]["median"] for a in ("s16", "s64")} for o in sm.ORDERS}


def score(root=HERE / "runner", jobs=JOBS):
    js = {}
    for jid, (cell, cpu) in jobs.items():
        got, s = check_job(root, jid, cell, cpu)
        js[jid] = {"cell": cell, "cpu": got, "summary": s}
        if cell != "C8":
            js[jid]["run_phase_compactions"] = run_phase_compactions(Path(root) / jid)
    E8 = [j for j in js if js[j]["cell"] == "E8"]
    E = [j for j in js if js[j]["cell"] in ("E8", "E4")]
    C = [j for j in js if js[j]["cell"] == "C8"]
    S = lambda j: js[j]["summary"]
    p = {}
    p["P1"] = {j: rises(S(j), "p99_scan") and rises(S(j), "p99_insert") for j in E8}
    p["P2"] = {j: rises(S(j), "runq_ns_per_op") for j in E8}
    p3 = {}
    for cpu in sorted({js[j]["cpu"] for j in E}):
        e8 = [j for j in E8 if js[j]["cpu"] == cpu]
        e4 = [j for j in E if js[j]["cell"] == "E4" and js[j]["cpu"] == cpu]
        if not (e8 and e4):
            p3[cpu] = None
            continue
        ok = True
        for k in ("p99_scan", "p99_insert"):
            ex8 = min(r - 1 for j in e8 for r in ratios(S(j), k))
            ex4 = max(r - 1 for j in e4 for r in ratios(S(j), k))
            ok = ok and ex4 < 0.5 * ex8
        p3[cpu] = ok
    p["P3"] = p3
    p["P4"] = {j: all(r < 0.5 for r in ratios(S(j), "contended_per_1k")) for j in js}
    p["P5"] = {j: all(abs(r - 1) <= 0.01 for r in ratios(S(j), "blocks_per_scan")) for j in E}
    p["P6"] = {j: all(abs(m["s64"] - m["s16"]) <= 0.01 for m in arm_medians(S(j), "scan_hit_rate").values()) for j in E}
    p["P7"] = {j: not rises(S(j), "evictions_per_op") and not falls(S(j), "evictions_per_op") for j in js}
    p["P8"] = {j: all(v < 0.05 for m in arm_medians(S(j), "compaction_share").values() for v in m.values()) for j in E}
    p["P9"] = {j: not rises(S(j), "p99_read") for j in C if js[j]["cpu"] != SIX}
    keys = ("p99_scan", "p99_insert", "p99_read", "runq_ns_per_op", "runq_share", "contended_per_1k",
            "wait_ns_per_op", "scan_hit_rate", "point_hit_rate", "evictions_per_op", "blocks_per_scan", "rate")
    table = {}
    for j in js:
        s = S(j)
        table[j] = {"cell": js[j]["cell"], "cpu": js[j]["cpu"]}
        for k in keys:
            if k in s["floors"]:
                table[j][k] = {"floor": s["floors"][k], "s64_over_s16": ratios(s, k), "medians": arm_medians(s, k)}
        if "run_phase_compactions" in js[j]:
            table[j]["run_phase_compactions"] = sorted(set(js[j]["run_phase_compactions"]))
    return {"commit": COMMIT, "predictions": p, "jobs": table}


if __name__ == "__main__":
    root = sys.argv[1] if len(sys.argv) > 1 else HERE / "runner"
    print(json.dumps(score(root), indent=1, sort_keys=True))
