#!/usr/bin/env python3
"""Score YCSB A, E and F at threads = vCPUs against RocksDB (prediction.md:
the within-1.5x rule, the run-phase rule and T1-T14) from runner/<job>/.

  python3 -I results/2026-12-17-aef-at-vcpus/score.py > scored.json

Each job is checked against its files: the commit (offload.json and every
row), the CPU model and 4 vCPUs (machine.txt), the workload's two cells,
the workload's operation count, RocksDB's hardware CRC32C line, 24 rows
and no failed run, and the committed summary.json against one rebuilt from
the rows. The roadmap section adds B, C and D at 4 threads from the Dec 16
runs' committed scored.json.
"""

import json
import sys
from pathlib import Path

HERE = Path(__file__).resolve().parent
ROOT = HERE.parents[1]
sys.path.insert(0, str(ROOT / "scripts"))
import h2h_aef_table as ha  # noqa: E402

COMMIT = "e1b2f9a3ed1775d75b832aadb571622dc9eabdd2"
SIX = "Intel(R) Xeon(R) 6975P-C"
V74 = "AMD EPYC 9V74 80-Core Processor"
# job -> (workload, CPU model)
JOBS = {
    "49963570993": ("A", SIX),
    "49968659886": ("A", SIX),
    "49975478753": ("A", "AMD EPYC 7763 64-Core Processor"),
    "49963597547": ("E", SIX),
    "49968688245": ("E", "Intel(R) Xeon(R) Platinum 8370C CPU @ 2.80GHz"),
    "49963623252": ("F", SIX),
    "49968717483": ("F", V74),
}
OPS = {"A": 17_000_000, "E": 4_000_000, "F": 17_000_000}
ROWS = 24
# A cell with a run phase under this many seconds is reported, not scored.
UNSCORED_BELOW = 20.0
# The Dec 16 runs at 4 threads: folder -> the cells read from its scored.json.
DEC16 = {
    "2026-12-16-bd-at-vcpus": ("B4", "D4"),
    "2026-12-16-c-at-vcpus": ("C4",),
}


def machine(job, key):
    for line in (job / "machine.txt").read_text().splitlines():
        if line.startswith(key):
            return line.split(":", 1)[1].strip()
    raise ValueError(f"{job}: no {key}")


def check_job(root, jid, w, cpu):
    job = Path(root) / jid
    if json.loads((job / "offload.json").read_text())["commit"] != COMMIT:
        raise ValueError(f"{jid}: offload ran another commit")
    if machine(job, "Model name:") != cpu:
        raise ValueError(f"{jid}: CPU {machine(job, 'Model name:')}, expected {cpu}")
    if machine(job, "CPU(s):") != "4":
        raise ValueError(f"{jid}: not 4 vCPUs")
    if (job / "cells.txt").read_text().split() != [f"{w}4", f"{w}8"]:
        raise ValueError(f"{jid}: cells {(job / 'cells.txt').read_text()!r}")
    if int((job / "ops.txt").read_text()) != OPS[w]:
        raise ValueError(f"{jid}: ops {(job / 'ops.txt').read_text()!r}")
    if (
        "Fast CRC32 supported: Supported on x86"
        not in (job / "rocksdb" / "log-lines.txt").read_text()
    ):
        raise ValueError(f"{jid}: RocksDB without hardware CRC32C")
    data = ha.load(job)
    if data["failed"] or len(data["rows"]) != ROWS:
        raise ValueError(f"{jid}: {len(data['rows'])} rows, failed {data['failed']}")
    for p in (job / "rows").glob("*.json"):
        if json.loads(p.read_text())["commit"] != COMMIT:
            raise ValueError(f"{jid}: {p.name} ran another commit")
    s = ha.summarise(data)
    if json.loads(json.dumps(s)) != json.loads((job / "summary.json").read_text()):
        raise ValueError(f"{jid}: summary.json differs from the rows")
    return data, s


def cell_out(c):
    figs = ha.FIGURES[c["_w"]]
    return {
        "floors": c["floors"],
        "verdicts": c["verdicts"],
        "within_1_5x": c["within_1_5x"]["holds"],
        "run_secs": c["run_secs"],
        "scored": c["run_secs"]["min"] >= UNSCORED_BELOW,
        # each figure's median paired ratio, this engine / RocksDB, per order
        "ratios": {k: [c["orders"][o]["l_over_o"][k] for o in ha.ORDERS] for k in figs},
        "medians": {
            o: {
                e: {k: c["orders"][o]["per_engine"][k][e]["median"] for k in figs}
                for e in "ol"
            }
            for o in ha.ORDERS
        },
    }


def score(root=HERE / "runner", jobs=JOBS):
    out = {"commit": COMMIT, "jobs": {}}
    for jid, (w, cpu) in jobs.items():
        data, s = check_job(root, jid, w, cpu)
        cells = {}
        for n in "48":
            c = dict(s["cells"][f"{w}{n}"], _w=w)
            cells[f"{w}{n}"] = cell_out(c)
        out["jobs"][jid] = {
            "workload": w,
            "cpu": cpu,
            "runs": len(data["rows"]),
            "failed_runs": len(data["failed"]),
            "cells": cells,
            "run_secs": s["run_secs"],
        }
    out["predictions"] = predictions(out["jobs"])
    out["not_scored"] = not_scored(out["jobs"])
    return out


def predictions(J):
    """T1-T14 from the per-job figures, each on the jobs its row in
    prediction.md names. A T on a 4-thread cell skips a job whose cell had a
    run phase under 20 s (reported, not scored)."""

    def of(w, where=lambda cpu: True):
        return [
            j
            for j in J
            if J[j]["workload"] == w and where(J[j]["cpu"]) and c4(j)["scored"]
        ]

    def c4(j):
        return J[j]["cells"][f"{J[j]['workload']}4"]

    def not_v(k, word):
        return lambda j: c4(j)["verdicts"][k] != word

    def under(k):
        return lambda j: all(r < 1.5 for r in c4(j)["ratios"][k])

    within = lambda j: c4(j)["within_1_5x"]  # noqa: E731
    epyc = lambda cpu: cpu.startswith("AMD EPYC")  # noqa: E731
    off_six = lambda cpu: cpu != SIX  # noqa: E731
    six_or_v74 = lambda cpu: cpu in (SIX, V74)  # noqa: E731

    rules = {
        "T1": (of("A"), within),
        "T2": (of("E"), within),
        "T3": (of("F"), within),
        "T4": (of("A", epyc), not_v("rate", "RocksDB faster")),
        "T5": (of("A"), under("read_p99")),
        "T6": (of("A"), not_v("update_p99", "this engine's update p99 higher")),
        "T7": (of("E", off_six), not_v("rate", "RocksDB faster")),
        "T8": (of("E", off_six), not_v("scan_p99", "this engine's scan p99 higher")),
        "T9": (
            of("E", off_six),
            not_v("insert_p99", "this engine's insert p99 higher"),
        ),
        "T10": (of("F", six_or_v74), not_v("rate", "this engine faster")),
        "T11": (of("F"), under("read_p99")),
        "T12": (
            of("F", off_six),
            not_v("rmw_p99", "this engine's read-modify-write p99 higher"),
        ),
        # check_job refuses a job with a failed run or fewer than 24 rows
        "T13": (list(J), lambda j: J[j]["failed_runs"] == 0 and J[j]["runs"] == ROWS),
        "T14": (list(J), lambda j: c4(j)["run_secs"]["under_30"] == 0),
    }
    return {t: {j: bool(test(j)) for j in js} for t, (js, test) in rules.items()}


def not_scored(J):
    """The verdicts the prediction gave no basis for, reported as they came."""

    def v(w, k, where, n="4"):
        return {
            j: J[j]["cells"][f"{w}{n}"]["verdicts"][k]
            for j in J
            if J[j]["workload"] == w and where(J[j]["cpu"])
        }

    return {
        "A4 ops/s verdict on a Xeon": v("A", "rate", lambda c: "Xeon" in c),
        "E4 verdicts on the Xeon 6975P-C": {
            k: v("E", k, lambda c: c == SIX) for k in ha.FIGURES["E"]
        },
        "F4 ops/s verdict on other models": v(
            "F", "rate", lambda c: c not in (SIX, V74)
        ),
        "F4 read-modify-write p99 on the Xeon 6975P-C": v(
            "F", "rmw_p99", lambda c: c == SIX
        ),
        "every 8-thread cell": {
            j: {
                k: x
                for k, x in J[j]["cells"][f"{J[j]['workload']}8"]["verdicts"].items()
            }
            for j in J
        },
    }


def roadmap(J, root=ROOT / "results"):
    """The roadmap's number at 4 threads: per workload A to F, the lowest
    and highest median paired ops/s ratio (this engine / RocksDB) over every
    scored job and both orders, whether the 1.5x bound holds in every job,
    and the lowest ratio of all with where it came from."""
    per = []  # (ratio, workload, job, cpu, run)
    for jid, x in J.items():
        c = x["cells"][f"{x['workload']}4"]
        if c["scored"]:
            per += [
                (r, x["workload"], jid, x["cpu"], "2026-12-17-aef-at-vcpus")
                for r in c["ratios"]["rate"]
            ]
    for run, cells in DEC16.items():
        for jid, x in json.loads((root / run / "scored.json").read_text())[
            "jobs"
        ].items():
            for c in cells:
                if c in x["cells"]:
                    per += [
                        (r, c[0], jid, x["cpu"], run) for r in x["cells"][c]["rate"]
                    ]
    out = {"workloads": {}}
    for w in "ABCDEF":
        rs = [p for p in per if p[1] == w]
        if not rs:
            raise ValueError(f"no 4-thread {w} job")
        out["workloads"][w] = {
            "min": min(p[0] for p in rs),
            "max": max(p[0] for p in rs),
            "jobs": len({p[2] for p in rs}),
            "cpus": sorted({p[3] for p in rs}),
            "within_1_5x": min(p[0] for p in rs) >= 1 / ha.WITHIN,
        }
    lo = min(per)
    out["lowest"] = {
        "ratio": lo[0],
        "rocksdb_over_this": 1 / lo[0],
        "workload": lo[1],
        "job": lo[2],
        "cpu": lo[3],
        "run": lo[4],
    }
    out["met"] = all(x["within_1_5x"] for x in out["workloads"].values())
    return out


def scored():
    """scored.json: every job, T1-T14, the unscored verdicts and the roadmap."""
    out = score()
    out["roadmap"] = roadmap(out["jobs"])
    return out


def main():
    print(json.dumps(scored(), indent=1, sort_keys=True))


if __name__ == "__main__":
    main()
