"""Score the head-to-head against RocksDB with RocksDB's hardware CRC32C
(prediction.md in this directory) from its six measurement jobs and one
probe job, and write scored.json next to this file.

Per job and cell: this engine / RocksDB, the median of each run order's
rounds (scripts/h2h_table.py), with a verdict by the first run's rule
(../2026-12-16-rocksdb-h2h/score.py). Q1 compares RocksDB's and this
engine's rates with the first run's on each CPU model that ran the same
cell in both.

usage: python3 -I results/fillbench/2026-12-16-rocksdb-h2h-hwcrc/score.py
"""

import importlib.util
import json
import re
import statistics
import sys
from pathlib import Path

HERE = Path(__file__).resolve().parent
FIRST = HERE.parent / "2026-12-16-rocksdb-h2h"
sys.path.insert(0, str(HERE.parents[2] / "scripts"))
import h2h_table as h

_spec = importlib.util.spec_from_file_location("first_score", FIRST / "score.py")
first = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(first)

# Offload run id: the runner's CPU as lscpu prints it (machine.txt).
JOBS = {
    "49751763247": "AMD EPYC 7763 64-Core Processor",
    "49751924780": "AMD EPYC 7763 64-Core Processor",
    "49752082702": "Intel(R) Xeon(R) 6975P-C",
    "49751843601": "INTEL(R) XEON(R) PLATINUM 8573C",
    "49752005139": "Intel(R) Xeon(R) 6975P-C",
    "49754708499": "Intel(R) Xeon(R) Platinum 8370C CPU @ 2.80GHz",
}
# BUILD=default CELLS=none: built as the first run was; RocksDB's report only.
PROBE = "49754793270"
ORDERS = h.ORDERS
FILLS = ("S1", "R1", "S2", "R2")
XEON = "Intel(R) Xeon(R) 6975P-C"
EPYC_7763 = "AMD EPYC 7763 64-Core Processor"
HWCRC = "-C target-cpu=x86-64-v3 -C target-feature=+pclmulqdq"


def crc_line(job):
    text = (HERE / "runner" / job / "rocksdb" / "log-lines.txt").read_text()
    return re.search(r"Fast CRC32 supported: (.*)", text).group(1).strip()


def log_options(job):
    """RocksDB's LOG option lines without timestamps, thread ids, addresses
    or the CRC32C line, sorted: equal on every runner if the options are."""
    text = (HERE / "runner" / job / "rocksdb" / "log-lines.txt").read_text()
    out = []
    for line in text.splitlines():
        line = re.sub(r"^\S+ +\d+ +", "", line)
        line = re.sub(r"0x[0-9a-f]+", "ADDR", line)
        if "Fast CRC32" not in line:
            out.append(line.strip())
    return sorted(out)


def options_file(job):
    (f,) = (HERE / "runner" / job / "rocksdb").glob("OPTIONS-*.txt")
    keep = ("rocksdb_version", "options_file_version", "db_host_id")
    return [
        line
        for line in f.read_text().splitlines()
        if not line.startswith("#") and not line.strip().startswith(keep)
    ]


def build(job):
    return (HERE / "runner" / job / "build.txt").read_text().strip()


def first_run():
    """The first run's rates per CPU model, cell, engine and order."""
    out = {}
    for job, cpu in first.JOBS.items():
        s = h.summarise(h.load(FIRST / "runner" / job))
        for c, by in s["cells"].items():
            for e in "ol":
                for o in ORDERS:
                    out.setdefault((cpu, c, e), []).append(
                        by[o]["per_engine"]["rate"][e]["median"]
                    )
            out.setdefault((cpu, c, "floor"), []).append(s["noise_floor"])
    return out


def score():
    jobs = {}
    for j in JOBS:
        s = h.summarise(h.load(HERE / "runner" / j))
        rc = json.loads((HERE / "runner" / j / "offload.json").read_text())["rc"]
        cells = {}
        for c, by in s["cells"].items():
            ratios = {
                k: {o: by[o]["l_over_o"][k] for o in ORDERS} for k in h.FIGURES[c]
            }
            cells[c] = {
                "l_over_o": ratios,
                "verdict": first.verdict(ratios["rate"], s["noise_floor"]),
                "rates": {
                    e: {o: by[o]["per_engine"]["rate"][e]["median"] for o in ORDERS}
                    for e in "ol"
                },
            }
        jobs[j] = {
            "cpu": cpu(j),
            "build": build(j),
            "rocksdb_crc32c": crc_line(j),
            "job_rc": rc,
            "failed_runs": s["failed_runs"],
            "noise_floor": s["noise_floor"],
            "cells": cells,
        }

    probe = {
        "cpu": cpu(PROBE),
        "build": build(PROBE),
        "rocksdb_crc32c": crc_line(PROBE),
        "job_rc": json.loads((HERE / "runner" / PROBE / "offload.json").read_text())[
            "rc"
        ],
    }
    every = [*JOBS, PROBE]
    same = {
        "log_options": all(log_options(j) == log_options(every[0]) for j in every),
        "options_file": all(options_file(j) == options_file(every[0]) for j in every),
    }

    def figs(cells, k, cpu_name=None):
        return [
            v
            for j in jobs.values()
            if cpu_name is None or j["cpu"] == cpu_name
            for c in cells
            if c in j["cells"]
            for v in j["cells"][c]["l_over_o"][k].values()
        ]

    # Q1: change of each engine's median rate against the first run, per
    # CPU model and cell, counted only beyond both runs' widest floor.
    fr = first_run()
    q1 = []
    for (cpu_name, c, e), before in sorted(fr.items()):
        if e == "floor":
            continue
        now = [
            j["cells"][c]["rates"][e][o]
            for j in jobs.values()
            if j["cpu"] == cpu_name and c in j["cells"]
            for o in ORDERS
        ]
        if not now:
            continue
        floor = max(
            fr[(cpu_name, c, "floor")]
            + [
                j["noise_floor"]
                for j in jobs.values()
                if j["cpu"] == cpu_name and c in j["cells"]
            ]
        )
        change = statistics.median(now) / statistics.median(before) - 1
        q1.append(
            {
                "cpu": cpu_name,
                "cell": c,
                "engine": e,
                "change": change,
                "floor": floor,
                "beyond_floor": abs(change) > floor,
            }
        )
    rocks = [x["change"] for x in q1 if x["engine"] == "o" and x["cell"] in FILLS]
    ours = [x["change"] for x in q1 if x["engine"] == "l" and x["cell"] in FILLS]

    def rng(v):
        return {"min": min(v), "max": max(v)}

    def within(v, lo, hi):
        return {**rng(v), "held": lo <= min(v) and max(v) <= hi}

    xeon_b_p99 = figs(("B",), "read_p99", XEON)
    xeon_s1 = [
        j["cells"]["S1"]["rates"]["o"][o]
        for j in jobs.values()
        if j["cpu"] == XEON and "S1" in j["cells"]
        for o in ORDERS
    ]
    epyc_s1 = [
        j["cells"]["S1"]["rates"]["o"][o]
        for j in jobs.values()
        if j["cpu"] == EPYC_7763
        for o in ORDERS
    ]
    xeon_fill_verdicts = [
        j["cells"][c]["verdict"]
        for j in jobs.values()
        if j["cpu"] == XEON
        for c in ("S1", "R1")
        if c in j["cells"]
    ]
    predictions = {
        "Q1": {
            "rocksdb_change": rng(rocks),
            "this_engine_change": rng(ours),
            "held": min(rocks) >= 0
            and max(rocks) <= 0.15
            and max(abs(x) for x in ours) < 0.05,
            "beyond_floor": [x for x in q1 if x["beyond_floor"]],
        },
        "Q2": {
            "S1": rng(figs(("S1",), "rate", XEON)),
            "R1": rng(figs(("R1",), "rate", XEON)),
            "verdicts": xeon_fill_verdicts,
            "held": 1.8 <= min(figs(("S1",), "rate", XEON))
            and max(figs(("S1",), "rate", XEON)) <= 2.4
            and 1.05 <= min(figs(("R1",), "rate", XEON))
            and max(figs(("R1",), "rate", XEON)) <= 1.40
            and xeon_fill_verdicts == ["this engine faster"] * 2,
        },
        "Q3": within(figs(("S2", "R2"), "rate"), 0.85, 2.0),
        "Q4": {
            "A": rng(figs(("A",), "rate")),
            "B": rng(figs(("B",), "rate")),
            "xeon_6975p_b_read_p99": rng(xeon_b_p99),
            "held": 1.2 <= min(figs(("A",), "rate"))
            and max(figs(("A",), "rate")) <= 2.4
            and 1.1 <= min(figs(("B",), "rate"))
            and max(figs(("B",), "rate")) <= 1.5
            and min(xeon_b_p99) > 2,
        },
        "Q5": {
            "rocksdb_s1_7763_over_xeon": max(epyc_s1) / min(xeon_s1),
            "held": max(epyc_s1) / min(xeon_s1) < 0.40,
        },
        "Q6": {
            "probe": probe["rocksdb_crc32c"],
            "hwcrc_jobs": sorted({j["rocksdb_crc32c"] for j in jobs.values()}),
            **same,
            "held": probe["rocksdb_crc32c"] == "Not supported on x86"
            and all(j["rocksdb_crc32c"] == "Supported on x86" for j in jobs.values())
            and all(same.values()),
        },
        "Q7": within(figs(FILLS, "write_amp"), 1.0, 1.7),
    }
    by_cell = {}
    for c in h.CELLS:
        vs = {j: jobs[j]["cells"][c]["verdict"] for j in jobs if c in jobs[j]["cells"]}
        by_cell[c] = {"verdicts": vs, **rng(figs((c,), "rate"))}
    return {
        "jobs": jobs,
        "probe": probe,
        "q1": q1,
        "predictions": predictions,
        "cells": by_cell,
    }


def cpu(job):
    text = (HERE / "runner" / job / "machine.txt").read_text()
    line = next(x for x in text.splitlines() if x.startswith("Model name:"))
    return " ".join(line.split(":", 1)[1].split())


def main():
    s = score()
    for j, cpu_name in JOBS.items():
        if s["jobs"][j]["cpu"] != cpu_name:
            raise ValueError(f"job {j} ran on {s['jobs'][j]['cpu']}, not {cpu_name}")
        if s["jobs"][j]["build"] != "hwcrc " + HWCRC:
            raise ValueError(f"job {j} was built as {s['jobs'][j]['build']!r}")
    (HERE / "scored.json").write_text(json.dumps(s, indent=1, sort_keys=True) + "\n")
    for n, p in s["predictions"].items():
        print(n, json.dumps(p)[:300])
    for c, v in s["cells"].items():
        print(c, f"{v['min']:.3f} to {v['max']:.3f}", v["verdicts"])
    return 0


if __name__ == "__main__":
    sys.exit(main())
