"""Score the 100 B fills against RocksDB on main c199890 (prediction.md in
this directory) and write scored.json next to this file.

Jobs are the offload runs listed in dispatched.txt ("<batch> <run id>"),
each downloaded to runner/<run id>/. Per job and cell: this engine /
RocksDB, the median of each run order's rounds (scripts/h2h_table.py),
with Dec 16's verdict rule (../2026-12-16-rocksdb-h2h/score.py). The Dec 16
baseline is the three 100 B jobs of ../2026-12-16-rocksdb-h2h-hwcrc/.

usage: python3 -I results/fillbench/2026-12-30-rocksdb-h2h-main/score.py
"""

import importlib.util
import json
import re
import statistics
import subprocess
import sys
from pathlib import Path

HERE = Path(__file__).resolve().parent
REPO = HERE.parents[2]
DEC16 = HERE.parent / "2026-12-16-rocksdb-h2h-hwcrc"
sys.path.insert(0, str(HERE.parents[2] / "scripts"))
import h2h_table as h

_spec = importlib.util.spec_from_file_location(
    "first_score", HERE.parent / "2026-12-16-rocksdb-h2h" / "score.py"
)
first = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(first)

ORDERS = h.ORDERS
CELLS = ("S1", "R1")
XEON = "Intel(R) Xeon(R) 6975P-C"
EPYC_7763 = "AMD EPYC 7763 64-Core Processor"
HWCRC = "hwcrc -C target-cpu=x86-64-v3 -C target-feature=+pclmulqdq"
RUSTC = "rustc 1.100.1 "
GCC = " 13.3.0"
# prediction.md's bands, (low, high), this engine / RocksDB.
P1_R1, P1_S1 = (1.55, 2.40), (1.80, 2.60)
P3_R1, P3_S1 = (4.0, 6.5), (5.0, 7.8)
P6_RISE = 1.25
P7_WA = (0.9, 1.7)
BATCH = 3
MAX_JOBS = 9
COMMAND = (
    "rustup toolchain install 1.100.1 --profile minimal > /dev/null 2>&1 && "
    "RUSTUP_TOOLCHAIN=1.100.1 CELLS='S1 R1' bash "
    "results/fillbench/2026-12-16-rocksdb-h2h-hwcrc/job.sh"
)
# Dec 16's 100 B jobs (S1 R1) and the Xeon 6975P-C job whose RocksDB
# report every job here must match.
DEC16_JOBS = ("49751763247", "49751924780", "49752082702")
DEC16_REFERENCE = "49752082702"
# The code the jobs must run: main c199890's, over every path the bench
# builds or the scoring reads (addendum, item 3).
BASE_COMMIT = "c19989029f72379abc1d6c8e3787c72a88c223b8"
CODE_PATHS = (
    "src",
    "Cargo.toml",
    "Cargo.lock",
    "scripts/h2h_table.py",
    "results/fillbench/2026-12-16-rocksdb-h2h-hwcrc/job.sh",
    "results/fillbench/2026-12-16-rocksdb-h2h/score.py",
)


def cpu(d):
    """The runner's CPU model, or None for a job that failed before job.sh
    wrote machine.txt (a failed toolchain install, say)."""
    if not (d / "machine.txt").exists():
        return None
    text = (d / "machine.txt").read_text()
    line = next(x for x in text.splitlines() if x.startswith("Model name:"))
    return " ".join(line.split(":", 1)[1].split())


def crc_line(d):
    text = (d / "rocksdb" / "log-lines.txt").read_text()
    return re.search(r"Fast CRC32 supported: (.*)", text).group(1).strip()


def log_options(d):
    """As Dec 16's score.py: RocksDB's LOG option lines without timestamps,
    thread ids, addresses or the CRC32C line, sorted."""
    out = []
    for line in (d / "rocksdb" / "log-lines.txt").read_text().splitlines():
        line = re.sub(r"^\S+ +\d+ +", "", line)
        line = re.sub(r"0x[0-9a-f]+", "ADDR", line)
        if "Fast CRC32" not in line:
            out.append(line.strip())
    return sorted(out)


def options_file(d):
    """As Dec 16's score.py: RocksDB's OPTIONS file without comments, its
    version lines and the host id."""
    (f,) = (d / "rocksdb").glob("OPTIONS-*.txt")
    keep = ("rocksdb_version", "options_file_version", "db_host_id")
    return [
        line
        for line in f.read_text().splitlines()
        if not line.startswith("#") and not line.strip().startswith(keep)
    ]


def compilers(d):
    text = (d / "rocksdb" / "compile.txt").read_text()
    rustc = re.search(r"^== rustc\n(.*)$", text, re.MULTILINE).group(1).strip()
    cxx = re.search(r"^== c\+\+\n(.*)$", text, re.MULTILINE).group(1).strip()
    return {"rustc": rustc, "c++": cxx}


def offload_log(d):
    """offload's log as downloaded (offload.log), or as Dec 16 kept it."""
    (p,) = [d / n for n in ("offload.log", "offload-log.txt") if (d / n).exists()]
    return p.read_text()


def dispatched():
    """[(batch, run id)] in dispatch order."""
    out = []
    for line in (HERE / "dispatched.txt").read_text().splitlines():
        if line.strip() and not line.startswith("#"):
            b, j = line.split()
            out.append((int(b), j))
    return out


def code_as_base(commit):
    """True if `commit` has c199890's code over CODE_PATHS, False if not,
    None if git cannot compare them here (a shallow clone)."""
    r = subprocess.run(
        ["git", "diff", "--quiet", BASE_COMMIT, commit, "--", *CODE_PATHS],
        cwd=REPO,
        capture_output=True,
        check=False,
    )
    return {0: True, 1: False}.get(r.returncode)


def summary(d):
    s = h.summarise(h.load(d))
    cells = {}
    for c in CELLS:
        by = s["cells"][c]
        ratios = {k: {o: by[o]["l_over_o"][k] for o in ORDERS} for k in h.FIGURES[c]}
        cells[c] = {
            "l_over_o": ratios,
            "verdict": first.verdict(ratios["rate"], s["noise_floor"]),
            "rates": {
                e: {o: by[o]["per_engine"]["rate"][e]["median"] for o in ORDERS}
                for e in "ol"
            },
        }
    return {
        "noise_floor": s["noise_floor"],
        "failed_runs": s["failed_runs"],
        "cells": cells,
    }


def dec16():
    out = {}
    for j in DEC16_JOBS:
        d = DEC16 / "runner" / j
        out[j] = {"cpu": cpu(d), **summary(d)}
    return out


def check_stopping(order, cpus, failed):
    """Rules 1, 2 and 4 of prediction.md, as its addendum reads them: each
    batch holds exactly min(fresh + owed, 9 - jobs before it), where fresh is
    3 until an earlier batch drew a Xeon 6975P-C job that is not failed, and
    owed is the failed jobs not yet replaced; `failed` holds every job
    replaced under rule 4 (a nonzero exit, no runs, or P8 failing)."""
    problems = []
    if len(order) > MAX_JOBS:
        problems.append(f"{len(order)} jobs, more than {MAX_JOBS}")
    batches = sorted({b for b, _ in order})
    if batches != list(range(1, len(batches) + 1)):
        problems.append(f"batches {batches} are not 1..n")
    used = 0

    def need(before):
        xeon = any(cpus.get(j) == XEON and j not in failed for j in before)
        fresh = 0 if xeon else BATCH
        owed = sum(1 for j in before if j in failed) - used
        room = max(0, MAX_JOBS - len(before))
        return fresh, owed, min(fresh + owed, room)

    for b in batches:
        earlier = [j for bb, j in order if bb < b]
        here = [j for bb, j in order if bb == b]
        fresh, _, required = need(earlier)
        if len(here) != required:
            problems.append(f"batch {b} has {len(here)} jobs, {required} required")
        used += max(0, len(here) - fresh)
    fresh, owed, required = need([j for _, j in order])
    if required:
        if fresh and min(fresh, MAX_JOBS - len(order)) > 0:
            problems.append("stopped before a Xeon 6975P-C job or 9 jobs")
        if owed > 0:
            problems.append("a failed job was not replaced")
    return problems


def score():
    order = dispatched()
    missing = [j for _, j in order if not (HERE / "runner" / j).is_dir()]
    if missing:
        raise ValueError(f"dispatched jobs with no results: {missing}")
    extra = sorted(
        p.name
        for p in (HERE / "runner").iterdir()
        if p.name not in {j for _, j in order}
    )
    if extra:
        raise ValueError(f"results of jobs not in dispatched.txt: {extra}")

    ref = DEC16 / "runner" / DEC16_REFERENCE
    ref_log, ref_opts = log_options(ref), options_file(ref)
    commits = set()
    jobs, failed, cpus = {}, set(), {}
    for b, j in order:
        d = HERE / "runner" / j
        meta = json.loads((d / "offload.json").read_text())
        commits.add(meta["commit"])
        cpus[j] = cpu(d)
        log = offload_log(d)
        cmd_ok = f"cmd: {COMMAND}\n" in log
        rec = {"batch": b, "cpu": cpus[j], "job_rc": meta["rc"], "command_ok": cmd_ok}
        if meta["rc"] != 0 or not (d / "runs.tsv").exists():
            failed.add(j)
            jobs[j] = rec
            continue
        comp = compilers(d)
        same = {
            "build": (d / "build.txt").read_text().strip() == HWCRC,
            "rustc": comp["rustc"].startswith(RUSTC),
            "gcc": comp["c++"].endswith(GCC),
            "crc32c": crc_line(d) == "Supported on x86",
            "log_options": log_options(d) == ref_log,
            "options_file": options_file(d) == ref_opts,
            "command": cmd_ok,
        }
        jobs[j] = {**rec, **comp, "like_for_like": same, **summary(d)}
    if len(commits) != 1:
        raise ValueError(f"jobs ran at more than one commit: {sorted(commits)}")
    good = {
        j: v
        for j, v in jobs.items()
        if j not in failed and all(v["like_for_like"].values()) and not v["failed_runs"]
    }
    # Rule 4 as the addendum reads it: a job not used for the README (a
    # nonzero exit, no runs, a failed run, or P8 failing) is replaced.
    replaced = {j for j in jobs if j not in good}
    stopping = check_stopping(order, cpus, replaced)
    base = dec16()

    def ratios(cpu_name, c, k="rate"):
        return [
            v["cells"][c]["l_over_o"][k][o]
            for v in good.values()
            if v["cpu"] == cpu_name
            for o in ORDERS
        ]

    def rng(v):
        return {"min": min(v), "max": max(v)} if v else None

    def band(cpu_name, c, lo, hi):
        v = ratios(cpu_name, c)
        if not v:
            return {"measured": False, "held": None}
        return {**rng(v), "measured": True, "held": lo <= min(v) and max(v) <= hi}

    def verdicts(cpu_name=None, other=False):
        return [
            v["cells"][c]["verdict"]
            for v in good.values()
            if (other and v["cpu"] not in (XEON, EPYC_7763))
            or (not other and v["cpu"] == cpu_name)
            for c in CELLS
        ]

    def median_rate(src, cpu_name, c, e):
        v = [
            x["cells"][c]["rates"][e][o]
            for x in src.values()
            if x["cpu"] == cpu_name
            for o in ORDERS
        ]
        return statistics.median(v) if v else None

    def floors(src, cpu_name):
        return [x["noise_floor"] for x in src.values() if x["cpu"] == cpu_name]

    # P2: per Xeon job, each order's fillrandom ratio above Dec 16's highest by
    # more than the larger floor; fillseq within that margin of Dec 16's median.
    d16_xeon = [x for x in base.values() if x["cpu"] == XEON]
    d16_r1_hi = max(
        x["cells"]["R1"]["l_over_o"]["rate"][o] for x in d16_xeon for o in ORDERS
    )
    d16_s1_med = statistics.median(
        x["cells"]["S1"]["l_over_o"]["rate"][o] for x in d16_xeon for o in ORDERS
    )
    p2 = []
    for j, v in good.items():
        if v["cpu"] != XEON:
            continue
        margin = max([v["noise_floor"], *floors(base, XEON)])
        r1 = [v["cells"]["R1"]["l_over_o"]["rate"][o] for o in ORDERS]
        s1 = [v["cells"]["S1"]["l_over_o"]["rate"][o] for o in ORDERS]
        p2.append(
            {
                "job": j,
                "margin": margin,
                "r1_over_dec16_high": [x / d16_r1_hi for x in r1],
                "s1_over_dec16_median": [x / d16_s1_med for x in s1],
                "held": all(x / d16_r1_hi - 1 > margin for x in r1)
                and all(abs(x / d16_s1_med - 1) <= margin for x in s1),
            }
        )

    # P5 and P6: per CPU model in both runs.
    both = sorted({v["cpu"] for v in good.values()} & {x["cpu"] for x in base.values()})
    p5, p6 = [], []
    for m in both:
        margin = max(floors(good, m) + floors(base, m))
        for c in CELLS:
            now, then = median_rate(good, m, c, "o"), median_rate(base, m, c, "o")
            p5.append(
                {
                    "cpu": m,
                    "cell": c,
                    "change": now / then - 1,
                    "margin": margin,
                    "held": abs(now / then - 1) <= margin,
                }
            )
        now, then = median_rate(good, m, "R1", "l"), median_rate(base, m, "R1", "l")
        p6.append({"cpu": m, "rise": now / then, "held": now / then >= P6_RISE})

    wa = [
        v["cells"][c]["l_over_o"]["write_amp"][o]
        for v in good.values()
        for c in CELLS
        for o in ORDERS
    ]
    xv, ov = verdicts(XEON), verdicts(other=True)
    predictions = {
        "P1": {
            "R1": band(XEON, "R1", *P1_R1),
            "S1": band(XEON, "S1", *P1_S1),
            "verdicts": xv,
            "held": None
            if not xv
            else band(XEON, "R1", *P1_R1)["held"]
            and band(XEON, "S1", *P1_S1)["held"]
            and set(xv) == {"this engine faster"},
        },
        "P2": {
            "dec16_r1_high": d16_r1_hi,
            "dec16_s1_median": d16_s1_med,
            "jobs": p2,
            "held": all(x["held"] for x in p2) if p2 else None,
        },
        "P3": {
            "R1": band(EPYC_7763, "R1", *P3_R1),
            "S1": band(EPYC_7763, "S1", *P3_S1),
            "held": None
            if not ratios(EPYC_7763, "R1")
            else band(EPYC_7763, "R1", *P3_R1)["held"]
            and band(EPYC_7763, "S1", *P3_S1)["held"],
        },
        "P4": {
            "verdicts": ov,
            "held": None if not ov else set(ov) == {"this engine faster"},
        },
        "P5": {"cells": p5, "held": all(x["held"] for x in p5) if p5 else None},
        "P6": {"cpus": p6, "held": all(x["held"] for x in p6) if p6 else None},
        "P7": {
            **(rng(wa) or {}),
            "held": bool(wa) and P7_WA[0] <= min(wa) and max(wa) <= P7_WA[1],
        },
        "P8": {
            "jobs": {
                j: v["like_for_like"] for j, v in jobs.items() if "like_for_like" in v
            },
            "held": all(
                all(v["like_for_like"].values())
                for v in jobs.values()
                if "like_for_like" in v
            ),
        },
    }
    by_cpu = {}
    for m in sorted({v["cpu"] for v in good.values()}):
        by_cpu[m] = {
            c: {**rng(ratios(m, c)), "write_amp": rng(ratios(m, c, "write_amp"))}
            for c in CELLS
        }
    commit = commits.pop()
    return {
        "commit": commit,
        "code_as_c199890": code_as_base(commit),
        "jobs": jobs,
        "failed_jobs": sorted(failed),
        "replaced_jobs": sorted(replaced),
        "stopping_rule_problems": stopping,
        "xeon_6975p_drawn": any(v["cpu"] == XEON for v in good.values()),
        "dec16": base,
        "by_cpu": by_cpu,
        "predictions": predictions,
    }


def main():
    s = score()
    if s["stopping_rule_problems"]:
        raise ValueError(f"stopping rule broken: {s['stopping_rule_problems']}")
    if s["code_as_c199890"] is not True:
        raise ValueError(f"jobs ran at {s['commit']}, whose code differs from c199890's (or git could not tell)")
    (HERE / "scored.json").write_text(json.dumps(s, indent=1, sort_keys=True) + "\n")
    for n, p in s["predictions"].items():
        print(n, "held" if p["held"] else p["held"], json.dumps(p)[:240])
    for m, v in s["by_cpu"].items():
        print(m, {c: f"{x['min']:.3f} to {x['max']:.3f}" for c, x in v.items()})
    return 0


if __name__ == "__main__":
    sys.exit(main())
