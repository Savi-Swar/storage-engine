"""Score YCSB A to F against RocksDB at threads = vCPUs on main e833031
(prediction.md in this directory) and write scored.json next to this file.

Jobs are the offload runs listed in dispatched.txt ("<workload> <run id>"),
each downloaded to runner/<run id>/. Per job and cell the per-order medians,
floors and verdicts come from the Dec 16-17 summary scripts
(scripts/h2h_reads_table.py for B, C and D; scripts/h2h_aef_table.py for A,
E and F), as those runs' own score.py files used them. The baseline is the
13 Dec 16-17 jobs, read from their committed runner folders the same way.

usage: python3 -I results/2026-12-30-ycsb-h2h-main/score.py
"""

import json
import re
import statistics
import subprocess
import sys
from pathlib import Path

HERE = Path(__file__).resolve().parent
REPO = HERE.parents[1]
sys.path.insert(0, str(REPO / "scripts"))
import h2h_aef_table as ha
import h2h_reads_table as hr

ORDERS = hr.ORDERS
XEON = "Intel(R) Xeon(R) 6975P-C"
HWCRC = "hwcrc -C target-cpu=x86-64-v3 -C target-feature=+pclmulqdq"
RUSTC = "rustc 1.100.1 "
GCC = " 13.3.0"
WORKLOADS = "ABCDEF"
SCRIPT = {
    "A": "results/2026-12-17-aef-at-vcpus/job.sh",
    "B": "results/2026-12-16-bd-at-vcpus/job.sh",
    "C": "results/2026-12-16-c-at-vcpus/job.sh",
    "D": "results/2026-12-16-bd-at-vcpus/job.sh",
    "E": "results/2026-12-17-aef-at-vcpus/job.sh",
    "F": "results/2026-12-17-aef-at-vcpus/job.sh",
}
OPS = {
    "A": 17_000_000,
    "B": 40_000_000,
    "C": 40_000_000,
    "D": 40_000_000,
    "E": 4_000_000,
    "F": 17_000_000,
}
ROWS = 24
TOOLCHAIN = "rustup toolchain install 1.100.1 --profile minimal > /dev/null 2>&1 && RUSTUP_TOOLCHAIN=1.100.1 "
COMMAND = {
    w: TOOLCHAIN + ("" if w == "C" else f"W={w} ") + f"bash {SCRIPT[w]}"
    for w in WORKLOADS
}
MAX_JOBS = 8
UNSCORED_BELOW = 20.0
# prediction.md's thresholds and bands, this engine / RocksDB ops/s at W4.
Y1_MIN = 1 / 1.5
Y2_MIN = 0.80
Y3 = {
    "A": (0.85, 1.50),
    "B": (0.75, 1.25),
    "C": (0.75, 1.10),
    "D": (0.75, 1.30),
    "E": (0.95, 1.45),
    "F": (0.85, 1.50),
}
READS = "BCD"
Y6_MAX = 1.50
# The Dec 16-17 jobs: workload -> [(run folder, run id)].
BASE = {
    "A": [
        ("2026-12-17-aef-at-vcpus", j)
        for j in ("49963570993", "49968659886", "49975478753")
    ],
    "B": [("2026-12-16-bd-at-vcpus", j) for j in ("49898032217", "49904278745")],
    "C": [("2026-12-16-c-at-vcpus", j) for j in ("49840530263", "49840427726")],
    "D": [("2026-12-16-bd-at-vcpus", j) for j in ("49898126161", "49904370061")],
    "E": [("2026-12-17-aef-at-vcpus", j) for j in ("49963597547", "49968688245")],
    "F": [("2026-12-17-aef-at-vcpus", j) for j in ("49963623252", "49968717483")],
}
REFERENCE = REPO / "results" / "2026-12-16-bd-at-vcpus" / "runner" / "49898032217"
# The code the jobs must run: main e833031's, over every path the bench
# builds or the summaries read.
BASE_COMMIT = "e833031f4516b54e116d5c7488e973f6c227d092"
CODE_PATHS = (
    "src",
    "Cargo.toml",
    "Cargo.lock",
    "scripts/h2h_table.py",
    "scripts/h2h_aef_table.py",
    "scripts/h2h_reads_table.py",
    *sorted(set(SCRIPT.values())),
)


def machine(d, key):
    """A machine.txt field, or None for a job that failed before job.sh wrote it."""
    if not (d / "machine.txt").exists():
        return None
    for line in (d / "machine.txt").read_text().splitlines():
        if line.startswith(key):
            return " ".join(line.split(":", 1)[1].split())
    return None


def log_options(d):
    """As the fill reruns: RocksDB's LOG option lines without timestamps,
    thread ids, addresses or the CRC32C line, sorted."""
    out = []
    for line in (d / "rocksdb" / "log-lines.txt").read_text().splitlines():
        line = re.sub(r"^\S+ +\d+ +", "", line)
        line = re.sub(r"0x[0-9a-f]+", "ADDR", line)
        if "Fast CRC32" not in line:
            out.append(line.strip())
    return sorted(out)


def options_file(d):
    (f,) = (d / "rocksdb").glob("OPTIONS-*.txt")
    keep = ("rocksdb_version", "options_file_version", "db_host_id")
    return [
        x
        for x in f.read_text().splitlines()
        if not x.startswith("#") and not x.strip().startswith(keep)
    ]


def crc_line(d):
    return (
        re.search(
            r"Fast CRC32 supported: (.*)", (d / "rocksdb" / "log-lines.txt").read_text()
        )
        .group(1)
        .strip()
    )


def compilers(d):
    text = (d / "rocksdb" / "compile.txt").read_text()
    rustc = re.search(r"^== rustc\n(.*)$", text, re.MULTILINE).group(1).strip()
    cxx = re.search(r"^== c\+\+\n(.*)$", text, re.MULTILINE).group(1).strip()
    return {"rustc": rustc, "c++": cxx}


def offload_log(d):
    (p,) = [d / n for n in ("offload.log", "offload-log.txt") if (d / n).exists()]
    return p.read_text()


def dispatched():
    """[(workload, run id)] in dispatch order."""
    out = []
    for line in (HERE / "dispatched.txt").read_text().splitlines():
        if line.strip() and not line.startswith("#"):
            w, j = line.split()
            out.append((w, j))
    return out


def code_as_base(commit):
    """True if `commit` has e833031's code over CODE_PATHS, False if not,
    None if git cannot compare them here (a shallow clone, an archive)."""
    r = subprocess.run(
        ["git", "diff", "--quiet", BASE_COMMIT, commit, "--", *CODE_PATHS],
        cwd=REPO,
        capture_output=True,
        check=False,
    )
    return {0: True, 1: False}.get(r.returncode)


def table(w):
    return hr if w in READS else ha


def summary(d, w):
    """Per cell: floors, verdicts, the per-order ratios of every figure,
    each engine's per-order medians, and the shortest and longest run phase."""
    t = table(w)
    data = t.load(d)
    s = t.summarise(data)
    cells = {}
    for n in "48":
        c = f"{w}{n}"
        sc = s["cells"][c]
        figs = list(sc["orders"][ORDERS[0]]["l_over_o"])
        secs = [r["figures"]["run_secs"] for r in data["rows"] if r["cell"] == c]
        cells[c] = {
            "floors": sc["floors"],
            "verdicts": sc["verdicts"],
            "ratios": {
                k: {o: sc["orders"][o]["l_over_o"][k] for o in ORDERS} for k in figs
            },
            "rates": {
                e: {
                    o: sc["orders"][o]["per_engine"]["rate"][e]["median"]
                    for o in ORDERS
                }
                for e in "ol"
            },
            "run_secs": {"min": min(secs), "max": max(secs)} if secs else None,
            "scored": bool(secs) and min(secs) >= UNSCORED_BELOW,
        }
    return {
        "rows": len(data["rows"]),
        "failed_runs": len(data["failed"]),
        "summary_matches": json.loads(json.dumps(s))
        == json.loads((d / "summary.json").read_text())
        if (d / "summary.json").exists()
        else False,
        "cells": cells,
    }


def baseline():
    out = {}
    for w, jobs in BASE.items():
        for folder, j in jobs:
            d = REPO / "results" / folder / "runner" / j
            out[j] = {"workload": w, "cpu": machine(d, "Model name:"), **summary(d, w)}
    return out


def check_stopping(order, failed):
    """Rules 1 and 3: the first 6 jobs are A to F once each; every later job
    replaces a failed job of its workload that has not been replaced; no
    workload has more than 2 jobs; at most 8 jobs; every failed job is
    replaced unless it was itself a replacement."""
    problems = []
    if len(order) > MAX_JOBS:
        problems.append(f"{len(order)} jobs, more than {MAX_JOBS}")
    first = [w for w, _ in order[:6]]
    if sorted(first) != list(WORKLOADS):
        problems.append(f"the first 6 jobs are {first}, not A to F once each")
    seen = {}
    for w, j in order:
        seen.setdefault(w, []).append(j)
    for w, js in seen.items():
        if w not in WORKLOADS:
            problems.append(f"unknown workload {w}")
            continue
        if len(js) > 2:
            problems.append(f"workload {w} has {len(js)} jobs")
        if len(js) == 2 and js[0] not in failed:
            problems.append(f"workload {w} was rerun though {js[0]} did not fail")
        if len(js) == 1 and js[0] in failed:
            problems.append(f"workload {w}'s failed job {js[0]} was not replaced")
    return problems


def score():
    order = dispatched()
    ids = [j for _, j in order]
    missing = [j for j in ids if not (HERE / "runner" / j).is_dir()]
    if missing:
        raise ValueError(f"dispatched jobs with no results: {missing}")
    extra = sorted(
        p.name for p in (HERE / "runner").iterdir() if p.name not in set(ids)
    )
    if extra:
        raise ValueError(f"results of jobs not in dispatched.txt: {extra}")

    ref_log, ref_opts = log_options(REFERENCE), options_file(REFERENCE)
    commits, jobs, failed = set(), {}, set()
    for w, j in order:
        d = HERE / "runner" / j
        meta = json.loads((d / "offload.json").read_text())
        commits.add(meta["commit"])
        cmd_ok = f"cmd: {COMMAND[w]}\n" in offload_log(d)
        rec = {
            "workload": w,
            "cpu": machine(d, "Model name:"),
            "job_rc": meta["rc"],
            "command_ok": cmd_ok,
        }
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
            "vcpus": machine(d, "CPU(s):") == "4",
            "cells": (d / "cells.txt").read_text().split() == [f"{w}4", f"{w}8"],
            "ops": int((d / "ops.txt").read_text()) == OPS[w],
            "rows_commit": all(
                json.loads(r.read_text()).get("commit") == meta["commit"]
                for r in (d / "rows").glob("*.json")
            ),
        }
        s = summary(d, w)
        jobs[j] = {**rec, **comp, "like_for_like": same, **s}
        if (
            not all(same.values())
            or s["failed_runs"]
            or s["rows"] != ROWS
            or not s["summary_matches"]
        ):
            failed.add(j)
    if len(commits) != 1:
        raise ValueError(f"jobs ran at more than one commit: {sorted(commits)}")
    stopping = check_stopping(order, failed)
    good = {j: v for j, v in jobs.items() if j not in failed}
    base = baseline()

    def w4(v, k="rate"):
        w = v["workload"]
        return [v["cells"][f"{w}4"]["ratios"][k][o] for o in ORDERS]

    def scored4(v):
        return v["cells"][f"{v['workload']}4"]["scored"]

    use = {j: v for j, v in good.items() if scored4(v)}
    allr = [(x, j) for j, v in use.items() for x in w4(v)]
    lowest = min(allr) if allr else None

    y3 = {}
    for j, v in use.items():
        lo, hi = Y3[v["workload"]]
        y3[v["workload"]] = {
            "job": j,
            "ratios": w4(v),
            "band": [lo, hi],
            "held": all(lo <= x <= hi for x in w4(v)),
        }

    y4, y5 = [], []
    for j, v in use.items():
        w = v["workload"]
        then = [b for b in base.values() if b["workload"] == w and b["cpu"] == v["cpu"]]
        if not then:
            continue
        c = f"{w}4"
        m = max(
            [
                v["cells"][c]["floors"]["rate"],
                *(b["cells"][c]["floors"]["rate"] for b in then),
            ]
        )
        before = statistics.median(
            b["cells"][c]["ratios"]["rate"][o] for b in then for o in ORDERS
        )
        now = w4(v)
        if w in READS:
            held = all(abs(x / before - 1) <= m for x in now)
        else:
            held = all(x / before >= 1 - m for x in now)
        y4.append(
            {
                "workload": w,
                "job": j,
                "cpu": v["cpu"],
                "margin": m,
                "dec_median": before,
                "over_dec": [x / before for x in now],
                "held": held,
            }
        )
        r_now = statistics.median(v["cells"][c]["rates"]["o"].values())
        r_then = statistics.median(
            b["cells"][c]["rates"]["o"][o] for b in then for o in ORDERS
        )
        y5.append(
            {
                "workload": w,
                "job": j,
                "cpu": v["cpu"],
                "margin": m,
                "change": r_now / r_then - 1,
                "held": abs(r_now / r_then - 1) <= m,
            }
        )

    y6 = {
        v["workload"]: {
            "job": j,
            "read_p99": w4(v, "read_p99"),
            "held": all(x <= Y6_MAX for x in w4(v, "read_p99")),
        }
        for j, v in use.items()
        if v["workload"] in READS
    }

    def held_all(d):
        return all(x["held"] for x in d) if d else None

    predictions = {
        "Y1": {
            "ratios": {v["workload"]: w4(v) for v in use.values()},
            "held": all(x >= Y1_MIN for x, _ in allr) if allr else None,
        },
        "Y2": {
            "lowest": lowest
            and {
                "ratio": lowest[0],
                "job": lowest[1],
                "workload": use[lowest[1]]["workload"],
                "cpu": use[lowest[1]]["cpu"],
            },
            "held": lowest[0] >= Y2_MIN if lowest else None,
        },
        "Y3": {"workloads": y3, "held": held_all(list(y3.values()))},
        "Y4": {"pairs": y4, "held": held_all(y4)},
        "Y5": {"pairs": y5, "held": held_all(y5)},
        "Y6": {"workloads": y6, "held": held_all(list(y6.values()))},
        "Y7": {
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
    commit = commits.pop()
    return {
        "commit": commit,
        "code_as_e833031": code_as_base(commit),
        "jobs": jobs,
        "failed_jobs": sorted(failed),
        "not_measured": sorted(set(WORKLOADS) - {v["workload"] for v in good.values()}),
        "unscored_w4": sorted(v["workload"] for v in good.values() if not scored4(v)),
        "stopping_rule_problems": stopping,
        "baseline": base,
        "predictions": predictions,
    }


def main():
    s = score()
    if s["stopping_rule_problems"]:
        raise ValueError(f"stopping rule broken: {s['stopping_rule_problems']}")
    if s["code_as_e833031"] is not True:
        raise ValueError(
            f"jobs ran at {s['commit']}, whose code differs from e833031's (or git could not tell)"
        )
    (HERE / "scored.json").write_text(json.dumps(s, indent=1, sort_keys=True) + "\n")
    for n, p in s["predictions"].items():
        print(n, "held" if p["held"] else p["held"], json.dumps(p)[:240])
    return 0


if __name__ == "__main__":
    sys.exit(main())
