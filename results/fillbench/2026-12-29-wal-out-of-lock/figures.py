"""Every figure in docs/wal-out-of-lock.md, computed from the raw files in
explore/ (three offload jobs, copied byte for byte).

    python3 -I results/fillbench/2026-12-29-wal-out-of-lock/figures.py [--write]

Prints the figures as JSON; --write also saves them to figures.json.
"""

import base64
import json
import re
import sys
from pathlib import Path

HERE = Path(__file__).resolve().parent
JOBS = ["job-1", "job-2", "job-3"]
B_SHA = "c19989029f72379abc1d6c8e3787c72a88c223b8"
C_SHA = "36b1fad6e2a8ff29dff1ff4e53e31bc0825165bd"
RECORDS = 8_000_000


def rate(job: Path, name: str) -> float:
    return json.loads((job / f"{name}.json").read_text())["load"]["writes_per_sec"]


def per_write_us(job: Path, arm: str) -> dict:
    d = json.loads((job / f"t-{arm}.json").read_text())
    s = d["engine_stats"]
    us = lambda k: s.get(k, 0) / RECORDS / 1e3
    return {
        "records_per_group": RECORDS / s["group_commits"],
        "lock_wait_us": us("wp_lock_wait_ns"),
        "lock_held_us": us("wp_group_ns"),
        "wal_us": us("wp_wal_ns"),
        "turn_us": us("wp_turn_ns"),
        "mem_us": us("wp_mem_ns"),
        "process_secs": d["load"]["cpu"]["process_secs"],
    }


def dispatched_script(job: Path) -> str:
    """The job script, decoded from the command offload.log records."""
    cmd = next(
        line
        for line in (job / "offload.log").read_text().splitlines()
        if line.startswith("cmd: ")
    )
    b64 = re.match(r"cmd: echo (\S+) \| base64 -d", cmd).group(1)
    return base64.b64decode(b64).decode()


def job_figures(name: str) -> dict:
    job = HERE / "explore" / name
    off = json.loads((job / "offload.json").read_text())
    cpu = (job / "cpu.txt").read_text()
    model = re.search(r"Model name:\s+(.+)", cpu).group(1).strip()
    fs = re.search(r"^\S+\s+(\S+)\s+\d+", cpu.splitlines()[-1]).group(1)
    pw = {
        int(m.group(1)): float(m.group(2))
        for m in re.finditer(
            r"(\d+) threads wall us/op ([0-9.]+)", (job / "pwrite.txt").read_text()
        )
    }
    b, c = per_write_us(job, "b"), per_write_us(job, "c")
    fillrandom = {r: rate(job, f"r{r}-c") / rate(job, f"r{r}-b") for r in (1, 2, 3)}
    return {
        "rc": off["rc"],
        "commit": off["commit"],
        "script_is_explore_job_sh": dispatched_script(job)
        == (HERE / "explore-job.sh").read_text(),
        "run": (job / "offload_run.txt").read_text().split()[2],
        "cpu": model,
        "filesystem": fs,
        "fillrandom_c_over_b": [round(fillrandom[r], 3) for r in (1, 2, 3)],
        "fillrandom_b": [round(rate(job, f"r{r}-b")) for r in (1, 2, 3)],
        "fillrandom_c": [round(rate(job, f"r{r}-c")) for r in (1, 2, 3)],
        "fillseq_c_over_b": round(rate(job, "s-c") / rate(job, "s-b"), 3),
        "timed_b": {k: round(v, 3) for k, v in b.items()},
        "timed_c": {k: round(v, 3) for k, v in c.items()},
        "lock_held_ratio": round(c["lock_held_us"] / b["lock_held_us"], 3),
        "lock_wait_ratio": round(c["lock_wait_us"] / b["lock_wait_us"], 3),
        "wal_ratio": round(c["wal_us"] / b["wal_us"], 2),
        "cpu_rise_pct": round(100 * (c["process_secs"] / b["process_secs"] - 1)),
        "pwrite_us": {str(t): pw[t] for t in sorted(pw)},
    }


def figures() -> dict:
    jobs = {j: job_figures(j) for j in JOBS}
    rounds = [x for j in jobs.values() for x in j["fillrandom_c_over_b"]]
    return {
        "b": B_SHA,
        "c": C_SHA,
        "jobs": jobs,
        "rounds": len(rounds),
        "rounds_below_1": sum(x < 1 for x in rounds),
        "fillrandom_min": min(rounds),
        "fillrandom_max": max(rounds),
        "mechanism_held_every_job": all(
            j["lock_held_ratio"] <= 0.5 and j["lock_wait_ratio"] <= 0.3
            for j in jobs.values()
        ),
    }


if __name__ == "__main__":
    f = figures()
    out = json.dumps(f, indent=2) + "\n"
    if "--write" in sys.argv:
        (HERE / "figures.json").write_text(out)
    sys.stdout.write(out)
