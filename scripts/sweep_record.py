"""Record one sim-sweep run (.github/workflows/sim-sweep.yml) in results/.

Each sweep job ends its log with a `SWEEP {json}` line (scripts/sim_sweep.py).
This collects those lines from the public job logs with `gh`, plus each job's
name and conclusion, into results/sim/sweeps/<run id>.json.

usage: python3 -I scripts/sweep_record.py <run id> [--repo owner/name]
"""

from __future__ import annotations

import argparse
import json
import os
import subprocess
import sys

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))


def parse_log(text: str) -> dict[str, dict]:
    """SWEEP lines by job name, from `gh run view --log` output, whose lines
    are `<job>\\t<step>\\t<timestamp> <text>`."""
    out = {}
    for line in text.splitlines():
        parts = line.split("\t", 2)
        if len(parts) != 3:
            continue
        job, _step, rest = parts
        _, _, msg = rest.partition(" ")
        if msg.startswith("SWEEP "):
            out[job] = json.loads(msg[len("SWEEP ") :])
    return out


def record(run: dict, sweeps: dict[str, dict]) -> dict:
    jobs = []
    for j in sorted(run["jobs"], key=lambda j: j["name"]):
        jobs.append(
            {
                "name": j["name"],
                "conclusion": j["conclusion"],
                "sweep": sweeps.get(j["name"]),
            }
        )
    done = [j["sweep"] for j in jobs if j["sweep"]]
    return {
        "_doc": "One sim-sweep run, from its public job logs (scripts/sweep_record.py).",
        "run_id": run["databaseId"],
        "event": run["event"],
        "head_sha": run["headSha"],
        "created_at": run["createdAt"],
        "conclusion": run["conclusion"],
        "jobs": jobs,
        "runs": sum(s["runs"] for s in done),
        "failed": sum(s["failed"] for s in done),
        "jobs_without_summary": [j["name"] for j in jobs if not j["sweep"]],
    }


def gh(*args: str) -> str:
    return subprocess.run(
        ["gh", *args], check=True, capture_output=True, text=True
    ).stdout


def main(argv: list[str]) -> int:
    p = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    p.add_argument("run_id")
    p.add_argument("--repo", default="Savi-Swar/storage-engine")
    a = p.parse_args(argv)
    run = json.loads(
        gh(
            "run",
            "view",
            a.run_id,
            "--repo",
            a.repo,
            "--json",
            "databaseId,event,headSha,createdAt,conclusion,jobs",
        )
    )
    if run["conclusion"] in (None, ""):
        print(f"run {a.run_id} has not finished")
        return 1
    rec = record(run, parse_log(gh("run", "view", a.run_id, "--repo", a.repo, "--log")))
    path = os.path.join(ROOT, "results", "sim", "sweeps", f"{a.run_id}.json")
    os.makedirs(os.path.dirname(path), exist_ok=True)
    with open(path, "w") as f:
        json.dump(rec, f, indent=1, sort_keys=True)
        f.write("\n")
    print(
        f"{path}: {rec['runs']} seeds, {rec['failed']} failed, {len(rec['jobs_without_summary'])} jobs without a summary"
    )
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
