"""Summarize the attempt-2 exploratory jobs (unscored) into summary.json.

Every job ran the concurrent-insert build ee31970 (PR 170's C), patched in
the runner by the job's script (explore2.sh, explore3.sh, explore4.sh) to
read one knob from the environment. For each job: its CPU, offload run and
exit code, and for each variant the min and max load.writes_per_sec over its
plain fillrandom runs (100 B values, 8,000,000 records, 8 threads). Timed
runs (--time-write-path) and the perf runs (prof-*) are left out.

Usage: python3 -I summarize.py > summary.json
"""

import json
import re
from pathlib import Path

HERE = Path(__file__).resolve().parent

# Run name (without its -1/-2 or -r1/-r2 suffix) -> variant label.
VARIANTS = {
    "explore2": {
        "c": "base",
        "spin0": "handoff_spin 0 (park at once)",
        "spin200": "handoff_spin 200 us",
        "imm4": "4 immutable memtables",
        "ct2": "2 compaction threads",
        "thr4": "4 client threads",
        "nocomp": "no compaction",
    },
    "explore3": {
        "p0": "base",
        "p1000": "pause spin 1 us",
        "p3000": "pause spin 3 us",
        "p10000": "pause spin 10 us",
        "p50000": "pause spin 50 us",
    },
    "explore4": {
        "base": "base",
        "f0": "follower spin 0",
        "f5": "follower spin 5 us",
        "f20": "follower spin 20 us",
        "v0": "wait_visible spin 0",
    },
}


def main() -> dict:
    out = {}
    for job in sorted(p for p in HERE.iterdir() if p.is_dir()):
        script = job.name.split("-")[0]
        cpu = next(
            line.split(":", 1)[1].strip()
            for line in (job / "machine.txt").read_text().splitlines()
            if line.startswith("Model name")
        )
        variants = {}
        for row in sorted((job / "rows").glob("*.json")):
            name = row.stem
            if name.startswith("prof") or "timed" in name:
                continue
            key = re.sub(r"-r?\d$", "", name)
            label = VARIANTS[script][key]
            rate = json.loads(row.read_text())["load"]["writes_per_sec"]
            variants.setdefault(label, []).append(rate)
        out[job.name] = {
            "script": script,
            "offload_run": (job / "offload_run.txt").read_text().strip(),
            "job_rc": (job / "job_rc.txt").read_text().strip(),
            "commit": (job / "commit.txt").read_text().strip(),
            "cpu": cpu,
            "variants": {
                k: {"runs": len(v), "min": round(min(v)), "max": round(max(v))}
                for k, v in variants.items()
            },
        }
    return out


if __name__ == "__main__":
    print(json.dumps(main(), indent=1))
