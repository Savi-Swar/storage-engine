"""Table of the compaction study (scripts/amp_study.sh): per workload and
configuration, the median and range of write and space amplification over
its runs, and the ratio of each median to RocksDB's.

usage: python3 scripts/amp_study_table.py <ycsb.jsonl>...
"""

import json
import sys
from statistics import median


def rows(paths):
    for p in paths:
        with open(p) as f:
            for line in f:
                if line.strip():
                    yield json.loads(line)


def config(r):
    if r["engine"] != "lsm":
        return r["engine"]
    pick = {"rr": "round-robin", "min": "min-overlap"}[r["compaction_pick"]]
    return f"lsm, {r['compaction_threads']} thread(s), {pick}"


def summarize(paths):
    """{workload: {config: {"write": [..], "space": [..], "ops": [..]}}}, in first-seen order."""
    out = {}
    for r in rows(paths):
        c = out.setdefault(r["workload"], {}).setdefault(
            config(r), {"write": [], "space": [], "ops": []}
        )
        if "run" in r:
            ph, space = r["run"], r["run"]["space_amplification"]
        else:  # the load-only workload reports its load phase
            ph, space = r["load"], r["load"]["space_amplification_after_settle"]
        c["write"].append(ph["write_amplification"])
        c["space"].append(space)
        c["ops"].append(ph["ops_per_sec"])
    return out


def cell(xs, base):
    m = median(xs)
    ratio = f" ({m / base:.2f}x)" if base else ""
    return f"{m:.2f}{ratio}, {min(xs):.2f} to {max(xs):.2f}"


def table(summary):
    lines = []
    for wl, configs in summary.items():
        base = configs.get("rocksdb")
        bw = median(base["write"]) if base else None
        bs = median(base["space"]) if base else None
        lines += [
            f"### Workload {wl.upper()}",
            "",
            "| Configuration | runs | write amp: median (vs RocksDB), range | space amp: median (vs RocksDB), range | ops/s median |",
            "| --- | --- | --- | --- | --- |",
        ]
        for name, c in configs.items():
            is_base = name == "rocksdb"
            lines.append(
                f"| {name} | {len(c['write'])} | {cell(c['write'], None if is_base else bw)} "
                f"| {cell(c['space'], None if is_base else bs)} | {median(c['ops']) / 1000:.0f}k |"
            )
        lines.append("")
    return "\n".join(lines)


if __name__ == "__main__":
    print(table(summarize(sys.argv[1:])))
