"""Table of the compaction study (scripts/amp_study.sh): per workload and
configuration, the median and range of write and space amplification over
its runs, and the ratio of each median to RocksDB's.

Rows that record `rocksdb_stats` (Dec 10 on) name RocksDB's statistics
level ("rocksdb, statistics off"); the ratios are to RocksDB with statistics
off when it ran, else on. When every row has the operating system's
per-process byte count, write amplification is that count for every
configuration (RocksDB with statistics off has no count of its own), and
the table says so; otherwise it is each engine's own count.

With --after-settle the figures are the run phase's as read again after
the store settled (`run.after_settle`, from `--settle-after-run`); without
it, as read right after the run phase's last operation.

usage: python3 scripts/amp_study_table.py [--after-settle] <ycsb.jsonl>...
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
        if "rocksdb_stats" in r:
            return f"{r['engine']}, statistics {r['rocksdb_stats']}"
        return r["engine"]
    pick = {"rr": "round-robin", "min": "min-overlap"}[r["compaction_pick"]]
    return f"lsm, {r['compaction_threads']} thread(s), {pick}"


def figures(r, phase="run"):
    """The run phase's figures, or those read after its settle."""
    if phase == "after_settle":
        return r["run"]["after_settle"]
    return r["run"]


def process_write(r, phase="run"):
    if "run" in r:
        return figures(r, phase).get("process_write_amplification")
    return r.get("process_write_amplification")


def os_count(paths, phase="run"):
    """True when every row has the OS per-process write count."""
    rs = list(rows(paths))
    return bool(rs) and all(process_write(r, phase) is not None for r in rs)


def summarize(paths, phase="run"):
    """{workload: {config: {"write": [..], "space": [..], "ops": [..]}}}, in first-seen order."""
    out = {}
    by_os = os_count(paths, phase)
    for r in rows(paths):
        c = out.setdefault(r["workload"], {}).setdefault(
            config(r), {"write": [], "space": [], "ops": []}
        )
        if "run" in r:
            ph = figures(r, phase)
            space, ops = ph["space_amplification"], r["run"]["ops_per_sec"]
        else:  # the load-only workload reports its load phase
            ph = r["load"]
            space, ops = ph["space_amplification_after_settle"], ph["ops_per_sec"]
        c["write"].append(
            process_write(r, phase) if by_os else ph["write_amplification"]
        )
        c["space"].append(space)
        c["ops"].append(ops)
    return out


def cell(xs, base):
    m = median(xs)
    ratio = f" ({m / base:.2f}x)" if base else ""
    return f"{m:.2f}{ratio}, {min(xs):.2f} to {max(xs):.2f}"


BASES = ("rocksdb, statistics off", "rocksdb, statistics on", "rocksdb")


def table(summary, by_os=False):
    lines = []
    if by_os:
        lines += [
            "Write amplification: the operating system's per-process count, for every configuration.",
            "",
        ]
    for wl, configs in summary.items():
        base_name = next((b for b in BASES if b in configs), None)
        base = configs.get(base_name) if base_name else None
        bw = median(base["write"]) if base else None
        bs = median(base["space"]) if base else None
        lines += [
            f"### Workload {wl.upper()}",
            "",
            "| Configuration | runs | write amp: median (vs RocksDB), range | space amp: median (vs RocksDB), range | ops/s median |",
            "| --- | --- | --- | --- | --- |",
        ]
        for name, c in configs.items():
            is_base = name == base_name
            lines.append(
                f"| {name} | {len(c['write'])} | {cell(c['write'], None if is_base else bw)} "
                f"| {cell(c['space'], None if is_base else bs)} | {median(c['ops']) / 1000:.0f}k |"
            )
        lines.append("")
    return "\n".join(lines)


if __name__ == "__main__":
    args = sys.argv[1:]
    phase = "run"
    if args and args[0] == "--after-settle":
        phase, args = "after_settle", args[1:]
    print(table(summarize(args, phase), by_os=os_count(args, phase)))
