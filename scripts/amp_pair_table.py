"""Tables for docs/amplification.md from a paired amp study.

A paired study (scripts/amp_study.sh with AMP_BASE) runs every
configuration on two builds, back to back on one runner: the head's rows go
to <dir>/ycsb.jsonl and the base's to <dir>/base/ycsb.jsonl. This prints,
per workload and configuration, the median and range of each build's write
and space amplification and where the bytes were written, as fractions of
the bytes the client wrote.

RocksDB rows without its statistics (`rocksdb_stats` off) have no
breakdown of where its bytes went and are left out; a paired study
compares two builds of this engine, and RocksDB's row is the same in both.

usage: python3 scripts/amp_pair_table.py <dir> [<dir> ...] [--json]
"""

import json
import sys
from pathlib import Path
from statistics import median


def rows(path):
    return [
        json.loads(line) for line in Path(path).read_text().splitlines() if line.strip()
    ]


def config(r):
    if r["engine"] != "lsm":
        if "rocksdb_stats" in r:
            return f"{r['engine']}, statistics {r['rocksdb_stats']}"
        return r["engine"]
    return f"{r['compaction_threads']} thread{'s' if r['compaction_threads'] > 1 else ''}, {r['compaction_pick']}"


def parts(r):
    """One run's figures. Bytes are over the whole run (load and run), as
    fractions of the bytes the client wrote in it."""
    e, phase = r["engine_stats"], r.get("run") or r["load"]
    wrote = phase["logical_bytes_written_total"]
    if r["engine"] == "lsm":
        log, flush, comp = e["wal_bytes"], e["flush_bytes"], e["compaction_write_bytes"]
        stalls = e["stalls"]
    else:
        log, flush = e["rocksdb.wal.bytes"], e["rocksdb.flush.write.bytes"]
        comp, stalls = e["rocksdb.compact.write.bytes"], None
    return {
        "log": log / wrote,
        "flush": flush / wrote,
        "compaction": comp / wrote,
        "write_amp": phase["write_amplification"],
        "space_amp": phase.get(
            "space_amplification", r["load"].get("space_amplification_after_settle")
        ),
        "ops_per_sec": phase["ops_per_sec"],
        "stalls": stalls,
    }


def summarize(directory):
    """{(workload, configuration): {"base": {...}, "head": {...}}}, each
    figure as {"median", "min", "max", "n"}."""
    out = {}
    d = Path(directory)
    for build, path in (
        ("head", d / "ycsb.jsonl"),
        ("base", d / "base" / "ycsb.jsonl"),
    ):
        groups = {}
        for r in rows(path):
            if r["engine"] != "lsm" and "rocksdb.wal.bytes" not in r["engine_stats"]:
                continue
            groups.setdefault((r["workload"], config(r)), []).append(parts(r))
        for key, runs in groups.items():
            figures = {}
            for name in (
                "log",
                "flush",
                "compaction",
                "write_amp",
                "space_amp",
                "ops_per_sec",
            ):
                xs = [x[name] for x in runs]
                figures[name] = {
                    "median": median(xs),
                    "min": min(xs),
                    "max": max(xs),
                    "n": len(xs),
                }
            figures["stalls"] = [x["stalls"] for x in runs]
            out.setdefault(key, {})[build] = figures
    return out


def apart(a, b):
    """True when two figures' ranges do not overlap."""
    return a["max"] < b["min"] or b["max"] < a["min"]


def cell(f):
    return f"{f['median']:.2f} ({f['min']:.2f} to {f['max']:.2f})"


def table(summary):
    lines = [
        "| Workload | Configuration | write amp, base | write amp, head | space amp, base | space amp, head | flush, base | flush, head | compaction, base | compaction, head |",
        "| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |",
    ]
    for (workload, cfg), builds in summary.items():
        b, h = builds.get("base"), builds.get("head")
        if not b or not h:
            continue

        def pair(name, b=b, h=h):
            mark = "" if not apart(b[name], h[name]) else " \\*"
            return f"{cell(b[name])} | {cell(h[name])}{mark}"

        lines.append(
            f"| {workload.upper()} | {cfg} | {pair('write_amp')} | {pair('space_amp')} | "
            f"{b['flush']['median']:.2f} | {h['flush']['median']:.2f} | "
            f"{pair('compaction')} |"
        )
    lines.append("")
    lines.append("\\* the two builds' ranges do not overlap.")
    return "\n".join(lines)


def main(argv):
    as_json = "--json" in argv
    dirs = [a for a in argv if a != "--json"]
    if not dirs:
        print(__doc__)
        return 2
    for d in dirs:
        s = summarize(d)
        if as_json:
            print(json.dumps({f"{w}/{c}": v for (w, c), v in s.items()}, indent=1))
        else:
            print(f"### {d}\n\n{table(s)}\n")
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
