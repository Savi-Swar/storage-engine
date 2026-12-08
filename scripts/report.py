#!/usr/bin/env python3 -I
"""Aggregate ycsb.jsonl into the README comparison table.

Standard library only. For each (engine, workload) cell: median over runs of
throughput and latency percentiles, plus the spread (max - min) / median of
throughput. A gap is marked "within noise" when the two engines'
run-to-run throughput ranges (min to max) overlap on that workload, and as
a measured gap otherwise. (An earlier version compared every gap with one
global floor, RocksDB's largest spread on any workload; that called C's
1.28x "within noise" although the ranges were far apart.)

Usage: report.py results/DATE/ycsb.jsonl [--readme README.md]
"""
import json
import statistics
import sys
from collections import defaultdict

START = "<!-- ycsb-table:start -->"
END = "<!-- ycsb-table:end -->"


def median(xs):
    return statistics.median(xs) if xs else float("nan")


def spread(xs):
    if len(xs) < 2:
        return 0.0
    m = median(xs)
    return (max(xs) - min(xs)) / m if m else 0.0


def fmt_k(x):
    return f"{x / 1000:.0f}k" if x >= 10_000 else f"{x:.0f}"


def main():
    path = sys.argv[1]
    readme = None
    if "--readme" in sys.argv:
        readme = sys.argv[sys.argv.index("--readme") + 1]
    rows = [json.loads(l) for l in open(path) if l.strip()]

    cells = defaultdict(list)  # (engine, workload) -> [row]
    for r in rows:
        cells[(r["engine"], r["workload"])].append(r)

    workloads = [w for w in "abcdef" if any(k[1] == w for k in cells)]
    engines = ["lsm", "rocksdb"]
    machine = rows[0]["machine"] if rows else {}
    meta = rows[0] if rows else {}

    def agg(engine, wl, field):
        vals = []
        for r in cells.get((engine, wl), []):
            v = r
            for f in field.split("."):
                v = v.get(f) if isinstance(v, dict) else None
                if v is None:
                    break
            if v is not None:
                vals.append(v)
        return vals

    runs = max((len(v) for k, v in cells.items() if k[1] in workloads), default=0)

    out = []
    os_name = machine.get("os", "?")
    if not os_name.startswith("Linux"):
        os_name = f"macOS {os_name}"
    out.append(f"Machine: {machine.get('cpu', '?')}, {machine.get('ncpu', '?')} cores, "
               f"{int(machine.get('mem_bytes', 0) or 0) >> 30} GiB RAM, {os_name}, "
               f"{machine.get('rustc', '?')}.")
    out.append(f"{meta.get('records', '?'):,} records x {meta.get('value_size', '?')} B values, "
               f"{meta.get('ops', '?'):,} operations per workload, {meta.get('threads', '?')} client threads, "
               f"`sync=false`, compression off, 64 MiB memtable, 256 MiB block cache, both engines. "
               f"Median of {runs} runs from a fresh load each; ± is the run-to-run spread "
               f"(max - min) / median. \"Within noise\" means the two engines' throughput ranges overlap.")
    out.append("")
    out.append("| Workload | Engine | Throughput (ops/s) | p50 (us) | p99 (us) | p99.9 (us) | Space amp | Write amp | vs RocksDB |")
    out.append("|---|---|---|---|---|---|---|---|---|")
    names = {"a": "A 50/50 read/update", "b": "B 95/5 read/update", "c": "C read-only",
             "d": "D 95/5 read/insert (latest)", "e": "E 95/5 scan/insert", "f": "F 50/50 read/RMW"}
    for wl in workloads:
        rocks_runs = agg("rocksdb", wl, "run.ops_per_sec")
        rocks_tp = median(rocks_runs)
        for engine in engines:
            tp = agg(engine, wl, "run.ops_per_sec")
            if not tp:
                continue
            tpm = median(tp)
            p50 = median(agg(engine, wl, "run.latency.p50_us"))
            p99 = median(agg(engine, wl, "run.latency.p99_us"))
            p999 = median(agg(engine, wl, "run.latency.p999_us"))
            sa = median(agg(engine, wl, "run.space_amplification"))
            wa = agg(engine, wl, "run.write_amplification")
            wa_s = f"{median(wa):.2f}" if wa else "n/a"
            if engine == "rocksdb" or not rocks_tp:
                rel = "reference" if engine == "rocksdb" else "n/a"
            else:
                ratio = rocks_tp / tpm
                overlap = min(tp) <= max(rocks_runs) and min(rocks_runs) <= max(tp)
                if overlap:
                    rel = f"within noise ({ratio:.2f}x)"
                elif ratio > 1:
                    rel = f"RocksDB {ratio:.2f}x faster"
                else:
                    rel = f"lsm {1 / ratio:.2f}x faster"
            label = names.get(wl, wl) if engine == engines[0] else ""
            out.append(f"| {label} | {engine} | {fmt_k(tpm)} (±{spread(tp) * 100:.0f}%) | {p50:.0f} | {p99:.0f} | {p999:.0f} | {sa:.2f} | {wa_s} | {rel} |")

    # Target checks.
    targets = []
    for engine in engines:
        for r in cells.get((engine, "load"), []):
            targets.append(f"| Load {r['records']:,} x {r['value_size']} B, {r['threads']} threads (one run) | {engine} | "
                           f"{fmt_k(r['load']['ops_per_sec'])} writes/s | p99 {r['load']['latency']['p99_us']:.0f} us | "
                           f"write amp {r['load'].get('write_amplification') or float('nan'):.2f} |")
        for r in cells.get((engine, "scan1m"), []):
            secs = r["scan"]["secs"]
            targets.append(f"| Full scan of {r['scan']['rows']:,} rows | {engine} | "
                           f"{min(secs) * 1000:.0f} ms best of {len(secs)} | {median(secs) * 1000:.0f} ms median | |")
    if targets:
        out.append("")
        out.append("Roadmap target checks (same machine, same build):")
        out.append("")
        out.append("| Check | Engine | Result | | |")
        out.append("|---|---|---|---|---|")
        out.extend(targets)

    table = "\n".join(out)
    print(table)
    if readme:
        text = open(readme).read()
        if START in text and END in text:
            pre, rest = text.split(START, 1)
            _, post = rest.split(END, 1)
            text = pre + START + "\n" + table + "\n" + END + post
            open(readme, "w").write(text)
            print(f"\nREADME table updated in {readme}", file=sys.stderr)
        else:
            print(f"\nmarkers {START} / {END} not found in {readme}", file=sys.stderr)


if __name__ == "__main__":
    main()
