"""Outcome figures for the amp-20 scored study, from the collected jobs.

Runs the frozen `score.py` over every attempt in `scored/` (the verdict
comes from it alone), then adds what the outcome reports beside the
verdict: medians and ranges against the prediction's expected table,
ratios by RocksDB's position, end-of-run ratios, load-phase write
amplification, stalls, and, for every settled write ratio above 1.20,
both engines' compactions and bytes written per output level, to answer
the prediction's compaction-granularity question.

usage: python3 -I analyse.py [--json summary.json]
"""

import importlib.util
import json
import re
import statistics
import sys
from pathlib import Path

HERE = Path(__file__).resolve().parent
SHA = "df1259a92aef561b24ab5424b1c31551c76f6a1a"
BAR = 1.20
SIZES = (10_000_000, 1_000_000)
CONFIGS = ("lsm-1-rr", "lsm-1-min", "lsm-4-rr", "lsm-4-min")
# The prediction's "Expected figures" table: (median low, median high,
# single low, single high).
EXPECTED = {
    ("write", 10_000_000): (0.98, 1.18, 0.92, 1.25),
    ("space", 10_000_000): (0.92, 1.10, 0.85, 1.20),
    ("write", 1_000_000): (1.00, 1.30, 0.95, 1.40),
    ("space", 1_000_000): (0.92, 1.10, 0.88, 1.15),
}


def load_score():
    spec = importlib.util.spec_from_file_location("amp20_score", HERE / "score.py")
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


def attempt_dirs(root):
    return sorted(d for d in root.iterdir() if d.is_dir() and (d / "job.txt").exists())


def row(attempt_dir, size, cfg):
    return json.loads((attempt_dir / "rows" / f"{size}-{cfg}.json").read_text())


# RocksDB's compaction table labels its byte columns "GB" but divides by
# 2^30 (its Sum row's size matches the directory in binary units), and
# prints them to 0.1. Everything here is converted to decimal GB (1e9
# bytes), this engine's unit; the printed values are kept as `*_gib`.
GIB = 2**30 / 1e9
# A run that wrote less than this into L2 and below did almost no L1-to-L2
# rewriting.
LOW_L2_GB = 0.05


def rocksdb_levels(cfstats):
    """Per output level from RocksDB's first compaction table: count, and
    bytes written, moved, read from the input level (Rn) and read from the
    output level (Rnp1), in decimal GB, from values printed in GiB to 0.1."""
    out = {}
    for line in cfstats.split("** Compaction Stats")[1].splitlines():
        f = line.split()
        if f and re.fullmatch(r"L\d", f[0]):
            printed = {"write": float(f[8]), "moved": float(f[10]), "read_input": float(f[6]), "read_parent": float(f[7])}
            out[int(f[0][1:])] = {"compactions": int(f[16])}
            for k, v in printed.items():
                out[int(f[0][1:])][f"{k}_gb"] = v * GIB
                out[int(f[0][1:])][f"{k}_gib"] = v
    return out


def rocksdb_stalls(r):
    cf = r["run"]["after_settle"]["engine_stats"]["cfstats"]
    m = re.search(r"total-delays: (\d+), total-stops: (\d+)", cf)
    return {"delays": int(m.group(1)), "stops": int(m.group(2))}


def summarize(values):
    return {
        "n": len(values),
        "median": statistics.median(values),
        "min": min(values),
        "max": max(values),
        "above_bar": sum(not v <= BAR for v in values),
    }


def analyse(root=HERE / "scored"):
    score = load_score()
    dirs = attempt_dirs(root)
    attempts = [score.read_attempt(d) for d in dirs]
    s = score.score(attempts, commit=SHA)
    by_name = {d.name: d for d in dirs}

    # Against the expected table: cell medians and single ratios.
    expected = {}
    for (fig, size), (mlo, mhi, slo, shi) in EXPECTED.items():
        cells = [c for c in s["cells"] if c["size"] == size]
        medians = [c[fig]["median"] for c in cells]
        singles = [r["ratio"] for c in cells for r in c[fig]["ratios"]]
        expected[f"{fig} {size}"] = {
            "expected_median": [mlo, mhi],
            "expected_single": [slo, shi],
            "cell_medians": [min(medians), max(medians)],
            "singles": [min(singles), max(singles)],
            "medians_outside": sum(not mlo <= m <= mhi for m in medians),
            "singles_outside": sum(not slo <= v <= shi for v in singles),
            "n_singles": len(singles),
        }

    # Ratios by RocksDB's position in the job.
    by_position = {}
    for fig in ("write", "space"):
        for size in SIZES:
            for pos in range(5):
                v = [
                    r["ratio"]
                    for c in s["cells"]
                    if c["size"] == size
                    for r in c[fig]["ratios"]
                    if r["rocksdb_position"] == pos
                ]
                by_position[f"{fig} {size} position {pos}"] = summarize(v)

    # End of the run phase, before the settle (reported, not scored).
    end = {}
    for fig in ("write", "space"):
        for size in SIZES:
            v = [e[fig] for e in s["end_of_run"] if e["size"] == size]
            end[f"{fig} {size}"] = summarize(v)

    # Load-phase write amplification (this engine's own count; RocksDB's
    # is null with statistics off and the rows hold no operating-system
    # count for the load alone) and write stalls per run. This engine's
    # stall count is its own; RocksDB's is its cfstats total-delays plus
    # total-stops. They are counted differently and not compared.
    load = {}
    stalls = {}
    for cfg in CONFIGS + ("rocksdb",):
        lw, st = [], []
        for d in by_name.values():
            if not (d / "runs.tsv").exists():
                continue
            for size in SIZES:
                r = row(d, size, cfg)
                if cfg == "rocksdb":
                    rs = rocksdb_stalls(r)
                    st.append(rs["delays"] + rs["stops"])
                else:
                    st.append(r["run"]["after_settle"]["engine_stats"]["stalls"])
                    lw.append(round(r["load"]["write_amplification"], 2))
        if lw:
            # The same load gives one of two values; the cause is not
            # determined here (the load's compaction count does not
            # separate them).
            load[cfg] = {f"{v:.2f}": lw.count(v) for v in sorted(set(lw))}
        stalls[cfg] = {"median": statistics.median(st), "min": min(st), "max": max(st), "n": len(st)}

    # Granularity: every settled write ratio above the bar.
    misses = []
    for c in s["cells"]:
        for r in c["write"]["ratios"]:
            if r["ratio"] <= BAR:
                continue
            d = by_name[r["attempt"]]
            lsm = row(d, c["size"], c["config"])
            rdb = row(d, c["size"], "rocksdb")
            es = lsm["run"]["after_settle"]["engine_stats"]
            rl = rocksdb_levels(rdb["run"]["after_settle"]["engine_stats"]["cfstats"])
            lv = {
                lvl: {
                    "compactions": e["compactions"],
                    "write_gb": e["write_bytes"] / 1e9,
                    "moved_gb": e["moved_bytes"] / 1e9,
                    "read_input_gb": e["read_input_bytes"] / 1e9,
                    "read_parent_gb": e["read_parent_bytes"] / 1e9,
                }
                for lvl, e in enumerate(es["compaction_by_level"])
                if e["compactions"] or e["moved_bytes"]
            }
            lsm_bytes = lsm["run"]["after_settle"]["process_bytes_written_total"]
            rdb_bytes = rdb["run"]["after_settle"]["process_bytes_written_total"]
            more = {
                lvl: lv.get(lvl, {}).get("compactions", 0)
                - rl.get(lvl, {}).get("compactions", 0)
                for lvl in (1, 2)
            }
            misses.append(
                {
                    "attempt": r["attempt"],
                    "workload": c["workload"],
                    "size": c["size"],
                    "config": c["config"],
                    "ratio": r["ratio"],
                    "rocksdb_position": r["rocksdb_position"],
                    "extra_gb": (lsm_bytes - rdb_bytes) / 1e9,
                    "flush_gb": {
                        "lsm": es["flush_bytes"] / 1e9,
                        "rocksdb": rl[0]["write_gb"],
                    },
                    "lsm_levels": lv,
                    "rocksdb_levels": {
                        k: v
                        for k, v in rl.items()
                        if k > 0 and (v["compactions"] or v["moved_gb"])
                    },
                    "more_compactions_than_rocksdb": more,
                    "l1_write_minus_rocksdb_gb": lv.get(1, {}).get("write_gb", 0.0) - rl.get(1, {}).get("write_gb", 0.0),
                    "l2_down_write_minus_rocksdb_gb": sum(v["write_gb"] for k, v in lv.items() if k >= 2)
                    - sum(v["write_gb"] for k, v in rl.items() if k >= 2),
                    "lsm_trivial_moves": es["trivial_moves"],
                    "lsm_compactions_all_levels": es["compactions"],
                    "rocksdb_compactions_all_levels": sum(
                        v["compactions"] for k, v in rl.items() if k > 0
                    ),
                }
            )

    # Bytes by output level, every run: written into L1, and written,
    # moved and read (input level, output level) into L2 and below; this
    # engine against RocksDB's table, decimal GB; medians and ranges per
    # configuration and size.
    by_level = {}
    ratio_of = {
        (r["attempt"], c["size"], c["config"]): r["ratio"] for c in s["cells"] for r in c["write"]["ratios"]
    }
    low_l2_runs = []
    for size in SIZES:
        for cfg in CONFIGS:
            cols = {k: [] for k in ("lsm_l1", "lsm_l2_write", "lsm_l2_moved", "lsm_l2_read_input", "lsm_l2_read_parent",
                                    "rdb_l1", "rdb_l2_write", "rdb_l2_moved", "rdb_l2_read_input", "rdb_l2_read_parent")}
            for d in by_name.values():
                if not (d / "runs.tsv").exists():
                    continue
                cl = row(d, size, cfg)["run"]["after_settle"]["engine_stats"]["compaction_by_level"]
                rl = rocksdb_levels(row(d, size, "rocksdb")["run"]["after_settle"]["engine_stats"]["cfstats"])
                cols["lsm_l1"].append(cl[1]["write_bytes"] / 1e9)
                l2 = sum(e["write_bytes"] for e in cl[2:]) / 1e9
                if l2 < LOW_L2_GB:
                    low_l2_runs.append(
                        {"attempt": d.name, "size": size, "config": cfg, "l2_down_write_gb": l2, "write_ratio": ratio_of[(d.name, size, cfg)]}
                    )
                cols["rdb_l1"].append(rl.get(1, {}).get("write_gb", 0.0))
                for k, field in (("write", "write_bytes"), ("moved", "moved_bytes"), ("read_input", "read_input_bytes"), ("read_parent", "read_parent_bytes")):
                    cols[f"lsm_l2_{k}"].append(sum(e[field] for e in cl[2:]) / 1e9)
                    cols[f"rdb_l2_{k}"].append(sum(v[f"{k}_gb"] for lvl, v in rl.items() if lvl >= 2))
            by_level[f"{size} {cfg}"] = {k: summarize(v) for k, v in cols.items()}

    # The prediction's two checks, over every run of this engine.
    own, off = [], []
    for d in by_name.values():
        if not (d / "runs.tsv").exists():
            continue
        for size in SIZES:
            for cfg in CONFIGS:
                a = row(d, size, cfg)["run"]["after_settle"]
                own.append(a["process_bytes_written_total"] / a["bytes_written_total"])
                off.append(a["disk_bytes"] - sum(b for _, b in a["engine_stats"]["levels"]))
    a1 = row(by_name["a-1"], 1_000_000, "rocksdb")["run"]["after_settle"]
    sum_gib = re.search(r"\n Sum\s+\S+\s+([\d.]+) GB", a1["engine_stats"]["cfstats"])
    l1l2 = [m["extra_gb"] - m["l1_write_minus_rocksdb_gb"] - m["l2_down_write_minus_rocksdb_gb"] for m in misses]
    checks = {
        "rocksdb_unit": {
            "run": "a-1 1000000 rocksdb",
            "disk_bytes": a1["disk_bytes"],
            "sum_size_printed": float(sum_gib.group(1)),
            "disk_gib": a1["disk_bytes"] / 2**30,
            "disk_gb": a1["disk_bytes"] / 1e9,
            "misses_extra_minus_l1_l2_differences_gb": [min(l1l2), max(l1l2)],
        },
        "runs": len(own),
        "process_over_own": [min(own), max(own)],
        "off_tree_bytes": [min(off), max(off)],
    }

    tests = {}
    for name, d in by_name.items():
        m = re.search(r"test result: \w+\. (\d+) passed; (\d+) failed", (d / "logs" / "tests.log").read_text())
        tests[name] = {"passed": int(m.group(1)), "failed": int(m.group(2))}
    runs_total = sum(len(list((d / "rows").glob("*.json"))) for d in by_name.values() if (d / "rows").exists())

    runners = {}
    for name, d in by_name.items():
        cpu = next(
            (
                l.split(":", 1)[1].strip()
                for l in (d / "machine.txt").read_text().splitlines()
                if l.startswith("Model name")
            ),
            None,
        )
        label = re.search(r"labels (\S+)", (d / "offload_run.txt").read_text())
        run = re.search(r"offload run (\d+)", (d / "offload_run.txt").read_text())
        runners[name] = {
            "cpu": cpu,
            "label": label.group(1) if label else None,
            "offload_run": run.group(1) if run else None,
            "job_rc": int((d / "job_rc.txt").read_text()),
            "harness_tests": tests[name],
        }

    return {
        "commit": SHA,
        "score": s,
        "against_expected": expected,
        "by_rocksdb_position": by_position,
        "end_of_run": end,
        "load_write_amplification": load,
        "stalls_per_run": stalls,
        "write_misses": misses,
        "write_by_output_level": by_level,
        "low_l2_runs": low_l2_runs,
        "runs_total": runs_total,
        "checks": checks,
        "attempts": runners,
    }


def _fig(x):
    above = f" ({x['above_bar']} above)" if x["above_bar"] else ""
    return f"{x['status']}{above}, {x['median']:.3f} ({x['min']:.3f} to {x['max']:.3f})"


def _rng(x, d=2):
    return f"{x['median']:.{d}f} ({x['min']:.{d}f} to {x['max']:.{d}f})"


ORDER = {c: i for i, c in enumerate(CONFIGS)}


def tables(out):
    """Every table in outcome.md, rendered from the summary."""
    s = out["score"]
    t = {}
    rows = ["| workload | operations | configuration | write: verdict, median (min to max) | space: verdict, median (min to max) |",
            "| --- | --- | --- | --- | --- |"]
    for c in sorted(s["cells"], key=lambda c: (c["workload"], -c["size"], ORDER[c["config"]])):
        rows.append(f"| {c['workload'].upper()} | {c['size']:,} | {c['config']} | {_fig(c['write'])} | {_fig(c['space'])} |")
    t["cells"] = rows
    rows = ["| figure | expected cell medians | measured cell medians | expected single ratios | measured single ratios |",
            "| --- | --- | --- | --- | --- |"]
    for (fig, size) in EXPECTED:
        v = out["against_expected"][f"{fig} {size}"]
        rows.append(
            f"| {fig}, {size:,} settled | {v['expected_median'][0]:.2f}x to {v['expected_median'][1]:.2f}x | "
            f"{v['cell_medians'][0]:.3f}x to {v['cell_medians'][1]:.3f}x ({v['medians_outside']} of 8 outside) | "
            f"{v['expected_single'][0]:.2f}x to {v['expected_single'][1]:.2f}x | "
            f"{v['singles'][0]:.3f}x to {v['singles'][1]:.3f}x ({v['singles_outside']} of {v['n_singles']} outside) |"
        )
    t["expected"] = rows
    rows = ["| attempt | ratio | RocksDB position | extra bytes vs RocksDB, GB | into L1: compactions, GB written (this engine / RocksDB) | into L2, this engine: compactions, trivial moves, GB written, moved, read from L1, read from L2 | into L2, RocksDB: compactions, GB written, moved, read from L1, read from L2 |",
            "| --- | --- | --- | --- | --- | --- | --- |"]
    for m in out["write_misses"]:
        l1, l2 = m["lsm_levels"]["1"], m["lsm_levels"]["2"]
        r1, r2 = m["rocksdb_levels"]["1"], m["rocksdb_levels"]["2"]
        rows.append(
            f"| {m['attempt']} {m['config']} | {m['ratio']:.3f} | {m['rocksdb_position']} | {m['extra_gb']:.2f} | "
            f"{l1['compactions']}, {l1['write_gb']:.2f} / {r1['compactions']}, {r1['write_gb']:.2f} | "
            f"{l2['compactions']}, {m['lsm_trivial_moves']}, {l2['write_gb']:.2f}, {l2['moved_gb']:.2f}, {l2['read_input_gb']:.2f}, {l2['read_parent_gb']:.2f} | "
            f"{r2['compactions']}, {r2['write_gb']:.2f}, {r2['moved_gb']:.2f}, {r2['read_input_gb']:.2f}, {r2['read_parent_gb']:.2f} |"
        )
    t["misses"] = rows
    rows = ["| configuration, operations | into L1, GB written: this engine / RocksDB | into L2 and below, this engine: GB written, moved, read from the level above, read from L2 and below | into L2 and below, RocksDB: GB written, moved, read from the level above, read from L2 and below |",
            "| --- | --- | --- | --- |"]
    for size in SIZES:
        for cfg in CONFIGS:
            v = out["write_by_output_level"][f"{size} {cfg}"]
            rows.append(
                f"| {cfg}, {size:,} | {_rng(v['lsm_l1'])} / {_rng(v['rdb_l1'])} | "
                + ", ".join(_rng(v[f"lsm_l2_{k}"]) for k in ("write", "moved", "read_input", "read_parent"))
                + " | "
                + ", ".join(_rng(v[f"rdb_l2_{k}"]) for k in ("write", "moved", "read_input", "read_parent"))
                + " |"
            )
    t["by_level"] = rows
    rows = ["| operations | figure | RocksDB position 0 | 1 | 2 | 3 | 4 |", "| --- | --- | --- | --- | --- | --- | --- |"]
    for size in SIZES:
        for fig in ("write", "space"):
            r = [out["by_rocksdb_position"][f"{fig} {size} position {p}"] for p in range(5)]
            rows.append(f"| {size:,} | {fig} | " + " | ".join(f"{x['median']:.3f} ({x['n']}, {x['above_bar']} above)" for x in r) + " |")
    t["by_position"] = rows
    rows = ["| operations | figure | median | min to max | above 1.20 |", "| --- | --- | --- | --- | --- |"]
    for size in SIZES:
        for fig in ("write", "space"):
            v = out["end_of_run"][f"{fig} {size}"]
            rows.append(f"| {size:,} | {fig} | {v['median']:.3f} | {v['min']:.3f} to {v['max']:.3f} | {v['above_bar']} of {v['n']} |")
    t["end_of_run"] = rows
    rows = ["| attempt | offload run | runner image | CPU | job exit |", "| --- | --- | --- | --- | --- |"]
    for name, a in out["attempts"].items():
        rows.append(f"| {name} | {a['offload_run']} | `{a['label']}` | {a['cpu']} | {a['job_rc']} |")
    t["attempts"] = rows
    return {k: "\n".join(v) for k, v in t.items()}


def main(argv):
    out = analyse()
    text = json.dumps(out, indent=1, sort_keys=True) + "\n"
    if "--json" in argv:
        Path(argv[argv.index("--json") + 1]).write_text(text)
    s = out["score"]
    print("row met:", s["row_met"], s["passes_by_figure_and_size"])
    for c in s["cells"]:
        for fig in ("write", "space"):
            x = c[fig]
            print(
                f"{c['workload']} {c['size']:>8} {c['config']:<9} {fig:<5} {x['status']:<10} "
                f"n {x['n']} median {x['median']:.3f} min {x['min']:.3f} max {x['max']:.3f} above {x['above_bar']}"
            )
    for k, v in out["against_expected"].items():
        print(k, v)
    for m in out["write_misses"]:
        print(
            m["attempt"],
            m["size"],
            m["config"],
            f"{m['ratio']:.3f}",
            "pos",
            m["rocksdb_position"],
            f"extra {m['extra_gb']:.2f} GB",
            "more L1/L2",
            m["more_compactions_than_rocksdb"],
        )


if __name__ == "__main__":
    main(sys.argv[1:])
