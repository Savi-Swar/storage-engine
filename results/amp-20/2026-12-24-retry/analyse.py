"""Outcome figures for the amp-20 retry, from the collected jobs.

The verdicts come from the frozen `score.py` alone; `summary.json` is its
--json output. This script reuses the Dec 23 analysis
(`../2026-12-23-scored/analyse.py`, imported and called, not copied) for
what both outcomes report: the checks, the end of the run phase, RocksDB's
position, stalls, bytes by output level and the attempts. It adds what the
retry's prediction asks for: its own expected table, each job's CPU and
this engine's write stalls beside its 10M ratios, and each cell's largest
ratio beside its Dec 23 value.

usage: python3 -I analyse.py [--json analysis.json]
"""

import importlib.util
import json
import statistics
import sys
from pathlib import Path

HERE = Path(__file__).resolve().parent
DEC23 = HERE.parent / "2026-12-23-scored"
SHA = "2b20a574b734bc9bc12f7ae3abb9485b315f6008"
BAR = 1.20
SIZES = (10_000_000, 1_000_000)
CONFIGS = ("lsm-1-rr", "lsm-1-min", "lsm-4-rr", "lsm-4-min")
RR = ("lsm-1-rr", "lsm-4-rr")
# prediction.md, "Expected": figure, cells, (median low, high), (single
# ratio low, high).
EXPECTED = {
    "write at 1M, all 8 cells": (
        "write",
        lambda c: c["size"] == 1_000_000,
        (1.01, 1.15),
        (0.90, 1.20),
    ),
    "write at 10M, min-overlap cells": (
        "write",
        lambda c: c["size"] == 10_000_000 and c["config"] not in RR,
        (0.98, 1.10),
        (0.94, 1.15),
    ),
    "write at 10M, round-robin cells": (
        "write",
        lambda c: c["size"] == 10_000_000 and c["config"] in RR,
        (1.00, 1.22),
        (0.93, 1.36),
    ),
    "space, all 16 cells": ("space", lambda c: True, (0.86, 1.06), (0.80, 1.10)),
}
# prediction.md, "Expected verdicts", claim 1: round-robin at 10M was within
# 1.07x where this engine stalled writers 400 times or more in the run, and
# above the bar (1 thread) where it stalled under 100 times.
FEW, MANY, NEAR = 100, 400, 1.07


def _load(name, path):
    spec = importlib.util.spec_from_file_location(name, path)
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


d23 = _load("amp20_analyse_dec23", DEC23 / "analyse.py")
# This module's own copy of the Dec 23 analysis, pointed at the retry's
# commit (its `analyse` passes SHA to the scorer's commit check).
d23.SHA = SHA
retry = _load("amp20_retry_score", HERE / "score.py")


def _summary(values):
    return {
        "n": len(values),
        "median": statistics.median(values),
        "min": min(values),
        "max": max(values),
    }


def engine_runs(dirs, cells):
    """Every run of this engine in `dirs`: its write ratio and its counters
    after the settle. `stalls` and `stall_secs` count from the start of the
    process, so they include the load phase (the field the unscored runs'
    table read); `load_stalls` is the count when the load had settled."""
    ratio = {
        (r["attempt"], c["size"], c["config"]): r["ratio"]
        for c in cells
        for r in c["write"]["ratios"]
    }
    runs = []
    for d in dirs:
        if not (d / "runs.tsv").exists():
            continue
        for size in SIZES:
            for cfg in CONFIGS:
                r = d23.row(d, size, cfg)
                es = r["run"]["after_settle"]["engine_stats"]
                runs.append(
                    {
                        "attempt": d.name,
                        "cpu": r["machine"]["cpu"],
                        "size": size,
                        "config": cfg,
                        "write_ratio": ratio[(d.name, size, cfg)],
                        "compactions": es["compactions"],
                        "trivial_moves": es["trivial_moves"],
                        "stalls": es["stalls"],
                        "stall_secs": es["stall_micros"] / 1e6,
                        "load_stalls": r["load"]["engine_stats_after_settle"]["stalls"],
                    }
                )
    return runs


def by_stalls(runs):
    """The 10M runs of each configuration, split by the run's stall count."""

    def band(rs):
        v = [r["write_ratio"] for r in rs]
        if not v:
            return {"n": 0}
        return {
            "n": len(v),
            "median": statistics.median(v),
            "min": min(v),
            "max": max(v),
            "above_bar": sum(x > BAR for x in v),
            "within_near": sum(x <= NEAR for x in v),
            "stalls": [min(r["stalls"] for r in rs), max(r["stalls"] for r in rs)],
            "load_stalls": [
                min(r["load_stalls"] for r in rs),
                max(r["load_stalls"] for r in rs),
            ],
            "stalls_after_load": [
                min(r["stalls"] - r["load_stalls"] for r in rs),
                max(r["stalls"] - r["load_stalls"] for r in rs),
            ],
            "cpus": sorted({r["cpu"] for r in rs}),
            "attempts": sorted({r["attempt"] for r in rs}),
        }

    ten = [r for r in runs if r["size"] == 10_000_000]
    return {
        cfg: {
            "few": band([r for r in ten if r["config"] == cfg and r["stalls"] < FEW]),
            "between": band(
                [r for r in ten if r["config"] == cfg and FEW <= r["stalls"] < MANY]
            ),
            "many": band(
                [r for r in ten if r["config"] == cfg and r["stalls"] >= MANY]
            ),
        }
        for cfg in CONFIGS
    }


def analyse(root=HERE / "scored"):
    out = d23.analyse(root)
    del out["against_expected"]  # the Dec 23 prediction's ranges, not this one's
    dirs = d23.attempt_dirs(root)
    scored = retry.score([retry.base.read_attempt(d) for d in dirs], SHA)
    if scored["score"] != out["score"]:
        raise SystemExit(
            "the Dec 23 analysis and the retry scorer disagree on the cells"
        )
    out["claims"] = scored["claims"]
    cells = out["score"]["cells"]

    expected = {}
    for name, (fig, keep, (mlo, mhi), (slo, shi)) in EXPECTED.items():
        group = [c for c in cells if keep(c)]
        medians = [c[fig]["median"] for c in group]
        singles = [r["ratio"] for c in group for r in c[fig]["ratios"]]
        expected[name] = {
            "figure": fig,
            "expected_median": [mlo, mhi],
            "expected_single": [slo, shi],
            "cells": len(group),
            "cell_medians": [min(medians), max(medians)],
            "singles": [min(singles), max(singles)],
            "medians_below": sum(m < mlo for m in medians),
            "medians_above": sum(m > mhi for m in medians),
            "singles_below": sum(v < slo for v in singles),
            "singles_above": sum(v > shi for v in singles),
            "n_singles": len(singles),
        }
    out["against_expected"] = expected

    runs = engine_runs(dirs, cells)
    out["engine_runs"] = runs
    out["engine_runs_by_config"] = {
        f"{size} {cfg}": {
            k: _summary(
                [r[k] for r in runs if r["size"] == size and r["config"] == cfg]
            )
            for k in (
                "compactions",
                "trivial_moves",
                "stalls",
                "stall_secs",
                "load_stalls",
            )
        }
        for size in SIZES
        for cfg in CONFIGS
    }
    # The stated mechanism, over the 10M runs.
    out["stalls_and_10m_ratios"] = by_stalls(runs)

    # Each cell beside its Dec 23 value, by the same scorer.
    score23 = d23.load_score()
    dirs23 = d23.attempt_dirs(DEC23 / "scored")
    then = score23.score([score23.read_attempt(d) for d in dirs23])
    then_cells = {(c["config"], c["workload"], c["size"]): c for c in then["cells"]}
    against = []
    for c in cells:
        t = then_cells[(c["config"], c["workload"], c["size"])]
        row = {"config": c["config"], "workload": c["workload"], "size": c["size"]}
        for fig in ("write", "space"):
            row[fig] = {
                "dec23_status": t[fig]["status"],
                "dec23_max": t[fig]["max"],
                "dec23_above_bar": t[fig]["above_bar"],
                "dec23_n": t[fig]["n"],
                "status": c[fig]["status"],
                "max": c[fig]["max"],
                "above_bar": c[fig]["above_bar"],
                "n": c[fig]["n"],
                "change": (
                    "regressed"
                    if t[fig]["status"] == "pass" and c[fig]["status"] != "pass"
                    else "improved"
                    if t[fig]["status"] != "pass" and c[fig]["status"] == "pass"
                    else "same verdict"
                ),
            }
        against.append(row)
    out["against_dec23"] = against
    # The Dec 23 jobs' 10M runs, read the same way: CPU, stalls, ratio.
    runs23 = [r for r in engine_runs(dirs23, then["cells"]) if r["size"] == 10_000_000]
    out["dec23_runs_10m"] = runs23
    out["dec23_stalls_and_10m_ratios"] = by_stalls(runs23)
    return out


def _cell(c):
    return f"{c['workload'].upper()} | {c['size']:,} | {c['config']}"


def _fig(x):
    above = f" ({x['above_bar']} above)" if x["above_bar"] else ""
    return f"{x['status']}{above}, {x['median']:.3f} ({x['min']:.3f} to {x['max']:.3f}), {x['n']}"


def _order(c):
    return (c["workload"], -c["size"], CONFIGS.index(c["config"]))


def _num(x, d=0):
    """A count or its median: thousands separators, a .5 median kept."""
    return f"{x:,.{max(d, 1)}f}" if x != int(x) or d else f"{int(x):,}"


def _jobs_table(runs):
    ten = {(r["attempt"], r["config"]): r for r in runs if r["size"] == 10_000_000}
    rows = [
        "| job | CPU | "
        + " | ".join(f"{cfg}: stalls, write ratio" for cfg in CONFIGS)
        + " |",
        "| --- | --- | " + " | ".join("---" for _ in CONFIGS) + " |",
    ]
    for a in sorted({a for a, _ in ten}):
        rows.append(
            f"| {a} | {ten[(a, CONFIGS[0])]['cpu']} | "
            + " | ".join(
                f"{ten[(a, cfg)]['stalls']:,}, {ten[(a, cfg)]['write_ratio']:.3f}"
                + (" **above**" if ten[(a, cfg)]["write_ratio"] > BAR else "")
                for cfg in CONFIGS
            )
            + " |"
        )
    return "\n".join(rows)


def _stalls_table(bands):
    rows = [
        "| configuration at 10,000,000 | under 100 stalls: runs, write ratios, above 1.20 | 100 to 399 stalls: runs | 400 or more stalls: runs, write ratios, above 1.20 |",
        "| --- | --- | --- | --- |",
    ]
    for cfg in CONFIGS:
        rows.append(
            f"| {cfg} | "
            + " | ".join(
                (
                    f"{b['n']}, {b['min']:.3f} to {b['max']:.3f}, {b['above_bar']}"
                    if b["n"]
                    else "0"
                )
                if k != "between"
                else str(b["n"])
                for k, b in bands[cfg].items()
            )
            + " |"
        )
    return "\n".join(rows)


def tables(out):
    """Every table in outcome.md, rendered from the analysis."""
    # The Dec 23 renderer, for the tables the two outcomes share; its own
    # expected table and cell table are not used here.
    shim = dict(out)
    shim["against_expected"] = {
        f"{fig} {size}": {
            "expected_median": [0, 0],
            "expected_single": [0, 0],
            "cell_medians": [0, 0],
            "singles": [0, 0],
            "medians_outside": 0,
            "singles_outside": 0,
            "n_singles": 0,
        }
        for fig, size in d23.EXPECTED
    }
    shared = d23.tables(shim)
    t = {k: shared[k] for k in ("attempts", "misses", "by_position", "end_of_run")}

    cells = sorted(out["score"]["cells"], key=_order)
    rows = [
        "| workload | operations | configuration | write: verdict, median (min to max), n | space: verdict, median (min to max), n |",
        "| --- | --- | --- | --- | --- |",
    ]
    rows += [f"| {_cell(c)} | {_fig(c['write'])} | {_fig(c['space'])} |" for c in cells]
    t["cells"] = "\n".join(rows)

    rows = [
        "| figure and cells | expected cell medians | measured cell medians | expected single ratios | measured single ratios | medians, single ratios |",
        "| --- | --- | --- | --- | --- | --- |",
    ]
    for name in EXPECTED:
        v = out["against_expected"][name]
        rows.append(
            f"| {name} | {v['expected_median'][0]:.2f}x to {v['expected_median'][1]:.2f}x | "
            f"{v['cell_medians'][0]:.3f}x to {v['cell_medians'][1]:.3f}x "
            f"({v['medians_below']} below, {v['medians_above']} above, of {v['cells']}) | "
            f"{v['expected_single'][0]:.2f}x to {v['expected_single'][1]:.2f}x | "
            f"{v['singles'][0]:.3f}x to {v['singles'][1]:.3f}x "
            f"({v['singles_below']} below, {v['singles_above']} above, of {v['n_singles']}) | "
            + ", ".join(
                "missed" if v[f"{k}_below"] or v[f"{k}_above"] else "held"
                for k in ("medians", "singles")
            )
            + " |"
        )
    t["expected"] = "\n".join(rows)

    t["jobs_10m"] = _jobs_table(out["engine_runs"])
    t["stalls"] = _stalls_table(out["stalls_and_10m_ratios"])
    t["dec23_jobs_10m"] = _jobs_table(out["dec23_runs_10m"])
    t["dec23_stalls"] = _stalls_table(out["dec23_stalls_and_10m_ratios"])

    rows = [
        "| workload | operations | configuration | write, Dec 23: verdict, largest | write, retry: verdict, largest | write | space, Dec 23: verdict, largest | space, retry: verdict, largest | space |",
        "| --- | --- | --- | --- | --- | --- | --- | --- | --- |",
    ]
    for c in sorted(out["against_dec23"], key=_order):
        rows.append(
            f"| {_cell(c)} | "
            + " | ".join(
                f"{c[fig]['dec23_status']}, {c[fig]['dec23_max']:.3f} | {c[fig]['status']}, {c[fig]['max']:.3f} | {c[fig]['change']}"
                for fig in ("write", "space")
            )
            + " |"
        )
    t["against_dec23"] = "\n".join(rows)

    rows = [
        "| configuration, operations | compactions | trivial moves | write stalls | stall time, s | stalls by the end of the load |",
        "| --- | --- | --- | --- | --- | --- |",
    ]
    for size in SIZES:
        for cfg in CONFIGS:
            v = out["engine_runs_by_config"][f"{size} {cfg}"]

            def rng(x, d=0):
                return f"{_num(x['median'], d)} ({_num(x['min'], d)} to {_num(x['max'], d)})"

            rows.append(
                f"| {cfg}, {size:,} | {rng(v['compactions'])} | {rng(v['trivial_moves'])} | "
                f"{rng(v['stalls'])} | {rng(v['stall_secs'], 1)} | {rng(v['load_stalls'])} |"
            )
    t["engine_runs"] = "\n".join(rows)
    return t


def main(argv):
    out = analyse()
    if "--json" in argv:
        # Without the scorer's own output, which is summary.json.
        rest = {k: v for k, v in out.items() if k not in ("score", "claims")}
        Path(argv[argv.index("--json") + 1]).write_text(
            json.dumps(rest, indent=1, sort_keys=True) + "\n"
        )
    for name, c in out["claims"].items():
        print(
            name,
            "met" if c["met"] else "not met",
            [
                (x["config"], x["workload"], x["size"], x["figure"], round(x["max"], 3))
                for x in c["cells"]
            ],
        )
    for name, table in tables(json.loads(json.dumps(out))).items():
        print(f"\n## {name}\n{table}")


if __name__ == "__main__":
    main(sys.argv[1:])
