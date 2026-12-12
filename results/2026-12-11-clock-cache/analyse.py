"""Order-split analysis of the CLOCK block cache A/B (clock, base, RocksDB).

Usage: python3 -I results/2026-12-11-clock-cache/analyse.py
Reads each runner-*/run-*.txt log (rows from its "== raw <arm>" sections,
run order from its "== run" lines) and writes summary.json next to this file.
"""

import json
import re
from pathlib import Path
from statistics import median

HERE = Path(__file__).parent
CLOCK = "404af071f19b275302600e87b560b3d2db6c33a8"
BASE = "11ff9927d394828cf2ce9dd8e996277a638e6815"
ARMS = ("clock", "base", "rocks")
CONDS = [("a", 8), ("b", 8), ("c", 8), ("c", 4), ("d", 8), ("e", 8), ("e", 4), ("f", 8)]
ORDERS = {
    1: ("clock", "base", "rocks"),
    2: ("clock", "rocks", "base"),
    3: ("base", "clock", "rocks"),
    4: ("base", "rocks", "clock"),
    5: ("rocks", "clock", "base"),
    6: ("rocks", "base", "clock"),
}
SCORED = {"a": "read", "b": "read", "c": "read", "d": "read", "e": "scan", "f": "read"}
WRITES = {"a": "update", "b": "update", "d": "insert", "e": "insert", "f": "rmw"}


def load(d: Path):
    log = next(d.glob("run-*.txt")).read_text()
    cpu = re.search(r"^Model name:\s+(.*)$", log, re.MULTILINE)[1].strip()
    cls = re.search(r"^CLASS .*$", log, re.MULTILINE)[0]
    runs = {}
    for arm in ARMS:
        sect = re.search(rf"^== raw {arm}\n(.*?)(?=^== |^COMPLETE)", log, re.MULTILINE | re.DOTALL)[1]
        for line in sect.splitlines():
            r = json.loads(line)
            assert r["commit"] == (CLOCK if arm == "clock" else BASE), (arm, r["commit"])
            assert (r["engine"] == "rocksdb") == (arm == "rocks")
            assert r["records"] == r["ops"] == 1_000_000
            if arm != "rocks":
                assert r["settle_l0_empty"] is True, (arm, r["workload"], r["seed"])
            key = (r["workload"], r["threads"], arm, r["seed"])
            assert key not in runs, key
            runs[key] = r
    assert len(runs) == len(CONDS) * 3 * 6, len(runs)
    seen = {}
    # The "== order" dump at the end repeats these lines; read the live ones.
    live = log[: log.index("\n== rows\n")]
    for m in re.finditer(r"^== run rd=(\d) wl=(\w) th=(\d) arm=(\w+)", live, re.MULTILINE):
        rd, wl, th, arm = int(m[1]), m[2], int(m[3]), m[4]
        seen.setdefault((rd, wl, th), []).append(arm)
    assert len(seen) == 6 * len(CONDS)
    assert all(tuple(v) == ORDERS[k[0]] for k, v in seen.items())
    return cpu, cls, runs


def tput(r):
    return r["run"]["ops_per_sec"]


def p99(op):
    return lambda r: r["run"]["per_op"][op]["p99_us"]


def analyse(runs):
    def ratio(c, num, den, f, rounds):
        wl, th = c
        return median(f(runs[(wl, th, num, s)]) for s in rounds) / median(
            f(runs[(wl, th, den, s)]) for s in rounds
        )

    def split(c, num, den, f):
        first = [s for s, o in ORDERS.items() if o.index(num) < o.index(den)]
        second = [s for s in ORDERS if s not in first]
        a, b = ratio(c, num, den, f, first), ratio(c, num, den, f, second)
        return {
            "all": ratio(c, num, den, f, list(ORDERS)),
            "num_first": a,
            "num_second": b,
            "side": "above" if min(a, b) > 1 else "below" if max(a, b) < 1 else "none",
        }

    name = lambda c: f"{c[0]}{c[1]}"
    out = {"comparisons": {}, "medians": {}}
    for num, den in (("clock", "base"), ("clock", "rocks"), ("base", "rocks")):
        out["comparisons"][f"{num}_over_{den}"] = {
            "throughput": {name(c): split(c, num, den, tput) for c in CONDS},
            "scored_p99": {name(c): split(c, num, den, p99(SCORED[c[0]])) for c in CONDS},
            "write_p99": {
                name(c): split(c, num, den, p99(WRITES[c[0]])) for c in CONDS if c[0] in WRITES
            },
        }
    for c in CONDS:
        wl, th = c
        out["medians"][name(c)] = {
            arm: {
                "ops_per_sec": median(tput(runs[(wl, th, arm, s)]) for s in ORDERS),
                "scored_p99_us": median(p99(SCORED[wl])(runs[(wl, th, arm, s)]) for s in ORDERS),
                "scored_p99_us_range": [
                    min(p99(SCORED[wl])(runs[(wl, th, arm, s)]) for s in ORDERS),
                    max(p99(SCORED[wl])(runs[(wl, th, arm, s)]) for s in ORDERS),
                ],
            }
            for arm in ARMS
        }
    cb = out["comparisons"]["clock_over_base"]
    cr = out["comparisons"]["clock_over_rocks"]
    worse = [
        f"{m} {k}"
        for m in ("scored_p99",)
        for k, x in cb[m].items()
        if min(x["num_first"], x["num_second"]) > 1.1
    ] + [
        f"throughput {k}"
        for k, x in cb["throughput"].items()
        if max(x["num_first"], x["num_second"]) < 0.9
    ]
    e_ins = cb["write_p99"]["e8"]
    out["rule"] = {
        "c8_clock_over_rocks_both_orders_le_1.1": max(cr["scored_p99"]["c8"]["num_first"], cr["scored_p99"]["c8"]["num_second"]) <= 1.1,
        "c8_clock_over_base_both_orders_le_0.5": max(cb["scored_p99"]["c8"]["num_first"], cb["scored_p99"]["c8"]["num_second"]) <= 0.5,
        "worse_than_main_by_10pct_both_orders": worse,
        "e8_insert_p99_above_1.25_both_orders": min(e_ins["num_first"], e_ins["num_second"]) > 1.25,
    }
    return out


def main() -> None:
    summary = {}
    for d in sorted(HERE.glob("runner-*")):
        cpu, cls, runs = load(d)
        summary[d.name] = {"cpu": cpu, "class": cls, **analyse(runs)}
    (HERE / "summary.json").write_text(json.dumps(summary, indent=1) + "\n")
    for name, s in summary.items():
        print(name, s["cpu"], "|", s["class"])
        for pair in ("clock_over_base", "clock_over_rocks"):
            c = s["comparisons"][pair]
            for m in ("throughput", "scored_p99", "write_p99"):
                print(" ", pair, m, "  ".join(
                    f"{k} {x['all']:.2f} ({x['num_first']:.2f}/{x['num_second']:.2f}) {x['side']}"
                    for k, x in c[m].items()))
        print("  medians p99", {k: {a: round(v[a]["scored_p99_us"], 1) for a in ARMS} for k, v in s["medians"].items()})
        print("  rule", s["rule"])


if __name__ == "__main__":
    main()
