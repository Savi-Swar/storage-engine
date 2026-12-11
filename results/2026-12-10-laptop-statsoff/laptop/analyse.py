"""Order-split analysis of the laptop YCSB run, RocksDB statistics on and off.

Usage, from this directory: python3 -I analyse.py .  (writes summary.json)
"""

import json
import sys
from pathlib import Path
from statistics import median

# Round r ran the three arms of every workload in the r-th of these orders
# (laptop_statsoff.sh's perms; the round is the row's seed).
ORDERS = {
    1: ("lsm", "on", "off"),
    2: ("lsm", "off", "on"),
    3: ("on", "lsm", "off"),
    4: ("on", "off", "lsm"),
    5: ("off", "lsm", "on"),
    6: ("off", "on", "lsm"),
}
WORKLOADS = "abcdef"

d = Path(sys.argv[1])
rows = [json.loads(x) for x in (d / "ycsb.jsonl").read_text().splitlines()]
runs = {}
for r in rows:
    arm = "lsm" if r["engine"] == "lsm" else r["rocksdb_stats"]
    key = (r["workload"], arm, r["seed"])
    assert key not in runs, key
    runs[key] = r
assert len(runs) == 6 * 3 * 6
assert {r["commit"] for r in rows} == {"988083bc7bec6c6183a89cc2c71f75b47ab8e287"}


def tput(r):
    return r["run"]["ops_per_sec"]


def read_p99(r):
    return r["run"]["per_op"]["read"]["p99_us"]


def ratio(wl, num, den, f, rounds):
    return median(f(runs[(wl, num, s)]) for s in rounds) / median(
        f(runs[(wl, den, s)]) for s in rounds
    )


def split(wl, num, den, f):
    first = [s for s, o in ORDERS.items() if o.index(num) < o.index(den)]
    second = [s for s in ORDERS if s not in first]
    assert len(first) == len(second) == 3
    a = ratio(wl, num, den, f, first)
    b = ratio(wl, num, den, f, second)
    return {
        "all": ratio(wl, num, den, f, list(ORDERS)),
        "num_first": a,
        "num_second": b,
        "side": "above" if min(a, b) > 1 else "below" if max(a, b) < 1 else "none",
    }


COMPARISONS = {
    "off_over_on_throughput": ("off", "on", tput, WORKLOADS),
    "off_over_on_read_p99": ("off", "on", read_p99, "abcdf"),
    "lsm_over_off_throughput": ("lsm", "off", tput, WORKLOADS),
    "lsm_over_on_throughput": ("lsm", "on", tput, WORKLOADS),
    "lsm_over_off_read_p99": ("lsm", "off", read_p99, "abcdf"),
}
out = {"comparisons": {}, "medians": {}}
for name, (num, den, f, wls) in COMPARISONS.items():
    out["comparisons"][name] = {wl: split(wl, num, den, f) for wl in wls}
for wl in WORKLOADS:
    out["medians"][wl] = {
        arm: {
            "ops_per_sec": median(tput(runs[(wl, arm, s)]) for s in ORDERS),
            "read_p99_us": (
                median(read_p99(runs[(wl, arm, s)]) for s in ORDERS)
                if wl != "e"
                else None
            ),
        }
        for arm in ("lsm", "on", "off")
    }
spreads = [
    max(v) / min(v)
    for wl in WORKLOADS
    for arm in ("lsm", "on", "off")
    for v in [[tput(runs[(wl, arm, s)]) for s in ORDERS]]
]
out["fastest_over_slowest_in_a_cell"] = {"min": min(spreads), "max": max(spreads)}
out["loadavg_1m"] = [float(r["machine"]["loadavg"].split()[1]) for r in rows]

for name, c in out["comparisons"].items():
    print(name)
    for wl, x in c.items():
        print(
            f"  {wl}: all {x['all']:.3f}  num first {x['num_first']:.3f}"
            f"  num second {x['num_second']:.3f}  {x['side']}"
        )
(d / "summary.json").write_text(json.dumps(out, indent=1) + "\n")
