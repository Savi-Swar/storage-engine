"""Order-split analysis of the pin-tables A/B (head, base, RocksDB).

Usage: python3 -I analyse.py <dir> [head sha]  (writes <dir>/summary.json)
  runner/:  python3 -I runner/analyse.py runner
  runner2/: python3 -I runner/analyse.py runner2 ba657781755991d73a4371752eb636223225a703
"""

import json
import sys
from pathlib import Path
from statistics import median

BASE = "aadf45ab956837f4efb3a4ce8f0ce0d3f91c8cd8"
# The head commit: 644ddcd for runner/ (first run), ba65778 for runner2/
# (second run; same engine code, only results files differ).
HEAD = sys.argv[2] if len(sys.argv) > 2 else "644ddcd34bba2febcda27ac33809e95b3a4643ea"
# Round r ran the three arms of every workload in this order (pinab.sh).
ORDERS = {
    1: ("head", "base", "rocks"),
    2: ("head", "rocks", "base"),
    3: ("base", "head", "rocks"),
    4: ("base", "rocks", "head"),
    5: ("rocks", "head", "base"),
    6: ("rocks", "base", "head"),
}
WORKLOADS = "abcd"

d = Path(sys.argv[1])
runs = {}
for arm in ("head", "base", "rocks"):
    for line in (d / f"{arm}.jsonl").read_text().splitlines():
        r = json.loads(line)
        want = BASE if arm == "base" else HEAD
        assert r["commit"] == want, (arm, r["commit"])
        assert (r["engine"] == "rocksdb") == (arm == "rocks")
        key = (r["workload"], arm, r["seed"])
        assert key not in runs, key
        runs[key] = r
assert len(runs) == len(WORKLOADS) * 3 * 6
order = [x.split() for x in (d / "order.txt").read_text().splitlines()]
seen = {}
for rd, wl, arm in order:
    seen.setdefault((int(rd[3:]), wl[3:]), []).append(arm[4:])
assert all(tuple(v) == ORDERS[k[0]] for k, v in seen.items()), "order.txt differs"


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
    a, b = ratio(wl, num, den, f, first), ratio(wl, num, den, f, second)
    per_round = [f(runs[(wl, num, s)]) / f(runs[(wl, den, s)]) for s in ORDERS]
    return {
        "all": ratio(wl, num, den, f, list(ORDERS)),
        "num_first": a,
        "num_second": b,
        "median_of_round_ratios": median(per_round),
        "side": "above" if min(a, b) > 1 else "below" if max(a, b) < 1 else "none",
    }


out = {"comparisons": {}, "medians": {}}
for num, den in (("head", "base"), ("head", "rocks"), ("base", "rocks")):
    name = f"{num}_over_{den}"
    out["comparisons"][name] = {
        "throughput": {wl: split(wl, num, den, tput) for wl in WORKLOADS},
        "read_p99": {wl: split(wl, num, den, read_p99) for wl in WORKLOADS},
    }
for wl in WORKLOADS:
    out["medians"][wl] = {
        arm: {
            "ops_per_sec": median(tput(runs[(wl, arm, s)]) for s in ORDERS),
            "read_p99_us": median(read_p99(runs[(wl, arm, s)]) for s in ORDERS),
            "read_p99_us_range": [
                min(read_p99(runs[(wl, arm, s)]) for s in ORDERS),
                max(read_p99(runs[(wl, arm, s)]) for s in ORDERS),
            ],
            "fastest_over_slowest": max(tput(runs[(wl, arm, s)]) for s in ORDERS)
            / min(tput(runs[(wl, arm, s)]) for s in ORDERS),
        }
        for arm in ("head", "base", "rocks")
    }

for name, c in out["comparisons"].items():
    for m, byw in c.items():
        print(
            name,
            m,
            "  ".join(
                f"{wl} {x['all']:.3f} ({x['num_first']:.3f}/{x['num_second']:.3f}) {x['side']}"
                for wl, x in byw.items()
            ),
        )
(d / "summary.json").write_text(json.dumps(out, indent=1) + "\n")
