"""Order-split analysis of the runner F/A statistics A/B.

Usage, from this directory: python3 -I analyse.py .  (writes summary.json)
"""

import json
import re
import sys
from pathlib import Path
from statistics import median

d = Path(sys.argv[1])
rows = [json.loads(x) for x in (d / "ycsb.jsonl").read_text().splitlines()]
runs = {}
for r in rows:
    key = (r["workload"], r["rocksdb_stats"], r["seed"])
    assert r["engine"] == "rocksdb" and key not in runs, key
    runs[key] = r
ROUNDS = range(1, 11)
assert len(runs) == 2 * 2 * len(ROUNDS)

stalls = {}
for line in (d / "stalls.txt").read_text().splitlines():
    m = re.fullmatch(
        r"stall_log rd=(\d+) wl=(\w) arm=(\w+) logs=(\d+) stalling=(\d+) stopping=(\d+)",
        line,
    )
    rd, wl, arm, logs, sg, sp = m.groups()
    stalls[(wl, arm, int(rd))] = {
        "logs": int(logs),
        "stalling": int(sg),
        "stopping": int(sp),
    }
assert stalls.keys() == runs.keys()

# Odd rounds ran statistics on first, even rounds off first.
OFF_FIRST = [r for r in ROUNDS if r % 2 == 0]
OFF_SECOND = [r for r in ROUNDS if r % 2 == 1]


def tput(r):
    return r["run"]["ops_per_sec"]


def read_p99(r):
    return r["run"]["per_op"]["read"]["p99_us"]


def ratio(wl, f, rounds):
    return median(f(runs[(wl, "off", s)]) for s in rounds) / median(
        f(runs[(wl, "on", s)]) for s in rounds
    )


out = {"workloads": {}}
for wl in "fa":
    res = {}
    for name, f in (("throughput", tput), ("read_p99", read_p99)):
        a, b = ratio(wl, f, OFF_FIRST), ratio(wl, f, OFF_SECOND)
        res[name] = {
            "all": ratio(wl, f, ROUNDS),
            "off_first": a,
            "off_second": b,
            "side": "above" if min(a, b) > 1 else "below" if max(a, b) < 1 else "none",
        }
    for arm in ("on", "off"):
        v = [tput(runs[(wl, arm, s)]) for s in ROUNDS]
        st = [stalls[(wl, arm, s)] for s in ROUNDS]
        res[arm] = {
            "ops_per_sec_median": median(v),
            "fastest_over_slowest": max(v) / min(v),
            "read_p99_us_median": median(read_p99(runs[(wl, arm, s)]) for s in ROUNDS),
            "worst_latency_ms": [
                runs[(wl, arm, s)]["run"]["latency"]["max_us"] / 1000 for s in ROUNDS
            ],
            "stall_lines_median": median(x["stalling"] + x["stopping"] for x in st),
            "stall_lines": [x["stalling"] + x["stopping"] for x in st],
            "stopping_lines": [x["stopping"] for x in st],
        }
    out["workloads"][wl] = res
    t = res["throughput"]
    print(
        f"{wl}: off/on tput {t['all']:.3f} ({t['off_first']:.3f} / {t['off_second']:.3f}) {t['side']};"
        f" p99 {res['read_p99']['all']:.3f};"
        f" stall lines on {res['on']['stall_lines']} off {res['off']['stall_lines']}"
    )
(d / "summary.json").write_text(json.dumps(out, indent=1) + "\n")
