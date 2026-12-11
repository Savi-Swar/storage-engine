"""Order-split analysis of the read-path runner run (B, C, D against RocksDB).

Usage, from this directory: python3 -I analyse.py .  (writes summary.json)
"""

import json
import sys
from pathlib import Path
from statistics import median

d = Path(sys.argv[1])
rows = [json.loads(x) for x in (d / "ycsb.jsonl").read_text().splitlines()]
runs = {}
for r in rows:
    arm = r["engine"]
    assert arm == "lsm" or r["rocksdb_stats"] == "off"
    key = (r["workload"], arm, r["seed"])
    assert key not in runs, key
    runs[key] = r
ROUNDS = range(1, 7)
assert len(runs) == 3 * 2 * len(ROUNDS)
# Odd rounds ran this engine first (readpath.sh).
LSM_FIRST = [r for r in ROUNDS if r % 2 == 1]
LSM_SECOND = [r for r in ROUNDS if r % 2 == 0]


def tput(r):
    return r["run"]["ops_per_sec"]


def read_p99(r):
    return r["run"]["per_op"]["read"]["p99_us"]


def ratio(wl, f, rounds):
    return median(f(runs[(wl, "lsm", s)]) for s in rounds) / median(
        f(runs[(wl, "rocksdb", s)]) for s in rounds
    )


out = {"workloads": {}}
for wl in "bcd":
    res = {}
    for name, f in (("throughput", tput), ("read_p99", read_p99)):
        a, b = ratio(wl, f, LSM_FIRST), ratio(wl, f, LSM_SECOND)
        res[name] = {
            "all": ratio(wl, f, ROUNDS),
            "lsm_first": a,
            "lsm_second": b,
            "side": "above" if min(a, b) > 1 else "below" if max(a, b) < 1 else "none",
        }
    for arm in ("lsm", "rocksdb"):
        v = [tput(runs[(wl, arm, s)]) for s in ROUNDS]
        res[arm] = {
            "ops_per_sec_median": median(v),
            "fastest_over_slowest": max(v) / min(v),
            "read_p99_us_median": median(read_p99(runs[(wl, arm, s)]) for s in ROUNDS),
        }
    out["workloads"][wl] = res
    t, p = res["throughput"], res["read_p99"]
    print(
        f"{wl}: tput {t['all']:.3f} ({t['lsm_first']:.3f} / {t['lsm_second']:.3f}) {t['side']};"
        f" p99 {p['all']:.3f} ({p['lsm_first']:.3f} / {p['lsm_second']:.3f}) {p['side']};"
        f" ops lsm {res['lsm']['ops_per_sec_median']:.0f} rocks {res['rocksdb']['ops_per_sec_median']:.0f};"
        f" spread {res['lsm']['fastest_over_slowest']:.2f} {res['rocksdb']['fastest_over_slowest']:.2f}"
    )
(d / "summary.json").write_text(json.dumps(out, indent=1) + "\n")
