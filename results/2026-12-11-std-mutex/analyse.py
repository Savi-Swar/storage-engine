"""Order-split analysis of the std Mutex A/B (m, base, RocksDB) on YCSB A to F.

Usage: python3 -I results/2026-12-11-std-mutex/analyse.py
Reads runner-tail/ and runner-notail/ (rows extracted from each run's log)
and writes summary.json next to this file.
"""

import json
import re
from pathlib import Path
from statistics import median

HERE = Path(__file__).parent
BASE = "5193bd37a1b25a2e87019cfc39690842e9db052b"
M = "5c9bf23bcf43c2fe061ef83eabc56df156b4850b"
ARMS = ("m", "base", "rocks")
WORKLOADS = "abcdef"
# Round r ran the three arms of every workload in this order (mab.sh).
ORDERS = {
    1: ("m", "base", "rocks"),
    2: ("m", "rocks", "base"),
    3: ("base", "m", "rocks"),
    4: ("base", "rocks", "m"),
    5: ("rocks", "m", "base"),
    6: ("rocks", "base", "m"),
}
# Scored latency: reads, scans on E. Writes reported alongside.
SCORED = {"a": "read", "b": "read", "c": "read", "d": "read", "e": "scan", "f": "read"}
WRITES = {"a": "update", "b": "update", "d": "insert", "e": "insert", "f": "rmw"}


def load(d: Path):
    log = next(d.glob("run-*.txt")).read_text()
    cpu = re.search(r"^Model name:\s+(.*)$", log, re.MULTILINE)[1].strip()
    cls = re.search(r"^CLASS .*$", log, re.MULTILINE)[0]
    runs = {}
    for arm in ARMS:
        for line in (d / f"{arm}.jsonl").read_text().splitlines():
            r = json.loads(line)
            assert r["commit"] == (M if arm == "m" else BASE), (arm, r["commit"])
            assert (r["engine"] == "rocksdb") == (arm == "rocks")
            assert r["records"] == r["ops"] == 1_000_000 and r["threads"] == 8
            key = (r["workload"], arm, r["seed"])
            assert key not in runs, key
            runs[key] = r
    assert len(runs) == len(WORKLOADS) * 3 * 6
    seen = {}
    for line in (d / "order.txt").read_text().splitlines():
        f = dict(x.split("=") for x in line.split())
        seen.setdefault((int(f["rd"]), f["wl"]), []).append(f["arm"])
    assert len(seen) == 36 and all(tuple(v) == ORDERS[k[0]] for k, v in seen.items())
    return cpu, cls, runs


def tput(r):
    return r["run"]["ops_per_sec"]


def p99(op):
    return lambda r: r["run"]["per_op"][op]["p99_us"]


def l0(r):
    return r["engine_stats"]["levels"][0][0] if r["engine"] == "lsm" else None


def analyse(runs):
    def ratio(wl, num, den, f, rounds):
        return median(f(runs[(wl, num, s)]) for s in rounds) / median(
            f(runs[(wl, den, s)]) for s in rounds
        )

    def split(wl, num, den, f):
        first = [s for s, o in ORDERS.items() if o.index(num) < o.index(den)]
        second = [s for s in ORDERS if s not in first]
        a, b = ratio(wl, num, den, f, first), ratio(wl, num, den, f, second)
        return {
            "all": ratio(wl, num, den, f, list(ORDERS)),
            "num_first": a,
            "num_second": b,
            "side": "above" if min(a, b) > 1 else "below" if max(a, b) < 1 else "none",
        }

    out = {"comparisons": {}, "medians": {}, "l0_mix": {}, "c_by_shape": {}}
    for num, den in (("m", "base"), ("m", "rocks"), ("base", "rocks")):
        out["comparisons"][f"{num}_over_{den}"] = {
            "throughput": {wl: split(wl, num, den, tput) for wl in WORKLOADS},
            "scored_p99": {
                wl: split(wl, num, den, p99(SCORED[wl])) for wl in WORKLOADS
            },
            "write_p99": {
                wl: split(wl, num, den, p99(op)) for wl, op in WRITES.items()
            },
        }
    for wl in WORKLOADS:
        out["medians"][wl] = {
            arm: {
                "ops_per_sec": median(tput(runs[(wl, arm, s)]) for s in ORDERS),
                "scored_p99_us": median(
                    p99(SCORED[wl])(runs[(wl, arm, s)]) for s in ORDERS
                ),
                "scored_p99_us_range": [
                    min(p99(SCORED[wl])(runs[(wl, arm, s)]) for s in ORDERS),
                    max(p99(SCORED[wl])(runs[(wl, arm, s)]) for s in ORDERS),
                ],
            }
            for arm in ARMS
        }
        out["l0_mix"][wl] = {
            arm: sorted(l0(runs[(wl, arm, s)]) for s in ORDERS) for arm in ("m", "base")
        }
    # The addendum's blocking check: C within each end-of-run L0 shape with
    # at least 2 runs of each of m and base.
    shapes = {l0(runs[("c", a, s)]) for a in ("m", "base") for s in ORDERS}
    for sh in sorted(shapes):
        cell = {
            a: [runs[("c", a, s)] for s in ORDERS if l0(runs[("c", a, s)]) == sh]
            for a in ("m", "base")
        }
        n = {a: len(v) for a, v in cell.items()}
        entry = {"runs": n}
        if min(n.values()) >= 2:
            mt = median(tput(r) for r in cell["m"]) / median(
                tput(r) for r in cell["base"]
            )
            mp = median(p99("read")(r) for r in cell["m"]) / median(
                p99("read")(r) for r in cell["base"]
            )
            entry.update(throughput=mt, read_p99=mp, blocks=bool(mt < 0.9 or mp > 1.1))
        out["c_by_shape"][str(sh)] = entry
    return out


def main() -> None:
    summary = {}
    for name in ("runner-tail", "runner-notail"):
        cpu, cls, runs = load(HERE / name)
        summary[name] = {"cpu": cpu, "class": cls, **analyse(runs)}
    (HERE / "summary.json").write_text(json.dumps(summary, indent=1) + "\n")
    for name, s in summary.items():
        print(name, s["cpu"], "|", s["class"])
        c = s["comparisons"]["m_over_base"]
        for m in ("throughput", "scored_p99", "write_p99"):
            print(
                " ",
                m,
                "  ".join(
                    f"{wl} {x['all']:.2f} ({x['num_first']:.2f}/{x['num_second']:.2f}) {x['side']}"
                    for wl, x in c[m].items()
                ),
            )
        print("  C by shape", s["c_by_shape"])
        print("  L0 mix", s["l0_mix"])


if __name__ == "__main__":
    main()
