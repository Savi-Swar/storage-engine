"""Summarize the gated cache-lock A/B (offload 48811071411) into summary.json.

Reads the run log's COUNT lines (perf stat counts and read p99 per run),
the round orders, and the raw JSON rows (throughput), and writes per-run
rows, per-arm medians, and each arm's medians over base's: all 10 rounds,
the 5 where the arm ran before base and the 5 where it ran after.

    python3 results/2026-12-11-cache-lock-arms/runner/summarize.py
"""

import json
import re
import statistics as st
from pathlib import Path

HERE = Path(__file__).parent
RUN = "48811071411"
OPS = 1_000_000
ARMS = ["base", "a", "m", "b", "rocks"]
BASE = "18ccc9523a61413d912a801be4bcfe5087124bca"
COMMITS = {
    "base": BASE,
    "rocks": BASE,
    "a": "20b91c0b9d12076eeac7821eeebc1f05094ba682",
    "m": "5c9bf23bcf43c2fe061ef83eabc56df156b4850b",
    "b": "efe7f39a42391284c11d146e94380d3ce86361f1",
}
KEYS = [
    "read_p99_us",
    "ops_per_sec",
    "yields_per_op",
    "switches_per_op",
    "futex_per_op",
]


def parse(text: str):
    order, counts, raw, cur = {}, {}, {a: [] for a in ARMS}, None
    for line in text.splitlines():
        if m := re.match(r"== round (\d+) order (.*)", line):
            order[int(m[1])] = m[2].split()
        elif line.startswith("COUNT "):
            f = dict(re.findall(r"(\w+)=(\S+)", line))
            counts[(int(f["rd"]), f["arm"])] = f
        elif m := re.match(r"== raw (\w+)$", line):
            cur = m[1]
        elif cur and line.startswith("{"):
            raw[cur].append(json.loads(line))
    return order, counts, raw


def main() -> None:
    text = (HERE / f"run-{RUN}.txt").read_text()
    order, counts, raw = parse(text)
    assert len(order) == 10 and len(counts) == 50, (len(order), len(counts))
    assert all(len(raw[a]) == 10 for a in ARMS)
    cpu = re.search(r"^Model name:\s+(.*)$", text, re.MULTILINE)[1].strip()
    gate = re.search(r"^GATE .*$", text, re.MULTILINE)[0]

    runs = {a: {} for a in ARMS}
    for (rd, arm), f in counts.items():
        row = raw[arm][rd - 1]
        p99 = row["run"]["per_op"]["read"]["p99_us"]
        assert abs(p99 - float(f["p99"])) < 1e-6, (rd, arm)
        assert row["seed"] == rd and row["workload"] == "c", (rd, arm)
        assert row["commit"] == COMMITS[arm], (rd, arm, row["commit"])
        runs[arm][rd] = {
            "round": rd,
            "position": order[rd].index(arm) + 1,
            "read_p99_us": p99,
            "ops_per_sec": row["run"]["ops_per_sec"],
            "yields_per_op": int(f["yields"]) / OPS,
            "switches_per_op": int(f["switches"]) / OPS,
            "futex_per_op": int(f["futex"]) / OPS,
        }

    def med(arm, rounds, key):
        return st.median(runs[arm][rd][key] for rd in rounds)

    all_rounds = range(1, 11)
    medians = {a: {k: med(a, all_rounds, k) for k in KEYS} for a in ARMS}
    ratios = {}
    for a in ARMS[1:]:
        first = [
            rd for rd in all_rounds if order[rd].index(a) < order[rd].index("base")
        ]
        second = [rd for rd in all_rounds if rd not in first]
        assert len(first) == len(second) == 5
        ratios[a] = {
            k: {
                "all": med(a, all_rounds, k) / med("base", all_rounds, k),
                "arm_first": med(a, first, k) / med("base", first, k),
                "arm_second": med(a, second, k) / med("base", second, k),
            }
            for k in KEYS
            if not (a in ("m", "rocks") and k == "yields_per_op")
        }

    out = {
        "run": RUN,
        "cpu": cpu,
        "gate": gate,
        "records": 1_000_000,
        "ops": OPS,
        "threads": 8,
        "orders": {str(rd): order[rd] for rd in all_rounds},
        "medians": medians,
        "over_base": ratios,
        "runs": {a: [runs[a][rd] for rd in all_rounds] for a in ARMS},
    }
    (HERE / "summary.json").write_text(json.dumps(out, indent=1) + "\n")


if __name__ == "__main__":
    main()
