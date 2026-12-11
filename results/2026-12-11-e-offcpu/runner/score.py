"""Score the E off-CPU prediction from the dispatch logs.

Usage: python3 -I results/2026-12-11-e-offcpu/runner/score.py
Reads dispatches/run-*.txt and stopped/run-*.txt (C lines only) and writes
summary.json one level up.
"""

import json
import re
from pathlib import Path

HERE = Path(__file__).resolve().parent.parent
WINDOW_S = 15
FIRST_COMPLETE = "48848022509"  # the first complete dispatch, by time


def kv(line):
    return dict(x.split("=", 1) for x in line.split()[1:] if "=" in x)


def parse(path):
    log = path.read_text()
    cpu = re.search(r"^Model name:\s+(.*)$", log, re.MULTILINE)[1].strip()
    runs = {}
    for line in re.findall(r"^RUN .*$", log, re.MULTILINE):
        f = kv(line)
        runs[(f["arm"], f["wl"])] = f
    off = {}
    for line in re.findall(r"^OFFBUCKETS (.*)$", log, re.MULTILINE):
        d = json.loads(line)
        off[d["arm"]] = d
    return cpu, runs, off


def e_measures(runs, off):
    b, m = off["base"], off["m"]
    tb = float(runs[("base", "e")]["ops_per_sec"])
    tm = float(runs[("m", "e")]["ops_per_sec"])
    # Operations in each 15 s window, from the run's own throughput.
    ob, om = tb * WINDOW_S, tm * WINDOW_S
    return {
        "m_block_cache_share": m["bucket_shares"].get("block_cache", 0.0),
        "base_block_cache_share": b["bucket_shares"].get("block_cache", 0.0),
        "m_scan_share": m["op_shares"].get("scan", 0.0),
        "offcpu_per_op_m_over_base": (m["client_offcpu_us"] / om) / (b["client_offcpu_us"] / ob),
        "insert_offcpu_per_insert_m_over_base": (m["op_us"].get("put", 0) / om)
        / (b["op_us"].get("put", 0) / ob),
        "unwound_share": {
            a: 1 - d["buckets_us"].get("not_unwound", 0) / d["client_offcpu_us"]
            for a, d in off.items()
        },
        "client_offcpu_us": {a: d["client_offcpu_us"] for a, d in off.items()},
        "bucket_shares": {a: d["bucket_shares"] for a, d in off.items()},
        "scan_p99_us": {a: float(runs[(a, "e")]["p99_scan"]) for a in ("base", "m")},
        "ops_per_sec": {"base": tb, "m": tm},
        "runq_mean": {a: float(runs[(a, "e")]["runq_mean"]) for a in ("base", "m")},
    }


def main():
    out = {"dispatches": {}, "c_runs": []}
    for path in sorted(HERE.glob("dispatches/run-*.txt")) + sorted(HERE.glob("stopped/run-*.txt")):
        rid = path.stem.removeprefix("run-")
        cpu, runs, off = parse(path)
        c = runs[("base", "c")]
        p99 = float(c["p99_read"])
        cls = "tail" if p99 >= 80 else "notail" if p99 < 40 else "neither"
        out["c_runs"].append(
            {
                "run": rid,
                "cpu": cpu,
                "class": cls,
                "base_c_read_p99_us": p99,
                "m_c_read_p99_us": float(runs[("m", "c")]["p99_read"]) if ("m", "c") in runs else None,
                "base_c_steal_share": float(c["steal_share"]),
                "base_c_runq_mean": float(c["runq_mean"]),
            }
        )
        if path.parent.name == "dispatches":
            out["dispatches"][rid] = {"cpu": cpu, "class": cls, **e_measures(runs, off)}
    e = out["dispatches"][FIRST_COMPLETE]
    c = out["c_runs"]
    out["verdicts"] = {
        "m_block_cache_share_ge_0.5": e["m_block_cache_share"] >= 0.5,
        "m_scan_share_ge_0.6": e["m_scan_share"] >= 0.6,
        "offcpu_per_op_ge_1.5x": e["offcpu_per_op_m_over_base"] >= 1.5,
        "insert_per_insert_ge_3x": e["insert_offcpu_per_insert_m_over_base"] >= 3,
        "unwound_ge_0.8_each_arm": min(e["unwound_share"].values()) >= 0.8,
        "c_runq_ge_6_every_run": all(r["base_c_runq_mean"] >= 6 for r in c),
        "steal_ge_2pct_tail_lt_2pct_notail": all(
            (r["base_c_steal_share"] >= 0.02) if r["class"] == "tail" else (r["base_c_steal_share"] < 0.02)
            for r in c
            if r["class"] != "neither"
        ),
    }
    out["decision"] = "clock_cache" if out["verdicts"]["m_block_cache_share_ge_0.5"] else "largest_bucket"
    (HERE / "summary.json").write_text(json.dumps(out, indent=1) + "\n")
    print(json.dumps(out["verdicts"], indent=1), out["decision"])
    for rid, d in out["dispatches"].items():
        print(rid, d["cpu"], d["class"], {k: round(v, 3) for k, v in d.items() if isinstance(v, float)})
    for r in c:
        print(r)


if __name__ == "__main__":
    main()
