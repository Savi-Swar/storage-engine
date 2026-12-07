"""Read p99s of YCSB A-F for two builds from scripts/fillprofile.sh output.

Usage: fillprofile_ycsb.py DIR > DIR/ycsb-summary.json

Reads DIR/y<round>-<build>-lsm.ycsb.jsonl (one file per run of all
workloads) and DIR/state.jsonl. For each workload with reads, gives each
build's read p99 per round, the median and range over clean rounds (no
foreign CPU over 50%, start load at most 3.0; see fillprofile_ab.py), and
whether the two builds' ranges overlap.
"""

import json
import re
import statistics as st
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))
from fillprofile_ab import flagged


def summarize(runs: dict, state: dict) -> dict:
    """runs: tag -> list of ycsb result rows."""
    out = {}
    workloads = sorted({r["workload"] for rows in runs.values() for r in rows})
    for wl in workloads:
        per = {"a": [], "b": []}
        for tag, rows in sorted(runs.items()):
            m = re.match(r"^y(\d+)-([ab])-lsm$", tag)
            if not m:
                continue
            for r in rows:
                read = r["run"].get("per_op", {}).get("read")
                if r["workload"] != wl or not read:
                    continue
                per[m.group(2)].append(
                    {
                        "round": int(m.group(1)),
                        "read_p99_us": read["p99_us"],
                        "ops_per_sec": r["run"]["ops_per_sec"],
                        "flags": flagged(state[tag]["before"]),
                    }
                )
        if not per["a"] or not per["b"]:
            continue
        row = {"rounds": per}
        for b in ("a", "b"):
            clean = [x["read_p99_us"] for x in per[b] if not x["flags"]]
            row[b] = {"clean_runs": len(clean)}
            if clean:
                row[b].update(median=st.median(clean), range=[min(clean), max(clean)])
        if "range" in row["a"] and "range" in row["b"]:
            (a0, a1), (b0, b1) = row["a"]["range"], row["b"]["range"]
            row["ranges_overlap"] = a0 <= b1 and b0 <= a1
        out[wl] = row
    return out


def main():
    d = Path(sys.argv[1])
    runs = {
        p.name.removesuffix(".ycsb.jsonl"): [
            json.loads(x) for x in p.read_text().splitlines()
        ]
        for p in d.glob("y*.ycsb.jsonl")
    }
    state = {}
    for line in (d / "state.jsonl").read_text().splitlines():
        r = json.loads(line)
        state.setdefault(r["tag"], {})[r["phase"]] = r
    json.dump(summarize(runs, state), sys.stdout, indent=1)
    print()


if __name__ == "__main__":
    main()
