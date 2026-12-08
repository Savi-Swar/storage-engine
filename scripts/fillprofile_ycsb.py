"""Read p99s of YCSB A-F for two builds from scripts/fillprofile.sh output.

Usage: fillprofile_ycsb.py DIR [NEW] > DIR/ycsb-summary.json

Reads DIR/y<round>-<build>-lsm.ycsb.jsonl (one file per run of all
workloads) and DIR/state.jsonl. For each workload with reads, gives each
build's read p99 per round, the median and range over clean rounds (see
fillprofile_ab.flagged: load, foreign CPU, battery, sleep), and
whether the two builds' ranges overlap. Builds are `a` (new) and `b`
(old), and optionally `c`; NEW picks the build compared with `b` (default
`a`), and the summary calls it `a`. `paired` gives each round where both
ran clean: the new build's read p99 over the old one's, minus 1, in %.
`cpu_clean` repeats all of that over the runs whose only flag, if any, is
`resident:` (a process over 1 GB that was not using CPU).
"""

import json
import re
import statistics as st
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))
from fillprofile_ab import cpu_flags, flagged


def summarize(runs: dict, state: dict, new: str = "a") -> dict:
    """runs: tag -> list of ycsb result rows."""
    out = {}
    workloads = sorted({r["workload"] for rows in runs.values() for r in rows})
    for wl in workloads:
        per = {"a": [], "b": []}
        for tag, rows in sorted(runs.items()):
            m = re.match(r"^y(\d+)-([abc])-lsm$", tag)
            if not m or m.group(2) not in (new, "b"):
                continue
            for r in rows:
                read = r["run"].get("per_op", {}).get("read")
                if r["workload"] != wl or not read:
                    continue
                per["a" if m.group(2) == new else "b"].append(
                    {
                        "round": int(m.group(1)),
                        "read_p99_us": read["p99_us"],
                        "ops_per_sec": r["run"]["ops_per_sec"],
                        "flags": flagged(state[tag]["before"], state[tag].get("after")),
                    }
                )
        if not per["a"] or not per["b"]:
            continue
        row = {"rounds": per, **over(per, lambda x: not x["flags"])}
        # The same over runs with no flag but `resident:` (see fillprofile_ab).
        row["cpu_clean"] = over(per, lambda x: not cpu_flags(x["flags"]))
        out[wl] = row
    return out


def over(per: dict, ok) -> dict:
    """Each build's median and range over the runs `ok` accepts, whether
    the ranges overlap, and the paired difference per round."""
    row = {}
    for b in ("a", "b"):
        clean = [x["read_p99_us"] for x in per[b] if ok(x)]
        row[b] = {"clean_runs": len(clean)}
        if clean:
            row[b].update(median=st.median(clean), range=[min(clean), max(clean)])
    if "range" in row["a"] and "range" in row["b"]:
        (a0, a1), (b0, b1) = row["a"]["range"], row["b"]["range"]
        row["ranges_overlap"] = a0 <= b1 and b0 <= a1
    olds = {x["round"]: x for x in per["b"] if ok(x)}
    row["paired"] = [
        {
            "round": x["round"],
            "p99_pct": 100 * (x["read_p99_us"] / olds[x["round"]]["read_p99_us"] - 1),
        }
        for x in per["a"]
        if ok(x) and x["round"] in olds
    ]
    return row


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
    new = sys.argv[2] if len(sys.argv) > 2 else "a"
    json.dump(summarize(runs, state, new), sys.stdout, indent=1)
    print()


if __name__ == "__main__":
    main()
