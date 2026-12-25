"""Paired A/B of two builds from scripts/fillprofile.sh output.

Usage: fillprofile_ab.py DIR [ENGINE WORKLOAD VALUE_SIZE [NEW]] > DIR/ab-summary.json

DIR holds `ab.jsonl` (unprofiled runs, in order), `run.log` (whose `== ...
abN-<build>-<engine>... profiled=0` lines name those runs in the same
order) and `state.jsonl` (machine state before and after each run). A run
is flagged when its start load was over 3.0, any process other than it
used more than 50% CPU or 1 GB at its start, the machine was on battery at
its start or end, or the machine slept during it (`kern.waketime` changed;
recorded from Dec 8 on). A pair is clean when neither
of its runs is flagged. A process over 1 GB that was using 50% CPU or less
is flagged `resident:` and not `busy:`; a pair is `cpu_clean` when its runs
have no flag other than that one, and the summary gives both sets. Builds are `a` (new) and `b` (old), and optionally
a third, `c`; NEW picks the build compared with `b` (default `a`), and the
summary calls it `a`. The drift control is the other engine's runs in the
same rounds.
"""

import json
import re
import statistics as st
import sys
from pathlib import Path

CATEGORIES = ("claude/session", "build/compile", "browser", "docker/vm", "system", "other")


def flagged(before: dict, after: dict | None = None) -> list[str]:
    why = []
    if before["load1"] > 3.0:
        why.append(f"start load {before['load1']}")
    for b in before["busy"]:
        # "<%cpu> <rss KB> <path>": listed for CPU over 50% or 1 GB resident.
        kind = "busy" if float(b.split()[0]) > 50 else "resident"
        cmd = b.split(None, 2)[2].strip()
        # Committed records name a process category (scripts/host_categories.py),
        # older raw ones a path: keep a category whole, else the last path part.
        name = cmd if cmd in CATEGORIES else cmd.split("/")[-1].strip()
        why.append(f"{kind}: {name}")
    after = after or {}
    if before.get("on_ac") is False or after.get("on_ac") is False:
        why.append("on battery")
    if before.get("waketime") and after.get("waketime") not in (
        None,
        before["waketime"],
    ):
        why.append("slept during the run")
    return why


def cpu_flags(flags: list[str]) -> list[str]:
    """The flags that say something else may have taken CPU or time: all
    but `resident:` (a process over 1 GB that was not using CPU)."""
    return [f for f in flags if not f.startswith("resident: ")]


TAG = re.compile(r"^ab(\d+)-(?:[a-z]+-)?([abc])-(lsm|rocksdb)$")


def summarize(
    rows, tags, state, engine="lsm", workload="fillseq", value_size=100, new="a"
):
    runs = []
    for tag, r in zip(tags, rows, strict=True):
        m = TAG.match(tag)
        if not m or r["engine"] != m.group(3):
            raise SystemExit(f"run {tag} does not match its record ({r['engine']})")
        if r["workload"] != workload or r["value_size"] != value_size:
            continue
        runs.append(
            {
                "tag": tag,
                "round": int(m.group(1)),
                "build": m.group(2),
                "engine": r["engine"],
                "commit": r["commit"],
                "writes_per_sec": r["load"]["writes_per_sec"],
                "flags": flagged(state[tag]["before"], state[tag].get("after")),
            }
        )
    pick = {(x["round"], x["build"], x["engine"]): x for x in runs}
    pairs, control = [], []
    for k in sorted({x["round"] for x in runs}):
        a, b = pick.get((k, new, engine)), pick.get((k, "b", engine))
        if a and b:
            pairs.append(
                {
                    "round": k,
                    "a": a["writes_per_sec"],
                    "b": b["writes_per_sec"],
                    "a_over_b_pct": 100
                    * (a["writes_per_sec"] / b["writes_per_sec"] - 1),
                    "clean": not a["flags"] and not b["flags"],
                    "cpu_clean": not cpu_flags(a["flags"] + b["flags"]),
                    "flags": {"a": a["flags"], "b": b["flags"]},
                }
            )
        control += [
            {"round": k, "writes_per_sec": x["writes_per_sec"], "flags": x["flags"]}
            for x in runs
            if x["round"] == k and x["engine"] != engine
        ]

    def side(ps):
        if not ps:
            return None
        a = [p["a"] for p in ps]
        b = [p["b"] for p in ps]
        d = [p["a_over_b_pct"] for p in ps]
        return {
            "pairs": len(ps),
            "a_median": st.median(a),
            "b_median": st.median(b),
            "median_ratio_pct": 100 * (st.median(a) / st.median(b) - 1),
            "a_faster": sum(x > y for x, y in zip(a, b, strict=True)),
            "a_range": [min(a), max(a)],
            "b_range": [min(b), max(b)],
            "ranges_overlap": min(a) <= max(b) and min(b) <= max(a),
            "paired_pct": d,
            "paired_mean_pct": st.mean(d),
            "paired_sd_pct": st.stdev(d) if len(d) > 1 else None,
        }

    ctl = [c["writes_per_sec"] for c in control if not c["flags"]]
    cpu_ctl = [c["writes_per_sec"] for c in control if not cpu_flags(c["flags"])]
    named = {"new": new} if new != "a" else {}
    return {
        **named,
        "engine": engine,
        "workload": workload,
        "value_size": value_size,
        "pairs": pairs,
        "clean": side([p for p in pairs if p["clean"]]),
        "cpu_clean": side([p for p in pairs if p["cpu_clean"]]),
        "all": side(pairs),
        "control": {
            "runs": control,
            "unflagged_spread_pct": 100 * (max(ctl) - min(ctl)) / st.median(ctl)
            if ctl
            else None,
            "cpu_unflagged_spread_pct": 100
            * (max(cpu_ctl) - min(cpu_ctl))
            / st.median(cpu_ctl)
            if cpu_ctl
            else None,
        },
    }


def load(dirpath):
    d = Path(dirpath)
    rows = [json.loads(line) for line in (d / "ab.jsonl").read_text().splitlines()]
    # YCSB runs (y<round>-...) are also profiled=0 but go to their own files.
    tags = [
        line.split()[2]
        for line in (d / "run.log").read_text().splitlines()
        if line.startswith("== ") and "profiled=0" in line
    ]
    tags = [t for t in tags if t.startswith("ab")]
    state = {}
    for line in (d / "state.jsonl").read_text().splitlines():
        r = json.loads(line)
        state.setdefault(r["tag"], {})[r["phase"]] = r
    return rows, tags, state


def main():
    d = sys.argv[1]
    rows, tags, state = load(d)
    args = sys.argv[2:]
    kw = {}
    if args:
        kw = {"engine": args[0], "workload": args[1], "value_size": int(args[2])}
        if len(args) > 3:
            kw["new"] = args[3]
    json.dump(summarize(rows, tags, state, **kw), sys.stdout, indent=1)
    print()


if __name__ == "__main__":
    main()
