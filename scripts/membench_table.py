#!/usr/bin/env python3
"""Summarise membench runs (src/bin/membench.rs): one job's rows.jsonl.

For each arm and each run order (which arm ran first in the round) the
median, min and max of ns per insert and ns per seek, and per round:
- E, rand's insert minus seq's insert: what random keys add to an insert;
- the search's share, (rand's seek minus seq's seek) / E;
- alloc's insert over rand's insert.
E and the share are also given over the per-arm medians, per order and
overall. The noise floor is the widest (max - min) / median of one arm's
insert time in one order.

Usage: membench_table.py [--text] <job dir with rows.jsonl>
"""

import json
import statistics
import sys
from pathlib import Path

ARMS = ("seq", "rand", "alloc")
ORDERS = ("seq_first", "alloc_first")


def load(job):
    rows = [
        json.loads(line)
        for line in (Path(job) / "rows.jsonl").read_text().splitlines()
        if line.strip()
    ]
    for r in rows:
        if r["arm"] not in ARMS or r["first"] not in ("seq", "alloc"):
            raise ValueError(f"unexpected row {r}")
    return rows


def spread(values):
    m = statistics.median(values)
    return {
        "median": m,
        "min": min(values),
        "max": max(values),
        "n": len(values),
        "spread": (max(values) - min(values)) / m,
    }


def per_round(rows):
    out = []
    for rd in sorted({r["round"] for r in rows}):
        by = {r["arm"]: r for r in rows if r["round"] == rd}
        if set(by) != set(ARMS):
            raise ValueError(f"round {rd} has arms {sorted(by)}")
        e = by["rand"]["insert_ns"] - by["seq"]["insert_ns"]
        out.append(
            {
                "round": rd,
                "order": by["seq"]["first"] + "_first",
                "E_ns": e,
                "search_share": (by["rand"]["seek_ns"] - by["seq"]["seek_ns"]) / e
                if e > 0
                else None,
                "alloc_over_rand": by["alloc"]["insert_ns"] / by["rand"]["insert_ns"],
            }
        )
    return out


def summarise(rows):
    scopes = {"all": rows}
    for o in ORDERS:
        scopes[o] = [r for r in rows if r["first"] + "_first" == o]
    arms, ratios = {}, {}
    for name, rs in scopes.items():
        if not rs:
            # A job with no round in this order (fewer than 2 rounds).
            arms[name] = ratios[name] = None
            continue
        arms[name] = {}
        for a in ARMS:
            ins = [r["insert_ns"] for r in rs if r["arm"] == a]
            seek = [
                r["seek_ns"] for r in rs if r["arm"] == a and r["seek_ns"] is not None
            ]
            arms[name][a] = {
                "insert_ns": spread(ins),
                "seek_ns": spread(seek) if seek else None,
            }
        m = arms[name]
        e = m["rand"]["insert_ns"]["median"] - m["seq"]["insert_ns"]["median"]
        ratios[name] = {
            "E_ns": e,
            "search_share": (
                m["rand"]["seek_ns"]["median"] - m["seq"]["seek_ns"]["median"]
            )
            / e
            if e > 0
            else None,
            "alloc_over_rand": m["alloc"]["insert_ns"]["median"]
            / m["rand"]["insert_ns"]["median"],
        }
    noise = max(
        arms[o][a]["insert_ns"]["spread"] for o in ORDERS if arms[o] for a in ARMS
    )
    entries = sorted({r["entries"] for r in rows})
    return {
        "rounds": len({r["round"] for r in rows}),
        "entries": entries,
        "commit": sorted({r.get("commit") or "" for r in rows}),
        "arms": arms,
        "ratios": ratios,
        "per_round": per_round(rows),
        "noise_floor": noise,
    }


def text(s):
    lines = [
        f"rounds {s['rounds']}, entries per memtable {s['entries']}, noise floor {s['noise_floor']:.1%}"
    ]
    for scope in ("all",) + ORDERS:
        if s["arms"][scope] is None:
            lines.append(f"{scope:>11}: no rounds")
            continue
        a = s["arms"][scope]
        r = s["ratios"][scope]
        share = "-" if r["search_share"] is None else f"{r['search_share']:.2f}"
        lines.append(
            f"{scope:>11}: seq {a['seq']['insert_ns']['median']:.0f} ns, rand {a['rand']['insert_ns']['median']:.0f} ns, "
            f"alloc {a['alloc']['insert_ns']['median']:.0f} ns; seek seq {a['seq']['seek_ns']['median']:.0f}, "
            f"rand {a['rand']['seek_ns']['median']:.0f}; E {r['E_ns']:.0f} ns, search share {share}"
        )
    return "\n".join(lines)


def main(argv):
    as_text = "--text" in argv
    args = [a for a in argv if a != "--text"]
    if len(args) != 1:
        print(__doc__, file=sys.stderr)
        return 2
    s = summarise(load(args[0]))
    print(text(s) if as_text else json.dumps(s, indent=1, sort_keys=True))
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
