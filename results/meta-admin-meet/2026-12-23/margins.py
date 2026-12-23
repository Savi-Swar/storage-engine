"""Timings of the two admins in the instrumented probe runs.

For each run of the test: when the tick admin finished asking every
shard's leader for its size (`tick_prelude_done`, from `tick_start`), how
long the three moves took (first claim to last move), and the margin: the
last move's time minus the tick's prelude end. A run with a negative
margin is one where the tick arrives after the last move, finds nothing
pending and nothing to plan, and the two admins never meet.

    python3 -I margins.py        # prints the README's table
"""

import re
import statistics
from collections import defaultdict
from pathlib import Path

HERE = Path(__file__).resolve().parent
EVENT = re.compile(r"\s+(\S+) i=(\d+) PROBE (\S+) t=(\d+) (\S+)(.*)")

# (folder, label in lines.txt, what the README calls it)
SETS = [
    ("probe1", "probe-load", "test alone, 4 burners"),
    ("probe2-mech", "single-load16", "test alone, 16 burners"),
    ("probe2-mech", "full-load4-probe", "all 13 tests at once, 4 burners"),
]


def runs(folder, label):
    out = defaultdict(list)
    for line in (HERE / folder / "lines.txt").read_text().splitlines():
        m = EVENT.match(line)
        if m and m[1] == label:
            out[int(m[2])].append((m[3], int(m[4]), m[5], m[6].strip()))
    return out


def timings(events):
    """(prelude_ms, moves_ms, margin_ms, met) for one run of the test."""
    tick, t0 = next((th, t) for th, t, kind, _ in events if kind == "tick_start")
    starts = [
        th for th, _, kind, _ in events if kind == "rebalance_start" and th != tick
    ]
    if starts:
        rebal = starts[0]
    else:  # probe1 printed no rebalance_start: the other thread claiming a move
        rebal = next(
            th
            for th, t, kind, rest in events
            if kind == "claim" and rest.startswith("Move") and th != tick and t >= t0
        )
    mine = [e for e in events if e[0] in (tick, rebal)]
    done = next(t for _, t, kind, _ in mine if kind == "tick_prelude_done")
    moved = sorted(t for _, t, kind, _ in mine if kind == "moved")
    assert len(moved) == 3, moved
    first = min(t for th, t, kind, _ in mine if th == rebal and kind == "claim")
    met = sum(1 for _, _, kind, _ in mine if kind in ("wait", "conflict"))
    return done - t0, moved[-1] - first, moved[-1] - done, met


def table():
    rows = []
    for folder, label, name in SETS:
        ts = [timings(ev) for ev in runs(folder, label).values()]
        pre = [t[0] for t in ts]
        mv = [t[1] for t in ts]
        mar = [t[2] for t in ts]
        rows.append(
            {
                "name": name,
                "runs": len(ts),
                "prelude": (min(pre), statistics.median(pre), max(pre)),
                "moves": (min(mv), statistics.median(mv)),
                "margin": min(mar),
                "unmet": sum(1 for t in ts if t[3] == 0),
            }
        )
    return rows


def fmt(x):
    return f"{x:g}"


def lines():
    out = [
        "| runs | load | tick's leader queries, ms: min / median / max | three moves, ms: min / median | smallest margin, ms | runs where they did not meet |",
        "| --- | --- | --- | --- | --- | --- |",
    ]
    for r in table():
        p, m = r["prelude"], r["moves"]
        out.append(
            f"| {r['runs']} | {r['name']} | {' / '.join(map(fmt, p))} | {' / '.join(map(fmt, m))} | {r['margin']} | {r['unmet']} |"
        )
    return out


if __name__ == "__main__":
    print("\n".join(lines()))
