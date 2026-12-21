"""Score the write-flood A/B rows against the predictions.

Usage: python3 -I score.py  (from anywhere). Each *.jsonl here is one
runner's rounds in run order. Arms: A main c9e5494, B the branch, C the
branch with applying not bounded (third A/B and the verifier's run only).
A pair is two adjacent rounds of two different arms on one runner.

Builds of B: ab1-* ran d5da975; ab2-*, verifier-* and ab3-* ran the
final build (279ea38, a1b5319 and 74a715a share its source; the B rkv
binary is 33902bba199d in all three).
"""

import glob
import itertools
import json
import os

HERE = os.path.dirname(os.path.abspath(__file__))
FINAL = ("ab2", "verifier", "ab3")


def runners(prefixes):
    out = []
    for prefix in prefixes:
        for f in sorted(glob.glob(os.path.join(HERE, prefix + "-*.jsonl"))):
            with open(f) as fh:
                out.append((os.path.basename(f), [json.loads(line) for line in fh]))
    return out


def arm(r):
    return r["label"][0]


def pairs(prefixes, x, y):
    """(x round, y round, arm run first) for every adjacent x-y pair."""
    out = []
    for _, rows in runners(prefixes):
        for a, b in itertools.pairwise(rows):
            if {arm(a), arm(b)} == {x, y}:
                rx, ry = (a, b) if arm(a) == x else (b, a)
                out.append((rx, ry, arm(a)))
    return out


def rounds(prefixes, which):
    return [r for _, rows in runners(prefixes) for r in rows if arm(r) == which]


def rng(xs, fmt="{:.0f}"):
    return (fmt + " to " + fmt).format(min(xs), max(xs))


def arm_summary(prefixes, which):
    rs = rounds(prefixes, which)
    if not rs:
        return
    probes = sum(
        r["leader_status"]["answered"] + r["leader_status"]["failed"] for r in rs
    )
    print(
        f"  {which}: {len(rs)} rounds | leader kept {sum(r['leader_kept'] for r in rs)}"
        f" | probes timed out {sum(r['leader_status']['failed'] for r in rs)} of {probes}"
        f" | rounds with Timeout answers {sum(1 for r in rs if r['answers'].get('Timeout'))}"
        f" (max {max(r['answers'].get('Timeout', 0) for r in rs)})"
        f" | slowest {rng([r['leader_status']['max_ms'] for r in rs])} ms"
        f" | status p50 {rng([r['leader_status']['p50_ms'] for r in rs])} ms"
        f" | status answers/s {rng([r['leader_status']['answered'] / r['flood_s'] for r in rs], '{:.1f}')}"
        f" | peak RSS {rng([r['leader_rss_kib']['hwm'] / 1024 for r in rs])} MiB"
        f" | Ok/s {rng([r['ok_per_s'] for r in rs])}"
        f" | NotLeader max {max(r['answers'].get('NotLeader', 0) for r in rs)}"
        f" | flood {rng([r['flood_s'] for r in rs], '{:.1f}')} s"
        f" | lost/wrong/refused-applied"
        f" {sum(r['ok_missing'] for r in rs)}/{sum(r['ok_wrong'] for r in rs)}/{sum(r['refused_present'] for r in rs)}"
    )


def pair_summary(prefixes, x, y):
    ps = pairs(prefixes, x, y)
    if not ps:
        return
    ok = [b["ok_per_s"] / a["ok_per_s"] for a, b, _ in ps]
    st = [
        (b["leader_status"]["answered"] / b["flood_s"])
        / (a["leader_status"]["answered"] / a["flood_s"])
        for a, b, _ in ps
    ]
    single = [b["single_put_us"]["p50"] / a["single_put_us"]["p50"] for a, b, _ in ps]
    slow = sum(
        1
        for a, b, _ in ps
        if b["leader_status"]["max_ms"] <= a["leader_status"]["max_ms"]
    )
    print(
        f"  {y}/{x}, {len(ps)} pairs ({sum(f == x for *_, f in ps)} with {x} first):"
        f" Ok/s {', '.join(f'{v:.2f}' for v in ok)}"
        f" | below 0.7: {sum(v < 0.7 for v in ok)} | above 1: {sum(v > 1 for v in ok)}"
        f" | status answers/s {rng(st, '{:.2f}')}"
        f" | single-put p50 {rng(single, '{:.3f}')}"
        f" | {y} slowest status <= {x}'s in {slow}"
    )


def report(name, prefixes):
    print(f"== {name}")
    for which in "ABC":
        arm_summary(prefixes, which)
    for x, y in (("A", "B"), ("A", "C"), ("B", "C")):
        pair_summary(prefixes, x, y)


for f, rows in runners(("ab1",) + FINAL):
    print(f, " ".join(r["label"] for r in rows))
report("first A/B (d5da975)", ("ab1",))
report("second A/B (final build)", ("ab2",))
report("verifier's run (final build)", ("verifier",))
report("third A/B (final build)", ("ab3",))
report("every round of the final build", FINAL)
