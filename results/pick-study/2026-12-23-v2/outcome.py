"""Tables for the pick study v2 outcome, generated from the committed runs.

Usage: python3 -I outcome.py [runs dir]   (default ../2026-12-23-v2-runs)

Prints the markdown block that outcome.md carries between its
BEGIN/END GENERATED markers (scripts/test_pick_study_v2_outcome.py checks
they are equal). Every figure is score.py's own or read from the runs.
"""

import re
import sys
from pathlib import Path

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE))
import score  # noqa: E402


def attempt_rows(runs, units):
    out = []
    for d in sorted(p for p in Path(runs).iterdir() if p.is_dir()):
        log = (d / "offload.txt").read_text()
        idx = int(re.search(r"IDX=(\d+)", log).group(1))
        rc, secs = re.search(r"^--- rc=(\d+) seconds=(\d+)", log, re.M).groups()
        cpu = re.search(r"Model name:\s*(.+)", (d / "machine.txt").read_text()).group(1).strip()
        commit = (d / "commit.txt").read_text().strip()
        us = [u for u in units if u["attempt"] == d.name]
        same_b = sum(u["base"][0]["l2_parent_bytes"] == u["base"][1]["l2_parent_bytes"] for u in us)
        same_l = sum(u["less"][0]["l2_parent_bytes"] == u["less"][1]["l2_parent_bytes"] for u in us)
        out.append((idx, d.name, commit[:7], int(rc), int(secs), cpu, len(us), same_b, same_l))
    return sorted(out)


def block(runs):
    atts = score.attempts(runs)
    units = score.units_of(atts)
    v = score.score(atts)
    L = []
    L.append("| claim | verdict |")
    L.append("|---|---|")
    for k in ("C1", "C2-a", "C2-f", "C3-a", "C3-f", "all_c2_c3", "all"):
        L.append(f"| {k} | {v[k]} |")
    L.append("")
    L.append(f"C1: {v['c1_over_picks']} over-picks in change runs; {v['c1_l1_picks']} picks from L1 in change runs.")
    L.append("")
    L.append("| workload | units | eligible (min, rr) | R | C2 sign test: change < base, > base, p | mean WA ratio | C3 sign test: change < base, > base, p | merging runs base, change | over-picks base, change | base pairs over 10% apart |")
    L.append("|---|---|---|---|---|---|---|---|---|---|")
    for wl in score.WORKLOADS:
        c = v["cells"][wl]
        d2 = c["c2_d"]
        mine = [u for u in units if u["workload"] == wl]
        d3 = [score._mean(u["less"], "write_amplification") - score._mean(u["base"], "write_amplification") for u in mine]
        e = c["eligible_by_config"]
        L.append(
            f"| {wl} | {c['units']} | {c['eligible']} ({e['lsm-4-min']}, {e['lsm-4-rr']}) | {c['c2_R']:.3f} "
            f"| {sum(x < 0 for x in d2)}, {sum(x > 0 for x in d2)}, {c['c2_p']:.2g} | {c['c3_mean_r']:.3f} "
            f"| {sum(x < 0 for x in d3)}, {sum(x > 0 for x in d3)}, {c['c3_p']:.2g} "
            f"| {c['merging_runs']['base']}, {c['merging_runs']['less']} | {c['over_picks']['base']}, {c['over_picks']['less']} "
            f"| {c['base_spread_over_bar']} |"
        )
    L.append("")
    L.append("| IDX | offload run | commit | rc | seconds | CPU | units | base pairs with equal L2 bytes | change pairs with equal L2 bytes |")
    L.append("|---|---|---|---|---|---|---|---|---|")
    rows = attempt_rows(runs, units)
    for r in rows:
        L.append("| " + " | ".join(str(x) for x in r) + " |")
    L.append("")
    tb, tl = sum(r[7] for r in rows), sum(r[8] for r in rows)
    L.append(f"Within a loaded database, the 2 base runs read equal L2 parent bytes in {tb} of {len(units)} units and the 2 change runs in {tl} of {len(units)}.")
    L.append("")
    L.append("| CPU | attempts | base pairs equal | change pairs equal |")
    L.append("|---|---|---|---|")
    for cpu in sorted({r[5] for r in rows}):
        rs = [r for r in rows if r[5] == cpu]
        L.append(f"| {cpu} | {len(rs)} | {sum(r[7] for r in rs)} of {sum(r[6] for r in rs)} | {sum(r[8] for r in rs)} of {sum(r[6] for r in rs)} |")
    L.append("")
    L.append("Exploratory, not a claim: C2's rule on only the units whose 2 base runs and 2 change runs each read equal L2 parent bytes.")
    L.append("")
    L.append("| workload | units with both pairs equal | eligible | R | change < base, > base, p |")
    L.append("|---|---|---|---|---|")
    for wl in score.WORKLOADS:
        mine = [
            u for u in units
            if u["workload"] == wl
            and u["base"][0]["l2_parent_bytes"] == u["base"][1]["l2_parent_bytes"]
            and u["less"][0]["l2_parent_bytes"] == u["less"][1]["l2_parent_bytes"]
        ]
        el = [u for u in mine if any(r["l2_parent_bytes"] > 0 for r in u["base"] + u["less"])]
        d = [score._mean(u["less"], "l2_parent_bytes") - score._mean(u["base"], "l2_parent_bytes") for u in el]
        r = sum(score._mean(u["less"], "l2_parent_bytes") for u in el) / sum(score._mean(u["base"], "l2_parent_bytes") for u in el)
        L.append(f"| {wl} | {len(mine)} | {len(el)} | {r:.3f} | {sum(x < 0 for x in d)}, {sum(x > 0 for x in d)}, {score.sign_test_p(d):.2g} |")
    return "\n".join(L) + "\n"


if __name__ == "__main__":
    print(block(sys.argv[1] if len(sys.argv) > 1 else HERE.parent / "2026-12-23-v2-runs"), end="")
