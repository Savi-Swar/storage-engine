"""Print the exploratory grid's paired ratios (unscored; prediction.md, "What was looked at first").

Usage: python3 -I explore/table.py   (from the folder above, or anywhere)

Each grid job built the try branch profile/try-500k3-knobs (7b9f663) once and
ran fillrandom (the row's cell) with knobs set in the environment:
LSM_LEADER_PAUSES=4294967295 makes the leader's wait for the writer lock spin
without yielding (the change C makes), LSM_PAUSES=N adds N spin-loop hints
before each of a follower's yields. With no knob set the build runs main's
code. Rounds alternate the variant order (round 2 reversed), so each ratio is
a variant against base in the same round of the same job.
"""

import json
import re
import statistics
import sys
from pathlib import Path

HERE = Path(__file__).resolve().parent
LINE = re.compile(r"^r(\d+)-(\S+) F=(\d+) L=(\d+) rc=(\d+) (\d+) writes/s$")


def job(d: Path) -> dict:
    cpu = (d / "cpu.txt").read_text().split(":", 1)[1].strip()
    rate: dict[tuple, int] = {}
    for ln in (d / "summary.txt").read_text().splitlines():
        m = LINE.match(ln.strip())
        if not m:
            raise SystemExit(f"{d}: unreadable line {ln!r}")
        rd, name, _f, _l, rc, wps = m.groups()
        if rc != "0":
            raise SystemExit(f"{d}: {ln!r} failed")
        rate[(int(rd), name)] = int(wps)
    return {"run": d.name, "cpu": cpu, "rate": rate}


def main() -> dict:
    jobs = [job(d) for d in sorted(HERE.iterdir()) if (d / "summary.txt").exists()]
    out = {"jobs": []}
    for j in jobs:
        names = sorted({n for (_, n) in j["rate"]} - {"base"})
        rounds = sorted({rd for (rd, _) in j["rate"]})
        ratios = {
            n: [round(j["rate"][(rd, n)] / j["rate"][(rd, "base")], 4) for rd in rounds]
            for n in names
        }
        out["jobs"].append(
            {
                "run": j["run"],
                "cpu": j["cpu"],
                "base": [j["rate"][(rd, "base")] for rd in rounds],
                "lmax": [j["rate"][(rd, "lmax")] for rd in rounds],
                "ratio_over_base": ratios,
            }
        )
    lm = [r for j in out["jobs"] for r in j["ratio_over_base"]["lmax"]]
    out["lmax_over_base"] = {
        "rounds": len(lm),
        "min": min(lm),
        "median": statistics.median(lm),
        "max": max(lm),
        "above_1": sum(r > 1 for r in lm),
    }
    # The other variants against base, and the follower spins on top of
    # lmax against lmax itself, in the same round.
    groups = {"f*lmax": lambda n: n.startswith("f") and n.endswith("lmax"), "l32": "l32".__eq__, "f32": "f32".__eq__}
    out["others"] = {}
    for g, match in groups.items():
        rs = [r for j in out["jobs"] for n, v in j["ratio_over_base"].items() if match(n) for r in v]
        out["others"][g] = {"rounds": len(rs), "min": min(rs), "max": max(rs)}
    slower = total = 0
    for j in jobs:
        for (rd, n), v in j["rate"].items():
            if n.startswith("f") and n.endswith("lmax"):
                total += 1
                slower += v < j["rate"][(rd, "lmax")]
    out["others"]["f*lmax"]["slower_than_lmax"] = f"{slower} of {total}"
    return out


if __name__ == "__main__":
    json.dump(main(), sys.stdout, indent=1)
    print()
