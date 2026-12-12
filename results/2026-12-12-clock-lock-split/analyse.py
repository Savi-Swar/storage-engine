"""Score the lock split's timed rounds. Run: python3 -I analyse.py

Reads runner-tail/run-*.txt: the rows in the "== raw <arm>" sections and
the run order from the live "== run" lines (before "== rows"). Ratios are
ratios of medians: over all 8 rounds, and over the 4 rounds in each order
(the variant first, the variant second) against clock.
"""

import json
import pathlib
import re
import statistics
import sys

here = pathlib.Path(__file__).parent
SHA = {
    "base": "96ba51e9f0f5f1d07729d5deb9c487aab4e1238a",
    "clock": "404af071f19b275302600e87b560b3d2db6c33a8",
    "ctc": "fa6349caecd26f51b1a95a4f4dcccc498797fb37",
    "cboth": "110feaa4044778a115fbfe9de2db286ccfbae6f1",
}
ARMS = ["base", "clock", "csm", "ctc", "cboth"]
CONDS = [("c", 8), ("c", 4), ("e", 8)]


def load(log):
    t = log.read_text()
    assert "\nCOMPLETE\n" in t, log
    csm = re.search(r"^commit csm ([0-9a-f]{40})$", t, re.M)[1]
    live = t[: t.index("\n== rows\n")]
    order = {}
    for m in re.finditer(r"^== run rd=(\d+) wl=(\w) th=(\d+) arm=(\w+) ", live, re.M):
        order.setdefault((int(m[1]), m[2], int(m[3])), []).append(m[4])
    rows = {}
    for arm in ARMS:
        sec = re.search(rf"^== raw {arm}\n(.*?)(?=^== |\Z)", t, re.M | re.S)[1]
        for line in sec.strip().splitlines():
            r = json.loads(line)
            want = csm if arm == "csm" else SHA[arm]
            assert r["commit"] == want, (arm, r["commit"])
            assert r["records"] == 1_000_000 and r["ops"] == 1_000_000, r
            assert r["settle_l0_empty"], r
            key = (r["seed"], r["workload"], r["threads"])
            assert (arm, key) not in rows
            rows[(arm, key)] = r
    for rd in range(1, 9):
        for wl, th in CONDS:
            assert order[(rd, wl, th)][0] == "base", (rd, wl, th)
            assert sorted(order[(rd, wl, th)]) == sorted(ARMS)
            for arm in ARMS:
                assert (arm, (rd, wl, th)) in rows, (arm, rd, wl, th)
    # The order design: each pair of CLOCK variants in each order in 4 of 8 rounds.
    variants = [a for a in ARMS if a != "base"]
    for wl, th in CONDS:
        for i, a in enumerate(variants):
            for b in variants[i + 1:]:
                n = sum(order[(rd, wl, th)].index(a) < order[(rd, wl, th)].index(b) for rd in range(1, 9))
                assert n == 4, (a, b, wl, th, n)
    return t, csm, order, rows


def val(r, what):
    op = "scan" if r["workload"] == "e" else "read"
    if what == "p99":
        return r["run"]["per_op"][op]["p99_us"]
    if what == "tput":
        return r["run"]["ops_per_sec"]
    raise ValueError(what)


def ratio(rows, order, a, b, wl, th, what, first=None):
    rds = [rd for rd in range(1, 9)
           if first is None or (order[(rd, wl, th)].index(a) < order[(rd, wl, th)].index(b)) == first]
    na = statistics.median(val(rows[(a, (rd, wl, th))], what) for rd in rds)
    nb = statistics.median(val(rows[(b, (rd, wl, th))], what) for rd in rds)
    return na / nb


out = {"runs": []}
for log in sorted(here.glob("runner-tail/run-*.txt")):
    t, csm, order, rows = load(log)
    model = re.search(r"^Model name:\s*(.+)$", t, re.M)[1].strip()
    cls = re.search(r"^CLASS (\w+): (?:base|clock) C read p99 ([\d.]+) us", t, re.M)
    run = {"run": log.stem.split("-")[1], "model": model, "class": cls[1], "csm": csm, "medians": {}, "vs": {}}
    for wl, th in CONDS:
        c = f"{wl}{th}"
        run["medians"][c] = {
            arm: {w: statistics.median(val(rows[(arm, (rd, wl, th))], w) for rd in range(1, 9)) for w in ("p99", "tput")}
            for arm in ARMS
        }
        for a, b in [("csm", "clock"), ("ctc", "clock"), ("cboth", "clock"), ("cboth", "ctc")]:
            for w in ("p99", "tput"):
                run["vs"][f"{a}/{b} {c} {w}"] = [round(ratio(rows, order, a, b, wl, th, w, f), 3) for f in (None, True, False)]
    out["runs"].append(run)
# Not a measurement: the passing smoke run's profile pass (100,000 records),
# reported as a lead. Long waits per thousand operations, by arm.
sys.path.insert(0, str(here / "runner"))
import waits  # noqa: E402

smoke = (here / "smoke" / "run-49008424592.txt").read_text()
out["smoke_profile_49008424592"] = {}
for arm in ARMS:
    raw = re.search(rf"^== waits {arm}\n(.*?)(?=^== |\Z)", smoke, re.M | re.S)[1]
    n, s, w = waits.parse(raw)
    wl = re.search(rf"^WAITS arm={arm} .*waits=(\d+) waits_per_kop=([\d.]+)", smoke, re.M)
    ops = int(wl[1]) * 1000 / float(wl[2])
    rp = re.search(rf"^RUNPHASE arm={arm} (.*)$", smoke, re.M)[1]
    b = [x for k in w for x in w[k]]
    ge = lambda lo: sum(c for low, _, c in b if low >= lo)  # noqa: E731
    tot = sum(n.values())
    out["smoke_profile_49008424592"][arm] = {
        "p99_read_us": float(re.search(rf"^PROF arm={arm} p99_read=([\d.]+)", smoke, re.M)[1]),
        "runphase": rp,
        "waits_per_kop": round(1000 * tot / ops, 1),
        "waits_ge_32us_per_kop": round(1000 * ge(32) / ops, 2),
        "share_of_waits_ge_32us": round(ge(32) / tot, 3),
        "waits_ge_128us_per_kop": round(1000 * ge(128) / ops, 2),
        "waits_ge_512us_per_kop": round(1000 * ge(512) / ops, 2),
    }
(here / "summary.json").write_text(json.dumps(out, indent=1) + "\n")
for arm, v in out["smoke_profile_49008424592"].items():
    print("smoke", arm, v)
for run in out["runs"]:
    print(run["run"], run["model"], run["class"])
    for c, m in run["medians"].items():
        print(" ", c, "p99", {a: round(v["p99"], 1) for a, v in m.items()}, "tput", {a: round(v["tput"]) for a, v in m.items()})
    for k, v in run["vs"].items():
        print("  ", k, "all %.2f  first %.2f  second %.2f" % tuple(v))
