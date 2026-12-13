"""Score every tail dispatch in runner-tail/ against prediction.md and its
addendum (rules A and B, predictions 1 to 11).

For each log: checks every row (commit, engine, 1M records and operations,
8 threads, settle_l0_empty true), that the six arms ran every workload in
every round in the order runner/dose.sh fixes, and the class. A dispatch is
scored only if main's median C read p99 over the 8 rounds is 80 us or more.

Ratios are arm over reference, as a ratio of medians: over all 8 rounds,
over the 4 rounds where the reference ran before the arm, and over the 4
where it ran after. Rule A's reference is main; rule B1's is `rocks`.

The profile counts (SHARDS, OFFCPU, WAKE) are recomputed from the raw
bpftrace output in the log and checked against the lines the runner
printed. The tree after the settle is read from each row: this engine's
`levels` and RocksDB's `levelstats`. Writes summary.json.
"""

import json
import re
import statistics
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[2] / "scripts" / "profile"))
import offcpu
import shards
import wake

here = Path(__file__).resolve().parent
RUNNER = (here / "runner" / "dose.sh").read_text()
ARMS = ("base", "s16", "s32", "s48", "s64", "rocks")
LSM = ARMS[:-1]
COMMIT = {
    arm: re.search(rf"^{arm.upper()}=([0-9a-f]{{40}})$", RUNNER, re.MULTILINE)[1]
    for arm in ARMS
}
CANDS = ("s32", "s48", "s64")
BLOCK_SHARDS = {"base": 16, "s16": 16, "s32": 32, "s48": 48, "s64": 64}
ORDERS = [
    s.split()
    for s in re.findall(
        r'"([^"]*)"', re.search(r"^orders=\((.*)\)$", RUNNER, re.MULTILINE)[1]
    )
][1:]
WLS = ["c", "e", "a", "b", "d", "f"]
N = 1_000_000
assert len(ORDERS) == 8 and all(sorted(o) == sorted(ARMS) for o in ORDERS)


def first(a, b):
    """Rounds where a ran before b."""
    return [
        rd for rd in range(1, 9) if ORDERS[rd - 1].index(a) < ORDERS[rd - 1].index(b)
    ]


def load(log):
    t = log.read_text()
    live = t.split("\n== rows\n")[0]
    order = {}
    for m in re.finditer(
        r"^== run rd=(\d) wl=(\w) th=8 arm=(\w+) ", live, re.MULTILINE
    ):
        order.setdefault((int(m[1]), m[2]), []).append(m[3])
    rows = {}
    for arm, commit in COMMIT.items():
        sec = re.search(
            rf"^== raw {arm}\n(.*?)(?=^== |^COMPLETE)", t, re.MULTILINE | re.DOTALL
        )[1]
        for line in sec.splitlines():
            r = json.loads(line)
            assert r["commit"] == commit, (arm, r["commit"])
            assert r["engine"] == ("rocksdb" if arm == "rocks" else "lsm"), (
                arm,
                r["engine"],
            )
            assert r["records"] == N and r["ops"] == N and r["threads"] == 8, r[
                "workload"
            ]
            assert r["settle_l0_empty"] is True, (arm, r["workload"])
            key = (r["seed"], r["workload"])
            assert key not in rows.get(arm, {}), (arm, key)
            rows.setdefault(arm, {})[key] = r
    for rd in range(1, 9):
        for wl in WLS:
            assert order[(rd, wl)] == ORDERS[rd - 1], (rd, wl, order[(rd, wl)])
            for arm in ARMS:
                assert (rd, wl) in rows[arm], (arm, rd, wl)
    for arm in ARMS:
        assert len(rows[arm]) == 48, (arm, len(rows[arm]))
    assert sum(len(v) for v in order.values()) == 288
    return t, rows


def p99(op):
    return lambda r: r["run"]["per_op"][op]["p99_us"]


def tput(r):
    return r["run"]["ops_per_sec"]


def med(rows, arm, wl, get, rounds=range(1, 9)):
    return statistics.median(get(rows[arm][(rd, wl)]) for rd in rounds)


def three(rows, arm, ref, wl, get):
    """Ratio arm/ref overall, in rounds where ref ran first, where arm ran first."""
    rf = first(ref, arm)
    sets = [range(1, 9), rf, [rd for rd in range(1, 9) if rd not in rf]]
    return [
        round(med(rows, arm, wl, get, s) / med(rows, ref, wl, get, s), 3) for s in sets
    ]


def cells(rows):
    """The 17 cells: (name, getter, kind) with kind p99 or tput."""
    out = []
    for wl in WLS:
        for op in sorted(rows["base"][(1, wl)]["run"]["per_op"]):
            out.append((f"{wl} {op} p99", wl, p99(op), "p99"))
        out.append((f"{wl} tput", wl, tput, "tput"))
    assert len(out) == 17, [c[0] for c in out]
    return out


def rule_a(rows, arm):
    r = {name: three(rows, arm, "base", wl, g) for name, wl, g, _ in cells(rows)}
    v = {}
    v["1 C read p99 <= 0.3x"] = all(x <= 0.3 for x in r["c read p99"])
    v["2 E scan p99 0.8x-1.25x"] = all(0.8 <= x <= 1.25 for x in r["e scan p99"])
    v["3 throughput >= 0.95x, A-F"] = all(
        x >= 0.95 for wl in WLS for x in r[f"{wl} tput"]
    )
    others = [
        k for k in r if k.endswith(" p99") and k not in ("c read p99", "e scan p99")
    ]
    assert len(others) == 9, others
    v["4 other p99 <= 1.10x"] = all(x <= 1.10 for k in others for x in r[k])
    fails = {}
    for k, x in r.items():
        lo, hi = {
            "c read p99": (0, 0.3),
            "e scan p99": (0.8, 1.25),
        }.get(k, (0.95, float("inf")) if k.endswith("tput") else (0, 1.10))
        if any(not lo <= y <= hi for y in x):
            fails[k] = x
    v["failing cells"] = fails
    v["rule A holds"] = all(v[k] for k in v if k[0] in "1234")
    return r, v


def rule_b(rows, arm):
    vs_rocks, b1_fail, b2_fail = {}, {}, {}
    for name, wl, g, kind in cells(rows):
        x = three(rows, arm, "rocks", wl, g)
        vs_rocks[name] = x
        if kind == "p99":
            if any(y > 1.5 for y in x):
                b1_fail[name] = x
        elif any(y < 1 / 1.5 for y in x):
            b1_fail[name] = x
        a, b, rk = (
            med(rows, arm, wl, g),
            med(rows, "base", wl, g),
            med(rows, "rocks", wl, g),
        )
        if kind == "p99":
            bad = a > 1.10 * b and a > 1.10 * rk
        else:
            bad = a < 0.95 * b and a < 0.95 * rk
        if bad:
            b2_fail[name] = {"vs_main": round(a / b, 3), "vs_rocks": round(a / rk, 3)}
    v = {
        "B1 failing cells (vs rocks: all, rocks-first, arm-first)": b1_fail,
        "B2 failing cells": b2_fail,
        "rule B holds": not b1_fail and not b2_fail,
    }
    return vs_rocks, v


def printed(t, prefix, lab, extra=""):
    line = re.search(rf"^{prefix} arm={lab} {extra}(.*)$", t, re.MULTILINE)[1]
    return {k: float(v) for k, v in re.findall(r"(\w+)=([\d.]+)", line)}


def profile(t):
    out = {}
    for arm in LSM:
        for lab in (arm, f"{arm}_e"):
            raw = re.search(
                rf"^== waits {lab}\n(.*?)(?=^== |^COMPLETE)",
                t,
                re.MULTILINE | re.DOTALL,
            )[1]
            maps = shards.parse(raw)
            sh = {
                s: printed(t, "SHARDS", lab, f"site={s} ") for s in ("block", "table")
            }
            wk = printed(t, "WAKE", lab)
            # The window's operations, as the scripts were given them.
            ops = wk["other"] * 1000 / wk["other_per_kop"]
            for site, n in (("block", BLOCK_SHARDS[arm]), ("table", 16)):
                d = shards.summary(maps, site, n, ops)
                for k in (
                    "shards",
                    "locks_contended",
                    "g32",
                    "g32_hot",
                    "g32_median",
                    "g512",
                    "g512_hot",
                ):
                    assert d[k] == sh[site][k], (lab, site, k, d[k], sh[site][k])
            oc = printed(t, "OFFCPU", lab)
            for k, name in (
                ("yn", "yield"),
                ("y32", "yield_ge32"),
                ("y512", "yield_ge512"),
                ("pn", "preempt"),
                ("p32", "preempt_ge32"),
                ("p512", "preempt_ge512"),
            ):
                assert offcpu.count(raw, k) == oc[name], (lab, k)
            for k, name in (
                ("wo", "write_calls"),
                ("wwn", "write"),
                ("ww32", "write_ge32"),
                ("ww512", "write_ge512"),
                ("wxn", "other"),
                ("wx32", "other_ge32"),
                ("wx512", "other_ge512"),
            ):
                assert wake.count(raw, k) == wk[name], (lab, k)
            out[lab] = {
                "runphase": re.search(rf"^RUNPHASE arm={lab} (.*)$", t, re.MULTILINE)[
                    1
                ],
                "prof_p99_us": printed(t, "PROF", lab),
                "block": sh["block"],
                "table": sh["table"],
                "offcpu": oc,
                "wake": wk,
            }
    return out


def tree(rows):
    """Non-empty levels after the settle, per arm: the distinct shapes over 48 rows."""
    out = {}
    for arm in ARMS:
        shapes = {}
        for r in rows[arm].values():
            es = r["load"]["engine_stats_after_settle"]
            if arm == "rocks":
                lv = [
                    (int(m[1]), int(m[2]), float(m[3]))
                    for m in re.finditer(
                        r"^\s*(\d+)\s+(\d+)\s+([\d.]+)\s*$",
                        es["levelstats"],
                        re.MULTILINE,
                    )
                ]
                key = tuple(f"L{l}:{f}f/{mb:.0f}MB" for l, f, mb in lv if f)
            else:
                key = tuple(
                    f"L{l}:{f}f/{b / 1e6:.0f}MB"
                    for l, (f, b) in enumerate(es["levels"])
                    if f
                )
            assert not key[0].startswith("L0:"), (arm, key)
            shapes[" ".join(key)] = shapes.get(" ".join(key), 0) + 1
        out[arm] = shapes
    return out


def predictions(rows, ra, rb, p):
    v = {}
    o = lambda arm, name: ra[arm][0][name]
    v["5a s16 C read p99 0.8x-1.25x (overall)"] = (
        0.8 <= o("s16", "c read p99")[0] <= 1.25
    )
    v["5b s16 E scan/E insert/B update/D insert p99 0.9x-1.10x, each order"] = all(
        0.9 <= x <= 1.10
        for k in ("e scan p99", "e insert p99", "b update p99", "d insert p99")
        for x in o("s16", k)
    )
    es = {a: o(a, "e scan p99")[0] for a in ("s16", "s32", "s48")}
    cr = {a: o(a, "c read p99")[0] for a in ("s16", "s32", "s48")}
    v["6 E scan s16 < s32 < s48; C read cut more in s32 and s48 than s16"] = (
        es["s16"] < es["s32"] < es["s48"]
        and cr["s32"] < cr["s16"]
        and cr["s48"] < cr["s16"]
    )
    blk = {a: p[a]["block"]["g32_per_kop"] for a in LSM}
    v["7 C pass block ge32/kop: s16 0.8x-1.6x main; s48 < s32 < s16"] = (
        0.8 * blk["base"] <= blk["s16"] <= 1.6 * blk["base"]
        and blk["s48"] < blk["s32"] < blk["s16"]
    )
    wk = {a: p[f"{a}_e"]["wake"]["write_ge32_per_kwrite"] for a in LSM}
    v["8a E write-path wakes ge32/kcall: s48 >= 1.5x main; s16 0.7x-1.4x"] = (
        wk["s48"] >= 1.5 * wk["base"]
        and 0.7 * wk["base"] <= wk["s16"] <= 1.4 * wk["base"]
    )
    pr = {a: p[f"{a}_e"]["offcpu"]["preempt_ge512_per_kop"] for a in LSM}
    v["8b E preempt ge512/kop: s48 >= 1.5x main; s16 0.7x-1.4x"] = (
        pr["s48"] >= 1.5 * pr["base"]
        and 0.7 * pr["base"] <= pr["s16"] <= 1.4 * pr["base"]
    )
    v["9 rocks E scan, E insert, B update, D insert p99 above main's (overall)"] = all(
        o("rocks", k)[0] > 1
        for k in ("e scan p99", "e insert p99", "b update p99", "d insert p99")
    )
    v["10 s64 passes rule B"] = rb["s64"][1]["rule B holds"]
    v["10 s16 fails rule B with C read p99 > 1.5x rocks"] = (
        not rb["s16"][1]["rule B holds"] and rb["s16"][0]["c read p99"][0] > 1.5
    )
    v["11 s64 C read p99 <= 0.3x and E scan p99 > 1.25x (overall)"] = (
        o("s64", "c read p99")[0] <= 0.3 and o("s64", "e scan p99")[0] > 1.25
    )
    profile_ratios = {
        a: {
            "c_block_ge32": round(blk[a] / blk["base"], 3),
            "e_write_wake_ge32_per_kcall": round(wk[a] / wk["base"], 3),
            "e_preempt_ge512": round(pr[a] / pr["base"], 3),
        }
        for a in LSM[1:]
    }
    return v, profile_ratios


def main():
    out = {
        "commits": COMMIT,
        "rounds_main_first": {a: first("base", a) for a in ARMS[1:]},
        "rounds_rocks_first": {a: first("rocks", a) for a in LSM},
        "dispatches": {},
    }
    for log in sorted((here / "runner-tail").glob("run-*.txt")):
        t, rows = load(log)
        model = re.search(r"^Model name:\s+(.+)$", t, re.MULTILINE)[1].strip()
        cls = re.search(
            r"^CLASS (\w+): base C read p99 ([\d.]+) us in round 1", t, re.MULTILINE
        )
        assert cls[1] == "tail", cls[0]
        base_c = med(rows, "base", "c", p99("read"))
        d = {
            "model": model,
            "round1_base_c_p99_us": float(cls[2]),
            "base_c_p99_median_us": round(base_c, 1),
            "scored": base_c >= 80,
        }
        medians = {}
        for name, wl, g, _ in cells(rows):
            for arm in ARMS:
                medians[f"{arm} {name}"] = round(med(rows, arm, wl, g), 1)
        d["medians"] = medians
        ra = {a: rule_a(rows, a) for a in ARMS[1:]}
        rb = {a: rule_b(rows, a) for a in LSM}
        d["vs_main_all_mainfirst_armfirst"] = {a: ra[a][0] for a in ra}
        d["rule_a"] = {a: ra[a][1] for a in ra}
        d["vs_rocks_all_rocksfirst_armfirst"] = {a: rb[a][0] for a in rb}
        d["rule_b"] = {a: rb[a][1] for a in rb}
        d["profile"] = profile(t)
        d["predictions_5_11"], d["profile_ratios"] = predictions(
            rows, ra, rb, d["profile"]
        )
        d["tree_after_settle"] = tree(rows)
        out["dispatches"][log.stem[4:]] = d
    (here / "summary.json").write_text(json.dumps(out, indent=1) + "\n")
    for k, d in out["dispatches"].items():
        print(
            k,
            d["model"],
            "scored" if d["scored"] else "NOT scored",
            "| base C p99 median",
            d["base_c_p99_median_us"],
        )
        print("  medians (us, ops/s):")
        for name in [c for c in d["vs_main_all_mainfirst_armfirst"]["s16"]]:
            print(
                f"   {name:14}",
                "  ".join(f"{a} {d['medians'][f'{a} {name}']:>9}" for a in ARMS),
            )
        for a in ARMS[1:]:
            print(
                f"  {a} vs main (all, main-first, arm-first); rule A {d['rule_a'][a]['rule A holds']}"
            )
            for name, x in d["vs_main_all_mainfirst_armfirst"][a].items():
                rk = d["vs_rocks_all_rocksfirst_armfirst"].get(a, {}).get(name)
                print(
                    f"   {name:14} {x[0]:.3f} {x[1]:.3f} {x[2]:.3f}"
                    + (f"   vs rocks {rk[0]:.3f} {rk[1]:.3f} {rk[2]:.3f}" if rk else "")
                )
            print("   A failing:", d["rule_a"][a]["failing cells"])
            if a in d["rule_b"]:
                print("   rule B", d["rule_b"][a])
        print("  base vs rocks: rule B", d["rule_b"]["base"])
        for name, x in d["predictions_5_11"].items():
            print("  ", name, x)
        print("   profile ratios", d["profile_ratios"])
        print("   tree after settle", d["tree_after_settle"])


if __name__ == "__main__":
    main()
