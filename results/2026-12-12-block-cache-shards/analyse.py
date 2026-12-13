"""Score every tail dispatch in runner-tail/ against prediction.md.

For each log: checks every row (commit, 1M records and operations, 8
threads, the settle), that the three arms ran every workload in every round
in the order runner/bcs.sh fixes, and the class; scores the dispatch only if
main's median C read p99 over the 8 rounds is 80 us or more. Ratios are a
candidate over main, ratio of medians over all 8 rounds, over the 4 rounds
where main ran before that candidate and over the 4 where it ran after.
The profile counts are recomputed from the raw bpftrace output in the log
and checked against the SHARDS and OFFCPU lines the runner printed.
Writes summary.json.
"""

import json
import re
import statistics
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[2] / "scripts" / "profile"))
import offcpu
import shards

here = Path(__file__).resolve().parent
RUNNER = (here / "runner" / "bcs.sh").read_text()
COMMIT = {
    arm: re.search(rf"^{var}=([0-9a-f]{{40}})$", RUNNER, re.MULTILINE)[1]
    for arm, var in (("base", "BASE"), ("s64", "S64"), ("s256", "S256"))
}
CANDS = ("s64", "s256")
BLOCK_SHARDS = {"base": 16, "s64": 64, "s256": 256}
ORDERS = [
    s.split()
    for s in re.findall(
        r'"([^"]*)"', re.search(r"^orders=\((.*)\)$", RUNNER, re.MULTILINE)[1]
    )
][1:]
WLS = ["c", "e", "a", "b", "d", "f"]
N = 1_000_000
assert len(ORDERS) == 8 and all(sorted(o) == sorted(COMMIT) for o in ORDERS)


def base_first(cand):
    return [
        rd
        for rd in range(1, 9)
        if ORDERS[rd - 1].index("base") < ORDERS[rd - 1].index(cand)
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
            assert r["records"] == N and r["ops"] == N and r["threads"] == 8, r[
                "workload"
            ]
            assert r["settle_l0_empty"], r["workload"]
            key = (r["seed"], r["workload"])
            assert key not in rows.get(arm, {}), (arm, key)
            rows.setdefault(arm, {})[key] = r
    for rd in range(1, 9):
        for wl in WLS:
            assert order[(rd, wl)] == ORDERS[rd - 1], (rd, wl, order[(rd, wl)])
            for arm in COMMIT:
                assert (rd, wl) in rows[arm], (arm, rd, wl)
    for arm in COMMIT:
        assert len(rows[arm]) == 48, (arm, len(rows[arm]))
    assert sum(len(v) for v in order.values()) == 144
    return t, rows


def ratio(rows, cand, wl, get, rounds):
    c = statistics.median(get(rows[cand][(rd, wl)]) for rd in rounds)
    b = statistics.median(get(rows["base"][(rd, wl)]) for rd in rounds)
    return c / b


def three(rows, cand, wl, get):
    bf = base_first(cand)
    sets = [range(1, 9), bf, [rd for rd in range(1, 9) if rd not in bf]]
    return [round(ratio(rows, cand, wl, get, s), 3) for s in sets]


def p99(op):
    return lambda r: r["run"]["per_op"][op]["p99_us"]


def tput(r):
    return r["run"]["ops_per_sec"]


def printed(t, prefix, arm, extra=""):
    line = re.search(rf"^{prefix} arm={arm} {extra}(.*)$", t, re.MULTILINE)[1]
    return {k: float(v) for k, v in re.findall(r"(\w+)=([\d.]+)", line)}


def profile(t):
    out = {}
    for arm in COMMIT:
        raw = re.search(
            rf"^== waits {arm}\n(.*?)(?=^== |^COMPLETE)", t, re.MULTILINE | re.DOTALL
        )[1]
        maps = shards.parse(raw)
        sh = {s: printed(t, "SHARDS", arm, f"site={s} ") for s in ("block", "table")}
        # The window's operations, as shards.py was given them.
        ops = sh["block"]["g32"] * 1000 / sh["block"]["g32_per_kop"]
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
                assert d[k] == sh[site][k], (arm, site, k, d[k], sh[site][k])
        oc = printed(t, "OFFCPU", arm)
        for k, name in (
            ("yn", "yield"),
            ("y32", "yield_ge32"),
            ("pn", "preempt"),
            ("p32", "preempt_ge32"),
            ("p512", "preempt_ge512"),
        ):
            assert offcpu.count(raw, k) == oc[name], (arm, k)
        out[arm] = {
            "runphase": re.search(rf"^RUNPHASE arm={arm} (.*)$", t, re.MULTILINE)[1],
            "p99_read_us": printed(t, "PROF", arm)["p99_read"],
            "block": sh["block"],
            "table": sh["table"],
            "offcpu": oc,
        }
    return out


def score_profile(p):
    b = p["base"]
    v = {}
    blk = {a: p[a]["block"]["g32_per_kop"] for a in COMMIT}
    tbl = {a: p[a]["table"]["g32_per_kop"] for a in COMMIT}
    v["5a block ge32/kop: s64 <= 0.5x, s256 <= 0.3x, s256 < s64"] = (
        blk["s64"] <= 0.5 * blk["base"]
        and blk["s256"] <= 0.3 * blk["base"]
        and blk["s256"] < blk["s64"]
    )
    v["5b table ge32/kop <= 0.3x in both"] = all(
        tbl[c] <= 0.3 * tbl["base"] for c in CANDS
    )
    lc = {a: p[a]["block"]["locks_contended"] for a in COMMIT}
    v["5c contended block locks: <=16, 17-64, 65-256"] = (
        lc["base"] <= 16 and 17 <= lc["s64"] <= 64 and 65 <= lc["s256"] <= 256
    )
    s = p["s256"]["block"]
    v["6 s256 hottest share >= 0.25 and > main's"] = (
        s["g32_hot_share"] >= 0.25 and s["g32_hot_share"] > b["block"]["g32_hot_share"]
    )
    v["6 s256 median shard share <= 0.01"] = s["g32_median"] / s["g32"] <= 0.01
    y = {a: p[a]["offcpu"]["yield_per_kop"] for a in COMMIT}
    v["7a yields/kop <= 0.3x in both, s256 < s64"] = (
        all(y[c] <= 0.3 * y["base"] for c in CANDS) and y["s256"] < y["s64"]
    )
    pr = {a: p[a]["offcpu"]["preempt_ge32_per_kop"] for a in COMMIT}
    v["7b preempt ge32/kop 0.7x-1.4x in both"] = all(
        0.7 * pr["base"] <= pr[c] <= 1.4 * pr["base"] for c in CANDS
    )
    ratios = {
        c: {
            "block_ge32": round(blk[c] / blk["base"], 3),
            "table_ge32": round(tbl[c] / tbl["base"], 3),
            "yield": round(y[c] / y["base"], 3),
            "preempt_ge32": round(pr[c] / pr["base"], 3),
        }
        for c in CANDS
    }
    return v, ratios


def score(rows, cand):
    r = {}
    for wl in WLS:
        for op in rows["base"][(1, wl)]["run"]["per_op"]:
            r[f"{wl} {op} p99"] = three(rows, cand, wl, p99(op))
        r[f"{wl} tput"] = three(rows, cand, wl, tput)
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
    v["3 failing cells"] = {
        f"{wl} tput": r[f"{wl} tput"]
        for wl in WLS
        if any(x < 0.95 for x in r[f"{wl} tput"])
    }
    v["4 failing cells"] = {k: r[k] for k in others if any(x > 1.10 for x in r[k])}
    v["merge rule (1-4) holds"] = all(
        v[k] for k in v if k[0] in "1234" and "failing" not in k
    )
    return r, v


def main():
    out = {
        "commits": COMMIT,
        "base_first_rounds": {c: base_first(c) for c in CANDS},
        "dispatches": {},
    }
    for log in sorted((here / "runner-tail").glob("run-*.txt")):
        t, rows = load(log)
        model = re.search(r"^Model name:\s+(.+)$", t, re.MULTILINE)[1].strip()
        cls = re.search(
            r"^CLASS (\w+): base C read p99 ([\d.]+) us in round 1", t, re.MULTILINE
        )
        assert cls[1] == "tail", cls[0]
        base_c = statistics.median(
            p99("read")(rows["base"][(rd, "c")]) for rd in range(1, 9)
        )
        d = {
            "model": model,
            "round1_base_c_p99_us": float(cls[2]),
            "base_c_p99_median_us": round(base_c, 1),
            "scored": base_c >= 80,
        }
        med = {}
        for wl in WLS:
            for arm in COMMIT:
                for op in rows[arm][(1, wl)]["run"]["per_op"]:
                    med[f"{arm} {wl} {op} p99"] = round(
                        statistics.median(
                            p99(op)(rows[arm][(rd, wl)]) for rd in range(1, 9)
                        ),
                        1,
                    )
                med[f"{arm} {wl} tput"] = round(
                    statistics.median(tput(rows[arm][(rd, wl)]) for rd in range(1, 9))
                )
        d["medians"] = med
        d["ratios_all_basefirst_candfirst"] = {}
        d["verdicts"] = {}
        for c in CANDS:
            d["ratios_all_basefirst_candfirst"][c], d["verdicts"][c] = score(rows, c)
        d["profile"] = profile(t)
        d["profile_verdicts"], d["profile_ratios"] = score_profile(d["profile"])
        out["dispatches"][log.stem[4:]] = d
    (here / "summary.json").write_text(json.dumps(out, indent=1) + "\n")
    for k, d in out["dispatches"].items():
        print(
            k,
            d["model"],
            "scored" if d["scored"] else "NOT scored",
            "base C p99 median",
            d["base_c_p99_median_us"],
        )
        for c in CANDS:
            print(f"  {c}")
            for name, x in d["ratios_all_basefirst_candfirst"][c].items():
                print(
                    f"   {name:14} all {x[0]:.3f}  base-first {x[1]:.3f}  cand-first {x[2]:.3f}"
                )
            for name, x in d["verdicts"][c].items():
                print("  ", name, x)
        for name, x in d["profile_verdicts"].items():
            print("  ", name, x)
        print("   profile ratios", d["profile_ratios"])
        print(
            "   profile C p99", {a: p["p99_read_us"] for a, p in d["profile"].items()}
        )


if __name__ == "__main__":
    main()
