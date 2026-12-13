"""Score every tail dispatch in runner-tail/ against prediction.md.

For each log: checks every row (commit, 1M records and operations, 8
threads, the settle), that both arms ran every workload in every round in
the ABBA order the runner fixes, and the class; scores the dispatch only if
main's median C read p99 over the 8 rounds is 80 us or more. Ratios are
candidate over main, ratio of medians over all 8 rounds and over the 4
rounds of each order. Writes summary.json.
"""

import json
import re
import statistics
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[2] / "scripts" / "profile"))
import waits

here = Path(__file__).resolve().parent
BASE = "75bf01f53229c1fba27870df2e9886f20aad7368"
CAND = re.search(
    r"^CAND=([0-9a-f]{40})$", (here / "runner" / "tcs.sh").read_text(), re.MULTILINE
)[1]
COMMIT = {"base": BASE, "cand": CAND}
WLS = ["c", "e", "a", "b", "d", "f"]
BASE_FIRST = {1, 4, 5, 8}  # ABBA by round; the candidate first in 2, 3, 6, 7
N = 1_000_000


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
            want = ["base", "cand"] if rd in BASE_FIRST else ["cand", "base"]
            assert order[(rd, wl)] == want, (rd, wl, order[(rd, wl)])
            for arm in COMMIT:
                assert (rd, wl) in rows[arm], (arm, rd, wl)
    for arm in COMMIT:
        assert len(rows[arm]) == 48, (arm, len(rows[arm]))
    assert sum(len(v) for v in order.values()) == 96
    return t, rows


def ratio(rows, wl, get, rounds):
    c = statistics.median(get(rows["cand"][(rd, wl)]) for rd in rounds)
    b = statistics.median(get(rows["base"][(rd, wl)]) for rd in rounds)
    return c / b


def three(rows, wl, get):
    sets = [range(1, 9), sorted(BASE_FIRST), sorted(set(range(1, 9)) - BASE_FIRST)]
    return [round(ratio(rows, wl, get, s), 3) for s in sets]


def p99(op):
    return lambda r: r["run"]["per_op"][op]["p99_us"]


def tput(r):
    return r["run"]["ops_per_sec"]


def profile(t):
    out = {}
    for arm in COMMIT:
        raw = re.search(
            rf"^== waits {arm}\n(.*?)(?=^== |^COMPLETE)", t, re.MULTILINE | re.DOTALL
        )[1]
        n, _, w = waits.parse(raw)
        lw = re.search(
            rf"^LONGWAITS arm={arm} ge_us=32 waits=(\d+) per_kop=([\d.]+)",
            t,
            re.MULTILINE,
        )
        out[arm] = {
            "runphase": re.search(rf"^RUNPHASE arm={arm} (.*)$", t, re.MULTILINE)[1],
            "p99_read_us": float(
                re.search(rf"^PROF arm={arm} p99_read=([\d.]+)", t, re.MULTILINE)[1]
            ),
            "ge32_per_kop": float(lw[2]),
            "table_kinds": sorted({k for (k, c) in n if waits.site(c) == "table"}),
        }
        # Long waits per thousand operations by cache, from the raw histograms.
        wl = re.search(
            rf"^WAITS arm={arm} .*waits=(\d+) waits_per_kop=([\d.]+)", t, re.MULTILINE
        )
        ops = int(wl[1]) * 1000 / float(wl[2])
        for site in ("table", "block"):
            b = [x for k in w if waits.site(k[1]) == site for x in w[k]]
            for lo in (32, 512):
                ge = sum(c for low, _, c in b if low >= lo)
                out[arm][f"{site}_ge{lo}_per_kop"] = round(1000 * ge / ops, 2)
    return out


def main():
    out = {"cand": CAND, "base": BASE, "dispatches": {}}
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
        }
        d["scored"] = base_c >= 80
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
        r = {}
        for wl in WLS:
            for op in rows["base"][(1, wl)]["run"]["per_op"]:
                r[f"{wl} {op} p99"] = three(rows, wl, p99(op))
            r[f"{wl} tput"] = three(rows, wl, tput)
        d["ratios_all_basefirst_candfirst"] = r
        v = {}
        v["1 C read p99 <= 0.3x"] = all(x <= 0.3 for x in r["c read p99"])
        v["2 E scan p99 0.8x-1.25x"] = all(0.8 <= x <= 1.25 for x in r["e scan p99"])
        v["3 throughput >= 0.95x, A-F"] = all(
            x >= 0.95 for wl in WLS for x in r[f"{wl} tput"]
        )
        others = [
            k for k in r if k.endswith(" p99") and k not in ("c read p99", "e scan p99")
        ]
        v["4 other p99 <= 1.10x"] = all(x <= 1.10 for k in others for x in r[k])
        v["4 failing cells"] = {k: r[k] for k in others if any(x > 1.10 for x in r[k])}
        v["3 failing cells"] = {
            f"{wl} tput": r[f"{wl} tput"]
            for wl in WLS
            if any(x < 0.95 for x in r[f"{wl} tput"])
        }
        prof = profile(t)
        d["profile"] = prof
        v["5 ge32 per kop <= 0.5x"] = (
            prof["cand"]["ge32_per_kop"] <= 0.5 * prof["base"]["ge32_per_kop"]
        )
        v["5 table kinds cand std, base pl"] = prof["cand"]["table_kinds"] == [
            "std"
        ] and prof["base"]["table_kinds"] == ["pl"]
        v["merge rule (1-4) holds"] = all(
            v[k] for k in v if k[0] in "1234" and "failing" not in k
        )
        d["verdicts"] = v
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
        for name, x in d["ratios_all_basefirst_candfirst"].items():
            print(
                f"   {name:14} all {x[0]:.3f}  base-first {x[1]:.3f}  cand-first {x[2]:.3f}"
            )
        for name, x in d["verdicts"].items():
            print("  ", name, x)
        print(
            "   profile",
            {
                a: (p["ge32_per_kop"], p["table_kinds"], p["p99_read_us"])
                for a, p in d["profile"].items()
            },
        )


if __name__ == "__main__":
    main()
