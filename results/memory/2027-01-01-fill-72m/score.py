"""Score plan.md's job: python3 -I -B score.py HEAD_SHA JOB_DIR

Exit 0: within the bound. 1: slower. 3: not settled. 2: void.
"""
import pathlib
import re
import statistics
import sys

BASE = "899762aa7b5b7296d1f63dbaa61f75477836b836"
RECORDS = 72_000_000
BIG, SMALL = 8_589_934_592, 1_610_612_736
# (first, base's run, head's run)
PAIRS = (("base", "1-base", "2-head"), ("head", "4-base", "3-head"), ("base", "5-base", "6-head"))
SMALL_PAIRS = tuple((a, f"small-{b}", f"small-{h}") for a, b, h in PAIRS)
BOUND = 0.95
SPREAD_MAX = 0.10
VERDICTS = ("within the bound", "not settled", "slower")


class Void(Exception):
    pass


def times(rows, name, build, limit, load_only=False):
    """{load, settled} seconds of one fill that finished, under its limit. A
    `load_only` fill was stopped by the script once its load was done."""
    cg = dict(x.split() for x in (rows / f"{name}.cgroup").read_text().splitlines())
    end = (cg["stopped_after_load"], cg["oom_kill"]) if load_only else cg["rc"]
    if (end, cg["build"], cg["memory_max"], cg["swap_max"]) != (("1", "0") if load_only else "0", build, str(limit), "0"):
        raise Void(f"{name}: {cg}")
    lines = [x.split("\t") for x in (rows / f"{name}.tsv").read_text().splitlines()]
    t = [dict(zip(lines[0], x)) for x in lines[1:] if len(x) == len(lines[0])]
    if t[-1]["phase"] != ("settle" if load_only else "read") or int(t[-1]["records"]) != RECORDS:
        raise Void(f"{name}: did not finish {RECORDS} records")
    top = max(int(x["resident"]) for x in t)
    if not (top - 1) * 2**20 <= int(cg["memory_peak"]) <= limit:
        raise Void(f"{name}: ran outside its cgroup")
    first = {}
    for x in t:
        first.setdefault(x["phase"], float(x["secs"]))
    return {"load": first["settle"], "settled": first.get("read")}


def spread(v):
    return (max(v) - min(v)) / statistics.median(v)


def verdict(base, head):
    """`base` and `head` are seconds by pair, in PAIRS' order."""
    ratios = [b / h for b, h in zip(base, head)]
    orders = {
        first: statistics.median(r for r, p in zip(ratios, PAIRS) if p[0] == first) for first in ("base", "head")
    }
    m = statistics.median(ratios)
    if m < BOUND and min(head) > max(base):
        v = "slower"
    elif min(m, *orders.values()) >= BOUND and max(spread(base), spread(head)) <= SPREAD_MAX:
        v = "within the bound"
    else:
        v = "not settled"
    return v, m, ratios, orders


def main(argv):
    try:
        sha, job = argv
        job = pathlib.Path(job)
        if not re.fullmatch(r"[0-9a-f]{40}", sha) or sha == BASE:
            raise Void(f"{sha}: not the fix's full commit")
        built = [x for x in (job / "machine.txt").read_text().splitlines() if x.startswith("base ")]
        if built != [f"base {BASE} head {sha} full"]:
            raise Void(f"built {built}")
        rows = job / "rows"
        b = [times(rows, p[1], "base", BIG) for p in PAIRS]
        h = [times(rows, p[2], "head", BIG) for p in PAIRS]
        worst = 0
        for k in ("load", "settled"):
            bs, hs = [x[k] for x in b], [x[k] for x in h]
            v, m, ratios, orders = verdict(bs, hs)
            worst = max(worst, VERDICTS.index(v))
            print(f"{k}: {v}: median {m:.4f}, base first {orders['base']:.4f}, head first {orders['head']:.4f}")
            print(f"  pairs {', '.join(f'{r:.4f}' for r in ratios)}")
            print(f"  base s {bs} spread {spread(bs):.1%}; head s {hs} spread {spread(hs):.1%}")
        small = []
        for first, bn, hn in SMALL_PAIRS:
            try:
                bs, hs = (times(rows, n, b, SMALL, True)["load"] for n, b in ((bn, "base"), (hn, "head")))
            except (Void, OSError, KeyError, ValueError, IndexError) as e:
                print(f"1.5 GiB, {bn} and {hn}: not used ({type(e).__name__})")
                continue
            small.append(bs / hs)
            print(f"1.5 GiB, {first} first: load s base {bs} head {hs}, ratio {bs / hs:.4f}")
        if small:
            slow = max(small) < 1 and statistics.median(small) < BOUND
            print(f"1.5 GiB, no verdict: median {statistics.median(small):.4f}, a loss in every pair past the bound: {slow}")
        print("verdict:", VERDICTS[worst])
        return (0, 3, 1)[worst]
    except (Void, OSError, KeyError, ValueError, IndexError) as e:
        print("VOID", type(e).__name__, e)
        return 2


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
