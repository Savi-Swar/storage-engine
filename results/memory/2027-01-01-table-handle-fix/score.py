"""Score plan.md's two parts.

    python3 -I -B score.py ab HEAD_SHA JOB_DIR JOB_DIR
    python3 -I -B score.py mem HEAD_SHA JOB_DIR

HEAD_SHA is the commit the jobs were dispatched at. With --dry first, it reads
jobs of the small size; what it prints then is not a result.

Exit 0: every condition holds. 1: one does not. 2: void.
"""
import json
import pathlib
import re
import statistics
import sys

ROUNDS = range(1, 7)
WORKLOADS = ("f100", "f1000", "heavy", "read")
RATE_MIN = 0.95
P99_MAX = 1.10
BASE = "899762aa7b5b7296d1f63dbaa61f75477836b836"
RECORDS = {"full": 72_000_000, "dry": 8_000_000}
LIMIT = 1_610_612_736
DEAD_MAX = 2
PER_TABLE_MIB, EXTRA_MIB = 1.6, 40
PEAK_MIB = 1000


class Void(Exception):
    pass


def check_builds(d, head, size):
    """The job says which commits it built: BASE and the fix, two commits."""
    if not re.fullmatch(r"[0-9a-f]{40}", head) or head == BASE:
        raise Void(f"{head}: not the fix's full commit")
    lines = [x for x in (pathlib.Path(d) / "machine.txt").read_text().splitlines() if x.startswith("base ")]
    if lines != [f"base {BASE} head {head} {size}"]:
        raise Void(f"{d}: built {lines}, expected {head} at {size} size")


def figures(w, row):
    if w == "read":
        run = row["run"]
        return {"read ops/s": run["ops_per_sec"], "read p99": run["per_op"]["read"]["p99_us"]}
    load = row["load"]
    out = {f"{w} writes/s": load["writes_per_sec"]}
    if w == "heavy":
        out["heavy settled records/s"] = row["records"] / (load["secs"] + row["settle_secs"])
    return out


def job_ratios(d):
    """{(figure, first): [ratio, ...]} and the base build's spread."""
    d = pathlib.Path(d)
    runs = [line.split("\t") for line in (d / "runs.tsv").read_text().splitlines()]
    want = {(str(r), "base" if r % 2 else "head", b, w) for r in ROUNDS for b in ("base", "head") for w in WORKLOADS}
    got = [tuple(r[:4]) for r in runs]
    if sorted(got) != sorted(want):
        raise Void(f"{d}: runs.tsv does not hold each run once")
    if any(r[4] != "0" for r in runs):
        raise Void(f"{d}: a run failed")
    ratios, base = {}, {}
    for r in ROUNDS:
        for w in WORKLOADS:
            f = {b: figures(w, json.loads((d / "rows" / f"r{r}-{b}-{w}.json").read_text())) for b in ("base", "head")}
            for k, v in f["base"].items():
                ratios.setdefault((k, "base" if r % 2 else "head"), []).append(f["head"][k] / v)
                base.setdefault(k, []).append(v)
    spread = {k: (max(v) - min(v)) / statistics.median(v) for k, v in base.items()}
    dead = {b: max(int(r[5]) for r in runs if r[2] == b) for b in ("base", "head")}
    return ratios, spread, dead


def cell_ok(figure, median):
    return median <= P99_MAX if figure.endswith("p99") else median >= RATE_MIN


def ab(dirs, head, size):
    if len(dirs) != 2:
        raise Void("part 1 is two jobs")
    if pathlib.Path(dirs[0]).resolve() == pathlib.Path(dirs[1]).resolve() and size == "full":
        raise Void("the same job twice")
    for d in dirs:
        check_builds(d, head, size)
    jobs = [job_ratios(d) for d in dirs]
    ok = True
    print("| figure | first | median of 6 | job medians | lowest to highest | |\n|---|---|---|---|---|---|")
    for key in sorted(jobs[0][0]):
        per = [j[0][key] for j in jobs]
        pooled = per[0] + per[1]
        m = statistics.median(pooled)
        good = cell_ok(key[0], m)
        ok &= good
        print(
            f"| {key[0]} | {key[1]} | {m:.4f} | {statistics.median(per[0]):.4f}, {statistics.median(per[1]):.4f} "
            f"| {min(pooled):.4f} to {max(pooled):.4f} | {'ok' if good else 'OVER THE BOUND'} |"
        )
    for i, (_, spread, dead) in enumerate(jobs, 1):
        print(f"job {i}: base spread", ", ".join(f"{k} {v:.1%}" for k, v in spread.items()))
        print(f"job {i}: most deleted tables open at a sample: base {dead['base']}, head {dead['head']}")
    return ok


def timeline(p):
    lines = [x.split("\t") for x in p.read_text().splitlines()]
    return [dict(zip(lines[0], [x[0], *map(float, x[1:])])) for x in lines[1:] if len(x) == len(lines[0])]


def mem(dirs, head, size):
    if len(dirs) != 1:
        raise Void("part 2 is one job")
    check_builds(dirs[0], head, size)
    d = pathlib.Path(dirs[0]) / "rows"
    cg = {n: dict(x.split() for x in (d / f"{n}.cgroup").read_text().splitlines()) for n in ("head", "base")}
    for n, c in cg.items():
        if (c["memory_max"], c["swap_max"]) != (str(LIMIT), "0"):
            raise Void(f"{n}: the limit was not in force")
        # The process's own memory was charged to this cgroup. The timeline
        # rounds to a whole MiB.
        top = max((x["resident"] for x in timeline(d / f"{n}.tsv")), default=0)
        if not (top - 1) * 2**20 <= int(c["memory_peak"]) <= LIMIT or top == 0:
            raise Void(f"{n}: {top:.0f} MiB resident, but the cgroup peaked at {c['memory_peak']} bytes")
    t = timeline(d / "head.tsv")
    if len(t) < 10:
        raise Void("head: fewer than 10 samples")
    checks = {
        "finishes with every row read back": cg["head"]["rc"] == "0" and t[-1]["phase"] == "read" and t[-1]["records"] == RECORDS[size],
        f"at most {DEAD_MAX} deleted files open": max(x["dead_open"] for x in t) <= DEAD_MAX,
        "index and filter memory follows the live tables": all(
            x["large"] <= PER_TABLE_MIB * x["live_tables"] + EXTRA_MIB for x in t
        ),
        f"peak at most {PEAK_MIB} MiB": max(x["resident"] for x in t) <= PEAK_MIB,
    }
    for k, v in checks.items():
        print("ok  " if v else "FAIL", k)
    for p in sorted(d.glob("*.tsv")):
        t = timeline(p)
        for ph in ("load", "settle", "read"):
            x = [r for r in t if r["phase"] == ph]
            if x:
                top = {c: max(r[c] for r in x) for c in ("resident", "live", "large", "dead_open", "dead_disk", "live_tables")}
                top["resident less live"] = max(r["resident"] - r["live"] for r in x)
                print(p.stem, ph, " ".join(f"{k}={v:.0f}" for k, v in top.items()))
    return all(checks.values())


def main(argv):
    size = "full"
    if argv[:1] == ["--dry"]:
        size, argv = "dry", argv[1:]
        print("DRY RUN: small data, not a result")
    try:
        return 0 if {"ab": ab, "mem": mem}[argv[0]](argv[2:], argv[1], size) else 1
    except (Void, OSError, KeyError, ValueError, IndexError) as e:
        print("VOID", type(e).__name__, e)
        return 2


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
