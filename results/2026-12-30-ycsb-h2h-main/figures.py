"""Figures for outcome.md and the README sentence, from scored.json, rounded
against this engine: its ops/s ratios down; its read p99 ratios up; RocksDB's
rate over this engine's up; the per-job noise floors (margins a change must
stay inside) down; run-phase spans outward. Run: python3 -I figures.py"""

import json
import sys
from pathlib import Path

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE.parents[1] / "scripts"))
from check_readme_numbers import down, up

S = json.loads((HERE / "scored.json").read_text())
P = S["predictions"]
NAMES = {
    "Intel(R) Xeon(R) 6975P-C": "Xeon 6975P-C",
    "INTEL(R) XEON(R) PLATINUM 8573C": "Xeon Platinum 8573C",
    "Intel(R) Xeon(R) Platinum 8370C CPU @ 2.80GHz": "Xeon Platinum 8370C",
    "AMD EPYC 7763 64-Core Processor": "EPYC 7763",
    "AMD EPYC 9V45 96-Core Processor": "EPYC 9V45",
    "AMD EPYC 9V74 80-Core Processor": "EPYC 9V74",
}
ARTICLE = {"Xeon 6975P-C": "a", "EPYC 7763": "an", "EPYC 9V45": "an", "EPYC 9V74": "an"}
ORDERS = ("o_first", "l_first")


def span(lo, hi, how, spec=".2f", unit="x"):
    a, b = how(lo, spec), how(hi, spec)
    return f"{a}{unit}" if a == b else f"{a}{unit} to {b}{unit}"


def job(w):
    (j,) = [j for j, v in S["jobs"].items() if v["workload"] == w]
    return j, S["jobs"][j]


def cell(w, n=4):
    return job(w)[1]["cells"][f"{w}{n}"]


def cpu(w):
    return NAMES[job(w)[1]["cpu"]]


def ratios(w, k="rate", n=4):
    return [cell(w, n)["ratios"][k][o] for o in ORDERS]


def rate_span(w, n=4):
    r = ratios(w, "rate", n)
    return span(min(r), max(r), down)


def p99_span(w, k, n=4):
    r = ratios(w, k, n)
    return span(min(r), max(r), up)


def pair(key, w):
    (x,) = [x for x in P[key]["pairs"] if x["workload"] == w]
    return x


def run_phases():
    c4 = [cell(w) for w in "ABCDEF"]
    lo = min(c["run_secs"]["min"] for c in c4)
    hi = max(c["run_secs"]["max"] for c in c4)
    return f"{down(lo, '.0f')} to {up(hi, '.0f')} s"


def lowest():
    lo = P["Y2"]["lowest"]
    return lo["workload"], NAMES[lo["cpu"]], lo["ratio"]


def like_for_like():
    return [x["workload"] for x in P["Y4"]["pairs"]]


DEC_DIRS = {
    "Dec 16": "2026-12-16-bd-at-vcpus",
    "Dec 17": "2026-12-17-aef-at-vcpus",
}


def dec_date(job):
    """The date of the one earlier job a like-for-like pair compares with."""
    (d,) = [
        d
        for d, folder in DEC_DIRS.items()
        if job in json.loads((HERE.parent / folder / "scored.json").read_text())["jobs"]
    ]
    return d


def dec_job(w):
    x = pair("Y4", w)
    (j,) = [
        j
        for j, b in S["baseline"].items()
        if b["workload"] == w and b["cpu"] == x["cpu"]
    ]
    return j


def beside(w):
    """This run's W4 span, then the earlier job's median there, rounded up."""
    x = pair("Y4", w)
    return f"{rate_span(w)} ({dec_date(dec_job(w))}: {up(x['dec_median'], '.2f')}x)"


def readme_sentence():
    w, c, r = lowest()
    lf = like_for_like()
    assert lf == ["B", "D", "E", "F"], lf
    assert all(x["held"] for x in P["Y4"]["pairs"])
    assert all(
        abs(o - 1) <= x["margin"] for x in P["Y4"]["pairs"] for o in x["over_dec"]
    )
    assert P["Y1"]["held"] and w == "A" and c == "EPYC 9V45"
    assert cpu("B") == "EPYC 9V45" and {cpu(x) for x in "DEF"} == {"Xeon 6975P-C"}
    assert cpu("C") == "EPYC 7763"
    assert cell("C")["verdicts"]["rate"] == "this engine faster"
    y5 = [x for x in P["Y5"]["pairs"] if not x["held"]]
    assert [x["workload"] for x in y5] == ["B"] and y5[0]["change"] > 0
    return (
        f"Rerun on Dec 30 on main e833031's code ({len(S['jobs'])} more runners, one workload each, "
        "the same job scripts, RocksDB build and options, "
        f"run phases of {run_phases()} at 4 threads), RocksDB was again within 1.5x of this engine's "
        "ops/s on every workload at threads = vCPUs, but the lowest ratio is now "
        f"{down(r, '.2f')}x ({w} on {ARTICLE[c]} AMD {c}, a model no earlier {w} job drew, "
        f"RocksDB at {up(1 / r, '.2f')} times this engine's rate), lower than the lowest "
        "of the Dec 16 and 17 runs. On the four workloads that drew a model "
        "they had run on before, this engine's ratio stayed within the noise of the earlier "
        f"job's median there: B {beside('B')} on the EPYC 9V45, D {beside('D')}, "
        f"E {beside('E')} and F {beside('F')} on the Xeon 6975P-C; on the B pair RocksDB's "
        f"own rate was {up(y5[0]['change'], '.1%')} above Dec 16's, beyond that job's "
        f"{down(y5[0]['margin'], '.1%')} floor, so the same model did not run at the same speed. "
        f"C ran at {rate_span('C')} on an AMD EPYC "
        "7763, this engine faster beyond the noise, also a model no earlier C job drew "
        "([Dec 30 rerun](results/2026-12-30-ycsb-h2h-main/outcome.md))."
    )


P99 = {
    "read_p99": "read",
    "update_p99": "update",
    "insert_p99": "insert",
    "scan_p99": "scan",
    "rmw_p99": "read-modify-write",
}


def job_table():
    """One row per job: W4 and W8 ops/s ratios (down) with verdicts and the
    W4 rate floor (down), and each W4 p99 ratio (up) with its verdict."""
    rows = [
        "| Workload | Job | CPU | W4 ops/s ratio | W4 verdict (floor) | W8 ops/s ratio | W8 verdict | W4 p99 ratios |",
        "| --- | --- | --- | --- | --- | --- | --- | --- |",
    ]
    for w in "ABCDEF":
        j, _ = job(w)
        c4, c8 = cell(w), cell(w, 8)
        tails = "; ".join(
            f"{P99[k]} {p99_span(w, k)} ({c4['verdicts'][k]})"
            for k in sorted(c4["ratios"])
            if k != "rate"
        )
        rows.append(
            f"| {w} | {j} | {cpu(w)} | {rate_span(w)} | {c4['verdicts']['rate']} "
            f"({down(c4['floors']['rate'], '.1%')}) | {rate_span(w, 8)} | "
            f"{c8['verdicts']['rate']} | {tails} |"
        )
    return "\n".join(rows)


def predictions_table():
    lo_w, lo_c, lo_r = lowest()
    y3 = P["Y3"]["workloads"]
    y4 = P["Y4"]["pairs"]
    y5 = P["Y5"]["pairs"]
    w4 = P["Y1"]["ratios"]
    lo_all = min(r for v in w4.values() for r in v)

    def yes(b):
        return "held" if b else "**missed**"

    rows = [
        "| | Prediction | Measured | Result |",
        "| --- | --- | --- | --- |",
        f"| Y1 | every W4 ratio at least 0.667 (RocksDB within 1.5x) | lowest {down(lo_all, '.2f')}x | {yes(P['Y1']['held'])} |",
        f"| Y2 | lowest W4 ratio at least 0.80 | {down(lo_r, '.2f')}x ({lo_w} on the {lo_c}) | {yes(P['Y2']['held'])} |",
        "| Y3 | both orders' W4 ratio inside the workload's band | "
        + "; ".join(
            f"{w} {rate_span(w)} in {y3[w]['band'][0]:.2f} to {y3[w]['band'][1]:.2f}"
            + ("" if y3[w]["held"] else " (out)")
            for w in "ABCDEF"
        )
        + f" | {yes(P['Y3']['held'])} (A below, C above) |",
        "| Y4 | like for like: W4 ratio over the earlier job's median on the model within 1 ± m (B, D), at least 1 − m (E, F) | "
        + "; ".join(
            f"{x['workload']} {span(min(x['over_dec']), max(x['over_dec']), down)}, m {down(x['margin'], '.1%')}"
            for x in y4
        )
        + f" | {yes(P['Y4']['held'])} |",
        "| Y5 | like for like: RocksDB's median W4 ops/s within m of the earlier job's | "
        + "; ".join(
            f"{x['workload']} {'+' if x['change'] >= 0 else '−'}{up(abs(x['change']), '.1%')}, m {down(x['margin'], '.1%')}"
            for x in y5
        )
        + f" | {yes(P['Y5']['held'])} (B) |",
        "| Y6 | B, C, D W4 read p99 ratio at most 1.50 | "
        + "; ".join(f"{w} {p99_span(w, 'read_p99')}" for w in "BCD")
        + f" | {yes(P['Y6']['held'])} |",
        f"| Y7 | same build, options, command and rows commit in every job | {sum(all(v.values()) for v in P['Y7']['jobs'].values())} of {len(P['Y7']['jobs'])} jobs | {yes(P['Y7']['held'])} |",
    ]
    return "\n".join(rows)


def main():
    print("README:", readme_sentence())
    print(job_table())
    print(predictions_table())
    for w in "ABCDEF":
        j, _ = job(w)
        c = cell(w)
        print(
            w,
            j,
            cpu(w),
            "W4",
            rate_span(w),
            c["verdicts"]["rate"],
            "floor",
            down(c["floors"]["rate"], ".1%"),
            "| W8",
            rate_span(w, 8),
            cell(w, 8)["verdicts"]["rate"],
        )
    for k in ("Y4", "Y5"):
        for x in P[k]["pairs"]:
            print(
                k,
                x["workload"],
                NAMES[x["cpu"]],
                x["held"],
                "m",
                down(x["margin"], ".1%"),
            )
    return 0


if __name__ == "__main__":
    sys.exit(main())
