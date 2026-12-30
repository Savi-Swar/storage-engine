"""Figures for outcome.md, from scored.json, rounded against this engine
(its ratios and gains down; its write amplification up; RocksDB's rates and
noise floors the other way). Run: python3 -I figures.py"""

import json
import sys
from pathlib import Path

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE.parents[2] / "scripts"))
from check_readme_numbers import down, up

S = json.loads((HERE / "scored.json").read_text())
XEON = "Intel(R) Xeon(R) 6975P-C"
EPYC_7763 = "AMD EPYC 7763 64-Core Processor"
NAMES = {
    XEON: "Xeon 6975P-C",
    "INTEL(R) XEON(R) PLATINUM 8573C": "Xeon Platinum 8573C",
    EPYC_7763: "EPYC 7763",
    "AMD EPYC 9V45 96-Core Processor": "EPYC 9V45",
    "AMD EPYC 9V74 80-Core Processor": "EPYC 9V74",
}


def span(lo, hi, how, spec=".2f"):
    a, b = how(lo, spec), how(hi, spec)
    return f"{a}x" if a == b else f"{a}x to {b}x"


def ratios(cpu, cell):
    return [
        r
        for j in S["jobs"].values()
        if j["cpu"] == cpu
        for r in j["cells"][cell]["l_over_o"]["rate"].values()
    ]


def by_cpu():
    """{short name: (fillseq span, fillrandom span)}, ratios rounded down."""
    out = {}
    for cpu in sorted(
        {j["cpu"] for j in S["jobs"].values()}, key=lambda c: min(ratios(c, "R1"))
    ):
        s, r = ratios(cpu, "S1"), ratios(cpu, "R1")
        out[NAMES[cpu]] = (span(min(s), max(s), down), span(min(r), max(r), down))
    return out


def cell_span(scored, cpu, cell):
    r = [
        v
        for j in scored["jobs"].values()
        if j["cpu"] == cpu and cell in j["cells"]
        for v in j["cells"][cell]["l_over_o"]["rate"].values()
    ]
    return span(min(r), max(r), down)


def dec16_by_cpu():
    """Dec 16's 100 B ratios per CPU model, from its scored.json, rounded down."""
    d16 = json.loads(
        (HERE.parent / "2026-12-16-rocksdb-h2h-hwcrc" / "scored.json").read_text()
    )
    out = {}
    for cpu in sorted({j["cpu"] for j in d16["jobs"].values() if "S1" in j["cells"]}):
        out[NAMES[cpu]] = tuple(cell_span(d16, cpu, cell) for cell in ("S1", "R1"))
    return out


def lead():
    """The CPU model with the smallest fillrandom ratio (prediction.md, README rule)."""
    return NAMES[
        min({j["cpu"] for j in S["jobs"].values()}, key=lambda c: min(ratios(c, "R1")))
    ]


def rocksdb_s1(cpu):
    return [
        v
        for j in S["jobs"].values()
        if j["cpu"] == cpu
        for v in j["cells"]["S1"]["rates"]["o"].values()
    ]


def rocksdb_share_7763():
    """RocksDB's fillseq median rate on the EPYC 7763 jobs over its rate on the
    Xeon 6975P-C job, as a percentage: highest and rounded up, the share least
    favourable to this engine."""
    return up(100 * max(rocksdb_s1(EPYC_7763)) / min(rocksdb_s1(XEON)), ".0f")


def spread(by_order, how):
    return span(min(by_order.values()), max(by_order.values()), how)


def jobs_table():
    rows = [
        "| batch | job | CPU | noise floor | fillseq | fillrandom | write amp (S / R) | verdicts |",
        "|---|---|---|---|---|---|---|---|",
    ]
    for jid, j in sorted(S["jobs"].items(), key=lambda kv: (kv[1]["batch"], kv[0])):
        c = j["cells"]
        cell = {k: spread(c[k]["l_over_o"]["rate"], down) for k in ("S1", "R1")}
        wa = {k: spread(c[k]["l_over_o"]["write_amp"], up) for k in ("S1", "R1")}
        verdict = (
            "faster in both"
            if c["S1"]["verdict"] == c["R1"]["verdict"] == "this engine faster"
            else f"{c['S1']['verdict']} / {c['R1']['verdict']}"
        )
        rows.append(
            f"| {j['batch']} | {jid} | {NAMES[j['cpu']]} | {up(100 * j['noise_floor'], '.1f')}% | {cell['S1']} | {cell['R1']} | {wa['S1']} / {wa['R1']} | {verdict} |"
        )
    return "\n".join(rows)


def main():
    print("lead:", lead())
    print("Dec 16:", dec16_by_cpu())
    for k, v in by_cpu().items():
        print(k, "fillseq", v[0], "fillrandom", v[1])
    p = S["predictions"]
    print(
        "P2 fillrandom over Dec 16 high:",
        span(*sorted(p["P2"]["jobs"][0]["r1_over_dec16_high"]), down),
        "margin",
        up(100 * p["P2"]["jobs"][0]["margin"], ".1f") + "%",
    )
    print(
        "P2 fillseq over Dec 16 median:",
        span(*sorted(p["P2"]["jobs"][0]["s1_over_dec16_median"]), down, ".3f"),
    )
    for x in p["P5"]["cells"]:
        print(
            "P5",
            NAMES[x["cpu"]],
            x["cell"],
            f"{up(100 * abs(x['change']), '.1f')}% {'up' if x['change'] > 0 else 'down'}",
            "margin",
            up(100 * x["margin"], ".1f") + "%",
        )
    for x in p["P6"]["cpus"]:
        print("P6", NAMES[x["cpu"]], down(x["rise"], ".2f") + "x")
    print("P7", span(p["P7"]["min"], p["P7"]["max"], up))
    print(
        "RocksDB 7763 fillseq share of its Xeon rate: at most",
        rocksdb_share_7763() + "%",
    )
    print(jobs_table())


if __name__ == "__main__":
    main()
