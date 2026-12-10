"""Order-split analysis of the runner-vs-code paired run (offload 48661006649)."""

import json
import re
import sys
from pathlib import Path
from statistics import median

d = Path(sys.argv[1])
head = [json.loads(x) for x in (d / "head.jsonl").read_text().splitlines()]
base = [json.loads(x) for x in (d / "base.jsonl").read_text().splitlines()]
hi = bi = 0
runs = {}  # (wl, cfg) -> list of dicts per round
rocks = []
for line in (d / "order.txt").read_text().splitlines():
    m = re.match(r"== run (\d+) workload (\w) (\w+) (\w+) (\w*) ?(\w*) +load", line)
    rd, wl, label, eng, th, pick = m.groups()
    if label == "both":
        rocks.append(head[hi])
        hi += 1
        bi += 1
        continue
    key = (wl, f"{th} {pick}")
    slot = runs.setdefault(key, {}).setdefault(int(rd), {})
    slot.setdefault("first", label)
    if label == "head":
        r = head[hi]
        hi += 1
    else:
        r = base[bi]
        bi += 1
    assert (
        r["workload"] == wl
        and r["compaction_threads"] == int(th)
        and r["compaction_pick"] == pick
    ), (line, r["workload"])
    slot[label] = r
assert hi == len(head) and bi == len(base)


def m(r, k):
    e, run = r["engine_stats"], r["run"]
    ub = e["user_bytes"]
    return {
        "w": run["write_amplification"],
        "s": run["space_amplification"],
        "c": e["compaction_write_bytes"] / ub,
        "st": e["stalls"],
    }[k]


out = {"configs": {}, "rocksdb": {}}
print(
    "wl cfg       | order       n | write h/b | space h/b | compaction h/b | stalls base / head"
)
allin = True
for (wl, cfg), rds in sorted(runs.items()):
    res = {}
    for first in ("base", "head"):
        rr = [v for v in rds.values() if v["first"] == first]
        if not rr:
            continue

        def ratio(k, rr=rr):
            return median(m(v["head"], k) / m(v["base"], k) for v in rr)

        st_b = [m(v["base"], "st") for v in rr]
        st_h = [m(v["head"], "st") for v in rr]
        res[f"{first}_first"] = {
            "rounds": sorted(k for k, v in rds.items() if v["first"] == first),
            "write": ratio("w"),
            "space": ratio("s"),
            "compaction": ratio("c"),
            "stalls_base": st_b,
            "stalls_head": st_h,
        }
        x = res[f"{first}_first"]
        inside = 0.95 <= x["write"] <= 1.05 and 0.90 <= x["space"] <= 1.10
        allin &= inside
        print(
            f"{wl}  {cfg:7s} | {first} first {len(rr)} | {x['write']:.3f}     | {x['space']:.3f}     | {x['compaction']:.3f}          | {st_b} / {st_h} {'' if inside else 'OUTSIDE'}"
        )
    hv = [v["head"] for v in rds.values()]
    bv = [v["base"] for v in rds.values()]
    res["medians"] = {
        b: {k: median(m(r, k) for r in rs) for k in "wsc"}
        for b, rs in (("base", bv), ("head", hv))
    }
    res["head_process_over_own"] = [
        r["run"]["process_bytes_written_total"] / r["run"]["bytes_written_total"]
        for r in hv
    ]
    out["configs"][f"{wl} {cfg}"] = res
for r in rocks:
    out["rocksdb"].setdefault(r["workload"], []).append(
        {
            "process_write_amp": r["run"]["process_write_amplification"],
            "space_amp": r["run"]["space_amplification"],
        }
    )
print("all inside both bands in both orders:", allin)
po = [x for c in out["configs"].values() for x in c["head_process_over_own"]]
print(f"head process/own: {min(po):.4f} to {max(po):.4f}")
for wl, rs in out["rocksdb"].items():
    print(
        wl,
        "rocksdb write",
        sorted(round(x["process_write_amp"], 3) for x in rs),
        "space",
        sorted(round(x["space_amp"], 3) for x in rs),
    )
allst = {
    b: [m(v[b], "st") for rds in runs.values() for v in rds.values()]
    for b in ("base", "head")
}
print(
    "stalls base",
    min(allst["base"]),
    "to",
    max(allst["base"]),
    "head",
    min(allst["head"]),
    "to",
    max(allst["head"]),
)
out["all_inside_both_orders"] = allin
out["stalls_range"] = {b: [min(v), max(v)] for b, v in allst.items()}
out["head_process_over_own_range"] = [min(po), max(po)]
(d / "summary.json").write_text(json.dumps(out, indent=1))

# Figures for the write-up, all from the rows above.
cells = [
    x for c in out["configs"].values() for k, x in c.items() if k.endswith("_first")
]
out["run_id"] = "48661006649"
out["machine"] = head[0]["machine"]["cpu"]
out["base_commit"] = "787ea634751ec5fdc529a13d70eb48d34e484319"
out["head_commit"] = head[0]["commit"]
out["order_cells"] = len(cells)
out["write_ratio_range"] = [
    min(x["write"] for x in cells),
    max(x["write"] for x in cells),
]
out["space_ratio_range"] = [
    min(x["space"] for x in cells),
    max(x["space"] for x in cells),
]
out["compaction_ratio_range"] = [
    min(x["compaction"] for x in cells),
    max(x["compaction"] for x in cells),
]
out["space_cells_outside_band"] = sum(not (0.90 <= x["space"] <= 1.10) for x in cells)
out["compaction_cells_outside_band"] = sum(
    not (0.90 <= x["compaction"] <= 1.10) for x in cells
)
out["configs_with_one_order"] = sorted(
    k
    for k, c in out["configs"].items()
    if not ("base_first" in c and "head_first" in c)
)
hp = {
    k: median(
        r["run"]["process_write_amplification"]
        for r in head
        if f"{r['workload']} {r.get('compaction_threads')} {r.get('compaction_pick')}"
        == k
    )
    for k in out["configs"]
}
hs = {k: c["medians"]["head"]["s"] for k, c in out["configs"].items()}
out["head_process_write_medians"] = hp
out["head_space_medians"] = hs
out["head_process_write_median_range"] = [min(hp.values()), max(hp.values())]
out["head_space_median_range"] = [min(hs.values()), max(hs.values())]
v = out["all_inside_both_orders"]
out["verdict"] = "runner" if v else "not separated"
(d / "summary.json").write_text(json.dumps(out, indent=1))
print(
    "write ratio",
    out["write_ratio_range"],
    "space ratio",
    out["space_ratio_range"],
    "compaction",
    out["compaction_ratio_range"],
)
print(
    "space cells outside",
    out["space_cells_outside_band"],
    "of",
    len(cells),
    "compaction outside",
    out["compaction_cells_outside_band"],
)
print("one order only", out["configs_with_one_order"])
print(
    "head proc write medians",
    out["head_process_write_median_range"],
    "space",
    out["head_space_median_range"],
)
