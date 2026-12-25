"""Summary of ab.py's records. Usage: python3 -I summary.py AB.jsonl > summary.json"""
import json, statistics as st, sys

recs = [json.loads(ln) for ln in open(sys.argv[1])]


def block(prefix, other):
    groups = sorted({r["group"] for r in recs if r["group"].startswith(prefix)}, key=lambda g: int(g.split("-")[1]))
    out = {"groups": len(groups), "per_group": []}
    for g in groups:
        rs = sorted((r for r in recs if r["group"] == g), key=lambda r: r["pos"])
        u = [r["median_ms"] for r in rs if r["arm"] == "unset"]
        o = [r["median_ms"] for r in rs if r["arm"] == other]
        assert len(u) == 2 and len(o) == 2, g
        out["per_group"].append({"group": g, "unset_ms": u, other + "_ms": o,
                                 other + "_over_unset": sum(o) / sum(u),
                                 "unset_first_over_last": u[0] / u[1]})
    ratios = [p[other + "_over_unset"] for p in out["per_group"]]
    noise = [p["unset_first_over_last"] for p in out["per_group"]]
    allu = [m for p in out["per_group"] for m in p["unset_ms"]]
    allo = [m for p in out["per_group"] for m in p[other + "_ms"]]
    out.update({"unset_median_ms": st.median(allu), "unset_min_ms": min(allu), "unset_max_ms": max(allu),
                other + "_median_ms": st.median(allo), other + "_min_ms": min(allo), other + "_max_ms": max(allo),
                "paired_ratio_median": st.median(ratios), "paired_ratio_min": min(ratios), "paired_ratio_max": max(ratios),
                "same_arm_ratio_min": min(noise), "same_arm_ratio_max": max(noise)})
    return out


answers = {tuple(r["result"]) for r in recs}
print(json.dumps({"processes": len(recs), "answers": sorted(map(list, answers)),
                  "set_vs_unset": block("pair-", "set"), "plain_vs_unset": block("plain-", "plain")}, indent=1))
