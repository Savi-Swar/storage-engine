"""Pick study, explore (unscored): decompose each traced run's picks from
L1 into L2.

Usage: python3 -I analyse.py <dir with rows/*.json> [--json out.json]

Per run, over the whole job (load, run and settle):
- merging picks into L2 and trivial moves;
- over-picks: merging picks made when L1, less the bytes of L1 already
  being compacted by compactions in flight, was at or under its target;
- L2 bytes read (parent bytes) by all merging picks and by over-picks;
- excess overlap: parent bytes beyond what the best file of L1 offered at
  the time (parent_bytes - best_overlap_ratio * input_bytes).
The totals are checked against engine_stats.compaction_by_level[2].
"""

import json
import sys
from pathlib import Path

GB = 1e9


def stats_of(rec):
    """The engine's stats after the settle, as amp-20 read them
    (`run.after_settle.engine_stats`): load, run and settle together, with
    no compaction in flight, so every pick has finished and been counted."""
    s = rec["run"]["after_settle"]["engine_stats"]
    if not s.get("picks"):
        raise SystemExit("no picks in row")
    return s


def run_summary(path):
    rec = json.loads(Path(path).read_text())
    s = stats_of(rec)
    into2 = [p for p in s["picks"] if p["level"] == 1]
    merging = [p for p in into2 if not p["trivial"]]
    over = [p for p in merging if p["level_size"] - p["level_in_flight"] <= p["level_target"]]
    parent = sum(p["parent_bytes"] for p in merging)
    excess = sum(p["parent_bytes"] - p["best_overlap_ratio"] * p["input_bytes"] for p in merging)
    c2 = s["compaction_by_level"][2]
    assert len(merging) == c2["compactions"], (path, len(merging), c2["compactions"])
    assert parent == c2["read_parent_bytes"], path
    return {
        "run": Path(path).stem,
        "picks_into_l2": len(into2),
        "merging": len(merging),
        "trivial": len(into2) - len(merging),
        "over_picks": len(over),
        "with_in_flight": sum(1 for p in merging if p["level_in_flight"] > 0),
        "input_gb": sum(p["input_bytes"] for p in merging) / GB,
        "parent_gb": parent / GB,
        "over_parent_gb": sum(p["parent_bytes"] for p in over) / GB,
        "excess_overlap_gb": excess / GB,
        "write_into_l2_gb": c2["write_bytes"] / GB,
        "write_amplification": s["write_amplification"],
    }


def main():
    d = Path(sys.argv[1])
    rows = [run_summary(p) for p in sorted((d / "rows").glob("*.json"))]
    cols = list(rows[0])
    print("\t".join(cols))
    for r in rows:
        print("\t".join(f"{v:.3f}" if isinstance(v, float) else str(v) for v in r.values()))
    if "--json" in sys.argv:
        Path(sys.argv[sys.argv.index("--json") + 1]).write_text(json.dumps(rows, indent=1) + "\n")


if __name__ == "__main__":
    main()
