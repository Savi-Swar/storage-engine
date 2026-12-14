#!/usr/bin/env python3
"""Per-chunk table and the start-time study of a split campaign run.

Usage: analyze.py ARTS_DIR   (the run's artifacts, from `gh run download`)

Writes next to itself:
  chunk-table.jsonl   one row per chunk: the verdicts of the three checks,
                      the oracle's counts, node problems, splits and merges
  start-offsets.jsonl one row per chunk: the node check's flag, and the
                      range of start offsets (from the estimate the check
                      used, report timestamp minus wall time, in 0.05 s
                      steps from -3 to +15 s) at which every missing sample
                      falls inside a kill window
  totals.json         sums over all chunks, the counted ones and the ones
                      the node check left out
"""

import glob
import json
import os
import sys
from pathlib import Path

here = Path(__file__).parent
sys.path.insert(0, str(here.parents[4] / "scripts"))
import campaign_node_check as node_check  # noqa: E402

arts = sys.argv[1]
invalid = {x["artifact"] for x in json.loads((here / "summary.json").read_text())["invalid_chunks"]}
table, offsets = [], []
for d in sorted(glob.glob(os.path.join(arts, "campaign-linear-split-job*-chunk*"))):
    name = os.path.basename(d)
    path = glob.glob(os.path.join(d, "[0-9]*.json"))[0]
    r = json.loads(Path(path).read_text())
    meta = json.loads(Path(d, "chunk.json").read_text())
    acts = [e["action"] for e in r["nemesis_schedule"]]
    table.append({
        "chunk": name,
        "counted": name not in invalid,
        "exit_code": meta["exit_code"],
        "linearizable": r["linearizable"],
        "search": r["search"],
        "zone_test": r["zone_test"]["decided"],
        "checkers_agree": r["checkers_agree"],
        "oracle_absent_reads": r["oracle"]["absent_reads"],
        "oracle_stale_reads": r["oracle"]["stale_reads"],
        "oracle_lost_writes": r["oracle"]["lost_writes"],
        "checker_unknown": r["checker_unknown"],
        "node_problems": len(r["node_problems"]),
        "apply_errors": r["apply_errors"],
        "sanity_failures": len(r["sanity_failures"]),
        "final_state_mismatch": bool(r["final_state_mismatch"]),
        "splits": sum(a.startswith("split shard ") for a in acts),
        "merges": sum(a.startswith("merge shard ") for a in acts),
        "failed_split_or_merge_turns": sum(
            a.startswith("split at ") or a.startswith("merge into ") for a in acts),
        "events": r["history_len"],
        "writes_acknowledged": r["stats"]["writes_ok"],
        "reads_answered": r["stats"]["reads_ok"],
        "writes_unanswered": r["stats"]["writes_unresponded"],
        "check_seconds": round(r["checker"]["seconds"], 2),
    })
    samples = node_check.samples(Path(d, "resources.log").read_text())
    windows = node_check.kill_windows(r["nemesis_schedule"], 3)
    guess = int(Path(path).stem) - meta["wall_s"]
    duration = float(meta["duration_s"])
    clear = [k * 0.05 for k in range(-60, 301)
             if not node_check.unexplained(samples, windows, guess + k * 0.05, duration)]
    flag = node_check.check_chunk(d)
    offsets.append({
        "chunk": name,
        "flagged": flag["unexplained_missing"] if flag else [],
        "samples_with_a_node_missing": sum(
            1 for t, present in samples for n in windows
            if n not in present and t - guess <= duration + 4),
        "offsets_that_explain_every_miss": [round(min(clear), 2), round(max(clear), 2)] if clear else None,
        "events": r["history_len"],
        "check_seconds": round(r["checker"]["seconds"], 2),
    })


def total(rows):
    keys = ("splits", "merges", "failed_split_or_merge_turns", "events", "writes_acknowledged",
            "reads_answered", "writes_unanswered", "oracle_absent_reads", "oracle_stale_reads",
            "oracle_lost_writes", "node_problems", "apply_errors", "sanity_failures")
    out = {"chunks": len(rows), "load_hours": len(rows) * 600 / 3600}
    out.update({k: sum(r[k] for r in rows) for k in keys})
    out["chunks_linearizable_by_all_three"] = sum(
        r["linearizable"] is True and r["search"] == "linearizable"
        and r["zone_test"] == "linearizable" and r["checkers_agree"] is True for r in rows)
    out["chunks_undecided"] = sum(r["checker_unknown"] is not None for r in rows)
    out["chunks_with_final_state_mismatch"] = sum(r["final_state_mismatch"] for r in rows)
    out["splits_per_chunk_min_max"] = [min(r["splits"] for r in rows), max(r["splits"] for r in rows)]
    out["max_check_seconds"] = max(r["check_seconds"] for r in rows)
    return out


flagged = [o for o in offsets if o["flagged"]]
totals = {
    "all_chunks": total(table),
    "counted_chunks": total([r for r in table if r["counted"]]),
    "chunks_left_out_by_the_node_check": total([r for r in table if not r["counted"]]),
    "node_check": {
        "flagged_chunks": len(flagged),
        "flagged_chunks_some_offset_explains": sum(
            o["offsets_that_explain_every_miss"] is not None for o in flagged),
        "smallest_offset_that_explains_each_flagged_chunk_min_max": [
            min(o["offsets_that_explain_every_miss"][0] for o in flagged),
            max(o["offsets_that_explain_every_miss"][0] for o in flagged)],
        "search_half_width_s": node_check.SEARCH_S,
    },
}
(here / "chunk-table.jsonl").write_text("".join(json.dumps(r) + "\n" for r in table))
(here / "start-offsets.jsonl").write_text("".join(json.dumps(r) + "\n" for r in offsets))
(here / "totals.json").write_text(json.dumps(totals, indent=2) + "\n")
print(json.dumps(totals, indent=2))
