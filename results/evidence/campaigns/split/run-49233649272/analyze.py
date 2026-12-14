#!/usr/bin/env python3
"""Per-chunk table and the start check of split campaign run 2.

Usage: analyze.py ARTS_DIR   (the run's artifacts, from `gh run download`)

Writes next to itself:
  chunk-table.jsonl  one row per chunk: the verdicts of the three checks,
                     the oracle's counts, node problems, splits and merges
  totals.json        sums over the 36 chunks
  start-check.json   what run 2 measures about run 1's failure. Each report
                     now says when its load started (started_epoch_ms).
                     Per chunk: how early the old estimate (report
                     timestamp minus wall time) was; the samples that
                     contradict the nemesis schedule at the reported start
                     (a node absent outside every kill window, or present
                     inside one; a sample stamped second T is placed at
                     T + 0.5 s; counted with 0.6 s and with no allowance at
                     a window's ends); what the node check says with the
                     reported start, and what the check as it was for run 1
                     (estimated start, 3 s search) says of the same chunk.
"""

import glob
import json
import os
import shutil
import sys
import tempfile
from pathlib import Path

here = Path(__file__).parent
sys.path.insert(0, str(here.parents[4] / "scripts"))
import campaign_node_check as node_check  # noqa: E402

arts = sys.argv[1]


def contradictions(samples, windows, start, tol, duration=600.0, place=0.5):
    absent_outside = present_inside = 0
    for t, present in samples:
        rel = t + place - start
        if rel < 0 or rel > duration:
            continue
        for n, w in windows.items():
            if n in present:
                present_inside += any(a + tol < rel < b - tol for a, b in w)
            else:
                absent_outside += not any(a - tol <= rel <= b + tol for a, b in w)
    return {"absent_outside_a_window": absent_outside, "present_inside_a_window": present_inside}


def old_check(d, report):
    """The node check as run 1 had it: the report without its start."""
    with tempfile.TemporaryDirectory() as tmp:
        c = Path(tmp, os.path.basename(d))
        c.mkdir()
        for f in ("resources.log", "chunk.json"):
            shutil.copy(Path(d, f), c / f)
        old = {k: v for k, v in report.items() if k != "started_epoch_ms"}
        (c / os.path.basename(glob.glob(os.path.join(d, "[0-9]*.json"))[0])).write_text(json.dumps(old))
        return node_check.check_chunk(str(c))


table, checks = [], []
for d in sorted(glob.glob(os.path.join(arts, "campaign-linear-split-job*-chunk*"))):
    name = os.path.basename(d)
    path = glob.glob(os.path.join(d, "[0-9]*.json"))[0]
    r = json.loads(Path(path).read_text())
    meta = json.loads(Path(d, "chunk.json").read_text())
    acts = [e["action"] for e in r["nemesis_schedule"]]
    table.append({
        "chunk": name,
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
    start = r["started_epoch_ms"] / 1000
    estimate = int(Path(path).stem) - meta["wall_s"]
    flag, old = node_check.check_chunk(d), old_check(d, r)
    checks.append({
        "chunk": name,
        "job": int(name.split("job")[1].split("-")[0]),
        "index": meta["chunk"],
        "events": r["history_len"],
        "start_estimate_early_s": round(start - estimate, 3),
        "samples_with_a_node_absent": sum(
            1 for t, p in samples if 0 <= t + 0.5 - start <= 600 for n in windows if n not in p),
        "at_the_reported_start": {
            "with_0.6_s": contradictions(samples, windows, start, 0.6),
            "with_no_allowance": contradictions(samples, windows, start, 0.0),
        },
        "at_the_old_estimate_with_0.6_s": contradictions(samples, windows, estimate, 0.6),
        "node_check": flag["unexplained_missing"] if flag else [],
        "node_check_as_in_run_1": old["unexplained_missing"] if old else [],
    })


def both(key, sub=None):
    rows = [c[key][sub] if sub else c[key] for c in checks]
    return {k: sum(r[k] for r in rows) for k in rows[0]}


def mean(xs):
    return round(sum(xs) / len(xs), 2)


def pearson(xs, ys):
    mx, my = sum(xs) / len(xs), sum(ys) / len(ys)
    sx = sum((x - mx) ** 2 for x in xs) ** 0.5
    sy = sum((y - my) ** 2 for y in ys) ** 0.5
    return round(sum((x - mx) * (y - my) for x, y in zip(xs, ys)) / (sx * sy), 3)


early = [c["start_estimate_early_s"] for c in checks]
keys = ("splits", "merges", "failed_split_or_merge_turns", "events", "writes_acknowledged",
        "reads_answered", "writes_unanswered", "oracle_absent_reads", "oracle_stale_reads",
        "oracle_lost_writes", "node_problems", "apply_errors", "sanity_failures")
totals = {"chunks": len(table), "load_hours": len(table) * 600 / 3600}
totals.update({k: sum(r[k] for r in table) for k in keys})
totals["chunks_linearizable_by_all_three"] = sum(
    r["linearizable"] is True and r["search"] == "linearizable"
    and r["zone_test"] == "linearizable" and r["checkers_agree"] is True for r in table)
totals["chunks_undecided"] = sum(r["checker_unknown"] is not None for r in table)
totals["chunks_with_final_state_mismatch"] = sum(r["final_state_mismatch"] for r in table)
totals["chunks_exit_0"] = sum(r["exit_code"] == 0 for r in table)
totals["splits_per_chunk_min_max"] = [min(r["splits"] for r in table), max(r["splits"] for r in table)]
totals["max_check_seconds"] = max(r["check_seconds"] for r in table)
start_check = {
    "chunks": len(checks),
    "start_estimate_early_s": {
        "min": min(early), "max": max(early), "mean": mean(early),
        "chunks_from_2_to_9_s": sum(2 <= e <= 9 for e in early),
        "chunks_past_3_s": sum(e > 3 for e in early),
        "correlation_with_events": pearson(early, [c["events"] for c in checks]),
        "mean_by_job": {str(j): mean([c["start_estimate_early_s"] for c in checks if c["job"] == j])
                        for j in sorted({c["job"] for c in checks})},
        "mean_events_by_job": {str(j): round(sum(c["events"] for c in checks if c["job"] == j) / 6)
                               for j in sorted({c["job"] for c in checks})},
        "mean_by_chunk_index": {str(i): mean([c["start_estimate_early_s"] for c in checks if c["index"] == i])
                                for i in sorted({c["index"] for c in checks})},
    },
    "samples_with_a_node_absent": sum(c["samples_with_a_node_absent"] for c in checks),
    "contradictions_at_the_reported_start": {
        "with_0.6_s": both("at_the_reported_start", "with_0.6_s"),
        "with_no_allowance": both("at_the_reported_start", "with_no_allowance"),
    },
    "contradictions_at_the_old_estimate_with_0.6_s": both("at_the_old_estimate_with_0.6_s"),
    "chunks_the_node_check_flags": sum(bool(c["node_check"]) for c in checks),
    "chunks_the_node_check_as_in_run_1_flags": sum(bool(c["node_check_as_in_run_1"]) for c in checks),
    "per_chunk": checks,
}
(here / "chunk-table.jsonl").write_text("".join(json.dumps(r) + "\n" for r in table))
(here / "totals.json").write_text(json.dumps(totals, indent=2) + "\n")
(here / "start-check.json").write_text(json.dumps(start_check, indent=1) + "\n")
print(json.dumps(totals, indent=2))
print(json.dumps({k: v for k, v in start_check.items() if k != "per_chunk"}, indent=1))
