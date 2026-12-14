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
  start-fit.json      where each chunk's load really started, read from
                      the samples themselves. At a given start a sample
                      contradicts the nemesis schedule in two ways: a node
                      absent outside every kill-to-restart window, or a
                      node present inside one. (A sample stamped second T
                      is placed at T + 0.5 s, and 0.6 s of either end of a
                      window decides nothing.) The file has the count of
                      both at the estimated start, the offsets at which a
                      chunk has none, one offset per job, and a control:
                      each chunk's samples against the schedule of another
                      chunk of the same job. `sensitivity` repeats the
                      fit and the control at other tolerances and sample
                      placements: the 0.6 s and the half second are choices.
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
fit_in = {}  # chunk -> (samples, kill windows, estimated start, absences, events)
TOL, FIT_FROM, FIT_TO = 0.6, 3.0, 9.0
STEPS = [k * 0.05 for k in range(-100, 401)]


def contradictions(samples, windows, start, duration=600.0, tol=TOL, place=0.5):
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
    return absent_outside, present_inside


def fits(samples, windows, guess, lo, hi, tol=TOL, place=0.5):
    return any(
        contradictions(samples, windows, guess + k, tol=tol, place=place) == (0, 0)
        for k in STEPS
        if lo <= k <= hi
    )


def runs_of(ks):
    out = []
    for k in ks:
        if out and abs(k - out[-1][1] - 0.05) < 1e-6:
            out[-1][1] = k
        else:
            out.append([k, k])
    return [[round(a, 2), round(b, 2)] for a, b in out]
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
    fit_in[name] = (
        samples,
        windows,
        guess,
        sum(1 for t, p in samples if 0 <= t + 0.5 - guess <= duration for n in windows if n not in p),
        r["history_len"],
    )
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
per_chunk, per_job = [], []
for name, (s, w, guess, absences, events) in fit_in.items():
    a0, p0 = contradictions(s, w, guess)
    per_chunk.append({
        "chunk": name,
        "samples_with_a_node_absent": absences,
        "at_the_estimate": {"absent_outside_a_window": a0, "present_inside_a_window": p0},
        "offsets_with_no_contradiction": runs_of(
            [k for k in STEPS if contradictions(s, w, guess + k) == (0, 0)]),
        "events": events,
    })
for j in sorted({n.split("-")[-2] for n in fit_in}):
    names = [n for n in fit_in if n.split("-")[-2] == j]
    tot = [sum(sum(contradictions(*fit_in[n][:2], fit_in[n][2] + k)) for n in names) for k in STEPS]
    best = [STEPS[i] for i, v in enumerate(tot) if v == min(tot)]
    per_job.append({
        "job": j,
        "contradictions_at_the_estimate": tot[STEPS.index(0.0)],
        "fewest_with_one_offset_for_the_job": min(tot),
        "at_offsets": [round(best[0], 2), round(best[-1], 2)],
        "samples_with_a_node_absent": sum(fit_in[n][3] for n in names),
        "events_min_max": [min(fit_in[n][4] for n in names), max(fit_in[n][4] for n in names)],
    })
with_absence = [n for n in fit_in if fit_in[n][3] > 0]
shuffled = [
    fits(fit_in[a][0], fit_in[b][1], fit_in[a][2], FIT_FROM, FIT_TO)
    for a in with_absence for b in fit_in
    if a != b and a.split("-")[-2] == b.split("-")[-2]
]
sensitivity = []
for tol, place in ((0.0, 0.5), (0.3, 0.5), (0.6, 0.5), (1.0, 0.5), (0.6, 0.0), (0.6, 1.0)):
    fit = [n for n in with_absence if fits(*fit_in[n][:3], FIT_FROM, FIT_TO, tol, place)]
    control = [
        fits(fit_in[a][0], fit_in[b][1], fit_in[a][2], FIT_FROM, FIT_TO, tol, place)
        for a in with_absence for b in fit_in
        if a != b and a.split("-")[-2] == b.split("-")[-2]
    ]
    sensitivity.append({
        "tolerance_s": tol,
        "sample_placed_at_s_into_its_second": place,
        "chunks_with_an_absence_that_fit_from_3_to_9_s": len(fit),
        "chunks_that_do_not": sorted(set(with_absence) - set(fit)),
        "control_pairs_that_fit": sum(control),
        "control_pairs": len(control),
    })
start_fit = {
    "tolerance_s": TOL,
    "offset_steps_s": [STEPS[0], STEPS[-1], 0.05],
    "at_the_estimated_start": {
        "absent_outside_a_window": sum(c["at_the_estimate"]["absent_outside_a_window"] for c in per_chunk),
        "present_inside_a_window": sum(c["at_the_estimate"]["present_inside_a_window"] for c in per_chunk),
    },
    "samples_with_a_node_absent": sum(fit_in[n][3] for n in fit_in),
    "chunks_with_an_absence": len(with_absence),
    "of_them_with_no_contradiction_at_some_offset": {
        "from_3_to_9_s": sum(fits(*fit_in[n][:3], FIT_FROM, FIT_TO) for n in with_absence),
        "within_3_s_of_the_estimate": sum(fits(*fit_in[n][:3], -3.0, 3.0) for n in with_absence),
    },
    "control_samples_against_another_chunk_s_schedule": {
        "pairs": len(shuffled), "fit_from_3_to_9_s": sum(shuffled)},
    "sensitivity": sensitivity,
    "per_job": per_job,
    "per_chunk": per_chunk,
}
(here / "start-fit.json").write_text(json.dumps(start_fit, indent=1) + "\n")
print(json.dumps({k: v for k, v in start_fit.items() if k != "per_chunk"}, indent=1))
(here / "chunk-table.jsonl").write_text("".join(json.dumps(r) + "\n" for r in table))
(here / "start-offsets.jsonl").write_text("".join(json.dumps(r) + "\n" for r in offsets))
(here / "totals.json").write_text(json.dumps(totals, indent=2) + "\n")
print(json.dumps(totals, indent=2))
