#!/usr/bin/env python3
"""Totals and the README table from rechecks/*.json (jepsen --recheck)."""

import json
import pathlib
import sys

here = pathlib.Path(__file__).parent
rows, total = [], {
    "histories": 0, "events": 0, "keys": 0,
    "keys_refused": 0, "keys_the_oracle_flags": 0, "flagged_keys_passed": 0,
    "segments": 0, "segments_compared": 0, "events_compared": 0,
    "segments_too_long_for_the_reference": 0, "segments_where_the_searches_differ": 0,
    "planted": 0, "planted_refused": 0, "planted_refused_in_long_segments": 0,
}
for path in sorted((here / "rechecks").glob("*.json")):
    r = json.loads(path.read_text())
    keys = r["keys"].values()
    refused = sum(k["frontier"]["verdict"] == "not linearizable" for k in keys)
    undecided = sum(k["frontier"]["verdict"] == "unknown" for k in keys)
    flagged = sum(k["definite"]["absent_reads"] + k["definite"]["stale_reads"] > 0 for k in keys)
    absent = sum(k["definite"]["absent_reads"] for k in keys)
    stale = sum(k["definite"]["stale_reads"] for k in keys)
    lost = sum(len(k["definite"]["lost_writes"]) for k in keys)
    ref = [k["reference"] for k in keys]
    differ = sum(len(x["disagreements"]) for x in ref) + len(r["searches_disagree"])
    planted = r["planted"] or {}
    assert undecided == 0, path
    total["histories"] += 1
    total["events"] += r["events"]
    total["keys"] += len(r["keys"])
    total["keys_refused"] += refused
    total["keys_the_oracle_flags"] += flagged
    total["flagged_keys_passed"] += len(r["definite_violations_passed"])
    total["segments"] += sum(x["segments"] for x in ref)
    total["segments_compared"] += sum(x["compared"] for x in ref)
    total["events_compared"] += sum(x["compared_events"] for x in ref)
    total["segments_too_long_for_the_reference"] += sum(x["skipped_longer_than_max"] for x in ref)
    total["segments_where_the_searches_differ"] += differ
    total["planted"] += planted.get("planted", 0)
    total["planted_refused"] += planted.get("refused", 0)
    total["planted_refused_in_long_segments"] += planted.get(
        "refused_in_segments_longer_than_reference_max", 0)
    rows.append(
        f"| `{path.stem}` | {r['events']:,} | {refused} of {len(r['keys'])} | {flagged} "
        f"| {absent} | {stale} | {lost} "
        f"| {sum(x['compared'] for x in ref):,} of {sum(x['segments'] for x in ref):,} "
        f"| {max(x['longest_segment'] for x in ref):,} | {differ} "
        f"| {str(planted['refused']) + ' of ' + str(planted['planted']) if planted else '-'} |"
    )
(here / "summary.json").write_text(json.dumps(total, indent=2) + "\n")
print("| History | Events | Keys refused | Keys the oracle flags | Absent reads | Stale reads "
      "| Lost writes | Segments compared | Longest segment | Searches differ | Planted refused |")
print("|---|---|---|---|---|---|---|---|---|---|---|")
print("\n".join(rows))
print(json.dumps(total, indent=2), file=sys.stderr)
