#!/usr/bin/env python3
"""Totals and the README table from rechecks/*.json (jepsen --recheck)."""

import json
import pathlib
import sys

here = pathlib.Path(__file__).parent
rows, total = [], {
    "histories": 0, "events": 0, "keys": 0,
    "keys_refused": 0, "keys_the_oracle_flags": 0, "keys_the_zone_test_refuses": 0,
    "flagged_keys_passed": 0, "keys_where_the_zone_test_differs": 0, "keys_undecided": 0,
    "segments": 0, "segments_compared": 0, "events_compared": 0,
    "segments_too_long_for_the_reference": 0, "events_in_segments_too_long": 0,
    "segments_where_the_searches_differ": 0,
    # What the oracle counts in the runs against broken servers, in whole
    # histories and in the first segment the search refuses on each key.
    "oracle_absent_reads": 0, "oracle_stale_reads": 0, "oracle_lost_writes": 0,
    "first_refused_segments_absent_reads": 0, "first_refused_segments_stale_reads": 0,
    "first_refused_segments_lost_writes": 0,
    # The search continued past each refusal.
    "events_after_first_refused_segments": 0, "refused_segments": 0,
    "oracle_reads": 0, "oracle_reads_in_refused_segments": 0,
    "planted": 0, "planted_refused": 0, "planted_refused_in_long_segments": 0,
    "planted_not_oracle_shaped": 0, "planted_not_oracle_shaped_in_long_segments": 0,
}
for path in sorted((here / "rechecks").glob("*.json")):
    r = json.loads(path.read_text())
    keys = r["keys"].values()
    refused = sum(k["frontier"]["verdict"] == "not linearizable" for k in keys)
    flagged = sum(k["definite"]["absent_reads"] + k["definite"]["stale_reads"] > 0 for k in keys)
    zone = sum(k["zone_test"] == "not linearizable" for k in keys)
    absent = sum(k["definite"]["absent_reads"] for k in keys)
    stale = sum(k["definite"]["stale_reads"] for k in keys)
    lost = sum(len(k["definite"]["lost_writes"]) for k in keys)
    ref = [k["reference"] for k in keys]
    differ = sum(len(x["disagreements"]) for x in ref) + len(r["searches_disagree"])
    planted = r["planted"] or {}
    first = [k["frontier"]["failed_segment"] for k in keys if "failed_segment" in k["frontier"]]
    more = [k["refused_segments"] for k in keys if "refused_segments" in k]
    assert all("undecided" not in m for m in more), path
    total["histories"] += 1
    total["events"] += r["events"]
    total["keys"] += len(r["keys"])
    total["keys_refused"] += refused
    total["keys_the_oracle_flags"] += flagged
    total["keys_the_zone_test_refuses"] += zone
    total["flagged_keys_passed"] += len(r["definite_violations_passed"])
    total["keys_where_the_zone_test_differs"] += len(r["zone_test_differs"])
    total["keys_undecided"] += len(r["unknown_keys"])
    total["segments"] += sum(x["segments"] for x in ref)
    total["segments_compared"] += sum(x["compared"] for x in ref)
    total["events_compared"] += sum(x["compared_events"] for x in ref)
    total["segments_too_long_for_the_reference"] += sum(x["skipped_longer_than_max"] for x in ref)
    total["events_in_segments_too_long"] += sum(x["skipped_events"] for x in ref)
    total["segments_where_the_searches_differ"] += differ
    total["oracle_absent_reads"] += absent
    total["oracle_stale_reads"] += stale
    total["oracle_lost_writes"] += lost
    total["first_refused_segments_absent_reads"] += sum(f["definite"]["absent_reads"] for f in first)
    total["first_refused_segments_stale_reads"] += sum(f["definite"]["stale_reads"] for f in first)
    total["first_refused_segments_lost_writes"] += sum(len(f["definite"]["lost_writes"]) for f in first)
    total["events_after_first_refused_segments"] += sum(f["events_after"] for f in first)
    total["refused_segments"] += sum(m["segments"] for m in more)
    total["oracle_reads"] += sum(m["oracle_reads"] for m in more)
    total["oracle_reads_in_refused_segments"] += sum(m["oracle_reads_in_them"] for m in more)
    src = "c4133f6" if path.stem.startswith("c4133f6") else "planted_bug" if path.stem.startswith("planted") else None
    if src:
        g = total.setdefault("by_server", {}).setdefault(src, {
            "oracle_absent_reads": 0, "oracle_stale_reads": 0, "oracle_lost_writes": 0,
            "first_refused_segments_absent_reads": 0, "first_refused_segments_stale_reads": 0,
            "first_refused_segments_lost_writes": 0, "runs": 0, "runs_with_a_lost_write": 0,
        })
        g["runs"] += 1
        g["runs_with_a_lost_write"] += lost > 0
        g["oracle_absent_reads"] += absent
        g["oracle_stale_reads"] += stale
        g["oracle_lost_writes"] += lost
        g["first_refused_segments_absent_reads"] += sum(f["definite"]["absent_reads"] for f in first)
        g["first_refused_segments_stale_reads"] += sum(f["definite"]["stale_reads"] for f in first)
        g["first_refused_segments_lost_writes"] += sum(len(f["definite"]["lost_writes"]) for f in first)
    total["planted"] += planted.get("planted", 0)
    total["planted_refused"] += planted.get("refused", 0)
    total["planted_refused_in_long_segments"] += planted.get(
        "refused_in_segments_longer_than_reference_max", 0)
    total["planted_not_oracle_shaped"] += planted.get("not_oracle_shaped", 0)
    total["planted_not_oracle_shaped_in_long_segments"] += planted.get(
        "not_oracle_shaped_in_long_segments", 0)
    rows.append(
        f"| `{path.stem}` | {r['events']:,} | {refused} of {len(r['keys'])} | {zone} | {flagged} "
        f"| {absent} | {stale} | {lost} | {sum(m['segments'] for m in more) or '-'} "
        f"| {sum(x['compared'] for x in ref):,} of {sum(x['segments'] for x in ref):,} "
        f"| {max(x['longest_segment'] for x in ref):,} | {differ} "
        f"| {str(planted['refused']) + ' of ' + str(planted['planted']) if planted else '-'} |"
    )
(here / "summary.json").write_text(json.dumps(total, indent=2) + "\n")
print("| History | Events | Keys the search refuses | Keys the zone test refuses "
      "| Keys the oracle flags | Absent reads | Stale reads | Lost writes | Segments refused "
      "| Segments compared | Longest segment | Searches differ | Planted refused |")
print("|---|---|---|---|---|---|---|---|---|---|---|---|---|")
print("\n".join(rows))
print(json.dumps(total, indent=2), file=sys.stderr)
