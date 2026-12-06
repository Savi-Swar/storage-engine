"""Tests for scripts/sweep_record.py."""

import os
import sys
import unittest

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

import sweep_record as sr

LOG = (
    "sweep 0 (cluster)\tsweep\t2026-12-06T16:25:28.27Z sweep cluster at commit abc\n"
    'sweep 0 (cluster)\tsweep\t2026-12-06T16:25:28.28Z SWEEP {"runs": 2464, "failed": 0, "scenario": "cluster", "seeds_per_hour": 14678}\n'
    'sweep 3 (engine)\tsweep\t2026-12-06T16:23:53.00Z SWEEP {"runs": 20640, "failed": 1, "scenario": "engine", "seeds_per_hour": 123808}\n'
    "sweep 3 (engine)\tsweep\t2026-12-06T16:23:53.00Z FAIL seed 7 digest d7\n"
    "not a job line\n"
)

RUN = {
    "databaseId": 1,
    "event": "schedule",
    "headSha": "abc",
    "createdAt": "2026-12-06T18:17:00Z",
    "conclusion": "failure",
    "jobs": [
        {"name": "sweep 3 (engine)", "conclusion": "failure"},
        {"name": "sweep 0 (cluster)", "conclusion": "success"},
        {"name": "sweep 1 (cluster)", "conclusion": "cancelled"},
    ],
}


class SweepRecord(unittest.TestCase):
    def test_parse_log_keeps_only_sweep_lines_by_job(self):
        s = sr.parse_log(LOG)
        self.assertEqual(set(s), {"sweep 0 (cluster)", "sweep 3 (engine)"})
        self.assertEqual(s["sweep 3 (engine)"]["runs"], 20640)

    def test_record_totals_and_names_jobs_without_a_summary(self):
        r = sr.record(RUN, sr.parse_log(LOG))
        self.assertEqual((r["runs"], r["failed"]), (2464 + 20640, 1))
        self.assertEqual(
            [j["name"] for j in r["jobs"]],
            ["sweep 0 (cluster)", "sweep 1 (cluster)", "sweep 3 (engine)"],
        )
        self.assertEqual(r["jobs_without_summary"], ["sweep 1 (cluster)"])
        self.assertEqual(r["jobs"][2]["conclusion"], "failure")
        self.assertEqual(
            (r["run_id"], r["head_sha"], r["event"]), (1, "abc", "schedule")
        )


if __name__ == "__main__":
    unittest.main()
