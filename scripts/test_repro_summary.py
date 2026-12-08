"""Tests for repro_summary.py: one row per attempt, drift over the common prefix."""

import json
import os
import sys
import tempfile
import unittest
from pathlib import Path

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, HERE)

import repro_summary

ORIGINAL = {
    "nemesis_schedule": [
        {"action": "kill -9 node 2", "at_ms": 1000},
        {"action": "restart node 2", "at_ms": 3000},
        {"action": "isolate node 1", "at_ms": 5000},
    ]
}


def report(times, actions=None, final=800, si=None, problems=()):
    actions = actions or [e["action"] for e in ORIGINAL["nemesis_schedule"]]
    return {
        "nemesis_schedule": [{"action": a, "at_ms": t} for a, t in zip(actions, times)],
        "stats": {"txn_committed": 10},
        "txn": {
            "final_total": final,
            "expected_total": 800,
            "problems": list(problems),
            "si_violation": si,
        },
    }


class ReproSummaryTest(unittest.TestCase):
    def write_job(self, root, job, attempts):
        jdir = Path(root) / f"repro-job{job}"
        jdir.mkdir()
        rows = []
        for n, (rc, rep) in enumerate(attempts, start=1):
            (jdir / str(n)).mkdir()
            (jdir / str(n) / f"17964{job}{n}.json").write_text(json.dumps(rep))
            rows.append(
                json.dumps({"job": job, "attempt": n, "seed": 7, "exit_code": rc})
            )
        (jdir / "attempts.jsonl").write_text("\n".join(rows) + "\n")

    def test_rows_drift_and_failures(self):
        with tempfile.TemporaryDirectory() as d:
            self.write_job(d, 0, [(0, report([1100, 3000, 5400]))])
            # Shorter schedule and a different second action; a failure.
            bad = report(
                [1000, 2000],
                actions=["kill -9 node 2", "SIGSTOP node 3"],
                final=881,
                si="stale read",
                problems=["p1", "p2"],
            )
            self.write_job(d, 1, [(1, bad)])
            rows = repro_summary.summarize(d, ORIGINAL)
        self.assertEqual([(r["job"], r["attempt"]) for r in rows], [(0, 1), (1, 1)])
        ok, failed = rows
        self.assertEqual(ok["drift_ms_median"], 100)
        self.assertEqual(ok["drift_ms_max"], 400)
        self.assertTrue(ok["same_action_order_as_original"])
        self.assertFalse(ok["si_violation"])
        self.assertEqual(failed["nemesis_events"], 2)
        self.assertFalse(failed["same_action_order_as_original"])
        self.assertEqual(failed["drift_ms_max"], 1000)
        self.assertEqual((failed["final_total"], failed["problems"]), (881, 2))
        self.assertTrue(failed["si_violation"])

    def test_an_attempt_without_exactly_one_report_is_an_error(self):
        with tempfile.TemporaryDirectory() as d:
            self.write_job(d, 0, [(0, report([1000, 3000, 5000]))])
            (Path(d) / "repro-job0" / "1" / "17964999.json").write_text("{}")
            with self.assertRaises(SystemExit):
                repro_summary.summarize(d, ORIGINAL)


if __name__ == "__main__":
    unittest.main()
