"""Tests for the TPC-C read-split table."""

import glob
import json
import os
import sys
import tempfile
import unittest
from pathlib import Path

HERE = os.path.dirname(os.path.abspath(__file__))
ROOT = os.path.dirname(HERE)
sys.path.insert(0, HERE)

import tpcc_profile_table


def report(reads_per_commit: float, read_ms: float) -> dict:
    phase = {
        "commits": 10,
        "per_commit": {"reads": reads_per_commit},
        "ms_per_commit": {"read_excluding_lock_wait": read_ms},
    }
    return {
        "nodes": 5,
        "terminals": 32,
        "terminal_nice": 0,
        "transactions_per_sec": 100.0,
        "phases": {"a": phase, "b": phase},
        "server_reads": {
            "ms_per_read": {"queue": 0.5, "index": 1.5, "apply": 0.1, "serve": 0.0},
            "raft_msgs_in_per_sec": 600.0,
            "reads_per_sec": 100.0,
        },
        "run_queue": {"runnable_p50": 16, "cpu_pressure_some_pct": 60.0},
    }


class TableTest(unittest.TestCase):
    def test_client_time_is_read_time_over_reads(self):
        with tempfile.TemporaryDirectory() as d:
            p = Path(d) / "t32-r1.json"
            p.write_text(json.dumps(report(4.0, 10.0)))
            r = tpcc_profile_table.row(p)
        self.assertAlmostEqual(r["client_ms_per_read"], 2.5)
        self.assertAlmostEqual(r["raft_msgs_per_read"], 6.0)
        self.assertEqual(r["config"], "t32-r1")

    def test_a_timestamp_named_report_takes_its_directory_name(self):
        with tempfile.TemporaryDirectory() as d:
            p = Path(d) / "after-t32-r1" / "1796484348.json"
            p.parent.mkdir()
            p.write_text(json.dumps(report(4.0, 10.0)))
            self.assertEqual(tpcc_profile_table.row(p)["config"], "after-t32-r1")

    def test_committed_profile_reports_parse(self):
        # Every tpcc report; perf_folded_summary.py's outputs
        # (perf-summary.json, manifest-breakdown.json) carry samples_weight.
        paths = [
            p
            for p in glob.glob(os.path.join(ROOT, "results/tpcc-profile/*/*.json"))
            if "samples_weight" not in json.loads(Path(p).read_text())
        ]
        self.assertTrue(paths)
        rows = tpcc_profile_table.table(paths).splitlines()
        self.assertEqual(len(rows), len(paths) + 2)


if __name__ == "__main__":
    unittest.main()
