"""Tests for scripts/sim_summary.py."""

import os
import sys
import unittest

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

import sim_summary


def row(seed, ok, failure=None, fp=None, sim=10.0, wall=1.0):
    return {
        "seed": seed,
        "ok": ok,
        "failure": failure,
        "check": "linearizable" if ok else "not checked",
        "ops": 10,
        "ok_ops": 8,
        "sim_secs": sim,
        "wall_secs": wall,
        "nemesis": {"crashes": 1},
        "world": {"crashes": 2, "restarts": 2, "failpoint_crashes": fp or {}},
    }


class SimSummary(unittest.TestCase):
    def test_counts_kinds_and_rates(self):
        gap = "thread rkv-2 panicked: rkv-2 shard 0: engine at 0 would apply from 257: entries 1..256 were never applied"
        rows = [
            row(3, True, fp={"install-mid-data": 1}),
            row(9, False, gap, fp={"install-mid-data": 2, "install-after-log": 1}),
            row(5, False, "deadlock: nothing can run, waiting: []"),
            row(7, False, "thread x panicked: boom"),
        ]
        s = sim_summary.summarise(rows)
        self.assertEqual(s["seeds"], 4)
        self.assertEqual(s["failed"], 3)
        self.assertEqual(s["failed_seeds"], [5, 7, 9])
        self.assertEqual(s["first_failing_seed"], 5)
        self.assertEqual(
            s["failure_kinds"], {"apply gap": 1, "deadlock": 1, "panic": 1}
        )
        self.assertEqual(s["linearizable"], 1)
        self.assertEqual(
            s["failpoint_crashes"], {"install-after-log": 1, "install-mid-data": 3}
        )
        self.assertEqual(s["crashes"], 8)
        self.assertEqual(s["sim_per_wall"], 10.0)

    def test_no_failures(self):
        s = sim_summary.summarise([row(1, True), row(2, True)])
        self.assertEqual((s["failed"], s["first_failing_seed"]), (0, None))


if __name__ == "__main__":
    unittest.main()
