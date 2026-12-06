"""Tests for scripts/nemesis_counts.py."""

import json
import os
import sys
import tempfile
import unittest

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

import nemesis_counts


class NemesisCounts(unittest.TestCase):
    def test_faults_and_recoveries_are_counted_apart(self):
        with tempfile.TemporaryDirectory() as d:
            chunk = os.path.join(d, "campaign-txn-job0-chunk0")
            os.makedirs(chunk)
            actions = [
                "kill -9 node 1",
                "restart node 1",
                "SIGSTOP node 2",
                "SIGCONT node 2",
                "isolate node 3",
                "heal partition",
                "disk stall 200 ms on node 1",
                "stall off on node 1",
                "isolate leader 1 with learner 4",
                'heal partition (not acked by ["a"]; final heal retries)',
                "add node 4 as a learner of shard 0",
            ]
            with open(os.path.join(chunk, "1796400000.json"), "w") as f:
                json.dump(
                    {
                        "nemesis_schedule": [
                            {"at_ms": i, "action": a} for i, a in enumerate(actions)
                        ]
                    },
                    f,
                )
            with open(os.path.join(chunk, "chunk.json"), "w") as f:
                json.dump(
                    {"nemesis_schedule": [{"at_ms": 0, "action": "kill -9 node 9"}]}, f
                )
            got = nemesis_counts.count(d, "1")
        self.assertEqual(got["reports"], 1)
        self.assertEqual(got["events"], 11)
        self.assertEqual(got["faults"], 5)
        self.assertEqual(got["recoveries"], 5)
        self.assertEqual(got["other"], 1)


if __name__ == "__main__":
    unittest.main()
