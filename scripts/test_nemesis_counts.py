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

    def test_job_log_lines_add_up_to_the_artifact_counts(self):
        with tempfile.TemporaryDirectory() as d:
            schedules = {
                (0, 0): ["kill -9 node 1", "restart node 1", "isolate node 2"],
                (0, 1): ["heal partition", "SIGSTOP node 3", "SIGCONT node 3"],
                (1, 0): ["disk stall 200 ms on node 1", "stall off on node 1"],
            }
            log = []
            for (job, chunk), actions in schedules.items():
                c = os.path.join(d, f"campaign-txn-job{job}-chunk{chunk}")
                os.makedirs(c)
                with open(os.path.join(c, "1796000000.json"), "w") as f:
                    json.dump({"nemesis_schedule": [{"action": a} for a in actions]}, f)
                with open(os.path.join(c, "chunk.json"), "w") as f:
                    f.write("{}")
                line = nemesis_counts.chunk_line(c, job, chunk, False)
                # GitHub prefixes each log line with job, step and time.
                log.append(f"run ({job})\tchunk {chunk}\t2026-12-06T09:00:00Z {line}")
            # A log fetched twice: each chunk still counts once.
            log += log
            # The negative-control chunk is not part of the campaign's load.
            neg = os.path.join(d, "neg")
            os.makedirs(neg)
            with open(os.path.join(neg, "1796000001.json"), "w") as f:
                json.dump({"nemesis_schedule": [{"action": "kill -9 node 2"}]}, f)
            log.append("negative-control\tc0\t" + nemesis_counts.chunk_line(neg, 99, 0, True))
            log.append("unrelated line nemesis-counts without a record")
            from_log = nemesis_counts.from_log(log, "7")
            from_arts = nemesis_counts.count(d, "7")
            for k in ("reports", "events", "faults", "recoveries", "other", "by_action"):
                self.assertEqual(from_log[k], from_arts[k], k)
            self.assertEqual(from_log["events"], 8)
            self.assertEqual(from_log["faults"], 4)
            self.assertEqual(from_log["recoveries"], 4)


if __name__ == "__main__":
    unittest.main()
