"""Tests for scripts/nemesis_counts.py."""

import json
import os
import subprocess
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
                "clock of node 2 at -12.500 s",
                "clock of node 3 at +0.000 s (from its restart)",
                "clock of node 1 not stepped: paused",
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
        self.assertEqual(got["events"], 14)
        # Clock steps are faults with no recovery; a skipped one is not.
        self.assertEqual(got["faults"], 7)
        self.assertEqual(got["recoveries"], 5)
        self.assertEqual(got["other"], 2)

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

    def test_the_command_line_tags_the_negative_control_from_the_environment(self):
        """`--chunk` as campaign_chunk.sh runs it: RKV_BREAK set means the
        negative-control chunk, which `--log` leaves out of the totals."""
        script = os.path.join(
            os.path.dirname(os.path.abspath(__file__)), "nemesis_counts.py"
        )

        def run(args, env_break=None, stdin=None):
            env = {k: v for k, v in os.environ.items() if k != "RKV_BREAK"}
            if env_break is not None:
                env["RKV_BREAK"] = env_break
            r = subprocess.run(
                [sys.executable, "-I", script, *args],
                env=env,
                input=stdin,
                capture_output=True,
                text=True,
                check=True,
            )
            return r.stdout

        with tempfile.TemporaryDirectory() as d:
            # A real chunk with two jepsen reports, one action repeated across
            # them (events count actions, not distinct names), and the
            # control's chunk.
            real = os.path.join(d, "real")
            os.makedirs(real)
            for ts, actions in (
                ("1796000000", ["kill -9 node 1", "restart node 1"]),
                (
                    "1796000600",
                    ["kill -9 node 1", "restart node 1", "isolate node 2", "heal partition"],
                ),
            ):
                with open(os.path.join(real, ts + ".json"), "w") as f:
                    json.dump({"nemesis_schedule": [{"action": a} for a in actions]}, f)
            neg = os.path.join(d, "neg")
            os.makedirs(neg)
            with open(os.path.join(neg, "1796000001.json"), "w") as f:
                json.dump({"nemesis_schedule": [{"action": "SIGSTOP node 3"}]}, f)

            plain = run(["--chunk", real, "3", "0"]).strip()
            control = run(
                ["--chunk", neg, "99", "0"], env_break="learner-read-quorum"
            ).strip()
            self.assertTrue(plain.startswith(nemesis_counts.MARKER), plain)
            rec = json.loads(plain[len(nemesis_counts.MARKER) :])
            self.assertEqual(
                (rec["job"], rec["chunk"], rec["negative_control"]), (3, 0, False)
            )
            self.assertEqual(rec["reports"], 2)
            ctl = json.loads(control[len(nemesis_counts.MARKER) :])
            self.assertEqual((ctl["job"], ctl["negative_control"]), (99, True))

            log = f"run (3)\tchunk 0\tT {plain}\nnegative-control\tc\tT {control}\n"
            got = json.loads(run(["--log", "-", "8"], stdin=log))
            self.assertEqual(got["reports"], 2)
            self.assertEqual(got["events"], 6)
            self.assertEqual((got["faults"], got["recoveries"]), (3, 3))
            self.assertEqual(got["by_action"]["kill -9 node 1"], 2)
            self.assertNotIn("SIGSTOP node 3", got["by_action"])


if __name__ == "__main__":
    unittest.main()
