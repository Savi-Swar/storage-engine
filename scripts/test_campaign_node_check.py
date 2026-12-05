"""Tests for campaign_node_check.py: only a node down outside its kill windows flags."""

import json
import os
import sys
import tempfile
import unittest
from pathlib import Path

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, HERE)

import campaign_node_check

START = 1_000_000
END = START + 604  # report timestamp: start + wall_s


def chunk(root, name, samples, schedule, report=True):
    d = Path(root) / name
    d.mkdir()
    lines = []
    for t, nodes in samples:
        lines += [f"== {START + t} x", "df / 1G"]
        lines += [f"rss {START + t} {n} 100 90" for n in nodes]
    (d / "resources.log").write_text("\n".join(lines) + "\n")
    (d / "chunk.json").write_text(
        json.dumps({"chunk": 0, "wall_s": 604, "exit_code": 0})
    )
    if report:
        (d / f"{END}.json").write_text(json.dumps({"nemesis_schedule": schedule}))


def ev(t, action):
    return {"at_ms": int(t * 1000), "action": action}


ALL = ("n1", "n2", "n3")


class NodeCheckTest(unittest.TestCase):
    def test_a_miss_inside_a_kill_window_is_explained(self):
        sched = [ev(88.5, "kill -9 node 2"), ev(90.4, "restart node 2")]
        with tempfile.TemporaryDirectory() as d:
            chunk(
                d,
                "campaign-txn-job0-chunk0",
                [(30, ALL), (90, ("n1", "n3")), (150, ALL)],
                sched,
            )
            self.assertEqual(campaign_node_check.check(d), [])

    def test_ignore_kills_flags_a_miss_the_kill_window_explains(self):
        sched = [ev(88.5, "kill -9 node 2"), ev(90.4, "restart node 2")]
        with tempfile.TemporaryDirectory() as d:
            chunk(
                d,
                "campaign-txn-job0-chunk0",
                [(30, ALL), (90, ("n1", "n3")), (150, ALL)],
                sched,
            )
            got = campaign_node_check.check(d, ignore_kills=True)
        self.assertEqual(len(got), 1)
        self.assertEqual(got[0]["unexplained_missing"], ["n2 at 90 s"])

    def test_a_node_that_never_started_or_died_is_flagged(self):
        with tempfile.TemporaryDirectory() as d:
            # Never started: missing everywhere, never killed.
            chunk(
                d,
                "campaign-txn-job0-chunk1",
                [(30, ("n2", "n3")), (90, ("n2", "n3"))],
                [],
            )
            # Died after a restart and stayed down past its window.
            sched = [ev(40, "kill -9 node 3"), ev(42, "restart node 3")]
            chunk(d, "campaign-txn-job1-chunk0", [(30, ALL), (90, ("n1", "n2"))], sched)
            # No report: cannot be checked.
            chunk(d, "campaign-txn-job1-chunk1", [(30, ALL)], [], report=False)
            got = campaign_node_check.check(d)
        self.assertEqual(
            [f["chunk"] for f in got],
            [
                "campaign-txn-job0-chunk1",
                "campaign-txn-job1-chunk0",
                "campaign-txn-job1-chunk1",
            ],
        )
        self.assertEqual(got[0]["unexplained_missing"], ["n1 at 30 s", "n1 at 90 s"])
        self.assertEqual(got[1]["unexplained_missing"], ["n3 at 90 s"])

    def test_kill_windows_pair_kills_with_restarts(self):
        sched = [
            ev(1, "kill -9 node 1"),
            ev(2, "restart node 1"),
            ev(5, "kill -9 node 1"),
        ]
        w = campaign_node_check.kill_windows(sched, 2)
        self.assertEqual(w, {"n1": [(1.0, 2.0), (5.0, float("inf"))], "n2": []})


if __name__ == "__main__":
    unittest.main()
