"""Tests for campaign_node_check.py: only a node down outside its kill windows flags."""

import json
import os
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, HERE)

import campaign_node_check

START = 1_000_000
END = START + 604  # report timestamp: start + wall_s


def chunk(
    root, name, samples, schedule, report=True, duration=None, params=None, started=None
):
    d = Path(root) / name
    d.mkdir()
    lines = []
    for t, nodes in samples:
        lines += [f"== {START + t} x", "df / 1G"]
        lines += [f"rss {START + t} {n} 100 90" for n in nodes]
    (d / "resources.log").write_text("\n".join(lines) + "\n")
    meta = {"chunk": 0, "wall_s": 604, "exit_code": 0}
    if duration is not None:
        meta["duration_s"] = duration
    (d / "chunk.json").write_text(json.dumps(meta))
    if report:
        r = {"nemesis_schedule": schedule, **({"params": params} if params else {})}
        if started is not None:
            r["started_epoch_ms"] = started
        (d / f"{END}.json").write_text(json.dumps(r))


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

    def test_two_misses_one_fractional_offset_explains_are_explained(self):
        # Campaign 47528535976 job13-chunk5: the misses at +29 s and +569 s
        # fit their kill windows only for a start 2.45 to 2.55 s after the
        # guess. No whole-second offset explains both.
        sched = [
            ev(27.45, "kill -9 node 3"),
            ev(30.15, "restart node 3"),
            ev(560.72, "kill -9 node 2"),
            ev(561.997, "restart node 2"),
            ev(563.925, "kill -9 node 2"),
            ev(565.55, "restart node 2"),
        ]
        rows = [(29, ("n1", "n2"))] + [(29 + 60 * i, ALL) for i in range(1, 9)]
        rows += [(569, ("n1", "n3"))]
        with tempfile.TemporaryDirectory() as d:
            chunk(d, "campaign-txn-job0-chunk0", rows, sched)
            self.assertEqual(campaign_node_check.check(d), [])
            # The control still sees both misses.
            got = campaign_node_check.check(d, ignore_kills=True)
        self.assertEqual(len(got), 1)
        self.assertEqual(len(got[0]["unexplained_missing"]), 2)

    def test_a_sample_after_the_duration_is_not_checked(self):
        # The last sample lands while jepsen stops the nodes.
        rows = [(30, ALL), (90, ALL), (605, ("n2", "n3"))]
        with tempfile.TemporaryDirectory() as d:
            chunk(d, "campaign-txn-job0-chunk0", rows, [], duration=600)
            self.assertEqual(campaign_node_check.check(d), [])
        # Without a duration it is checked, and so is a miss inside it.
        with tempfile.TemporaryDirectory() as d:
            chunk(d, "campaign-txn-job0-chunk0", rows, [])
            chunk(
                d,
                "campaign-txn-job0-chunk1",
                [(30, ALL), (560, ("n2", "n3"))],
                [],
                duration=600,
            )
            got = campaign_node_check.check(d)
        self.assertEqual(
            [f["chunk"] for f in got],
            ["campaign-txn-job0-chunk0", "campaign-txn-job0-chunk1"],
        )

    def test_a_miss_explained_only_by_a_far_offset_is_flagged(self):
        # n2 is missing at +95 s; its only kill window is 100 to 101 s, so
        # explaining it would take a start 4 s or more off the guess.
        sched = [ev(100, "kill -9 node 2"), ev(101, "restart node 2")]
        rows = [(35, ALL), (95, ("n1", "n3")), (155, ALL)]
        with tempfile.TemporaryDirectory() as d:
            chunk(d, "campaign-txn-job0-chunk0", rows, sched)
            got = campaign_node_check.check(d)
        self.assertEqual(len(got), 1)
        self.assertEqual(got[0]["unexplained_missing"], ["n2 at 95 s"])

    def test_a_reported_start_is_used_as_it_is(self):
        # jepsen stamped the report 7 s before it exited (it saved the
        # history and checked it after), so timestamp minus wall time is
        # 7 s early. n2 is missing from the sample of second 97, which is
        # 90 s into the load and inside its kill window.
        sched = [ev(89.0, "kill -9 node 2"), ev(91.0, "restart node 2")]
        rows = [(37, ALL), (97, ("n1", "n3")), (157, ALL)]
        started = (START + 7) * 1000
        with tempfile.TemporaryDirectory() as d:
            chunk(d, "campaign-txn-job0-chunk0", rows, sched, started=started)
            self.assertEqual(campaign_node_check.check(d), [])
        # Estimated, the same chunk is flagged: 7 s is outside the search.
        with tempfile.TemporaryDirectory() as d:
            chunk(d, "campaign-txn-job0-chunk0", rows, sched)
            got = campaign_node_check.check(d)
        self.assertEqual([f["start"] for f in got], ["estimated"])
        self.assertEqual(got[0]["unexplained_missing"], ["n2 at 97 s"])

    def test_a_reported_start_is_not_searched_around(self):
        # n2 is missing 2.5 s after its restart. An estimated start would
        # slide 2 s and explain it; a reported one does not move.
        sched = [ev(86.0, "kill -9 node 2"), ev(88.0, "restart node 2")]
        rows = [(30, ALL), (90, ("n1", "n3")), (150, ALL)]
        with tempfile.TemporaryDirectory() as d:
            chunk(d, "campaign-txn-job0-chunk0", rows, sched)
            self.assertEqual(campaign_node_check.check(d), [])
        with tempfile.TemporaryDirectory() as d:
            chunk(d, "campaign-txn-job0-chunk0", rows, sched, started=START * 1000)
            got = campaign_node_check.check(d)
        self.assertEqual([f["start"] for f in got], ["reported"])
        self.assertEqual(got[0]["unexplained_missing"], ["n2 at 90 s"])

    def test_a_sample_is_placed_in_the_middle_of_its_second(self):
        # Killed at 90.4 s and back at 92.0 s. The sample stamped second 89
        # was taken between 89.0 and 90.0 s; 89.5 is within the 1 s slack
        # of the kill (89.0 would not be). The one stamped 88 is not.
        sched = [ev(90.4, "kill -9 node 2"), ev(92.0, "restart node 2")]
        started = START * 1000
        with tempfile.TemporaryDirectory() as d:
            rows = [(29, ALL), (89, ("n1", "n3"))]
            chunk(d, "campaign-txn-job0-chunk0", rows, sched, started=started)
            self.assertEqual(campaign_node_check.check(d), [])
        with tempfile.TemporaryDirectory() as d:
            rows = [(28, ALL), (88, ("n1", "n3"))]
            chunk(d, "campaign-txn-job0-chunk0", rows, sched, started=started)
            self.assertEqual(len(campaign_node_check.check(d)), 1)

    def test_a_sample_before_a_reported_start_is_not_checked(self):
        # jepsen was still starting the nodes when the monitor sampled.
        started = (START + 10) * 1000
        with tempfile.TemporaryDirectory() as d:
            rows = [(8, ("n1",)), (68, ALL)]
            chunk(d, "campaign-txn-job0-chunk0", rows, [], started=started)
            self.assertEqual(campaign_node_check.check(d), [])
        # Half a second into the load, it is.
        with tempfile.TemporaryDirectory() as d:
            rows = [(10, ("n1",)), (70, ALL)]
            chunk(d, "campaign-txn-job0-chunk0", rows, [], started=started)
            got = campaign_node_check.check(d)
        self.assertEqual(
            got[0]["unexplained_missing"], ["n2 at 0 s", "n3 at 0 s"]
        )

    def test_an_estimated_start_still_checks_a_sample_before_it(self):
        # Only a reported start says where the load began. An estimate is
        # early by seconds, so a sample "before" it may be inside the load.
        rows = [(-10, ("n1", "n3")), (50, ALL)]
        with tempfile.TemporaryDirectory() as d:
            chunk(d, "campaign-txn-job0-chunk0", rows, [])
            got = campaign_node_check.check(d)
        self.assertEqual([f["start"] for f in got], ["estimated"])
        self.assertEqual(got[0]["unexplained_missing"], ["n2 at -10 s"])

    def test_one_chunk_mode_exits_1_for_a_flagged_chunk(self):
        script = os.path.join(HERE, "campaign_node_check.py")
        with tempfile.TemporaryDirectory() as d:
            chunk(d, "0", [(30, ALL), (90, ("n1", "n3"))], [], started=START * 1000)
            chunk(d, "1", [(30, ALL), (90, ALL)], [], started=START * 1000)
            flagged = subprocess.run(
                [sys.executable, "-I", script, "--chunk", os.path.join(d, "0")],
                capture_output=True,
                text=True,
                check=False,
            )
            clean = subprocess.run(
                [sys.executable, "-I", script, "--chunk", os.path.join(d, "1")],
                capture_output=True,
                text=True,
                check=False,
            )
        self.assertEqual(flagged.returncode, 1)
        self.assertIn('"unexplained_missing": ["n2 at 90 s"]', flagged.stdout)
        self.assertEqual((clean.returncode, clean.stdout), (0, ""))

    def test_the_learner_nemesis_spare_is_checked_too(self):
        learner = {"nodes": 3, "nemesis": ["learner"]}
        with tempfile.TemporaryDirectory() as d:
            # The spare, node 4, died: nothing kills it, so it is flagged.
            chunk(
                d,
                "campaign-learner-job0-chunk0",
                [(30, ALL + ("n4",)), (90, ALL)],
                [],
                params=learner,
            )
            # Present throughout: clean.
            chunk(
                d,
                "campaign-learner-job0-chunk1",
                [(30, ALL + ("n4",)), (90, ALL + ("n4",))],
                [],
                params=learner,
            )
            # Without the learner nemesis there is no node 4 to expect.
            chunk(
                d,
                "campaign-txn-job0-chunk0",
                [(30, ALL), (90, ALL)],
                [],
                params={"nodes": 3, "nemesis": ["kill"]},
            )
            got = campaign_node_check.check(d)
        self.assertEqual([f["chunk"] for f in got], ["campaign-learner-job0-chunk0"])
        self.assertEqual(got[0]["unexplained_missing"], ["n4 at 90 s"])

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
