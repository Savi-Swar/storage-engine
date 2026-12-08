"""Tests for scripts/sim_sweep.py, against a stand-in sim binary."""

import contextlib
import io
import json
import os
import stat
import sys
import tempfile
import unittest

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

import sim_sweep

# Fails seeds that are 3 mod 7, digest "d<seed>". In range mode it skips
# seed 50, cuts seed 60's line short (as if the sim died while printing), and
# prints seed 80 with no "ok" and seed 81 with "ok" as a string.
FAKE = """#!{python} -I
import json, sys
a = sys.argv[1:]
def row(s):
    return {{"seed": s, "ok": s % 7 != 3, "digest": "d%d" % s,
            "failure": None if s % 7 != 3 else "deadlock: test"}}
if "--seed" in a:
    print(json.dumps(row(int(a[a.index("--seed") + 1]))))
else:
    lo, hi = map(int, a[a.index("--seeds") + 1].split(".."))
    print("noise that is not json")
    for s in range(lo, hi):
        if s == 60:
            print('{{"seed": 60, "ok": tr')  # cut short, as by a dying process
        elif s == 80:
            print(json.dumps({{"seed": 80, "digest": "d80"}}))  # no ok at all
        elif s == 81:
            print(json.dumps({{"seed": 81, "ok": "false", "digest": "d81"}}))
        elif s != 50:
            print(json.dumps(row(s)))
"""


class FakeClock:
    def __init__(self, step):
        self.t, self.step = 0.0, step

    def __call__(self):
        self.t += self.step
        return self.t


class SimSweep(unittest.TestCase):
    def setUp(self):
        self.dir = tempfile.TemporaryDirectory()
        self.sim = os.path.join(self.dir.name, "sim")
        with open(self.sim, "w") as f:
            f.write(FAKE.format(python=sys.executable))
        os.chmod(self.sim, os.stat(self.sim).st_mode | stat.S_IXUSR)

    def tearDown(self):
        self.dir.cleanup()

    def test_runs_whole_chunks_up_to_max_seeds(self):
        rows, end, _, stopped = sim_sweep.sweep(
            [self.sim], "cluster", 10, 1e9, 2, 4, 10
        )
        self.assertEqual(end, 20)
        self.assertEqual(stopped, "max seeds")
        self.assertEqual(sorted(r["seed"] for r in rows), list(range(10, 20)))
        self.assertEqual(sorted(r["seed"] for r in rows if not r["ok"]), [10, 17])

    def test_stops_at_the_time_budget_between_chunks(self):
        # Each clock read advances 10 s from a start of 10: the checks at
        # 10, 20 and 30 s elapsed run a chunk each, the one at 40 s stops.
        rows, end, wall, stopped = sim_sweep.sweep(
            [self.sim], "cluster", 0, 35, 1, 5, 1000, clock=FakeClock(10)
        )
        self.assertEqual(stopped, "time budget")
        self.assertEqual(end, 15)
        self.assertEqual(len(rows), 15)
        self.assertGreater(wall, 35)

    def test_a_seed_with_no_outcome_line_counts_as_failed(self):
        rows = sim_sweep.run_chunk([self.sim], "cluster", 48, 52, 1)
        missing = [r for r in rows if r["seed"] == 50]
        self.assertEqual(len(missing), 1)
        self.assertFalse(missing[0]["ok"])
        self.assertEqual(missing[0]["failure"], "no outcome line from sim")

    def test_a_cut_short_outcome_line_counts_once_as_failed(self):
        rows = sim_sweep.run_chunk([self.sim], "cluster", 58, 62, 1)
        self.assertEqual(sorted(r["seed"] for r in rows), [58, 59, 60, 61])
        bad = [r for r in rows if r["seed"] == 60]
        self.assertFalse(bad[0]["ok"])
        _lines, s = sim_sweep.report("cluster", 58, 62, 1.0, "max seeds", rows, "c", {})
        self.assertEqual(s["failed_seeds"], [59, 60])

    def test_the_last_seed_of_a_chunk_with_no_line_counts_as_failed(self):
        rows = sim_sweep.run_chunk([self.sim], "cluster", 48, 51, 1)
        self.assertEqual(sorted(r["seed"] for r in rows), [48, 49, 50])
        last = next(r for r in rows if r["seed"] == 50)
        self.assertEqual(last["failure"], "no outcome line from sim")

    def test_a_row_whose_ok_is_not_true_counts_as_failed(self):
        rows = sim_sweep.run_chunk([self.sim], "cluster", 79, 83, 1)
        _lines, s = sim_sweep.report("cluster", 79, 83, 1.0, "max seeds", rows, "c", {})
        self.assertEqual(s["failed_seeds"], [80, 81])

    def test_a_digest_on_only_one_side_is_a_different_digest(self):
        rows = [
            {
                "seed": 5,
                "ok": False,
                "failure": "child exited with Some(3) and no outcome",
            },
            {"seed": 6, "ok": False, "digest": "d6", "failure": "deadlock: test"},
        ]
        lines, _s = sim_sweep.report(
            "cluster", 5, 7, 1.0, "max seeds", rows, "c", {5: "d5", 6: None}
        )
        text = "\n".join(lines)
        self.assertIn("replayed here: digest d5 (DIFFERENT digest)", text)
        self.assertIn("replayed here: digest none (DIFFERENT digest)", text)
        self.assertNotIn("replayed here: no digest", text)

    def test_a_failure_with_no_digest_says_so_rather_than_different(self):
        rows = [
            {
                "seed": 5,
                "ok": False,
                "failure": "child exited with Some(3) and no outcome",
            }
        ]
        lines, _s = sim_sweep.report(
            "cluster", 5, 6, 1.0, "max seeds", rows, "c", {5: None}
        )
        text = "\n".join(lines)
        self.assertIn(
            "FAIL seed 5 no digest (failed before completion) failure: child exited",
            text,
        )
        self.assertIn("replayed here: no digest (failed before completion)", text)
        self.assertNotIn("DIFFERENT", text)

    def test_report_names_each_failing_seed_with_digest_and_replay(self):
        rows = [
            {"seed": 3, "ok": False, "digest": "d3", "failure": "deadlock: test"},
            {"seed": 4, "ok": True, "digest": "d4"},
            {"seed": 10, "ok": False, "digest": "d10", "failure": "apply gap"},
        ]
        lines, s = sim_sweep.report(
            "engine", 3, 11, 36.0, "time budget", rows, "abc123", {3: "d3", 10: "zz"}
        )
        text = "\n".join(lines)
        self.assertIn("seeds 3..11 (time budget)", text)
        self.assertIn("runs 3, failed 2, wall 36 s, seeds/hour 300", text)
        self.assertIn("FAIL seed 3 digest d3 failure: deadlock: test", text)
        self.assertIn(
            "replay at abc123: target/release/sim --scenario engine --seed 3", text
        )
        self.assertIn("replayed here: digest d3 (same digest)", text)
        self.assertIn("replayed here: digest zz (DIFFERENT digest)", text)
        self.assertEqual(s["failed_seeds"], [3, 10])
        self.assertEqual(s["seeds_per_hour"], 300)

    def test_main_prints_the_summary_writes_jsonl_and_fails_on_a_failing_seed(self):
        out = os.path.join(self.dir.name, "out.jsonl")
        buf = io.StringIO()
        with contextlib.redirect_stdout(buf):
            rc = sim_sweep.main(
                [
                    "--sim",
                    self.sim,
                    "--start",
                    "0",
                    "--budget-secs",
                    "1e9",
                    "--max-seeds",
                    "8",
                    "--jobs",
                    "2",
                    "--out",
                    out,
                    "--commit",
                    "c0ffee",
                ]
            )
        self.assertEqual(rc, 1)
        text = buf.getvalue()
        self.assertIn("FAIL seed 3 digest d3", text)
        self.assertIn("replayed here: digest d3 (same digest)", text)
        last = json.loads(text.strip().splitlines()[-1].removeprefix("SWEEP "))
        self.assertEqual((last["runs"], last["failed"], last["end"]), (8, 1, 8))
        with open(out) as f:
            self.assertEqual([json.loads(x)["seed"] for x in f], list(range(8)))

    def test_main_replays_the_first_three_failures_only(self):
        buf = io.StringIO()
        with contextlib.redirect_stdout(buf):
            rc = sim_sweep.main(
                [
                    "--sim",
                    self.sim,
                    "--start",
                    "0",
                    "--budget-secs",
                    "1e9",
                    "--max-seeds",
                    "25",
                ]
            )
        self.assertEqual(rc, 1)
        text = buf.getvalue()
        # Seeds 3, 10, 17 and 24 fail; the first three are replayed.
        self.assertIn("FAIL seed 24 digest d24", text)
        self.assertEqual(text.count("replayed here: digest"), 3)
        self.assertIn("replayed here: digest d17 (same digest)", text)

    def test_main_fails_a_sweep_that_ran_no_seeds(self):
        buf = io.StringIO()
        with contextlib.redirect_stdout(buf):
            rc = sim_sweep.main(
                ["--sim", self.sim, "--start", "0", "--budget-secs", "0"]
            )
        self.assertEqual(rc, 1)
        self.assertIn(
            "FAIL: the sweep ran no seeds in 0..0 (max seeds 1000000, budget 0 s)",
            buf.getvalue(),
        )

    def test_main_passes_when_no_seed_fails(self):
        with contextlib.redirect_stdout(io.StringIO()):
            rc = sim_sweep.main(
                [
                    "--sim",
                    self.sim,
                    "--start",
                    "4",
                    "--budget-secs",
                    "1e9",
                    "--max-seeds",
                    "6",
                ]
            )
        self.assertEqual(rc, 0)


if __name__ == "__main__":
    unittest.main()
