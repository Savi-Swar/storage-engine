"""Tests for perf_folded_summary.py."""

import os
import sys
import unittest

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

import perf_folded_summary as p


class Summary(unittest.TestCase):
    def test_threads_fold_their_numbers_and_frames_count_once(self):
        lines = [
            (["rkv-1", "run", "apply", "scan"], 30),
            (["rkv-2", "run", "apply", "apply", "scan"], 10),
            (["lsm-compact-0", "loop", "write_manifest"], 40),
            (["swapper", "idle"], 20),
        ]
        s = p.summarize(lines, ["apply", "write_manifest", "absent"])
        self.assertEqual(s["samples_weight"], 100)
        self.assertEqual(
            s["threads_pct"], {"rkv-N": 40.0, "lsm-compact-N": 40.0, "swapper": 20.0}
        )
        # The repeated frame in the rkv-2 stack counts once.
        self.assertEqual(
            s["frames_pct"], {"apply": 40.0, "write_manifest": 40.0, "absent": 0.0}
        )

    def test_the_thread_name_is_not_a_frame(self):
        s = p.summarize([(["apply", "x"], 1)], ["apply"])
        self.assertEqual(s["frames_pct"], {"apply": 0.0})

    def test_within_counts_frames_only_below_the_named_frame(self):
        lines = [
            (["lsm-compact-0", "loop", "write_manifest", "rename", "sys"], 30),
            (["lsm-compact-0", "loop", "write_manifest", "fsync"], 10),
            # rename outside write_manifest does not count, nor above it.
            (["rkv-1", "run", "rename"], 40),
            (["rkv-1", "rename", "write_manifest", "fsync"], 20),
        ]
        s = p.summarize(lines, ["rename", "fsync", "loop"], within="write_manifest")
        self.assertEqual(s["samples_weight"], 100)
        self.assertEqual(s["within_pct"], 60.0)
        self.assertEqual(s["frames_pct"], {"rename": 30.0, "fsync": 30.0, "loop": 0.0})


if __name__ == "__main__":
    unittest.main()
