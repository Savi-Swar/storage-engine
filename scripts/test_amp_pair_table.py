"""Tests for scripts/amp_pair_table.py, on the committed paired study."""

import os
import sys
import unittest
from pathlib import Path

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

import amp_pair_table as t

ROOT = (
    Path(__file__).resolve().parent.parent
    / "results"
    / "compaction"
    / "2026-12-08-linux"
)


class Table(unittest.TestCase):
    def test_ranges_apart_only_when_they_do_not_touch(self):
        a = {"min": 1.0, "max": 2.0}
        self.assertTrue(t.apart(a, {"min": 2.1, "max": 3.0}))
        self.assertTrue(t.apart({"min": 2.1, "max": 3.0}, a))
        self.assertFalse(t.apart(a, {"min": 2.0, "max": 3.0}))
        self.assertFalse(t.apart(a, {"min": 1.5, "max": 1.6}))

    def test_rocksdb_without_statistics_is_left_out(self):
        import json
        import tempfile

        src = (ROOT / "paired-1" / "ycsb.jsonl").read_text().splitlines()
        lsm = next(json.loads(x) for x in src if json.loads(x)["engine"] == "lsm")
        rdb = next(json.loads(x) for x in src if json.loads(x)["engine"] == "rocksdb")
        off = dict(rdb, rocksdb_stats="off", engine_stats={"levelstats": "x"})
        on = dict(rdb, rocksdb_stats="on")
        with tempfile.TemporaryDirectory() as d:
            Path(d, "base").mkdir()
            for p in (Path(d, "ycsb.jsonl"), Path(d, "base", "ycsb.jsonl")):
                p.write_text("".join(json.dumps(r) + "\n" for r in (lsm, off, on)))
            s = t.summarize(d)
        self.assertEqual(
            sorted(c for _, c in s),
            sorted([t.config(lsm), "rocksdb, statistics on"]),
        )

    def test_the_paired_study_has_both_builds_for_every_configuration(self):
        s = t.summarize(ROOT / "paired-1")
        self.assertEqual(len(s), 10)  # 2 workloads x (4 of ours + RocksDB)
        for key, builds in s.items():
            self.assertEqual(set(builds), {"base", "head"}, key)
            for build in builds.values():
                self.assertEqual(build["write_amp"]["n"], 3, key)

    def test_the_flush_change_shows_in_the_heads_flush_bytes_only(self):
        s = t.summarize(ROOT / "paired-1")
        for (workload, cfg), builds in s.items():
            base, head = builds["base"]["flush"], builds["head"]["flush"]
            if cfg == "rocksdb":
                self.assertEqual(base, head)
                continue
            # The base wrote nearly all the client's bytes at flush; the
            # head leaves out versions no reader can see.
            self.assertGreater(base["min"], 0.93, (workload, cfg))
            self.assertLess(head["max"], 0.86, (workload, cfg))
            self.assertGreater(head["min"], 0.75, (workload, cfg))

    def test_the_second_paired_run_flushed_every_memtable_in_both_builds(self):
        # No stalls on this runner: 26 flushes in every run, so the base's
        # flush is all of the client's bytes and the head's 0.81 of them.
        s = t.summarize(ROOT / "paired-2")
        self.assertEqual(len(s), 10)
        for (workload, cfg), builds in s.items():
            if cfg == "rocksdb":
                continue
            base, head = builds["base"]["flush"], builds["head"]["flush"]
            self.assertAlmostEqual(base["median"], 1.00, places=2, msg=(workload, cfg))
            self.assertAlmostEqual(head["median"], 0.81, places=2, msg=(workload, cfg))
            # Write amplification fell in every configuration.
            self.assertLess(
                builds["head"]["write_amp"]["median"],
                builds["base"]["write_amp"]["median"],
                (workload, cfg),
            )

    def test_the_long_run_flushes_half_and_meets_the_write_target(self):
        # 10,000,000 operations: 103 flushes a run, and about half the
        # versions in a memtable have a newer one in the same memtable.
        s = t.summarize(ROOT / "paired-3")
        self.assertEqual(len(s), 10)
        for (workload, cfg), builds in s.items():
            rocks = s[(workload, "rocksdb")]["head"]
            if cfg == "rocksdb":
                self.assertAlmostEqual(rocks["flush"]["median"], 0.51, places=2)
                continue
            base, head = builds["base"], builds["head"]
            self.assertAlmostEqual(base["flush"]["median"], 1.01, places=2)
            self.assertAlmostEqual(head["flush"]["median"], 0.52, places=2)
            # Write amplification fell, with the two builds' ranges apart,
            # and every run of the head is inside 20% of RocksDB's median.
            self.assertLess(head["write_amp"]["max"], base["write_amp"]["min"])
            self.assertLess(
                head["write_amp"]["max"],
                1.2 * rocks["write_amp"]["median"],
                (workload, cfg),
            )
            # Compaction's written bytes did not move beyond the ranges.
            self.assertFalse(t.apart(base["compaction"], head["compaction"]))

    def test_the_long_runs_space_target_misses_on_f_with_the_defaults_only(self):
        s = t.summarize(ROOT / "paired-3")
        outside = [
            (workload, cfg)
            for (workload, cfg), builds in s.items()
            if cfg != "rocksdb"
            and builds["head"]["space_amp"]["median"]
            > 1.2 * s[(workload, "rocksdb")]["head"]["space_amp"]["median"]
        ]
        self.assertEqual(outside, [("f", "1 thread, rr")])

    def test_the_same_binary_run_is_a_noise_floor_not_a_change(self):
        # Both arms ran the base's binary (the head build was not rebuilt).
        s = t.summarize(ROOT / "same-binary")
        for (workload, cfg), builds in s.items():
            if cfg != "rocksdb":
                self.assertAlmostEqual(
                    builds["base"]["flush"]["median"],
                    builds["head"]["flush"]["median"],
                    places=2,
                    msg=(workload, cfg),
                )

    def test_a_row_is_starred_only_where_the_ranges_are_apart(self):
        s = t.summarize(ROOT / "paired-1")
        lines = {
            (c[1].strip(), c[2].strip()): c
            for c in (
                line.split("|")
                for line in t.table(s).splitlines()
                if line.startswith("| ")
            )
        }
        row = lines[("A", "1 thread, min")]
        # write amp: 3.26 to 3.26 against 3.12 to 3.12.
        self.assertIn("\\*", row[4])
        row = lines[("A", "4 threads, rr")]
        self.assertNotIn("\\*", row[4])
        self.assertNotIn("\\*", row[6])


if __name__ == "__main__":
    unittest.main()
