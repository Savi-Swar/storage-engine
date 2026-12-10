"""Tests for the compaction-study table."""

import json
import os
import sys
import tempfile
import unittest

HERE = os.path.dirname(os.path.abspath(__file__))
ROOT = os.path.dirname(HERE)
sys.path.insert(0, HERE)

import amp_study_table


def row(workload, engine, write, space, threads=None, pick=None):
    return {
        "workload": workload,
        "engine": engine,
        "compaction_threads": threads,
        "compaction_pick": pick,
        "run": {"write_amplification": write, "space_amplification": space, "ops_per_sec": 1000.0},
    }


class Table(unittest.TestCase):
    def write(self, rows):
        f = tempfile.NamedTemporaryFile("w", suffix=".jsonl", delete=False)
        self.addCleanup(os.unlink, f.name)
        f.write("".join(json.dumps(r) + "\n" for r in rows))
        f.close()
        return f.name

    def test_medians_ranges_and_ratios(self):
        path = self.write(
            [
                row("f", "lsm", 5.0, 1.5, 1, "rr"),
                row("f", "rocksdb", 4.0, 1.0),
                row("f", "lsm", 3.0, 1.1, 1, "rr"),
                row("f", "lsm", 9.0, 1.3, 1, "rr"),
                row("f", "rocksdb", 2.0, 1.0),
                row("f", "lsm", 6.0, 2.0, 4, "min"),
            ]
        )
        s = amp_study_table.summarize([path])
        self.assertEqual(list(s["f"]), ["lsm, 1 thread(s), round-robin", "rocksdb", "lsm, 4 thread(s), min-overlap"])
        text = amp_study_table.table(s)
        # Median 5.0 over RocksDB's median 3.0; the range is the min and max.
        self.assertIn("| lsm, 1 thread(s), round-robin | 3 | 5.00 (1.67x), 3.00 to 9.00 | 1.30 (1.30x), 1.10 to 1.50 | 1k |", text)
        self.assertIn("| rocksdb | 2 | 3.00, 2.00 to 4.00 | 1.00, 1.00 to 1.00 | 1k |", text)
        self.assertIn("| lsm, 4 thread(s), min-overlap | 1 | 6.00 (2.00x), 6.00 to 6.00 | 2.00 (2.00x), 2.00 to 2.00 | 1k |", text)

    def test_load_rows_use_the_load_phase(self):
        r = row("load", "rocksdb", 0, 0)
        del r["run"]
        r["load"] = {"write_amplification": 3.25, "space_amplification_after_settle": 1.02, "ops_per_sec": 2000.0}
        text = amp_study_table.table(amp_study_table.summarize([self.write([r])]))
        self.assertIn("| rocksdb | 1 | 3.25, 3.25 to 3.25 | 1.02, 1.02 to 1.02 | 2k |", text)

    def test_statistics_levels_ratio_to_rocksdb_off_on_the_os_count(self):
        def r(engine, own, proc, stats=None, threads=None, pick=None):
            x = row("a", engine, own, 1.2, threads, pick)
            x["run"]["process_write_amplification"] = proc
            if engine == "rocksdb":
                x["rocksdb_stats"] = stats
            return x

        rs = [
            r("lsm", 3.0, 3.3, threads=1, pick="rr"),
            r("rocksdb", None, 3.0, "off"),
            r("rocksdb", 2.9, 3.15, "on"),
        ]
        path = self.write(rs)
        self.assertTrue(amp_study_table.os_count([path]))
        s = amp_study_table.summarize([path])
        self.assertEqual(list(s["a"]), ["lsm, 1 thread(s), round-robin", "rocksdb, statistics off", "rocksdb, statistics on"])
        text = amp_study_table.table(s, by_os=True)
        self.assertIn("the operating system's per-process count", text)
        self.assertIn("| lsm, 1 thread(s), round-robin | 1 | 3.30 (1.10x), ", text)
        self.assertIn("| rocksdb, statistics off | 1 | 3.00, ", text)
        self.assertIn("| rocksdb, statistics on | 1 | 3.15 (1.05x), ", text)

    def test_a_row_without_the_os_count_keeps_every_engine_on_its_own_count(self):
        a = row("a", "lsm", 3.0, 1.2, 1, "rr")
        a["run"]["process_write_amplification"] = 3.3
        b = row("a", "rocksdb", 2.5, 1.0)
        path = self.write([a, b])
        self.assertFalse(amp_study_table.os_count([path]))
        text = amp_study_table.table(amp_study_table.summarize([path]))
        self.assertNotIn("per-process", text)
        self.assertIn("| lsm, 1 thread(s), round-robin | 1 | 3.00 (1.20x), ", text)

    def test_after_settle_reads_the_settled_figures_and_their_os_count(self):
        def settled(wl, engine, end, after, threads=None, pick=None):
            r = row(wl, engine, end[0], end[1], threads, pick)
            r["run"]["process_write_amplification"] = end[0]
            r["run"]["after_settle"] = {
                "write_amplification": after[0] + 1,
                "process_write_amplification": after[0],
                "space_amplification": after[1],
            }
            return r

        path = self.write(
            [
                settled("a", "lsm", (4.0, 2.0), (4.4, 1.2), 4, "rr"),
                settled("a", "rocksdb", (3.0, 1.0), (3.3, 1.1)),
            ]
        )
        end = amp_study_table.summarize([path])
        after = amp_study_table.summarize([path], "after_settle")
        self.assertEqual(end["a"]["lsm, 4 thread(s), round-robin"]["space"], [2.0])
        self.assertEqual(after["a"]["lsm, 4 thread(s), round-robin"]["space"], [1.2])
        # The OS count, not the engine's own, when every row has it.
        self.assertEqual(after["a"]["rocksdb"]["write"], [3.3])
        self.assertTrue(amp_study_table.os_count([path], "after_settle"))
        self.assertEqual(after["a"]["rocksdb"]["ops"], [1000.0])

    def test_committed_dec_4_study(self):
        s = amp_study_table.summarize([os.path.join(ROOT, "results", "compaction", "ycsb.jsonl")])
        a = s["a"]
        self.assertEqual({len(c["write"]) for c in a.values()}, {3})
        # The README's figures for the default configuration and RocksDB.
        self.assertIn("4.16 (1.23x)", amp_study_table.cell(a["lsm, 1 thread(s), round-robin"]["write"], 3.37))
        text = amp_study_table.table(s)
        self.assertIn("### Workload A", text)
        self.assertIn("| rocksdb | 3 | 3.37, ", text)


if __name__ == "__main__":
    unittest.main()
