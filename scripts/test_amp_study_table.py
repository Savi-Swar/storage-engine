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
