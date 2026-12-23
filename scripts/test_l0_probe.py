"""The L0 probe's README table, recomputed from its raw lines."""

import re
import unittest
from collections import Counter
from pathlib import Path

DIR = Path(__file__).resolve().parent.parent / "results" / "l0-probe" / "2026-12-23"


def rows():
    out = []
    for line in (DIR / "probe-lines.txt").read_text().splitlines():
        out.append({k: v for k, v in re.findall(r"(\w+)=(\S+)", line)})
    return out


class L0Probe(unittest.TestCase):
    def setUp(self):
        self.rows = rows()
        text = " ".join((DIR / "README.md").read_text().split())
        # Table cells compared without a formatter's padding.
        self.readme = re.sub(r" *\| *", " | ", text)

    def table_row(self, records):
        rs = [r for r in self.rows if r["records"] == records]
        off = Counter(int(r["off_l0"]) for r in rs)
        mode, n_mode = off.most_common(1)[0]
        return rs, off, mode, n_mode

    def test_counts(self):
        self.assertEqual(len(self.rows), 300)
        rs, off, mode, n_mode = self.table_row("40000")
        self.assertEqual(len(rs), 150)
        self.assertIn(f"| 40,000 | 150 | {min(off)} to {max(off)} ({mode} in {n_mode}) | ", self.readme)
        rs2, off2, _, _ = self.table_row("100000")
        self.assertEqual(len(rs2), 150)
        self.assertIn(f"| 100,000 | 150 | {min(off2)} to {max(off2)} | ", self.readme)
        for records, r in (("40,000", rs), ("100,000", rs2)):
            same = sum(x["off_l0"] == x["off_flush_jobs"] for x in r)
            stops = sum(x["memtable_stops"] != "0" for x in r)
            on_ok = sum(int(x["on_l0"]) < 4 and int(x["on_deeper"]) >= 1 for x in r)
            self.assertTrue(all(x["off_deeper"] == "0" for x in r))
            self.assertIn(f"| {same} | {stops} | 0 in all | {on_ok} |", self.readme)
        self.assertEqual({r["rc"] for r in rs}, {"0"})
        self.assertEqual({r["rc"] for r in rs2}, {"101"})

    def test_stops_are_the_fewest_files(self):
        rs = [r for r in self.rows if r["records"] == "40000"]
        stopped = [int(r["off_l0"]) for r in rs if r["memtable_stops"] != "0"]
        fewest = min(int(r["off_l0"]) for r in rs)
        self.assertEqual(stopped, [fewest] * len(stopped))
        self.assertEqual(sum(int(r["off_l0"]) == fewest for r in rs), len(stopped))
        self.assertIn(f"The {len(stopped)} runs with stops at 40,000 are the {len(stopped)} with {fewest} files", self.readme)


if __name__ == "__main__":
    unittest.main()
