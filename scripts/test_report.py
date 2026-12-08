"""The verdict column of scripts/report.py: "within noise" iff the two
engines' throughput ranges overlap.

Run: python3 -I -m unittest discover -s scripts -p 'test_*.py'
"""

import subprocess
import sys
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent


def verdicts(jsonl):
    out = subprocess.run(
        [sys.executable, "-I", str(ROOT / "scripts/report.py"), str(jsonl)],
        capture_output=True, text=True, check=True,
    ).stdout
    rows = {}
    for line in out.splitlines():
        cells = [c.strip() for c in line.split("|")]
        if len(cells) > 3 and cells[2] == "lsm" and cells[1][:2] in ("A ", "B ", "C ", "D ", "E ", "F "):
            rows[cells[1][0]] = cells[-2]
    return rows


class Verdicts(unittest.TestCase):
    def test_dec3_pass(self):
        v = verdicts(ROOT / "results/2026-12-03/ycsb.jsonl")
        # C: lsm 1314k-1700k, RocksDB 2157k-2186k. Disjoint, so a real gap.
        self.assertEqual(v["C"], "RocksDB 1.28x faster")
        # D: lsm 1979k-2086k, RocksDB 1712k-2185k. Overlap, so not a win.
        self.assertTrue(v["D"].startswith("within noise"), v["D"])
        for w in "ABEF":
            self.assertTrue(v[w].startswith("within noise"), (w, v[w]))


if __name__ == "__main__":
    unittest.main()
