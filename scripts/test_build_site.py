"""The results page is built from committed files and states misses.

Run: python3 -I -m unittest discover -s scripts -p 'test_*.py'
"""

import json
import tempfile
import unittest
from pathlib import Path

import build_site

ROOT = Path(__file__).resolve().parent.parent


class BuildSite(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.tmp = tempfile.TemporaryDirectory()
        out = build_site.build(Path(cls.tmp.name) / "site", "0123456789abcdef")
        cls.page = out.read_text()

    @classmethod
    def tearDownClass(cls):
        cls.tmp.cleanup()

    def test_page_names_the_commit(self):
        self.assertIn("0123456789", self.page)

    def test_every_missed_target_is_listed_under_misses(self):
        missed = self.page.count("<span class=miss>missed</span>")
        section = self.page.split("<h2>What it misses</h2>", 1)[1].split("</ul>", 1)[0]
        self.assertGreater(missed, 0)
        self.assertGreaterEqual(section.count("<li>"), missed - 1)  # 10-node and 10B share one item

    def test_columnar_ratio_comes_from_the_results(self):
        lsm = [json.loads(x) for p in ROOT.glob("results/columnar/query-lsm-stats-*.jsonl") for x in p.read_text().splitlines()]
        duck = {r["query"]: r for p in ROOT.glob("results/columnar/query-duckdb-*.jsonl") for r in map(json.loads, p.read_text().splitlines())}
        worst = max(r["median_ms"] / duck[r["query"]]["median_ms"] for r in lsm)
        self.assertIn(f"{worst:.2f}x DuckDB's time", self.page)

    def test_a_step_that_broke_the_swap_rule_has_no_time(self):
        for p in ROOT.glob("results/slot/columnar-duckdb-load-*.json"):
            if not json.loads(p.read_text())["swap_growth_ok"]:
                self.assertIn("not reported (swap grew", self.page)

    def test_ycsb_verdicts_match_report_rule(self):
        self.assertIn("RocksDB 1.28x faster", self.page)
        self.assertEqual(self.page.count("within noise</td>"), 5)


if __name__ == "__main__":
    unittest.main()
