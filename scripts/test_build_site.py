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


class Details(unittest.TestCase):
    def test_a_chunk_both_anomalous_and_failed_counts_once(self):
        c = {
            "anomalous_chunks": ["arts/campaign-txn-job0/1/1796404492.json"],
            "failed_chunks": [{"artifact": "campaign-txn-job0", "chunk": 1}],
        }
        self.assertEqual(build_site.nbad(c), 1)
        c["failed_chunks"].append({"artifact": "campaign-txn-job3", "chunk": 0})
        self.assertEqual(build_site.nbad(c), 2)

    def test_foreign_processes_come_from_either_record_format(self):
        old = {"foreign": "10850 3.7% 1367MB /Applications/Claude.app/Contents/MacOS/Claude; "}
        self.assertEqual(
            build_site.foreign_procs(old),
            [("/Applications/Claude.app/Contents/MacOS/Claude", "3.7%", "1367MB")],
        )
        top10 = {
            "top10": " %CPU    RSS COMM\n"
            " 96.0  20000 /usr/bin/python3\n"
            "  4.2 2097152 /Applications/Big.app/Big\n"
            "  1.0 400000 /usr/libexec/small\n"
        }
        self.assertEqual(
            build_site.foreign_procs(top10),
            [("/usr/bin/python3", "96.0%", "19MB"), ("/Applications/Big.app/Big", "4.2%", "2048MB")],
        )
        self.assertEqual(build_site.foreign_procs({"top10": " %CPU    RSS COMM\n"}), [])

    def test_slot_record_matches_the_step_exactly(self):
        # "columnar-duckdb" must not pick up "columnar-duckdb-load".
        rec = build_site.slot_record("columnar-duckdb")
        if rec is not None:
            self.assertEqual(rec["step"], "columnar-duckdb")

    def test_an_open_anomaly_is_stated_not_claimed_away(self):
        page = build_site.build(Path(tempfile.mkdtemp()) / "site", "0" * 16).read_text()
        if (ROOT / "results/evidence/campaigns/txn/summary.json").exists():
            self.assertIn("open anomaly", page)
            self.assertNotIn("with 0 anomalies", page)
