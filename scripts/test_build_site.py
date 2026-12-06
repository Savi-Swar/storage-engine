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

    def test_the_first_campaigns_anomaly_stays_on_the_page(self):
        page = build_site.build(Path(tempfile.mkdtemp()) / "site", "0" * 16).read_text()
        first = json.loads((ROOT / "results/evidence/campaigns/txn/summary.json").read_text())
        if build_site.nbad(first):
            self.assertIn(f"the first campaign (run {first['run_id']}) found a stale read", page)
            self.assertIn("these hours do not count toward the target", page)
        self.assertNotIn("with 0 anomalies", page)

    def test_the_50_hour_campaign_row_comes_from_its_summary(self):
        page = build_site.build(Path(tempfile.mkdtemp()) / "site", "0" * 16).read_text()
        full = json.loads((ROOT / "results/evidence/campaigns/txn-50h/summary.json").read_text())
        self.assertIn(f"{full['load_hours']:.0f} h in {full['chunks']} chunks", page)
        n = build_site.load("results/evidence/campaigns/txn-50h/nemesis.json")
        self.assertIn(
            f"{n['faults']:,} faults ({full['nemesis_events']:,} nemesis events with recoveries), "
            f"{build_site.nbad(full)} bad chunks",
            page,
        )
        self.assertEqual(n["run_id"], full["run_id"])

    def test_an_unexplained_failure_is_listed_under_misses(self):
        page = build_site.build(Path(tempfile.mkdtemp()) / "site", "0" * 16).read_text()
        crash = json.loads((ROOT / "results/evidence/repro/snapshot-crash-stale-read.json").read_text())
        misses = page.split("<h2>What it misses</h2>", 1)[1].split("</ul>", 1)[0]
        self.assertIn(f"CI run {crash['failing_run']}", misses)

    def test_dst_and_sweep_numbers_come_from_results(self):
        page = build_site.build(Path(tempfile.mkdtemp()) / "site", "0" * 16).read_text()
        d = json.loads(sorted(ROOT.glob("results/sim/*/summary.json"))[-1].read_text())
        e = d["engine_nc"]
        self.assertIn(f"deadlocks on {e['failed']} of {e['seeds']} seeds, first at seed {e['first_failing_seed']}", page)
        sweeps = [json.loads(p.read_text()) for p in ROOT.glob("results/sim/sweeps/*.json")]
        if sweeps:
            total = sum(s["runs"] for s in sweeps)
            self.assertIn(f"{len(sweeps)} run{'s' if len(sweeps) != 1 else ''}, {total:,} seeds", page)
