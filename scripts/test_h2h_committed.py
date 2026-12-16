"""The Dec 16 head-to-head against RocksDB, read from its committed rows:
each job's summary and scored.json must regenerate exactly, and the
outcome's and README's words must match the verdicts."""

import importlib.util
import json
import sys
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
RUN = ROOT / "results/fillbench/2026-12-16-rocksdb-h2h"
sys.path.insert(0, str(ROOT / "scripts"))
import h2h_table as h

spec = importlib.util.spec_from_file_location("h2h_score", RUN / "score.py")
score = importlib.util.module_from_spec(spec)
spec.loader.exec_module(score)

FILLS = ("S1", "R1", "S2", "R2")


class Committed(unittest.TestCase):
    def setUp(self):
        self.scored = json.loads((RUN / "scored.json").read_text())

    def test_each_summary_regenerates_from_its_rows(self):
        for job in score.JOBS:
            d = RUN / "runner" / job
            with self.subTest(job=job):
                got = json.loads(json.dumps(h.summarise(h.load(d))))
                self.assertEqual(got, json.loads((d / "summary.json").read_text()))

    def test_scored_json_regenerates(self):
        got = json.loads(json.dumps(score.score(), sort_keys=True))
        self.assertEqual(got, self.scored)

    def test_every_job_and_run_succeeded_at_the_prediction_commit(self):
        for job, j in self.scored["jobs"].items():
            with self.subTest(job=job):
                self.assertEqual(j["job_rc"], 0)
                self.assertEqual(j["failed_runs"], [])
                self.assertEqual(j["cpu"], score.JOBS[job])
                for p in (RUN / "runner" / job / "rows").glob("*.json"):
                    row = json.loads(p.read_text())
                    self.assertEqual(
                        row["commit"], "e302fc43923b2695a2ecbd8a0b4c43dcd849b55d"
                    )

    def test_the_fill_verdicts_the_text_states(self):
        v = [
            (j["cpu"], c, cell["verdict"])
            for j in self.scored["jobs"].values()
            for c, cell in j["cells"].items()
            if c in FILLS
        ]
        faster = [x for x in v if x[2] == "this engine faster"]
        self.assertEqual((len(faster), len(v)), (10, 12))
        rest = sorted(x for x in v if x not in faster)
        self.assertEqual(
            rest,
            [
                ("Intel(R) Xeon(R) 6975P-C", "R2", "no difference beyond the noise"),
                ("Intel(R) Xeon(R) 6975P-C", "S2", "no difference beyond the noise"),
            ],
        )
        self.assertFalse([x for x in v if x[2] == "RocksDB faster"])
        out = (RUN / "outcome.md").read_text()
        self.assertIn("10 of the 12 fill results", " ".join(out.split()))

    def test_ycsb_verdicts_the_text_states(self):
        v = {
            (j["cpu"], c): cell["verdict"]
            for j in self.scored["jobs"].values()
            for c, cell in j["cells"].items()
            if c in ("A", "B")
        }
        not_faster = sorted(k for k, x in v.items() if x != "this engine faster")
        self.assertEqual(not_faster, [("Intel(R) Xeon(R) 6975P-C", "B")])


if __name__ == "__main__":
    unittest.main()
