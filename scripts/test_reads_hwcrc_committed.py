"""The read-heavy YCSB rerun against RocksDB with its hardware CRC32C, read
from its committed rows: summaries and scored.json regenerate exactly, and
the outcome and README say what they show, including the loss on C."""

import importlib.util
import json
import sys
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
RUN = ROOT / "results/2026-12-16-rocksdb-reads-hwcrc"
sys.path.insert(0, str(ROOT / "scripts"))
import h2h_reads_table as hr

spec = importlib.util.spec_from_file_location("reads_hwcrc_score", RUN / "score.py")
score = importlib.util.module_from_spec(spec)
spec.loader.exec_module(score)


def flat(path):
    return " ".join(path.read_text().split())


class Committed(unittest.TestCase):
    def setUp(self):
        self.scored = json.loads((RUN / "scored.json").read_text())
        self.outcome = flat(RUN / "outcome.md")

    def test_each_summary_regenerates_from_its_rows(self):
        for job in score.JOBS:
            d = RUN / "runner" / job
            with self.subTest(job=job):
                got = json.loads(json.dumps(hr.summarise(hr.load(d))))
                self.assertEqual(got, json.loads((d / "summary.json").read_text()))

    def test_scored_json_regenerates(self):
        self.assertEqual(json.loads(json.dumps(score.score())), self.scored)

    def test_every_job_ran_the_pushed_commit_with_hardware_crc(self):
        for job in score.JOBS:
            with self.subTest(job=job):
                d = RUN / "runner" / job
                self.assertEqual(len(list((d / "rows").glob("*.json"))), 36)
                self.assertIn("Fast CRC32 supported: Supported on x86", (d / "rocksdb/log-lines.txt").read_text())
                self.assertEqual(json.loads((d / "offload.json").read_text())["commit"], score.COMMIT)
        self.assertTrue(self.scored["all_runs_passed"])

    def test_c_loses_on_every_job_and_the_words_say_so(self):
        for j in self.scored["jobs"].values():
            self.assertEqual(j["cells"]["C"]["verdicts"]["rate"], "RocksDB faster")
            for c in "BD":
                self.assertEqual(j["cells"][c]["verdicts"]["rate"], "this engine faster")
            for c in "BCD":
                self.assertEqual(j["cells"][c]["verdicts"]["read_p99"], "this engine's read p99 higher")
        # The README cites the long-phase rerun instead (test_reads_hwcrc_long_committed).
        self.assertIn("The rerun with 40,000,000 operations per run phase", self.outcome)
        self.assertIn("| C (read only) | 0.85x to 0.90x | **RocksDB faster, on all 3 jobs** |", self.outcome)

    def test_the_audit_row_says_hardware(self):
        audit = (ROOT / "docs/rocksdb-build-audit.md").read_text().splitlines()
        row = [l for l in audit if "`2026-12-16-rocksdb-reads-hwcrc`" in l]
        self.assertEqual(len(row), 1)
        self.assertIn("| Xeon 6975P-C | hardware (x86-64-v3 + PCLMULQDQ) |", row[0])

    def test_the_prediction_verdicts(self):
        for j in self.scored["jobs"].values():
            p = j["predictions"]
            self.assertEqual((p["P1"], p["P2"], p["P3"], p["P5"], p["P7"], p["P8"]), (True,) * 6)
            self.assertEqual(p["P4"], {"B": True, "C": True, "D": False})
        self.assertTrue(self.scored["P6"])
        self.assertIn("B and C yes; **D no**, below the range", self.outcome)


if __name__ == "__main__":
    unittest.main()
