"""The read rerun with 40,000,000-operation run phases, read from its
committed rows: summaries and scored.json regenerate, the scorer refuses
job folders that are not what it says, and the README and outcome say what
the rows show, including C's loss beside the write win."""

import importlib.util
import json
import shutil
import sys
import tempfile
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
RUN = ROOT / "results/2026-12-16-rocksdb-reads-hwcrc-long"
sys.path.insert(0, str(ROOT / "scripts"))
import h2h_reads_table as hr

spec = importlib.util.spec_from_file_location("reads_long_score", RUN / "score.py")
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
                self.assertEqual(json.loads(json.dumps(hr.summarise(hr.load(d)))), json.loads((d / "summary.json").read_text()))

    def test_scored_json_regenerates(self):
        self.assertEqual(json.loads(json.dumps(score.score())), self.scored)

    def test_every_job_ran_the_pushed_commit_with_hardware_crc(self):
        for job, (cell, _) in score.JOBS.items():
            with self.subTest(job=job):
                d = RUN / "runner" / job
                self.assertEqual(len(list((d / "rows").glob(f"*-{cell}.json"))), 12)
                self.assertEqual(json.loads((d / "offload.json").read_text())["commit"], score.COMMIT)
                self.assertTrue(self.scored["jobs"][job]["predictions"]["L8"])
        self.assertTrue(self.scored["all_runs_passed"])

    def test_verdicts_and_the_words(self):
        v = {j: (x["cell"], x["verdicts"]["rate"], x["verdicts"]["read_p99"]) for j, x in self.scored["jobs"].items()}
        self.assertEqual(sorted(v.values()), [
            ("B", "this engine faster", "this engine's read p99 higher"),
            ("B", "this engine faster", "this engine's read p99 higher"),
            ("C", "RocksDB faster", "this engine's read p99 higher"),
            ("C", "RocksDB faster", "this engine's read p99 higher"),
            ("D", "this engine faster", "no difference beyond the noise"),
            ("D", "this engine faster", "no difference beyond the noise"),
        ])
        row = [l for l in (ROOT / "README.md").read_text().splitlines() if l.startswith("| Write throughput against RocksDB")][0]
        # The read loss sits on the same line as the write win.
        self.assertIn("this engine writes 100 B records at 2.28x to 2.48x RocksDB's rate", row)
        self.assertIn("but lost read-only YCSB C at 0.87x on both its Xeon 6975P-C runners, RocksDB faster beyond the noise on both", row)
        self.assertIn("Its read p99 depends on the CPU", row)
        self.assertIn("C's loss holds at 30-second phases.", self.outcome)

    def test_the_prediction_verdicts(self):
        p = {j: x["predictions"] for j, x in self.scored["jobs"].items()}
        for j, x in p.items():
            self.assertEqual((x["L1_L2_L3"], x["L5"], x["L7"], x["L8"]), (True,) * 4, j)
        cell = {j: x["cell"] for j, x in self.scored["jobs"].items()}
        self.assertEqual({j for j in p if not p[j]["L4"]}, {j for j in cell if cell[j] in "BD"})
        self.assertEqual({j for j in p if not p[j]["L6"]}, {j for j in cell if cell[j] == "C"})
        self.assertEqual(sum(x["run_secs"]["under_30"] for x in self.scored["jobs"].values()), 6)
        self.assertIn("6 of 72 runs under 30 s, all RocksDB on C", self.outcome)


class Words(unittest.TestCase):
    def test_d_verdict_differs_and_the_readme_says_so(self):
        short = json.loads((ROOT / "results/2026-12-16-rocksdb-reads-hwcrc/scored.json").read_text())
        old = {j["cells"]["D"]["verdicts"]["read_p99"] for j in short["jobs"].values()}
        new = {x["verdicts"]["read_p99"] for x in json.loads((RUN / "scored.json").read_text())["jobs"].values() if x["cell"] == "D"}
        self.assertEqual((old, new), ({"this engine's read p99 higher"}, {"no difference beyond the noise"}))
        self.assertIn("a different verdict from the earlier Dec 16 run, whose run phases lasted 0.77 to 1.25 s", (ROOT / "README.md").read_text())
        self.assertIn("**One verdict differs from the short run's: D's read p99.**", flat(RUN / "outcome.md"))

    def test_in_short_gives_each_models_read_tail(self):
        jobs = json.loads((RUN / "scored.json").read_text())["jobs"]
        b8573 = [r for x in jobs.values() if x["cell"] == "B" and "8573C" in x["cpu"] for r in (o["read_p99"] for o in x["orders"].values())]
        self.assertEqual(len(b8573), 2)
        self.assertIn(f"{min(b8573):.2f}x to {max(b8573):.2f}x RocksDB's on B on the Xeon Platinum 8573C (still higher beyond the noise)", flat(RUN / "outcome.md"))
        short = json.loads((ROOT / "results/2026-12-16-rocksdb-reads-hwcrc/scored.json").read_text())
        d = [o["read_p99"] for j in short["jobs"].values() for o in j["cells"]["D"]["orders"].values()]
        self.assertIn(f"higher, {min(d):.2f}x to {max(d):.2f}x RocksDB's, on all three of its jobs", flat(RUN / "outcome.md"))

    def test_the_fastest_rocksdb_c_runs(self):
        def fastest(run):
            return max(json.loads(p.read_text())["run"]["ops_per_sec"] for p in (ROOT / run).glob("runner/*/rows/*C.json")
                       if json.loads(p.read_text())["engine"] == "rocksdb")
        a = fastest("results/2026-12-16-rocksdb-reads-hwcrc-long")
        b = fastest("results/2026-12-16-rocksdb-reads-hwcrc")
        self.assertIn(f"its fastest C run was {a:,.0f} ops/s here, against {b:,.0f} in the short run", flat(RUN / "outcome.md"))

    def test_the_current_audit_row_says_hardware(self):
        audit = (ROOT / "docs/rocksdb-build-audit.md").read_text().splitlines()
        row = [l for l in audit if "`2026-12-16-rocksdb-reads-hwcrc-long`" in l]
        self.assertEqual(len(row), 1)
        self.assertIn("| hardware (x86-64-v3 + PCLMULQDQ) |", row[0])
        self.assertTrue(row[0].rstrip().endswith("| current |"), row[0])


class Refusals(unittest.TestCase):
    """The scorer's checks fail on a tampered copy of one job."""

    JOB = "49799001889"

    def copy(self):
        d = Path(tempfile.mkdtemp()) / self.JOB
        shutil.copytree(RUN / "runner" / self.JOB, d)
        return d

    def score_copy(self, d):
        return score.score(root=d.parent, jobs={self.JOB: score.JOBS[self.JOB]})

    def test_the_untouched_copy_scores_like_the_committed_job(self):
        got = self.score_copy(self.copy())["jobs"][self.JOB]
        self.assertEqual(json.loads(json.dumps(got)), json.loads((RUN / "scored.json").read_text())["jobs"][self.JOB])

    def test_another_cpu_another_cell_or_another_length_is_refused(self):
        for f, old, new in (("machine.txt", "Xeon(R) 6975P-C", "Xeon(R) 6973P-C"), ("cells.txt", "C", "B"), ("ops.txt", "40000000", "1000000")):
            with self.subTest(f=f):
                d = self.copy()
                (d / f).write_text((d / f).read_text().replace(old, new))
                with self.assertRaises(ValueError):
                    self.score_copy(d)

    def test_a_row_from_another_commit_is_refused(self):
        d = self.copy()
        p = sorted((d / "rows").glob("*.json"))[0]
        r = json.loads(p.read_text()); r["commit"] = "0" * 40; p.write_text(json.dumps(r))
        with self.assertRaises(ValueError):
            self.score_copy(d)

    def test_software_crc_fails_l8(self):
        d = self.copy()
        f = d / "rocksdb/log-lines.txt"
        f.write_text(f.read_text().replace("Supported on x86", "Not supported on x86"))
        self.assertFalse(self.score_copy(d)["jobs"][self.JOB]["predictions"]["L8"])

    def test_a_failed_job_fails_all_runs_passed(self):
        d = self.copy()
        f = d / "offload.json"
        o = json.loads(f.read_text()); o["rc"] = 1; f.write_text(json.dumps(o))
        self.assertFalse(self.score_copy(d)["all_runs_passed"])

    def test_c_not_lost_fails_l2(self):
        # Every one of this engine's C rows twice as fast: C no longer loses.
        d = self.copy()
        for p in (d / "rows").glob("*-l-C.json"):
            r = json.loads(p.read_text()); r["run"]["ops_per_sec"] *= 2; p.write_text(json.dumps(r))
        self.assertFalse(self.score_copy(d)["jobs"][self.JOB]["predictions"]["L1_L2_L3"])


if __name__ == "__main__":
    unittest.main()
