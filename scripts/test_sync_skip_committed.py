"""The sync-skip A/B, read from its committed rows: each job's summary and
scored.json must regenerate exactly, and the outcome's words must match."""

import importlib.util
import json
import sys
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
RUN = ROOT / "results/fillbench/2026-12-16-sync-skip"
sys.path.insert(0, str(ROOT / "scripts"))
import sync_skip_table as sst

spec = importlib.util.spec_from_file_location("sync_skip_score", RUN / "score.py")
score = importlib.util.module_from_spec(spec)
spec.loader.exec_module(score)


class Committed(unittest.TestCase):
    def setUp(self):
        self.scored = json.loads((RUN / "scored.json").read_text())
        self.outcome = " ".join((RUN / "outcome.md").read_text().split())

    def test_each_summary_regenerates_from_its_rows(self):
        for job in score.JOBS:
            d = RUN / "runner" / job
            with self.subTest(job=job):
                got = json.loads(json.dumps(sst.summarise(sst.load(d))))
                self.assertEqual(got, json.loads((d / "summary.json").read_text()))

    def test_scored_json_regenerates(self):
        self.assertEqual(json.loads(json.dumps(score.score())), self.scored)

    def test_every_row_ran_the_pushed_commit_and_every_run_passed(self):
        for job, j in self.scored["jobs"].items():
            with self.subTest(job=job):
                self.assertEqual((j["job_rc"], j["failed_runs"]), (0, []))
                self.assertTrue(j["tests_passed"])
                self.assertEqual(len(list((RUN / "runner" / job / "rows").glob("*.json"))), 42)

    def test_the_shapes_the_rows_ran(self):
        # job.sh gives R and S no --records or --value-size, so they ran the
        # harness defaults, not the published 4M of 100 B (outcome.md says so).
        want = {"Y": ("fillrandom", 50_000, 100, True), "R": ("fillrandom", 1_000_000, 1000, False), "S": ("fillseq", 1_000_000, 1000, False)}
        for job in score.JOBS:
            for p in (RUN / "runner" / job / "rows").glob("*.json"):
                r = json.loads(p.read_text())
                with self.subTest(row=p.name):
                    self.assertEqual((r["workload"], r["records"], r["value_size"], r["sync"]), want[p.stem[-1]])
        self.assertIn("all 72 R and S rows ran the harness defaults: 1,000,000 records of 1000 B", self.outcome)

    def test_the_gate_holds_and_the_outcome_says_so(self):
        self.assertTrue(self.scored["gate_holds"])
        self.assertIn("The merge rule holds on all three jobs, in both orders.", self.outcome)

    def test_the_xeon_6975p_c_synced_loss_is_in_every_round(self):
        job = RUN / "runner/49787459011"
        rows = sst.load(job)["rows"]
        y = {(r["round"], r["bin"]): r["figures"]["ops"] for r in rows if r["cell"] == "Y"}
        per_round = [y[(n, "c")] / y[(n, "b")] for n in range(1, 7)]
        self.assertTrue(all(x < 1 for x in per_round))
        self.assertEqual(f"{min(per_round):.3f}", "0.806")
        self.assertEqual(f"{max(per_round):.3f}", "0.940")
        self.assertIn("C was slower than main in all 6 rounds (0.806 to 0.940 per round", self.outcome)

    def test_the_figures_the_outcome_states(self):
        o = [v for j in self.scored["jobs"].values() for v in j["orders"].values()]
        rng = lambda k: (f"{min(v[k] for v in o):.3f}", f"{max(v[k] for v in o):.3f}")
        self.assertEqual(rng("Y_cpu_c_over_b"), ("0.460", "0.605"))
        self.assertEqual(rng("Y_cpu_c_over_p"), ("1.268", "1.438"))
        self.assertEqual(rng("Y_ops_c_over_p"), ("0.999", "1.046"))
        self.assertIn("Synced CPU per write fell to 0.460 to 0.605 times main's.", self.outcome)
        self.assertIn("it is 1.268 to 1.438 times that build's", self.outcome)
        verdicts = {q: all(j["verdicts"][o][q] for j in self.scored["jobs"].values() for o in j["verdicts"]) for q in ("Q1", "Q2", "Q3", "Q4", "Q5", "Q6", "Q7")}
        self.assertEqual(verdicts, {"Q1": False, "Q2": True, "Q3": False, "Q4": True, "Q5": True, "Q6": True, "Q7": False})


if __name__ == "__main__":
    unittest.main()
