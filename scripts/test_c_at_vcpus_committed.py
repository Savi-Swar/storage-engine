"""YCSB C at threads = vCPUs against RocksDB, read from its committed rows:
summaries and scored.json regenerate, the scorer refuses job folders that
are not what it says, and the outcome and README say what the rows show."""

import importlib.util
import json
import shutil
import sys
import tempfile
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
RUN = ROOT / "results/2026-12-16-c-at-vcpus"
sys.path.insert(0, str(ROOT / "scripts"))
import h2h_reads_table as hr  # noqa: E402
from check_readme_numbers import down, up

spec = importlib.util.spec_from_file_location("c_at_vcpus_score", RUN / "score.py")
score = importlib.util.module_from_spec(spec)
spec.loader.exec_module(score)

SIX, PLAT = "49840530263", "49840427726"


def flat(path):
    return " ".join(path.read_text().split())


def x2(v):
    return f"{v:.2f}x"


class Committed(unittest.TestCase):
    def setUp(self):
        self.scored = json.loads((RUN / "scored.json").read_text())
        self.jobs = self.scored["jobs"]
        self.outcome = flat(RUN / "outcome.md")
        self.readme = (ROOT / "README.md").read_text()

    def vals(self, cell, k, jobs=(SIX, PLAT)):
        return [r for j in jobs for r in self.jobs[j]["cells"][cell][k]]

    def test_each_summary_regenerates_from_its_rows(self):
        for job in score.JOBS:
            d = RUN / "runner" / job
            with self.subTest(job=job):
                self.assertEqual(json.loads(json.dumps(hr.summarise(hr.load(d)))), json.loads((d / "summary.json").read_text()))

    def test_scored_json_regenerates(self):
        self.assertEqual(json.loads(json.dumps(score.score())), self.scored)

    def test_the_decision_and_predictions(self):
        self.assertEqual(self.scored["decision"], "the gap mostly vanishes: an oversubscription effect, no candidate")
        self.assertEqual({j: x["gap_mostly_vanishes"] for j, x in self.jobs.items()}, {SIX: True, PLAT: True})
        p = self.scored["predictions"]
        self.assertEqual(p, {"Q1": {SIX: True}, "Q2": {SIX: True}, "Q3": {SIX: True}, "Q4": {PLAT: False}, "Q5": {SIX: True, PLAT: True}})
        self.assertIn("| Q4 | on another model, C8's ratio below the 6975P-C's, and C4's no higher than C8's | **no**", self.outcome)

    def test_the_results_table(self):
        names = {SIX: "Xeon 6975P-C", PLAT: "Xeon Platinum 8573C"}
        words = {"this engine's read p99 higher": "this engine's higher"}
        for j in (SIX, PLAT):
            for c in ("C4", "C8"):
                x = self.jobs[j]["cells"][c]
                p99 = ", ".join(x2(r) for r in x["read_p99"])
                rate = ", ".join(x2(r) for r in x["rate"])
                v = x["verdicts"]
                with self.subTest(job=j, cell=c):
                    self.assertRegex(self.outcome, rf"\| {j} \| {names[j]} \| {c} \| {p99} \| {words.get(v['read_p99'], v['read_p99'])} \| {rate} \| {v['rate']} \|")

    def test_the_gap_figures_in_q2(self):
        g4 = [r - 1 for r in self.jobs[SIX]["cells"]["C4"]["read_p99"]]
        g8 = [r - 1 for r in self.jobs[SIX]["cells"]["C8"]["read_p99"]]
        self.assertIn(f"C4's gap {g4[0]:.2f} and {g4[1]:.2f}, against C8's {g8[0]:.2f} and {g8[1]:.2f}", self.outcome)

    def test_the_per_engine_medians(self):
        for j, name in ((SIX, "Xeon 6975P-C"), (PLAT, "Xeon Platinum 8573C")):
            cells = []
            for e in "lo":
                for c in ("C4", "C8"):
                    v = [m[e]["read_p99"] for m in self.jobs[j]["cells"][c]["medians"].values()]
                    cells.append(f"{min(v):.1f} to {max(v):.1f} us")
            self.assertIn(f"| {name} | " + " | ".join(cells) + " |", self.outcome)
        lo = min(min(m["l"]["read_p99"] for m in self.jobs[j]["cells"]["C8"]["medians"].values()) / max(m["l"]["read_p99"] for m in self.jobs[j]["cells"]["C4"]["medians"].values()) for j in (SIX, PLAT))
        hi = max(max(m["l"]["read_p99"] for m in self.jobs[j]["cells"]["C8"]["medians"].values()) / min(m["l"]["read_p99"] for m in self.jobs[j]["cells"]["C4"]["medians"].values()) for j in (SIX, PLAT))
        self.assertEqual((int(lo), int(hi)), (14, 16))
        self.assertGreater(lo, 14.9)
        self.assertIn("15 to 16 times higher at 8", self.outcome)

    def test_throughput_and_run_phases(self):
        r = self.vals("C4", "rate")
        self.assertIn(f"{x2(min(r))} to {x2(max(r))} RocksDB's ops/s", self.outcome)
        secs = [x["run_secs"] for x in self.jobs.values()]
        self.assertEqual(sum(s["under_30"] for s in secs), 3)
        self.assertIn(f"3 of 48 run phases were just under 30 s ({min(s['min'] for s in secs):.2f} to 29.97 s)", self.outcome)

    def test_the_readme_sentence(self):
        p4, p8, r4 = self.vals("C4", "read_p99"), self.vals("C8", "read_p99"), self.vals("C4", "rate")
        self.assertIn(
            # Rounded against this engine: its p99 ratios up, its rate ratio down.
            f"this engine's C read p99 was {up(min(p4), '.2f')}x to {up(max(p4), '.2f')}x RocksDB's, no difference beyond the noise, "
            f"against {up(min(p8), '.2f')}x to {up(max(p8), '.2f')}x at 8 threads on the same runners, so on those two runners "
            f"C's tail appeared at 8 threads and not at 4 (no other thread count was run); "
            f"its C ops/s at 4 threads was {down(min(r4), '.2f')}x to {down(max(r4), '.2f')}x RocksDB's",
            self.readme,
        )
        row = [l for l in self.readme.splitlines() if l.startswith("| Write throughput against RocksDB")][0]
        self.assertIn("[C at 4 threads](results/2026-12-16-c-at-vcpus/outcome.md)", row)


class Refusals(unittest.TestCase):
    JOB = SIX

    def refuses(self, change):
        d = Path(tempfile.mkdtemp())
        self.addCleanup(shutil.rmtree, d)
        shutil.copytree(RUN / "runner" / self.JOB, d / self.JOB)
        change(d / self.JOB)
        with self.assertRaises(ValueError):
            score.score(d, {self.JOB: score.JOBS[self.JOB]})

    def edit(self, rel, a, b):
        def f(j):
            p = j / rel
            t = p.read_text()
            assert a in t, (rel, a)
            p.write_text(t.replace(a, b))
        return f

    def test_untampered_copy_scores(self):
        d = Path(tempfile.mkdtemp())
        self.addCleanup(shutil.rmtree, d)
        shutil.copytree(RUN / "runner" / self.JOB, d / self.JOB)
        self.assertTrue(score.score(d, {self.JOB: score.JOBS[self.JOB]})["jobs"][self.JOB]["gap_mostly_vanishes"])

    def test_another_cpu(self):
        self.refuses(self.edit("machine.txt", "Xeon(R) 6975P-C", "Xeon(R) Platinum 8573C"))

    def test_eight_vcpus(self):
        self.refuses(self.edit("machine.txt", "CPU(s):                                  4", "CPU(s):                                  8"))

    def test_software_crc(self):
        self.refuses(self.edit("rocksdb/log-lines.txt", "Supported on x86", "Not supported on x86"))

    def test_another_commit(self):
        self.refuses(self.edit("offload.json", score.COMMIT, "0" * 40))

    def test_a_failed_run(self):
        def f(j):
            p = j / "runs.tsv"
            lines = p.read_text().splitlines()
            cols = lines[1].split("\t")
            cols[5] = "1"
            lines[1] = "\t".join(cols)
            p.write_text("\n".join(lines) + "\n")
        self.refuses(f)

    def test_a_c4_row_on_8_threads(self):
        def f(j):
            p = j / "rows" / "r1-o-l-C4.json"
            r = json.loads(p.read_text())
            r["threads"] = 8
            p.write_text(json.dumps(r))
        self.refuses(f)

    def test_an_edited_summary(self):
        def f(j):
            p = j / "summary.json"
            s = json.loads(p.read_text())
            s["cells"]["C4"]["floors"]["read_p99"] = 0.5
            p.write_text(json.dumps(s))
        self.refuses(f)


class Rule(unittest.TestCase):
    def s(self, c4, c8, v8="this engine's read p99 higher"):
        return {"cells": {
            "C4": {"orders": {o: {"l_over_o": {"read_p99": r}} for o, r in zip(hr.ORDERS, c4)}},
            "C8": {"orders": {o: {"l_over_o": {"read_p99": r}} for o, r in zip(hr.ORDERS, c8)}, "verdicts": {"read_p99": v8}},
        }}

    def test_the_quarter_bound_and_both_orders(self):
        self.assertTrue(score.gap_rule(self.s([1.24, 1.0], [2.0, 2.0])))
        self.assertFalse(score.gap_rule(self.s([1.25, 1.0], [2.0, 2.0])))
        self.assertFalse(score.gap_rule(self.s([1.0, 1.3], [2.0, 2.0])))

    def test_no_c8_gap_is_not_used(self):
        self.assertIsNone(score.gap_rule(self.s([1.0, 1.0], [1.1, 1.1], v8="no difference beyond the noise")))


class Predictions(unittest.TestCase):
    def J(self, six_c4=(1.0, 1.0), six_c8=(16.0, 16.0), plat_c4=(1.0, 1.0), plat_c8=(15.0, 15.0), vanish=True,
          v8=("RocksDB faster", "this engine's read p99 higher")):
        def job(cpu, c4, c8):
            return {"cpu": cpu, "gap_mostly_vanishes": vanish, "cells": {
                "C4": {"read_p99": list(c4)},
                "C8": {"read_p99": list(c8), "verdicts": {"rate": v8[0], "read_p99": v8[1]}},
            }}
        return {SIX: job(score.SIX, six_c4, six_c8), PLAT: job("other", plat_c4, plat_c8)}

    def test_the_bounds(self):
        q, _ = score.predictions(self.J())
        self.assertEqual({k: v for k, v in q.items() if k != "Q5"},
                         {"Q1": {SIX: True}, "Q2": {SIX: True}, "Q3": {SIX: True}, "Q4": {PLAT: True}})
        self.assertFalse(score.predictions(self.J(six_c4=(1.0, 3.0)))[0]["Q3"][SIX])
        self.assertTrue(score.predictions(self.J(six_c4=(1.0, 2.99)))[0]["Q3"][SIX])
        self.assertFalse(score.predictions(self.J(six_c8=(16.0, 8.0)))[0]["Q1"][SIX])
        self.assertFalse(score.predictions(self.J(v8=("no difference beyond the noise", "this engine's read p99 higher")))[0]["Q1"][SIX])
        self.assertFalse(score.predictions(self.J(plat_c8=(15.0, 16.0)))[0]["Q4"][PLAT])
        self.assertFalse(score.predictions(self.J(plat_c4=(15.1, 1.0)))[0]["Q4"][PLAT])

    def test_the_decision(self):
        self.assertEqual(score.predictions(self.J())[1], "the gap mostly vanishes: an oversubscription effect, no candidate")
        self.assertEqual(score.predictions(self.J(vanish=False))[1], "the gap remains: step 2")
        self.assertFalse(score.predictions(self.J(vanish=None))[0]["Q2"][SIX])


if __name__ == "__main__":
    unittest.main()
