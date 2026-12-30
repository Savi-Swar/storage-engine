"""YCSB B and D at threads = vCPUs against RocksDB, read from its committed
rows: summaries and scored.json regenerate, the scorer refuses job folders
that are not what it says, and the outcome and README say what the rows
show."""

import importlib.util
import json
import shutil
import sys
import tempfile
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
RUN = ROOT / "results/2026-12-16-bd-at-vcpus"
sys.path.insert(0, str(ROOT / "scripts"))
import h2h_reads_table as hr  # noqa: E402
from check_readme_numbers import down, up

spec = importlib.util.spec_from_file_location("bd_at_vcpus_score", RUN / "score.py")
score = importlib.util.module_from_spec(spec)
spec.loader.exec_module(score)

B6, D6, B9, D9 = "49898032217", "49898126161", "49904278745", "49904370061"
NAMES = {B6: "Xeon 6975P-C", D6: "Xeon 6975P-C", B9: "AMD EPYC 9V45", D9: "AMD EPYC 9V74"}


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

    def cell(self, j, c):
        return self.jobs[j]["cells"][c]

    def test_each_summary_regenerates_from_its_rows(self):
        for job in score.JOBS:
            d = RUN / "runner" / job
            with self.subTest(job=job):
                self.assertEqual(json.loads(json.dumps(hr.summarise(hr.load(d)))), json.loads((d / "summary.json").read_text()))

    def test_scored_json_regenerates(self):
        self.assertEqual(json.loads(json.dumps(score.score())), self.scored)

    def test_the_rule_and_predictions(self):
        self.assertEqual({j: x["gap_mostly_vanishes"] for j, x in self.jobs.items()}, {B6: True, D6: True, B9: None, D9: None})
        self.assertEqual(self.scored["predictions"], {
            "R1": {B6: True}, "R2": {B6: True}, "R3": {B6: True, B9: True},
            "R4": {B6: False, B9: True}, "R5": {D6: False, D9: True}, "R6": {D6: False, D9: True},
            "R7": {B6: True, D6: True, B9: True, D9: True},
        })
        for r, held in (("R1", "yes"), ("R2", "yes"), ("R3", "yes"), ("R4", "**no**"), ("R5", "**no**"), ("R6", "**no**"), ("R7", "yes")):
            with self.subTest(r=r):
                self.assertRegex(self.outcome, rf"\| {r} \| [^|]+ \| {re.escape(held)}")

    def test_the_results_table(self):
        words = {"this engine's read p99 higher": "this engine's higher"}
        for j in score.JOBS:
            for c, x in self.jobs[j]["cells"].items():
                p99 = ", ".join(x2(r) for r in x["read_p99"])
                rate = ", ".join(x2(r) for r in x["rate"])
                v = x["verdicts"]
                with self.subTest(job=j, cell=c):
                    self.assertRegex(
                        self.outcome,
                        rf"\| {j} \| {NAMES[j]} \| {c} \| {re.escape(p99)} \| {re.escape(words.get(v['read_p99'], v['read_p99']))} \| {re.escape(rate)} \| {v['rate']} \|",
                    )

    def test_the_gap_figures(self):
        for j, w in ((B6, "B"), (D6, "D")):
            g4 = [r - 1 for r in self.cell(j, f"{w}4")["read_p99"]]
            g8 = [r - 1 for r in self.cell(j, f"{w}8")["read_p99"]]
            with self.subTest(w=w):
                self.assertIn(f"{w}: the 4-thread gap is {g4[0]:.2f} and {g4[1]:.2f}, against {g8[0]:.2f} and {g8[1]:.2f}", self.outcome)

    def test_the_per_engine_medians(self):
        for j, w in ((B6, "B"), (D6, "D")):
            cells = []
            for e in "lo":
                for n in "48":
                    v = [m[e]["read_p99"] for m in self.cell(j, f"{w}{n}")["medians"].values()]
                    cells.append(f"{min(v):.1f} to {max(v):.1f} us")
            with self.subTest(w=w):
                self.assertIn(f"| Xeon 6975P-C | {w} | " + " | ".join(cells) + " |", self.outcome)

    def test_throughput_at_4_threads_on_the_6975p_c_with_cs(self):
        c = json.loads((ROOT / "results/2026-12-16-c-at-vcpus/scored.json").read_text())["jobs"]["49840530263"]
        self.assertEqual(c["cpu"], score.SIX)
        c4 = c["cells"]["C4"]
        self.assertEqual(c4["verdicts"]["rate"], "no difference beyond the noise")
        self.assertEqual(self.cell(B6, "B4")["verdicts"]["rate"], "RocksDB faster")
        self.assertEqual(self.cell(D6, "D4")["verdicts"]["rate"], "RocksDB faster")
        b, d = self.cell(B6, "B4")["rate"], self.cell(D6, "D4")["rate"]
        self.assertIn(
            f"On the Xeon 6975P-C at 4 threads, RocksDB is faster beyond the noise on B ({x2(b[0])} and {x2(b[1])}) "
            f"and D ({x2(d[0])} and {x2(d[1])}). C's job on the same CPU (`../2026-12-16-c-at-vcpus/`) gave "
            f"{x2(c4['rate'][0])} and {x2(c4['rate'][1])}, no difference beyond its {c4['floors']['rate']:.1%} floor",
            self.outcome,
        )

    def test_what_the_long_run_showed(self):
        long = ROOT / "results/2026-12-16-rocksdb-reads-hwcrc-long/runner"
        on_six = {}
        for d in long.iterdir():
            if "Model name:" in (d / "machine.txt").read_text() and score.SIX in (d / "machine.txt").read_text():
                for c, x in json.loads((d / "summary.json").read_text())["cells"].items():
                    on_six.setdefault(c, []).append(x)
        self.assertNotIn("D", on_six)
        b = [x["orders"][o]["l_over_o"]["rate"] for x in on_six["B"] for o in hr.ORDERS]
        self.assertEqual({x["verdicts"]["rate"] for x in on_six["B"]}, {"this engine faster"})
        self.assertEqual(f"{min(b):.2f}", f"{max(b):.2f}")
        self.assertIn(f"For B the long run showed the same ({x2(min(b))}); it ran no D job on this CPU.", self.outcome)
        e = self.cell(D9, "D8")["rate"]
        self.assertIn(f"(1.13x against {x2(min(e))} to {x2(max(e))})", self.outcome)

    def test_run_phases(self):
        secs = {j: x["run_secs"] for j, x in self.jobs.items()}
        self.assertEqual({j: s["under_30"] for j, s in secs.items()}, {B6: 0, D6: 0, B9: 3, D9: 0})
        short = sorted(
            (json.loads(p.read_text())["run"]["secs"], p.name)
            for j in score.JOBS for p in (RUN / "runner" / j / "rows").glob("*.json")
            if json.loads(p.read_text())["run"]["secs"] < 30
        )
        self.assertEqual([n for _, n in short], ["r2-l-o-B4.json", "r1-o-l-B4.json", "r2-l-l-B4.json"])
        self.assertIn(f"3 of 96 were under 30 s ({short[0][0]:.2f} to {short[-1][0]:.2f} s), all B4 runs on the EPYC 9V45, two of them this engine's and one RocksDB's", self.outcome)

    def test_the_readme_sentence(self):
        def rg(j, c, k):
            # Rounded against this engine: its rate ratio down, its p99 ratio up.
            v = self.cell(j, c)[k]
            how = down if k == "rate" else up
            a, b = how(min(v), ".2f") + "x", how(max(v), ".2f") + "x"
            return a if a == b else f"{a} to {b}"
        self.assertIn(
            f"this engine's read p99 was {rg(B6, 'B4', 'read_p99')} RocksDB's on B against {rg(B6, 'B8', 'read_p99')} at 8 threads, "
            f"and {rg(D6, 'D4', 'read_p99')} on D against {rg(D6, 'D8', 'read_p99')}, both still higher beyond the noise; "
            f"and there RocksDB was faster at 4 threads on both, B at {rg(B6, 'B4', 'rate')} and D at {rg(D6, 'D4', 'rate')}, "
            f"where this engine was faster at 8 ({rg(B6, 'B8', 'rate')} and {rg(D6, 'D8', 'rate')})",
            self.readme,
        )
        self.assertIn(f"{rg(D9, 'D4', 'rate')} at 4 threads and {rg(D9, 'D8', 'rate')} at 8, with no read p99 difference", self.readme)
        audit = (ROOT / "docs/rocksdb-build-audit.md").read_text()
        row = [l for l in audit.splitlines() if "`2026-12-16-bd-at-vcpus`" in l]
        self.assertEqual(len(row), 1)
        self.assertTrue(row[0].endswith("| current |"))
        lo = min(x["run_secs"]["min"] for x in self.jobs.values())
        hi = max(x["run_secs"]["max"] for x in self.jobs.values())
        self.assertIn(f"run phases of {lo:.0f} to {hi:.0f} s", row[0])


class Refusals(unittest.TestCase):
    JOB = B6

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

    def test_another_workload(self):
        self.refuses(self.edit("cells.txt", "B4 B8", "D4 D8"))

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

    def test_an_edited_summary(self):
        def f(j):
            p = j / "summary.json"
            s = json.loads(p.read_text())
            s["cells"]["B4"]["floors"]["read_p99"] = 0.5
            p.write_text(json.dumps(s))
        self.refuses(f)


class Predictions(unittest.TestCase):
    def J(self, b4p=(1.2, 1.2), b8p=(8.0, 8.0), b4r="this engine faster", d4p="no difference beyond the noise",
          d4r="this engine faster", b8v="this engine's read p99 higher", vanish=True):
        def job(w, cpu, c4, c8, v4, v8):
            return {"workload": w, "cpu": cpu, "gap_mostly_vanishes": vanish if cpu == score.SIX else None, "cells": {
                f"{w}4": {"read_p99": list(c4), "verdicts": v4},
                f"{w}8": {"read_p99": list(c8), "verdicts": v8},
            }}
        return {
            B6: job("B", score.SIX, b4p, b8p, {"rate": b4r, "read_p99": "x"}, {"rate": "x", "read_p99": b8v}),
            D6: job("D", score.SIX, (1, 1), (2, 2), {"rate": d4r, "read_p99": d4p}, {"rate": "x", "read_p99": "x"}),
        }

    def test_the_bounds(self):
        q = score.predictions(self.J())
        self.assertEqual({k: v for k, v in q.items() if k != "R7"},
                         {"R1": {B6: True}, "R2": {B6: True}, "R3": {B6: True}, "R4": {B6: True}, "R5": {D6: True}, "R6": {D6: True}})
        self.assertFalse(score.predictions(self.J(b8p=(8.0, 4.0)))["R1"][B6])
        self.assertTrue(score.predictions(self.J(b8p=(8.0, 4.01)))["R1"][B6])
        self.assertFalse(score.predictions(self.J(b8v="no difference beyond the noise"))["R1"][B6])
        self.assertFalse(score.predictions(self.J(b4p=(1.2, 1.5)))["R3"][B6])
        self.assertTrue(score.predictions(self.J(b4p=(1.2, 1.49)))["R3"][B6])
        self.assertFalse(score.predictions(self.J(b4r="RocksDB faster"))["R4"][B6])
        self.assertTrue(score.predictions(self.J(b4r="no difference beyond the noise"))["R4"][B6])
        self.assertFalse(score.predictions(self.J(d4p="this engine's read p99 higher"))["R5"][D6])
        self.assertFalse(score.predictions(self.J(d4r="RocksDB faster"))["R6"][D6])
        self.assertFalse(score.predictions(self.J(vanish=False))["R2"][B6])


class Rule(unittest.TestCase):
    def s(self, w, c4, c8, v8="this engine's read p99 higher"):
        return {"cells": {
            f"{w}4": {"orders": {o: {"l_over_o": {"read_p99": r}} for o, r in zip(hr.ORDERS, c4)}},
            f"{w}8": {"orders": {o: {"l_over_o": {"read_p99": r}} for o, r in zip(hr.ORDERS, c8)}, "verdicts": {"read_p99": v8}},
        }}

    def test_the_quarter_bound_and_both_orders(self):
        for w in "BD":
            self.assertTrue(score.gap_rule(self.s(w, [1.24, 1.0], [2.0, 2.0]), w))
            self.assertFalse(score.gap_rule(self.s(w, [1.25, 1.0], [2.0, 2.0]), w))
            self.assertFalse(score.gap_rule(self.s(w, [1.0, 1.3], [2.0, 2.0]), w))
            self.assertIsNone(score.gap_rule(self.s(w, [1.0, 1.0], [1.1, 1.1], v8="no difference beyond the noise"), w))


import re  # noqa: E402

if __name__ == "__main__":
    unittest.main()
