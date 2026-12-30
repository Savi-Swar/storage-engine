"""The scorer of the Dec 30 RocksDB head-to-head on main
(results/fillbench/2026-12-30-rocksdb-h2h-main/score.py), run on the Dec 16
100 B jobs dressed as this run's, before any scored job exists."""

import csv
import importlib.util
import json
import shutil
import subprocess
import tempfile
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
DIR = ROOT / "results" / "fillbench" / "2026-12-30-rocksdb-h2h-main"
DEC16 = ROOT / "results" / "fillbench" / "2026-12-16-rocksdb-h2h-hwcrc" / "runner"


def load():
    spec = importlib.util.spec_from_file_location("h2h_main_score", DIR / "score.py")
    m = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(m)
    return m


class Fixture(unittest.TestCase):
    def setUp(self):
        self.s = load()
        self.tmp = Path(tempfile.mkdtemp())
        self.addCleanup(shutil.rmtree, self.tmp)
        self.s.HERE = self.tmp
        (self.tmp / "runner").mkdir()

    def job(self, j, batch, source=None):
        d = self.tmp / "runner" / j
        shutil.copytree(DEC16 / (source or j), d)
        log = d / "offload-log.txt"
        text = log.read_text().replace(
            "cmd: CELLS='S1 R1' bash results/fillbench/2026-12-16-rocksdb-h2h-hwcrc/job.sh",
            f"cmd: {self.s.COMMAND}",
        )
        log.write_text(text)
        with open(self.tmp / "dispatched.txt", "a") as f:
            f.write(f"{batch} {j}\n")
        return d


class OnDec16Jobs(Fixture):
    def setUp(self):
        super().setUp()
        for j in self.s.DEC16_JOBS:
            self.job(j, 1)

    def test_the_same_jobs_score_as_unchanged(self):
        r = self.s.score()
        self.assertEqual(r["stopping_rule_problems"], [])
        self.assertTrue(r["xeon_6975p_drawn"])
        p = r["predictions"]
        self.assertTrue(p["P8"]["held"])
        # Identical runs: RocksDB unchanged, this engine not risen, the
        # ratios the Dec 16 ones, so the bands set above them miss.
        self.assertTrue(p["P5"]["held"])
        self.assertTrue(all(abs(x["change"]) < 1e-12 for x in p["P5"]["cells"]))
        self.assertFalse(p["P6"]["held"])
        self.assertFalse(p["P2"]["held"])
        self.assertFalse(p["P1"]["held"])
        self.assertFalse(p["P3"]["held"])
        self.assertIsNone(p["P4"]["held"])
        xeon = r["by_cpu"][self.s.XEON]
        self.assertAlmostEqual(xeon["R1"]["min"], 1.2913097181965258)
        self.assertAlmostEqual(xeon["S1"]["max"], 2.1854417540868454)
        self.assertEqual(r["commit"], "b98cb11cce3c9d8f9d8ac8312ea6ad129f901ea1")

    def test_a_changed_rocksdb_option_drops_the_job(self):
        d = self.tmp / "runner" / "49752082702" / "rocksdb"
        (f,) = d.glob("OPTIONS-*.txt")
        f.write_text(
            f.read_text().replace("max_background_jobs=2", "max_background_jobs=4")
        )
        r = self.s.score()
        self.assertFalse(r["jobs"]["49752082702"]["like_for_like"]["options_file"])
        self.assertFalse(r["predictions"]["P8"]["held"])
        self.assertFalse(r["xeon_6975p_drawn"])
        self.assertIsNone(r["predictions"]["P1"]["held"])

    def test_another_rustc_or_command_drops_the_job(self):
        d = self.tmp / "runner" / "49751763247"
        c = d / "rocksdb" / "compile.txt"
        c.write_text(c.read_text().replace("rustc 1.100.1", "rustc 1.101.0"))
        log = d / "offload-log.txt"
        log.write_text(log.read_text().replace("RUSTUP_TOOLCHAIN=1.100.1 ", ""))
        lf = self.s.score()["jobs"]["49751763247"]["like_for_like"]
        self.assertFalse(lf["rustc"])
        self.assertFalse(lf["command"])

    def scaled(self, cell, key, factor, orders=None, job="49752082702"):
        """Wrap summary() so one of this run's jobs has its figures scaled
        (the Dec 16 baseline, read from the same job id, is left alone).
        key: "ratio" (this engine / RocksDB rate), "wa" (write
        amplification ratio), "o" or "l" (an engine's rate), "floor" (the
        job's noise floor, set to factor) or "verdict" (set to factor)."""
        real = self.s.summary

        def fake(d):
            out = real(d)
            if d.name == job and d.parent.parent == self.tmp:
                if key == "floor":
                    out["noise_floor"] = factor
                    return out
                c = out["cells"][cell]
                if key == "verdict":
                    c["verdict"] = factor
                    return out
                if key in ("ratio", "wa"):
                    v = c["l_over_o"]["rate" if key == "ratio" else "write_amp"]
                else:
                    v = c["rates"][key]
                for o in orders or list(v):
                    v[o] *= factor
            return out

        self.s.summary = fake

    def test_p2_holds_on_a_higher_fillrandom_ratio_only(self):
        self.scaled("R1", "ratio", 1.6)
        self.assertTrue(self.s.score()["predictions"]["P2"]["held"])
        self.scaled("S1", "ratio", 1.15)
        self.assertFalse(self.s.score()["predictions"]["P2"]["held"])

    def test_p2_prints_dec16s_figures(self):
        p2 = self.s.score()["predictions"]["P2"]
        self.assertEqual(f"{p2['dec16_r1_high']:.3f}", "1.297")
        self.assertEqual(f"{p2['dec16_s1_median']:.3f}", "2.142")

    def test_p2_needs_both_orders_above_the_bar(self):
        first = self.s.ORDERS[0]
        self.scaled("R1", "ratio", 1.6, orders=[first])
        self.assertFalse(self.s.score()["predictions"]["P2"]["held"])

    def test_p2_uses_the_larger_floor(self):
        # 1.25x Dec 16's ratios is about 1.24x its highest: above a 9.3% floor,
        # under a 30% one.
        self.scaled("R1", "ratio", 1.25)
        self.assertTrue(self.s.score()["predictions"]["P2"]["held"])
        self.scaled(None, "floor", 0.30)  # on top of the 1.25 scale
        p2 = self.s.score()["predictions"]["P2"]
        self.assertAlmostEqual(p2["jobs"][0]["margin"], 0.30)
        self.assertFalse(p2["held"])

    def test_p5_boundary_and_the_larger_floor(self):
        # 12% is above the 9.3% floor and below twice it.
        self.scaled("R1", "o", 1.12)
        self.assertFalse(self.s.score()["predictions"]["P5"]["held"])
        inner = self.s.summary

        def floor(d):
            out = inner(d)
            if d.name == "49752082702" and d.parent.parent == self.tmp:
                out["noise_floor"] = 0.15
            return out

        self.s.summary = floor
        p5 = self.s.score()["predictions"]["P5"]
        xeon = [x for x in p5["cells"] if x["cpu"] == self.s.XEON]
        self.assertTrue(all(abs(x["margin"] - 0.15) < 1e-12 for x in xeon))
        self.assertTrue(p5["held"])

    def test_p1_holds_in_band_and_needs_faster_verdicts(self):
        self.scaled("R1", "ratio", 1.5)
        p1 = self.s.score()["predictions"]["P1"]
        self.assertTrue(p1["held"], p1)
        inner = self.s.summary

        def slow(d):
            out = inner(d)
            if d.name == "49752082702" and d.parent.parent == self.tmp:
                out["cells"]["S1"]["verdict"] = "no difference"
            return out

        self.s.summary = slow
        self.assertFalse(self.s.score()["predictions"]["P1"]["held"])

    def test_the_verdict_uses_the_jobs_noise_floor(self):
        seen = []
        real = self.s.first.verdict
        self.s.first.verdict = lambda r, f: (seen.append(f), real(r, f))[1]
        self.addCleanup(setattr, self.s.first, "verdict", real)
        out = self.s.summary(DEC16 / "49752082702")
        self.assertEqual(seen, [out["noise_floor"]] * 2)
        self.assertGreater(out["noise_floor"], 0.09)

    def test_p7_has_a_lower_bound(self):
        for c in self.s.CELLS:
            self.scaled(c, "wa", 0.5)
        self.assertFalse(self.s.score()["predictions"]["P7"]["held"])

    def test_p5_fails_when_rocksdb_moves(self):
        self.scaled("R1", "o", 1.2)
        p5 = self.s.score()["predictions"]["P5"]
        self.assertFalse(p5["held"])
        moved = [x for x in p5["cells"] if not x["held"]]
        self.assertEqual([(x["cpu"], x["cell"]) for x in moved], [(self.s.XEON, "R1")])

    def test_each_like_for_like_field_drops_the_job(self):
        d = self.tmp / "runner" / "49751763247"
        edits = {
            "gcc": (d / "rocksdb" / "compile.txt", "13.3.0", "14.2.0"),
            "crc32c": (d / "rocksdb" / "log-lines.txt", "Supported on x86", "Not supported on x86"),
            "build": (d / "build.txt", None, "default"),
        }
        for field, (f, old, new) in edits.items():
            keep = f.read_text()
            f.write_text(new if old is None else keep.replace(old, new))
            lf = self.s.score()["jobs"]["49751763247"]["like_for_like"]
            self.assertFalse(lf[field], field)
            self.assertEqual([k for k, v in lf.items() if not v], [field])
            f.write_text(keep)
        f = d / "rocksdb" / "log-lines.txt"
        f.write_text(f.read_text() + "2026/12/16-00:00:00.000000 1 Options.extra_option: 1\n")
        lf = self.s.score()["jobs"]["49751763247"]["like_for_like"]
        self.assertEqual([k for k, v in lf.items() if not v], ["log_options"])

    def test_a_job_with_a_nonzero_exit_is_failed_and_replaced(self):
        f = self.tmp / "runner" / "49751763247" / "offload.json"
        meta = json.loads(f.read_text())
        f.write_text(json.dumps({**meta, "rc": 1}))
        r = self.s.score()
        self.assertEqual(r["failed_jobs"], ["49751763247"])
        self.assertIn("a failed job was not replaced", r["stopping_rule_problems"])

    def test_a_p8_failure_is_replaced(self):
        c = self.tmp / "runner" / "49752082702" / "build.txt"
        c.write_text("default")
        r = self.s.score()
        self.assertEqual(r["replaced_jobs"], ["49752082702"])
        self.assertEqual(r["failed_jobs"], [])
        self.assertIn("stopped before a Xeon 6975P-C job or 9 jobs", r["stopping_rule_problems"])
        self.assertIn("a failed job was not replaced", r["stopping_rule_problems"])

    def test_a_job_that_failed_before_job_sh_is_scored_as_failed(self):
        d = self.tmp / "runner" / "90000000001"
        d.mkdir()
        src = self.tmp / "runner" / "49751763247"
        meta = json.loads((src / "offload.json").read_text())
        (d / "offload.json").write_text(json.dumps({**meta, "rc": 1}))
        (d / "offload.log").write_text(f"cmd: {self.s.COMMAND}\nerror: toolchain install failed\n")
        with open(self.tmp / "dispatched.txt", "a") as f:
            f.write("2 90000000001\n")
        r = self.s.score()
        self.assertIsNone(r["jobs"]["90000000001"]["cpu"])
        self.assertIn("90000000001", r["failed_jobs"])

    def test_jobs_at_two_commits_are_refused(self):
        f = self.tmp / "runner" / "49751763247" / "offload.json"
        meta = json.loads(f.read_text())
        f.write_text(json.dumps({**meta, "commit": "0" * 40}))
        with self.assertRaisesRegex(ValueError, "more than one commit"):
            self.s.score()

    def test_p4_scores_other_cpu_models(self):
        m = self.tmp / "runner" / "49751763247" / "machine.txt"
        m.write_text(m.read_text().replace(self.s.EPYC_7763, "AMD EPYC 9V74 80-Core Processor"))
        p4 = self.s.score()["predictions"]["P4"]
        self.assertEqual(len(p4["verdicts"]), 2)
        self.assertTrue(p4["held"])
        self.scaled("R1", "verdict", "no difference", job="49751763247")
        self.assertFalse(self.s.score()["predictions"]["P4"]["held"])

    def test_the_fixture_runs_at_another_commit_than_c199890s_code(self):
        if self.s.code_as_base(self.s.BASE_COMMIT) is None:
            self.skipTest("git cannot compare here (an archive copy or a shallow clone)")
        self.assertIs(self.s.score()["code_as_c199890"], False)

    def test_a_dispatched_job_cannot_go_missing(self):
        with open(self.tmp / "dispatched.txt", "a") as f:
            f.write("2 99999999999\n")
        with self.assertRaisesRegex(ValueError, "no results"):
            self.s.score()

    def test_an_unlisted_job_cannot_be_added(self):
        shutil.copytree(DEC16 / "49751843601", self.tmp / "runner" / "49751843601")
        with self.assertRaisesRegex(ValueError, "not in dispatched"):
            self.s.score()


class PredictionText(unittest.TestCase):
    """The scorer's bands and rules are the ones prediction.md states."""

    def test_bands_match_the_prediction(self):
        s = load()
        text = " ".join((DIR / "prediction.md").read_text().split())

        def two(b):
            return f"{b[0]:.2f} to {b[1]:.2f}"

        def one(b):
            return f"{b[0]:.1f} to {b[1]:.1f}"

        self.assertIn(
            f"fillrandom {two(s.P1_R1)} and fillseq {two(s.P1_S1)}",
            text,
        )
        self.assertIn(
            f"fillrandom {one(s.P3_R1)}, fillseq {one(s.P3_S1)}",
            text,
        )
        self.assertIn(f"at least {s.P6_RISE} times its Dec 16 median", text)
        self.assertIn(f"{s.P7_WA[0]} to {s.P7_WA[1]} times RocksDB's", text)
        self.assertIn(f"up to {s.MAX_JOBS} jobs in all", text)
        self.assertIn(f"`{s.COMMAND}`", text)
        self.assertIn("Dec 16's highest Xeon fillrandom ratio (1.297)", text)
        floor = s.dec16()[s.DEC16_REFERENCE]["noise_floor"]
        self.assertIn(f"Dec 16's Xeon job's ({floor * 100:.1f}%)", text)
        self.assertIn("m is the larger of that job's noise floor and Dec 16's Xeon job's", text)
        self.assertIn("within a factor of 1 ± m of Dec 16's median", text)
        self.assertIn("within the larger of the two runs' noise floors of its Dec 16 median", text)
        self.assertIn(f"Dispatch {s.BATCH} jobs at once", text)
        self.assertIn(f"If {s.MAX_JOBS} jobs bring no Xeon 6975P-C", text)
        self.assertIn(f"{s.RUSTC.strip()} and GCC{s.GCC}", text)
        self.assertIn(f"Dec 16 Xeon 6975P-C job's ({s.DEC16_REFERENCE})", text)
        self.assertIn("median Xeon fillseq ratio (2.142)", text)

    def test_dec16_figures_quoted_are_the_scorers(self):
        s = load()
        base = s.dec16()
        xeon = [x for x in base.values() if x["cpu"] == s.XEON]
        r1 = max(
            x["cells"]["R1"]["l_over_o"]["rate"][o] for x in xeon for o in s.ORDERS
        )
        self.assertEqual(f"{r1:.3f}", "1.297")
        self.assertEqual(f"{xeon[0]['noise_floor']:.3f}", "0.093")


class CodeCheck(unittest.TestCase):
    def setUp(self):
        self.s = load()
        have = subprocess.run(["git", "cat-file", "-e", self.s.BASE_COMMIT], cwd=ROOT, capture_output=True, check=False)
        if have.returncode:
            self.skipTest("c199890 is not in this clone (shallow checkout)")

    def test_c199890_and_a_docs_only_change_pass(self):
        self.assertIs(self.s.code_as_base(self.s.BASE_COMMIT), True)
        # PR 203's squash commit changed docs, results and a test only.
        if not subprocess.run(["git", "cat-file", "-e", "318cfd2fb3a54f54aaa8898c8696b04296d7567f"], cwd=ROOT, check=False).returncode:
            self.assertIs(self.s.code_as_base("318cfd2fb3a54f54aaa8898c8696b04296d7567f"), True)

    def test_dec16s_commit_fails(self):
        self.assertIs(self.s.code_as_base("b98cb11cce3c9d8f9d8ac8312ea6ad129f901ea1"), False)

    def test_a_commit_differing_only_in_src_fails(self):
        # bb7562d (the leader-spin C arm) differs from c199890 in src/replicated/server.rs only.
        c_arm = "bb7562dbd730269a90c45fcb60504711bad4f284"
        if subprocess.run(["git", "cat-file", "-e", c_arm], cwd=ROOT, capture_output=True, check=False).returncode:
            self.skipTest("bb7562d is not in this clone")
        self.assertIs(self.s.code_as_base(c_arm), False)


class MainGate(unittest.TestCase):
    """main() writes scored.json only when git says the jobs ran c199890's code."""

    def setUp(self):
        self.s = load()
        self.tmp = Path(tempfile.mkdtemp())
        self.addCleanup(shutil.rmtree, self.tmp)
        self.s.HERE = self.tmp

    def run_main(self, code):
        self.s.score = lambda: {
            "stopping_rule_problems": [],
            "code_as_c199890": code,
            "commit": "0" * 40,
            "predictions": {},
            "by_cpu": {},
        }
        return self.s.main()

    def test_main_refuses_when_git_cannot_tell(self):
        with self.assertRaisesRegex(ValueError, "differs from c199890"):
            self.run_main(None)
        self.assertFalse((self.tmp / "scored.json").exists())

    def test_main_refuses_other_code(self):
        with self.assertRaisesRegex(ValueError, "differs from c199890"):
            self.run_main(False)
        self.assertFalse((self.tmp / "scored.json").exists())

    def test_main_writes_for_c199890s_code(self):
        self.assertEqual(self.run_main(True), 0)
        self.assertTrue((self.tmp / "scored.json").exists())


class Estimates(unittest.TestCase):
    """The figures prediction.md's bands come from, read from the data."""

    def setUp(self):
        self.s = load()
        self.text = " ".join((DIR / "prediction.md").read_text().split())

    def test_dec16_rocksdb_figures(self):
        b = self.s.dec16()

        def rates(cpu, c):
            return sorted(x["cells"][c]["rates"]["o"][o] for x in b.values() if x["cpu"] == cpu for o in self.s.ORDERS)

        k = lambda v: f"{v / 1000:.0f}k"  # the prediction's own rounding
        xs, xr = rates(self.s.XEON, "S1"), rates(self.s.XEON, "R1")
        self.assertIn(f"fillseq {k(xs[0])} and {k(xs[1])} writes/s, fillrandom {k(xr[0])} and {k(xr[1])}", self.text)
        es, er = rates(self.s.EPYC_7763, "S1"), rates(self.s.EPYC_7763, "R1")
        self.assertIn(f"EPYC 7763: fillseq {k(es[0])} to {k(es[-1])}, fillrandom {k(er[0])} to {k(er[-1])}", self.text)

    def test_this_engines_figures_at_c199890(self):
        k = lambda v: f"{v / 1000:.0f}k"
        ex = DIR.parent / "2026-12-29-wal-out-of-lock" / "explore" / "job-1"
        self.assertIn("Xeon(R) 6975P-C", (ex / "cpu.txt").read_text())
        recs = [json.loads(p.read_text()) for p in sorted(ex.glob("*-b.json"))]
        fr = [r["load"]["writes_per_sec"] for r in recs if r["workload"] == "fillrandom"]
        (fs,) = [r["load"]["writes_per_sec"] for r in recs if r["workload"] == "fillseq"]
        self.assertIn(f"Xeon 6975P-C: fillrandom {k(min(fr))} to {k(max(fr))}, fillseq {k(fs)} (one run)", self.text)
        R, S = [], []
        for j in sorted((DIR.parent / "2026-12-29-leader-spin" / "scored").glob("job-*")):
            if "7763" not in (j / "machine.txt").read_text():
                continue
            with open(j / "runs.tsv") as fh:
                rows = list(csv.DictReader(fh, delimiter="\t"))
            for row in rows:
                if row["build"] == "c" and row["timed"] == "0":
                    v = json.loads((j / "rows" / f"{row['run']}.json").read_text())["load"]["writes_per_sec"]
                    (R if row["cell"] == "R" else S).append(v)
        self.assertIn(f"EPYC 7763: fillrandom {k(min(R))} to {k(max(R))}, fillseq {k(min(S))} to {k(max(S))}", self.text)
        builds = (DIR.parent / "2026-12-29-leader-spin" / "scored" / "job-1" / "builds.txt").read_text()
        self.assertIn("C bb7562d", builds)


class StoppingRule(unittest.TestCase):
    def setUp(self):
        self.s = load()
        self.X, self.E = self.s.XEON, "AMD EPYC 7763 64-Core Processor"

    def check(self, order, cpus, failed=()):
        return self.s.check_stopping(order, cpus, set(failed))

    def test_a_xeon_in_the_first_batch_ends_it(self):
        o = [(1, "a"), (1, "b"), (1, "c")]
        self.assertEqual(self.check(o, {"a": self.E, "b": self.X, "c": self.E}), [])

    def test_no_further_batch_after_a_xeon(self):
        o = [(1, "a"), (1, "b"), (1, "c"), (2, "d")]
        cpus = {"a": self.E, "b": self.X, "c": self.E, "d": self.X}
        self.assertTrue(self.check(o, cpus))

    def test_no_xeon_means_another_batch(self):
        o = [(1, "a"), (1, "b"), (1, "c")]
        self.assertIn(
            "stopped before a Xeon 6975P-C job or 9 jobs",
            self.check(o, dict.fromkeys("abc", self.E)),
        )
        o += [(2, "d"), (2, "e"), (2, "f")]
        cpus = {**dict.fromkeys("abcde", self.E), "f": self.X}
        self.assertEqual(self.check(o, cpus), [])

    def test_nine_jobs_without_a_xeon_stop(self):
        o = [(1 + i // 3, str(i)) for i in range(9)]
        self.assertEqual(self.check(o, {str(i): self.E for i in range(9)}), [])
        o.append((4, "9"))
        self.assertTrue(self.check(o, {str(i): self.E for i in range(10)}))

    def test_a_failed_job_is_replaced_once(self):
        o = [(1, "a"), (1, "b"), (1, "c"), (2, "d")]
        cpus = {"a": self.X, "b": self.E, "c": None, "d": self.E}
        self.assertEqual(self.check(o, cpus, failed={"c"}), [])
        self.assertIn(
            "a failed job was not replaced", self.check(o[:3], cpus, failed={"c"})
        )
        o2 = [*o, (2, "e")]
        self.assertTrue(self.check(o2, {**cpus, "e": self.E}, failed={"c"}))

    def test_a_failed_xeon_batch_gets_a_fresh_batch_and_a_replacement(self):
        o = [(1, "a"), (1, "b"), (1, "c"), (2, "d"), (2, "e"), (2, "f"), (2, "g")]
        cpus = {"a": self.X, "b": self.E, "c": self.E, "f": self.X}
        cpus.update(dict.fromkeys("deg", self.E))
        self.assertEqual(self.check(o, cpus, failed={"a"}), [])

    def test_every_batch_has_exactly_its_size(self):
        self.assertIn("batch 1 has 1 jobs, 3 required", self.check([(1, "a")], {"a": self.X}))
        o = [(1, "a"), (2, "b")]
        self.assertTrue(self.check(o, {"a": self.E, "b": self.X}))
        o = [(1, "a"), (1, "b"), (1, "c"), (2, "d"), (2, "e")]
        self.assertIn("batch 2 has 2 jobs, 3 required", self.check(o, {**dict.fromkeys("abcd", self.E), "e": self.X}))

    def test_the_last_batch_is_cut_at_nine(self):
        o = [(1 + i // 3, str(i)) for i in range(6)] + [(3, "6"), (3, "7"), (3, "8")]
        cpus = {str(i): self.E for i in range(9)}
        # A failure in batch 2 is owed, but 9 jobs leave room for 3 only.
        self.assertEqual(self.check(o, cpus, failed={"4"}), [])

    def test_a_failed_xeon_does_not_count_as_drawn(self):
        o = [(1, "a"), (1, "b"), (1, "c"), (2, "d"), (2, "e"), (2, "f"), (2, "g")]
        cpus = {"a": self.X, "b": self.E, "c": self.E, **dict.fromkeys("defg", self.E)}
        self.assertIn(
            "stopped before a Xeon 6975P-C job or 9 jobs",
            self.check(o, cpus, failed={"a"}),
        )


if __name__ == "__main__":
    unittest.main()
