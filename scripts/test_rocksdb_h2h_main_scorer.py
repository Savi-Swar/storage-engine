"""The scorer of the Dec 30 RocksDB head-to-head on main
(results/fillbench/2026-12-30-rocksdb-h2h-main/score.py), run on the Dec 16
100 B jobs dressed as this run's, before any scored job exists."""

import importlib.util
import shutil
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

    def scaled(self, cell, key, factor):
        """Wrap summary() so this run's Xeon job's figures are scaled (the
        Dec 16 baseline, read from the same job id, is left alone)."""
        real = self.s.summary

        def fake(d):
            out = real(d)
            if d.name == "49752082702" and d.parent.parent == self.tmp:
                c = out["cells"][cell]
                if key == "ratio":
                    rate = c["l_over_o"]["rate"]
                    for o in rate:
                        rate[o] *= factor
                else:
                    for o in c["rates"][key]:
                        c["rates"][key][o] *= factor
            return out

        self.s.summary = fake

    def test_p2_holds_on_a_higher_fillrandom_ratio_only(self):
        self.scaled("R1", "ratio", 1.6)
        self.assertTrue(self.s.score()["predictions"]["P2"]["held"])
        self.scaled("S1", "ratio", 1.15)
        self.assertFalse(self.s.score()["predictions"]["P2"]["held"])

    def test_p5_fails_when_rocksdb_moves(self):
        self.scaled("R1", "o", 1.2)
        p5 = self.s.score()["predictions"]["P5"]
        self.assertFalse(p5["held"])
        moved = [x for x in p5["cells"] if not x["held"]]
        self.assertEqual([(x["cpu"], x["cell"]) for x in moved], [(self.s.XEON, "R1")])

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

    def test_a_failed_xeon_does_not_count_as_drawn(self):
        o = [(1, "a"), (1, "b"), (1, "c"), (2, "d"), (2, "e"), (2, "f"), (2, "g")]
        cpus = {"a": self.X, "b": self.E, "c": self.E, **dict.fromkeys("defg", self.E)}
        self.assertIn(
            "stopped before a Xeon 6975P-C job or 9 jobs",
            self.check(o, cpus, failed={"a"}),
        )


if __name__ == "__main__":
    unittest.main()
