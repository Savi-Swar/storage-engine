"""The Dec 30 RocksDB head-to-head's committed outcome
(results/fillbench/2026-12-30-rocksdb-h2h-main/): scored.json is what score.py
makes of the committed runner files, and outcome.md shows figures.py's
numbers, rounded against this engine."""

import importlib.util
import json
import re
import subprocess
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
DIR = ROOT / "results" / "fillbench" / "2026-12-30-rocksdb-h2h-main"


def load(name):
    spec = importlib.util.spec_from_file_location(
        f"h2h_main_{name}", DIR / f"{name}.py"
    )
    m = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(m)
    return m


def flat(text):
    return " ".join(text.split())


class Committed(unittest.TestCase):
    def test_every_dispatched_job_is_kept_whole(self):
        # score.py reads offload.log; *.log is gitignored, so a job copied
        # without -f would score in this checkout and fail in a clone.
        jobs = [
            line.split()[1]
            for line in (DIR / "dispatched.txt").read_text().splitlines()
        ]
        self.assertEqual(len(jobs), 6)
        for j in jobs:
            with self.subTest(job=j):
                d = DIR / "runner" / j
                for f in (
                    "offload.log",
                    "logs/bench-tests.log",
                    "logs/build.log",
                    "machine.txt",
                    "summary.json",
                ):
                    self.assertTrue((d / f).is_file(), f)

    def test_runner_logs_are_tracked(self):
        try:
            out = subprocess.run(
                ["git", "ls-files", "--", str(DIR / "runner")],
                cwd=ROOT,
                capture_output=True,
                text=True,
                check=True,
            ).stdout
        except (OSError, subprocess.CalledProcessError):
            self.skipTest("no git here (the pre-push hook's archive copy)")
        if not out:
            self.skipTest("not a checkout of this tree")
        on_disk = sorted(
            str(p.relative_to(ROOT)) for p in (DIR / "runner").rglob("*") if p.is_file()
        )
        self.assertEqual(sorted(out.split("\n")[:-1]), on_disk)

    def test_scored_json_is_the_scorers_output(self):
        s = load("score")
        got = json.loads(json.dumps(s.score(), sort_keys=True))
        saved = json.loads((DIR / "scored.json").read_text())
        self.assertIs(saved["code_as_c199890"], True)
        # Where git cannot compare (an archive copy, a shallow clone) the
        # scorer says None; everything else must match.
        if got["code_as_c199890"] is None:
            got["code_as_c199890"] = True
        self.assertEqual(got, saved)
        self.assertEqual(saved["stopping_rule_problems"], [])
        self.assertEqual(saved["replaced_jobs"], [])
        self.assertTrue(all(p["held"] for p in saved["predictions"].values()))


class Outcome(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.f = load("figures")
        cls.text = (DIR / "outcome.md").read_text()
        cls.flat = flat(cls.text)

    def test_per_job_table_is_figures_output(self):
        for row in self.f.jobs_table().splitlines()[2:]:
            with self.subTest(row=row[:40]):
                self.assertIn(row, self.text)

    def test_summary_table_rows(self):
        dec16 = self.f.dec16_by_cpu()
        jobs = self.f.S["jobs"].values()
        for name, (seq, rnd) in self.f.by_cpu().items():
            with self.subTest(cpu=name):
                n = sum(1 for j in jobs if self.f.NAMES[j["cpu"]] == name)
                old = dec16.get(name, ("not run at 100 B", "not run at 100 B"))
                self.assertIn(
                    f"| {name} | {n} | {seq} | {rnd} | {old[0]} | {old[1]} |", self.text
                )

    def test_lead_is_the_smallest_fillrandom_ratio(self):
        self.assertEqual(self.f.lead(), "Xeon Platinum 8573C")
        self.assertIn("this run that is the Xeon Platinum 8573C", self.flat)

    def test_rocksdb_slowdown_beside_the_7763(self):
        self.assertIn(
            f"no more than {self.f.rocksdb_share_7763()}% of its Xeon 6975P-C rate",
            self.flat,
        )

    def test_like_for_like_sentence(self):
        x, e = self.f.by_cpu()["Xeon 6975P-C"], self.f.by_cpu()["EPYC 7763"]
        d = self.f.dec16_by_cpu()
        self.assertIn(
            f"fillrandom went from {d['Xeon 6975P-C'][1]} to {x[1]} RocksDB's (P2)",
            self.flat,
        )
        self.assertIn(f"fillrandom went from {d['EPYC 7763'][1]} to {e[1]}", self.flat)

    def test_ratios_round_down(self):
        # Every "N.NNx" span in the summary is floor-rounded from the data:
        # rounding to the nearest would show 2.29x where 2.2899 was measured.
        r = [
            v
            for j in self.f.S["jobs"].values()
            if j["cpu"] == "INTEL(R) XEON(R) PLATINUM 8573C"
            for v in j["cells"]["R1"]["l_over_o"]["rate"].values()
        ]
        lo = re.search(
            r"\| Xeon Platinum 8573C \| 1 \| [^|]+ \| (\d\.\d\d)x", self.text
        ).group(1)
        self.assertLessEqual(float(lo), min(r))
        self.assertGreater(float(lo) + 0.01, min(r))

    def test_predictions_all_held(self):
        self.assertIn("**All eight predictions held.**", self.text)
        self.assertEqual(self.text.count("| held |"), 8)

    def test_predictions_table_measured_cells(self):
        m = self.f.measured()
        self.assertEqual(sorted(m), [f"P{i}" for i in range(1, 9)])
        for k, v in m.items():
            with self.subTest(p=k):
                self.assertRegex(
                    self.text, rf"\n\| {k} \| [^\n]* \| {re.escape(v)} \| held \|\n"
                )

    def test_floors_round_down_and_changes_up(self):
        p = self.f.S["predictions"]
        m = p["P2"]["jobs"][0]["margin"]
        self.assertIn(f"m = {self.f.down(100 * m, '.2f')}%", self.f.measured()["P2"])
        self.assertLess(float(self.f.down(100 * m, ".2f")), 100 * m)
        for q in p["P5"]["cells"]:
            self.assertIn(
                f"{self.f.up(100 * abs(q['change']), '.1f')}%", self.f.measured()["P5"]
            )
            self.assertIn(
                f"(floor {self.f.down(100 * q['margin'], '.2f')}%)",
                self.f.measured()["P5"],
            )

    def test_engine_rise_is_p6s_measure(self):
        for q in self.f.S["predictions"]["P6"]["cpus"]:
            self.assertAlmostEqual(
                self.f.engine_rise(q["cpu"], "R1"), q["rise"], places=12
            )

    def test_fillseq_level_only_on_the_xeon(self):
        x, e = (self.f.engine_rise(c, "S1") for c in (self.f.XEON, self.f.EPYC_7763))
        m = self.f.S["predictions"]["P2"]["jobs"][0]["margin"]
        self.assertLess(abs(x - 1), m)
        self.assertGreater(e - 1, m)
        self.assertIn(
            "Against Dec 16, on the two CPU models both runs drew, random writes went up on both; "
            f"sequential writes stayed level on the Xeon 6975P-C (this engine's own fillseq rate "
            f"{self.f.down(x, '.2f')}x Dec 16's) and rose on the EPYC 7763 ({self.f.down(e, '.2f')}x)",
            self.flat,
        )
        self.assertNotIn("sequential writes stayed level:", self.flat)

    def test_dec16_before_figures_round_up(self):
        d16 = self.f.D16
        r = self.f.cell_rates(d16, self.f.XEON, "R1")
        self.assertEqual(
            self.f.dec16_by_cpu()["Xeon 6975P-C"][1], f"{self.f.up(min(r), '.2f')}x"
        )
        self.assertGreaterEqual(float(self.f.up(min(r), ".2f")), max(r))
        readme = flat((ROOT / "README.md").read_text())
        self.assertIn(
            f"rose from Dec 16's {self.f.dec16_by_cpu()['Xeon 6975P-C'][1]} to", readme
        )


if __name__ == "__main__":
    unittest.main()
