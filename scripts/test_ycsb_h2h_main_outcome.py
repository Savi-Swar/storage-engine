"""The Dec 30 YCSB rerun's committed outcome
(results/2026-12-30-ycsb-h2h-main/): scored.json is what score.py makes of
the committed runner files, and outcome.md, the README sentence and the
audit row show figures.py's numbers, rounded against this engine."""

import importlib.util
import json
import subprocess
import sys
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
DIR = ROOT / "results" / "2026-12-30-ycsb-h2h-main"
sys.path.insert(0, str(ROOT / "scripts"))
from check_readme_numbers import down, up


def load(name):
    spec = importlib.util.spec_from_file_location(
        f"ycsb_main_{name}", DIR / f"{name}.py"
    )
    m = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(m)
    return m


def flat(text):
    return " ".join(text.split())


def jobs():
    return [
        line.split()
        for line in (DIR / "dispatched.txt").read_text().splitlines()
        if line.strip() and not line.startswith("#")
    ]


class Committed(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.f = load("figures")
        cls.saved = json.loads((DIR / "scored.json").read_text())
        cls.outcome = (DIR / "outcome.md").read_text()
        cls.readme = flat((ROOT / "README.md").read_text())

    def test_six_jobs_one_per_workload_in_order(self):
        self.assertEqual([w for w, _ in jobs()], list("ABCDEF"))
        self.assertEqual(sorted(j for _, j in jobs()), sorted(self.saved["jobs"]))

    def test_every_dispatched_job_is_kept_whole(self):
        # score.py reads offload.log; *.log is gitignored, so a job copied
        # without -f would score in this checkout and fail in a clone.
        for _, j in jobs():
            with self.subTest(job=j):
                d = DIR / "runner" / j
                for f in (
                    "offload.log",
                    "logs/bench-tests.log",
                    "logs/build.log",
                    "logs/summary.log",
                    "machine.txt",
                    "summary.json",
                    "rocksdb/OPTIONS-000007.txt",
                ):
                    self.assertTrue((d / f).is_file(), f)
                self.assertEqual(len(list((d / "rows").glob("*.json"))), 24)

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
        got = json.loads(json.dumps(load("score").score(), sort_keys=True))
        self.assertIs(self.saved["code_as_e833031"], True)
        # Where git cannot compare (an archive copy, a shallow clone) the
        # scorer says None; everything else must match.
        if got["code_as_e833031"] is None:
            got["code_as_e833031"] = True
        self.assertEqual(got, self.saved)
        self.assertEqual(self.saved["stopping_rule_problems"], [])
        self.assertEqual(self.saved["failed_jobs"], [])
        self.assertEqual(self.saved["not_measured"], [])
        self.assertEqual(self.saved["unscored_w4"], [])

    def test_jobs_ran_at_the_pinned_head(self):
        self.assertEqual(
            self.saved["commit"], "af94e371173faf9ee61d340969c26f7908f0e31d"
        )

    def test_which_predictions_held(self):
        held = {k: v["held"] for k, v in self.saved["predictions"].items()}
        self.assertEqual(
            held,
            {
                "Y1": True,
                "Y2": True,
                "Y3": False,
                "Y4": True,
                "Y5": False,
                "Y6": True,
                "Y7": True,
            },
        )
        y3 = self.saved["predictions"]["Y3"]["workloads"]
        self.assertEqual([w for w in "ABCDEF" if not y3[w]["held"]], ["A", "C"])
        self.assertLess(max(y3["A"]["ratios"]), y3["A"]["band"][0])
        self.assertGreater(min(y3["C"]["ratios"]), y3["C"]["band"][1])
        y5 = self.saved["predictions"]["Y5"]["pairs"]
        self.assertEqual([x["workload"] for x in y5 if not x["held"]], ["B"])

    def test_tables_are_figures_output(self):
        self.assertIn(self.f.job_table(), self.outcome)
        self.assertIn(self.f.predictions_table(), self.outcome)

    def test_lead_is_the_lowest_w4_ratio(self):
        w4 = [
            (r, v["workload"], v["cpu"])
            for v in self.saved["jobs"].values()
            for r in v["cells"][v["workload"] + "4"]["ratios"]["rate"].values()
        ]
        r, w, cpu = min(w4)
        self.assertEqual((w, cpu), ("A", "AMD EPYC 9V45 96-Core Processor"))
        lead = flat(self.outcome.split("\n\n")[1])
        self.assertIn(f"0.88x to {down(r, '.2f')}x", lead)
        self.assertIn("YCSB A on an AMD EPYC 9V45", lead)
        self.assertIn(f"RocksDB ran at {up(1 / r, '.2f')} times", lead)
        self.assertEqual(down(r, ".2f"), "0.83")
        self.assertEqual(up(1 / r, ".2f"), "1.20")

    def test_lowest_is_below_dec_16_and_17s(self):
        dec = json.loads(
            (ROOT / "results/2026-12-17-aef-at-vcpus/scored.json").read_text()
        )["roadmap"]["lowest"]["ratio"]
        self.assertEqual(down(dec, ".2f"), "0.88")
        self.assertLess(self.saved["predictions"]["Y2"]["lowest"]["ratio"], dec)

    def test_lowest_model_is_new_for_its_workload(self):
        for w in "AC":
            (v,) = [v for v in self.saved["jobs"].values() if v["workload"] == w]
            before = {
                b["cpu"] for b in self.saved["baseline"].values() if b["workload"] == w
            }
            self.assertNotIn(v["cpu"], before, w)

    def test_readme_sentence_is_figures_output(self):
        self.assertIn(self.f.readme_sentence(), self.readme)
        self.assertNotIn("the lowest ratio 0.88x", self.readme)

    def test_befores_round_up_and_spans_down(self):
        for x in self.saved["predictions"]["Y4"]["pairs"]:
            w = x["workload"]
            r = list(self.f.cell(w)["ratios"]["rate"].values())
            text = self.f.beside(w)
            self.assertTrue(text.startswith(down(min(r), ".2f") + "x"), text)
            self.assertIn(f": {up(x['dec_median'], '.2f')}x)", text)
        self.assertIn("B 1.02x to 1.04x (Dec 16: 1.06x)", self.readme)
        self.assertIn("F 1.00x to 1.01x (Dec 17: 0.95x)", self.readme)

    def test_dec_dates_match_the_folders(self):
        self.assertEqual(self.f.dec_date("49904278745"), "Dec 16")
        self.assertEqual(self.f.dec_date("49898126161"), "Dec 16")
        self.assertEqual(self.f.dec_date("49963597547"), "Dec 17")
        self.assertEqual(self.f.dec_date("49963623252"), "Dec 17")

    def test_dec_sentences_carry_their_commits(self):
        for folder, phrase in (
            (
                "2026-12-16-rocksdb-reads-hwcrc-long",
                "on 6 more runners (Dec 16 at commit ",
            ),
            ("2026-12-16-c-at-vcpus", "the runners' vCPU count (Dec 16 at commit "),
            ("2026-12-16-bd-at-vcpus", "On B and D at 4 threads (Dec 16 at commit "),
            (
                "2026-12-17-aef-at-vcpus",
                "On A, E and F at 4 threads (Dec 17 at commit ",
            ),
        ):
            sha = json.loads((ROOT / "results" / folder / "scored.json").read_text())[
                "commit"
            ]
            self.assertIn(phrase + sha[:7], self.readme, folder)

    def test_y5_note_rounds_rocksdbs_change_up(self):
        (b,) = [
            x for x in self.saved["predictions"]["Y5"]["pairs"] if x["workload"] == "B"
        ]
        self.assertIn(
            f"RocksDB's own rate was {up(b['change'], '.1%')} above Dec 16's, beyond that job's {down(b['margin'], '.1%')} floor",
            self.readme,
        )

    def test_the_audit_row(self):
        audit = (ROOT / "docs/rocksdb-build-audit.md").read_text()
        rows = [l for l in audit.splitlines() if "`2026-12-30-ycsb-h2h-main`" in l]
        self.assertEqual(len(rows), 1)
        self.assertTrue(rows[0].endswith("| current |"))
        self.assertNotIn("### Pending", audit)
        self.assertIn(f"run phases of {self.f.run_phases()} at 4 threads", rows[0])
        cpus = rows[0].split(" | ")[2].split(", ")
        names = {
            "AMD EPYC 9V45 96-Core Processor": "AMD EPYC 9V45",
            "AMD EPYC 7763 64-Core Processor": "AMD EPYC 7763",
            "Intel(R) Xeon(R) 6975P-C": "Xeon 6975P-C",
        }
        self.assertEqual(
            sorted(cpus), sorted({names[v["cpu"]] for v in self.saved["jobs"].values()})
        )


if __name__ == "__main__":
    unittest.main()
