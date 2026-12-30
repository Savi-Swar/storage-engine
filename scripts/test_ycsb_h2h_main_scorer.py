"""The scorer of the Dec 30 YCSB head-to-head on main
(results/2026-12-30-ycsb-h2h-main/score.py), run on the Dec 16-17 jobs
dressed as this run's, before any scored job exists."""

import importlib.util
import json
import re
import shutil
import statistics
import subprocess
import tempfile
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
DIR = ROOT / "results" / "2026-12-30-ycsb-h2h-main"
FAKE = "f" * 40
# The Dec 16-17 Xeon 6975P-C job of each workload, and its other-model job.
XEON_JOB = {
    "A": "49963570993",
    "B": "49898032217",
    "C": "49840530263",
    "D": "49898126161",
    "E": "49963597547",
    "F": "49963623252",
}
OTHER_JOB = {
    "A": "49975478753",
    "B": "49904278745",
    "C": "49840427726",
    "D": "49904370061",
    "E": "49968688245",
    "F": "49968717483",
}


def load():
    spec = importlib.util.spec_from_file_location("ycsb_main_score", DIR / "score.py")
    m = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(m)
    return m


def flat(text):
    return " ".join(text.split())


class Fixture(unittest.TestCase):
    def setUp(self):
        self.s = load()
        self.tmp = Path(tempfile.mkdtemp())
        self.addCleanup(shutil.rmtree, self.tmp)
        self.s.HERE = self.tmp
        (self.tmp / "runner").mkdir()
        self.order = []

    def source(self, j):
        for jobs in self.s.BASE.values():
            for folder, jj in jobs:
                if jj == j:
                    return ROOT / "results" / folder / "runner" / j
        raise KeyError(j)

    def job(self, w, src, name=None):
        """Copy a Dec 16-17 job as run `name` of workload w: this run's
        command and one commit everywhere."""
        name = name or f"9{len(self.order)}{src}"
        d = self.tmp / "runner" / name
        shutil.copytree(self.source(src), d)
        meta = json.loads((d / "offload.json").read_text())
        old = meta["commit"]
        meta["commit"] = FAKE
        (d / "offload.json").write_text(json.dumps(meta))
        log = d / "offload-log.txt"
        text = re.sub(r"(?m)^cmd: .*$", "cmd: " + self.s.COMMAND[w], log.read_text())
        log.write_text(text)
        for r in (d / "rows").glob("*.json"):
            r.write_text(r.read_text().replace(old, FAKE))
        self.order.append((w, name))
        self.write_order()
        return d

    def write_order(self):
        (self.tmp / "dispatched.txt").write_text(
            "".join(f"{w} {j}\n" for w, j in self.order)
        )

    def six(self, pick=XEON_JOB):
        return {w: self.job(w, pick[w]) for w in self.s.WORKLOADS}


class OnDec16Jobs(Fixture):
    def test_six_xeon_jobs_hold_everything(self):
        self.six()
        out = self.s.score()
        self.assertEqual(out["stopping_rule_problems"], [])
        self.assertEqual(out["failed_jobs"], [])
        self.assertEqual(out["not_measured"], [])
        for k, p in out["predictions"].items():
            with self.subTest(p=k):
                self.assertIs(p["held"], True)
        # Each job compared with itself (A: with both its Xeon jobs).
        self.assertEqual(len(out["predictions"]["Y4"]["pairs"]), 6)
        for x in out["predictions"]["Y5"]["pairs"]:
            if x["workload"] != "A":
                self.assertAlmostEqual(x["change"], 0, places=12)
            self.assertLessEqual(abs(x["change"]), x["margin"])

    def test_the_lowest_ratio_is_b_on_the_xeon(self):
        self.six()
        low = self.s.score()["predictions"]["Y2"]["lowest"]
        self.assertEqual((low["workload"], low["cpu"]), ("B", self.s.XEON))
        self.assertAlmostEqual(low["ratio"], 0.884791246182215, places=12)

    def test_other_models_compare_with_their_own_dec_job(self):
        self.six(OTHER_JOB)
        out = self.s.score()
        pairs = {x["workload"]: x for x in out["predictions"]["Y4"]["pairs"]}
        self.assertEqual(sorted(pairs), list("ABCDEF"))
        self.assertIn("EPYC 7763", pairs["A"]["cpu"])
        self.assertEqual(out["predictions"]["Y2"]["lowest"]["workload"], "C")

    def test_a_model_with_no_dec_job_for_that_workload_has_no_pair(self):
        # B's job lands on the EPYC 9V74 (D's other model): no B pair.
        jobs = dict(XEON_JOB)
        self.order = []
        for w in self.s.WORKLOADS:
            if w == "B":
                d = self.job("B", "49898032217")
                for f in ("machine.txt",):
                    t = (
                        (d / f)
                        .read_text()
                        .replace(
                            "Intel(R) Xeon(R) 6975P-C",
                            "AMD EPYC 9V74 80-Core Processor",
                        )
                    )
                    (d / f).write_text(t)
            else:
                self.job(w, jobs[w])
        pairs = {x["workload"] for x in self.s.score()["predictions"]["Y4"]["pairs"]}
        self.assertEqual(pairs, set("ACDEF"))

    def test_c_runs_without_w(self):
        self.assertNotIn("W=", self.s.COMMAND["C"])
        self.assertTrue(
            self.s.COMMAND["C"].endswith("bash results/2026-12-16-c-at-vcpus/job.sh")
        )
        for w in "ABDEF":
            self.assertIn(f"RUSTUP_TOOLCHAIN=1.100.1 W={w} bash ", self.s.COMMAND[w])

    def test_a_dec_command_fails_like_for_like(self):
        d = self.six()["B"]
        log = d / "offload-log.txt"
        log.write_text(
            log.read_text().replace(
                self.s.COMMAND["B"], "W=B bash results/2026-12-16-bd-at-vcpus/job.sh"
            )
        )
        out = self.s.score()
        j = self.order[1][1]
        self.assertFalse(out["jobs"][j]["like_for_like"]["command"])
        self.assertIn(j, out["failed_jobs"])
        self.assertIs(out["predictions"]["Y7"]["held"], False)
        self.assertIn(
            f"workload B's failed job {j} was not replaced",
            out["stopping_rule_problems"],
        )

    def test_wrong_rustc_fails(self):
        d = self.six()["E"]
        c = d / "rocksdb" / "compile.txt"
        c.write_text(c.read_text().replace("rustc 1.100.1 ", "rustc 1.101.0 "))
        out = self.s.score()
        self.assertIn(self.order[4][1], out["failed_jobs"])
        self.assertFalse(out["jobs"][self.order[4][1]]["like_for_like"]["rustc"])

    def test_other_options_fail(self):
        d = self.six()["D"]
        (f,) = (d / "rocksdb").glob("OPTIONS-*.txt")
        f.write_text(f.read_text().replace("max_open_files=", "max_open_files=1"))
        self.assertFalse(
            self.s.score()["jobs"][self.order[3][1]]["like_for_like"]["options_file"]
        )

    def test_a_row_from_another_commit_fails(self):
        d = self.six()["A"]
        r = min((d / "rows").glob("*.json"))
        r.write_text(r.read_text().replace(FAKE, "e" * 40))
        self.assertFalse(
            self.s.score()["jobs"][self.order[0][1]]["like_for_like"]["rows_commit"]
        )

    def test_an_edited_summary_fails(self):
        d = self.six()["C"]
        s = json.loads((d / "summary.json").read_text())
        s["failed_runs"] = 1
        (d / "summary.json").write_text(json.dumps(s))
        out = self.s.score()
        self.assertFalse(out["jobs"][self.order[2][1]]["summary_matches"])
        self.assertIn(self.order[2][1], out["failed_jobs"])

    def test_a_failed_job_replaced_once_is_scored(self):
        self.six()
        bad = self.tmp / "runner" / self.order[0][1]
        meta = json.loads((bad / "offload.json").read_text())
        meta["rc"] = 1
        (bad / "offload.json").write_text(json.dumps(meta))
        self.job("A", XEON_JOB["A"], name="replacement")
        out = self.s.score()
        self.assertEqual(out["stopping_rule_problems"], [])
        self.assertEqual(out["failed_jobs"], [self.order[0][1]])
        self.assertIn("replacement", out["predictions"]["Y3"]["workloads"]["A"]["job"])

    def test_two_failures_leave_the_workload_unmeasured(self):
        self.six()
        for name in (self.order[5][1],):
            meta = json.loads((self.tmp / "runner" / name / "offload.json").read_text())
            meta["rc"] = 2
            (self.tmp / "runner" / name / "offload.json").write_text(json.dumps(meta))
        d = self.job("F", XEON_JOB["F"], name="replacement")
        meta = json.loads((d / "offload.json").read_text())
        meta["rc"] = 3
        (d / "offload.json").write_text(json.dumps(meta))
        out = self.s.score()
        self.assertEqual(out["not_measured"], ["F"])
        self.assertEqual(out["stopping_rule_problems"], [])
        self.assertNotIn("F", out["predictions"]["Y3"]["workloads"])

    def test_a_short_cell_is_reported_not_scored(self):
        self.six()
        self.s.UNSCORED_BELOW = 31.0  # C4's shortest run phase is 30.8 s, B4's 32.6
        out = self.s.score()
        self.assertEqual(out["unscored_w4"], ["C"])
        self.assertNotIn("C", out["predictions"]["Y1"]["ratios"])
        self.assertNotIn("C", out["predictions"]["Y3"]["workloads"])
        self.assertNotIn(
            "C", {x["workload"] for x in out["predictions"]["Y4"]["pairs"]}
        )

    def test_one_order_outside_its_band_misses(self):
        # E's ratios are 1.1037 and 1.1271: a band from 1.11 holds one order.
        self.six()
        self.s.Y3 = dict(self.s.Y3, E=(1.11, 1.45))
        self.assertIs(
            self.s.score()["predictions"]["Y3"]["workloads"]["E"]["held"], False
        )

    def test_y6_covers_b_c_and_d_only(self):
        self.six()
        self.assertEqual(
            sorted(self.s.score()["predictions"]["Y6"]["workloads"]), ["B", "C", "D"]
        )

    def test_a_failed_run_fails_the_job(self):
        d = self.six()["E"]
        (d / "runs.tsv").write_text(
            (d / "runs.tsv").read_text().replace("\tE4\t0\t", "\tE4\t1\t", 1)
        )
        # summary.json made to agree, so only the failed run can fail the job.
        t = self.s.table("E")
        (d / "summary.json").write_text(json.dumps(t.summarise(t.load(d))))
        out = self.s.score()
        j = self.order[4][1]
        self.assertTrue(out["jobs"][j]["summary_matches"])
        self.assertEqual(out["jobs"][j]["failed_runs"], 1)
        self.assertIn(j, out["failed_jobs"])

    def test_bands_are_read_from_y3(self):
        self.six()
        self.s.Y3 = dict(self.s.Y3, E=(1.2, 1.45))
        y3 = self.s.score()["predictions"]["Y3"]
        self.assertIs(y3["workloads"]["E"]["held"], False)
        self.assertIs(y3["held"], False)

    def test_y1_y2_and_y6_thresholds(self):
        self.six()
        self.s.Y2_MIN = 0.885
        self.s.Y1_MIN = 0.885
        self.s.Y6_MAX = 1.3
        p = self.s.score()["predictions"]
        self.assertIs(p["Y2"]["held"], False)
        self.assertIs(p["Y1"]["held"], False)
        self.assertIs(p["Y6"]["workloads"]["B"]["held"], False)
        self.assertIs(p["Y6"]["workloads"]["C"]["held"], True)


class LikeForLike(Fixture):
    """Y4 and Y5 against a baseline scaled by hand."""

    def scaled(self, w, k):
        real = self.s.baseline

        def fake():
            b = real()
            for v in b.values():
                if v["workload"] == w:
                    c = v["cells"][f"{w}4"]
                    c["ratios"]["rate"] = {
                        o: x * k for o, x in c["ratios"]["rate"].items()
                    }
                    c["rates"]["o"] = {o: x * k for o, x in c["rates"]["o"].items()}
            return b

        self.s.baseline = fake

    def pair(self, out, w, key="Y4"):
        return next(x for x in out["predictions"][key]["pairs"] if x["workload"] == w)

    def test_a_read_workload_higher_beyond_m_misses(self):
        self.six()
        self.scaled("B", 0.8)
        out = self.s.score()
        self.assertIs(self.pair(out, "B")["held"], False)
        self.assertIs(self.pair(out, "B", "Y5")["held"], False)

    def test_a_read_workload_lower_beyond_m_misses(self):
        self.six()
        self.scaled("C", 1.25)
        self.assertIs(self.pair(self.s.score(), "C")["held"], False)

    def test_a_write_workload_higher_holds_and_lower_misses(self):
        self.six()
        self.scaled("A", 0.7)
        self.assertIs(self.pair(self.s.score(), "A")["held"], True)
        self.scaled("F", 1.3)
        self.assertIs(self.pair(self.s.score(), "F")["held"], False)

    def test_margin_is_the_larger_floor(self):
        # A's job is the second Dec 17 Xeon A job (rate floor 5.0%); the
        # other Xeon A job's floor (10.1%) is the larger.
        self.six(dict(XEON_JOB, A="49968659886"))
        out = self.s.score()
        own = out["jobs"][self.order[0][1]]["cells"]["A4"]["floors"]["rate"]
        other = self.s.baseline()["49963570993"]["cells"]["A4"]["floors"]["rate"]
        self.assertLess(own, other)
        self.assertEqual(self.pair(out, "A")["margin"], other)
        self.assertEqual(self.pair(out, "A", "Y5")["margin"], other)

    def test_d_is_a_read_workload(self):
        # D higher beyond m misses (reads must stay level); as a write
        # workload it would hold.
        self.six()
        self.scaled("D", 0.8)
        self.assertIs(self.pair(self.s.score(), "D")["held"], False)

    def test_c_is_a_read_workload(self):
        self.six()
        self.scaled("C", 0.8)
        self.assertIs(self.pair(self.s.score(), "C")["held"], False)

    def test_e_is_a_write_workload(self):
        self.six()
        self.scaled("E", 0.8)
        self.assertIs(self.pair(self.s.score(), "E")["held"], True)


class StoppingRule(unittest.TestCase):
    def setUp(self):
        self.s = load()

    def check(self, order, failed=()):
        return self.s.check_stopping([tuple(x.split()) for x in order], set(failed))

    def test_six_once_each(self):
        self.assertEqual(self.check(["A 1", "B 2", "C 3", "D 4", "E 5", "F 6"]), [])

    def test_first_six_must_be_a_to_f(self):
        self.assertTrue(self.check(["A 1", "A 2", "C 3", "D 4", "E 5", "F 6"], {"1"}))

    def test_rerun_without_failure(self):
        p = self.check(["A 1", "B 2", "C 3", "D 4", "E 5", "F 6", "C 7"])
        self.assertIn("workload C was rerun though 3 did not fail", p)

    def test_unreplaced_failure(self):
        self.assertIn(
            "workload D's failed job 4 was not replaced",
            self.check(["A 1", "B 2", "C 3", "D 4", "E 5", "F 6"], {"4"}),
        )

    def test_three_jobs_for_one_workload(self):
        p = self.check(
            ["A 1", "B 2", "C 3", "D 4", "E 5", "F 6", "A 7", "A 8"], {"1", "7"}
        )
        self.assertIn("workload A has 3 jobs", p)

    def test_nine_jobs(self):
        p = self.check(
            ["A 1", "B 2", "C 3", "D 4", "E 5", "F 6", "A 7", "B 8", "C 9"],
            {"1", "2", "3"},
        )
        self.assertIn("9 jobs, more than 8", p)


class Baseline(unittest.TestCase):
    def test_reproduces_the_committed_dec_scores(self):
        s = load()
        b = s.baseline()
        for w, jobs in s.BASE.items():
            for folder, j in jobs:
                sc = json.loads(
                    (ROOT / "results" / folder / "scored.json").read_text()
                )["jobs"][j]
                for n in "48":
                    c = f"{w}{n}"
                    with self.subTest(job=j, cell=c):
                        old = sc["cells"][c]
                        rate = old["ratios"]["rate"] if "ratios" in old else old["rate"]
                        self.assertEqual(
                            [b[j]["cells"][c]["ratios"]["rate"][o] for o in s.ORDERS],
                            rate,
                        )
                        self.assertEqual(b[j]["cells"][c]["verdicts"], old["verdicts"])
                        self.assertEqual(b[j]["cells"][c]["floors"], old["floors"])
        self.assertEqual(len(b), 13)

    def test_every_dec_job_reports_the_reference_options(self):
        s = load()
        ref = (s.log_options(s.REFERENCE), s.options_file(s.REFERENCE))
        for jobs in s.BASE.values():
            for folder, j in jobs:
                d = ROOT / "results" / folder / "runner" / j
                with self.subTest(job=j):
                    self.assertEqual((s.log_options(d), s.options_file(d)), ref)
                    self.assertTrue(s.compilers(d)["rustc"].startswith(s.RUSTC))


class CodeCheck(unittest.TestCase):
    def setUp(self):
        self.s = load()
        if self.s.code_as_base(self.s.BASE_COMMIT) is None:
            self.skipTest(
                "git cannot compare commits here (an archive copy or a shallow clone)"
            )

    def test_e833031_is_itself(self):
        self.assertIs(self.s.code_as_base(self.s.BASE_COMMIT), True)

    def known(self, c):
        r = subprocess.run(
            ["git", "cat-file", "-e", c], cwd=ROOT, capture_output=True, check=False
        )
        if r.returncode:
            self.skipTest(f"{c[:7]} is not in this clone")

    def test_the_dec_17_code_differs(self):
        self.known("e1b2f9a3ed1775d75b832aadb571622dc9eabdd2")
        self.assertIs(
            self.s.code_as_base("e1b2f9a3ed1775d75b832aadb571622dc9eabdd2"), False
        )

    def test_the_fill_reruns_main_has_the_same_code(self):
        # prediction.md: over these paths e833031 equals c199890.
        self.known("c19989029f72379abc1d6c8e3787c72a88c223b8")
        self.assertIs(
            self.s.code_as_base("c19989029f72379abc1d6c8e3787c72a88c223b8"), True
        )

    def test_code_paths_cover_the_scripts(self):
        for p in (
            "results/2026-12-16-c-at-vcpus/job.sh",
            "results/2026-12-16-bd-at-vcpus/job.sh",
            "results/2026-12-17-aef-at-vcpus/job.sh",
            "scripts/h2h_reads_table.py",
            "scripts/h2h_aef_table.py",
            "scripts/h2h_table.py",
            "src",
        ):
            self.assertIn(p, self.s.CODE_PATHS)


class MainGate(Fixture):
    def test_main_refuses_a_broken_stopping_rule(self):
        self.six()
        self.order = self.order[:5]
        self.write_order()
        shutil.rmtree(
            self.tmp
            / "runner"
            / next(
                p.name
                for p in (self.tmp / "runner").iterdir()
                if p.name not in {j for _, j in self.order}
            )
        )
        self.s.code_as_base = lambda c: True
        with self.assertRaisesRegex(ValueError, "stopping rule broken"):
            self.s.main()
        self.assertFalse((self.tmp / "scored.json").exists())

    def test_main_refuses_other_code(self):
        self.six()
        for answer in (False, None):
            self.s.code_as_base = lambda c, a=answer: a
            with self.assertRaisesRegex(ValueError, "differs from e833031"):
                self.s.main()
        self.assertFalse((self.tmp / "scored.json").exists())

    def test_main_writes_scored_json(self):
        self.six()
        self.s.code_as_base = lambda c: True
        self.assertEqual(self.s.main(), 0)
        self.assertTrue(
            json.loads((self.tmp / "scored.json").read_text())["code_as_e833031"]
        )

    def test_unlisted_results_refuse(self):
        self.six()
        shutil.copytree(
            self.tmp / "runner" / self.order[0][1], self.tmp / "runner" / "stray"
        )
        with self.assertRaisesRegex(ValueError, "not in dispatched.txt"):
            self.s.score()


class PredictionText(unittest.TestCase):
    """score.py's constants say what prediction.md says."""

    @classmethod
    def setUpClass(cls):
        cls.s = load()
        cls.text = flat((DIR / "prediction.md").read_text())

    def test_bands(self):
        for w, (lo, hi) in self.s.Y3.items():
            self.assertIn(f"{w} {lo:.2f} to {hi:.2f}", self.text)

    def test_thresholds(self):
        self.assertIn("at least 1/1.5 (0.667)", self.text)
        self.assertAlmostEqual(self.s.Y1_MIN, 1 / 1.5)
        self.assertIn(f"is at least {self.s.Y2_MIN:.2f}", self.text)
        self.assertIn(f"W4 read p99 ratio is at most {self.s.Y6_MAX:.2f}", self.text)
        self.assertIn(f"At most {self.s.MAX_JOBS} jobs in all", self.text)
        self.assertIn(
            f"under {self.s.UNSCORED_BELOW:.0f} s is reported, not scored", self.text
        )
        self.assertEqual(self.s.READS, "BCD")
        self.assertIn("B, C and D (95 to 100% reads)", self.text)

    def test_reference_and_toolchain(self):
        self.assertIn(f"(`{self.s.REFERENCE.name}`)", self.text)
        self.assertIn("rustc 1.100.1 and GCC 13.3.0", self.text)
        self.assertEqual(self.s.BASE_COMMIT[:7], "e833031")

    def test_baseline_table_matches_the_data(self):
        b = self.s.baseline()
        for w in self.s.WORKLOADS:
            for cpu in {v["cpu"] for v in b.values() if v["workload"] == w}:
                r = [
                    x
                    for v in b.values()
                    if v["workload"] == w and v["cpu"] == cpu
                    for x in v["cells"][f"{w}4"]["ratios"]["rate"].values()
                ]
                with self.subTest(workload=w, cpu=cpu):
                    self.assertIn(f"{min(r):.3f} to {max(r):.3f}", self.text)

    def test_ops(self):
        self.assertIn(
            "A and F 17,000,000, E 4,000,000, B, C and D 40,000,000", self.text
        )
        self.assertEqual(
            self.s.OPS,
            {
                "A": 17_000_000,
                "B": 40_000_000,
                "C": 40_000_000,
                "D": 40_000_000,
                "E": 4_000_000,
                "F": 17_000_000,
            },
        )


class DryRun(unittest.TestCase):
    """dry.sh changes each job script in two lines and checks 2 rounds' rows."""

    @classmethod
    def setUpClass(cls):
        cls.s = load()
        cls.dry = (DIR / "dry.sh").read_text()
        cls.text = flat((DIR / "prediction.md").read_text())

    def edited(self, src):
        lines = (ROOT / src).read_text().splitlines()
        subs = [
            ("ROUNDS=6", "ROUNDS=2", True),
            ("  A) OPS=17000000 ;;", "  A) OPS=1000000 ;;", True),
            ("OPS=40000000", "OPS=2000000", True),
        ]
        out = []
        for line in lines:
            for a, b, whole in subs:
                if line == a:
                    line = b
                    break
            out.append(line)
        return [(x, y) for x, y in zip(lines, out, strict=True) if x != y]

    def test_two_lines_change_in_each_script(self):
        for src in set(self.s.SCRIPT.values()):
            with self.subTest(src=src):
                changed = self.edited(src)
                self.assertEqual(len(changed), 2, changed)
                self.assertIn(("ROUNDS=6", "ROUNDS=2"), changed)

    def test_the_sed_line_is_the_one_tested(self):
        self.assertIn(
            "sed -e 's/^ROUNDS=6$/ROUNDS=2/' -e 's/A) OPS=17000000 ;;/A) OPS=1000000 ;;/'"
            " -e 's/^OPS=40000000$/OPS=2000000/'",
            self.dry,
        )

    def test_two_rounds_write_eight_rows(self):
        # 2 rounds x 2 cells x 2 engines; the scorer's ROWS is 6 rounds' worth.
        self.assertEqual(self.s.ROWS, 6 * 2 * 2)
        self.assertIn('[ "$rows" = 8 ]', self.dry)
        self.assertIn("rc=0 rows=8 runs_failed=0 summary=ok", self.text)

    def test_the_dry_run_covers_each_script(self):
        for src in set(self.s.SCRIPT.values()):
            self.assertIn(src, self.dry)
        self.assertIn("for w in A B C; do", self.dry)

    def test_addendum_numbers(self):
        self.assertIn("1,000,000 operations for A and 2,000,000 for B and C", self.text)
        self.assertIn("at least 2 of the pool's 6 slots stay free", self.text)
        self.assertIn("`-t 40`", self.text)


class Y7Checks(Fixture):
    """Each like-for-like check, broken alone in one job, fails that job and Y7."""

    def broken(self, w, key, edit):
        d = self.six()[w]
        edit(d)
        out = self.s.score()
        j = self.order["ABCDEF".index(w)][1]
        bad = [k for k, v in out["jobs"][j]["like_for_like"].items() if not v]
        self.assertEqual(bad, [key])
        self.assertIn(j, out["failed_jobs"])
        self.assertIs(out["predictions"]["Y7"]["held"], False)

    @staticmethod
    def sub(path, pattern, repl):
        text = path.read_text()
        new = re.sub(pattern, repl, text, count=1, flags=re.MULTILINE)
        assert new != text, pattern
        path.write_text(new)

    def test_gcc(self):
        f = "compile.txt"
        self.broken(
            "A", "gcc", lambda d: self.sub(d / "rocksdb" / f, r"13\.3\.0$", "14.2.0")
        )

    def test_build(self):
        self.broken("B", "build", lambda d: (d / "build.txt").write_text("swcrc\n"))

    def test_log_options(self):
        self.broken(
            "C",
            "log_options",
            lambda d: self.sub(
                d / "rocksdb" / "log-lines.txt",
                r"Options\.paranoid_checks: 1$",
                "Options.paranoid_checks: 0",
            ),
        )

    def test_crc32c(self):
        self.broken(
            "D",
            "crc32c",
            lambda d: self.sub(
                d / "rocksdb" / "log-lines.txt",
                r"Fast CRC32 supported: Supported on x86$",
                "Fast CRC32 supported: Not supported on x86",
            ),
        )

    def test_vcpus(self):
        self.broken(
            "E",
            "vcpus",
            lambda d: self.sub(d / "machine.txt", r"^(CPU\(s\):\s+)4$", r"\g<1>8"),
        )

    def test_cells(self):
        self.broken("F", "cells", lambda d: (d / "cells.txt").write_text("F4 F16\n"))

    def test_ops(self):
        # A job whose rows and ops.txt agree on another count: the summary
        # script reads it, so only the ops check can fail it.
        self.s.OPS = dict(self.s.OPS, A=17_000_001)
        self.broken("A", "ops", lambda d: None)


class JobValidity(Fixture):
    def test_a_missing_row_fails_the_job(self):
        d = self.six()["B"]
        min((d / "rows").glob("*B8.json")).unlink()
        t = self.s.table("B")
        (d / "summary.json").write_text(json.dumps(t.summarise(t.load(d))))
        out = self.s.score()
        j = self.order[1][1]
        self.assertTrue(out["jobs"][j]["summary_matches"])
        self.assertEqual(out["jobs"][j]["rows"], 23)
        self.assertIn(j, out["failed_jobs"])

    def test_no_summary_fails_the_job(self):
        d = self.six()["D"]
        (d / "summary.json").unlink()
        out = self.s.score()
        j = self.order[3][1]
        self.assertIs(out["jobs"][j]["summary_matches"], False)
        self.assertIn(j, out["failed_jobs"])

    def test_two_commits_refuse(self):
        d = self.six()["E"]
        other = "e" * 40
        meta = json.loads((d / "offload.json").read_text())
        meta["commit"] = other
        (d / "offload.json").write_text(json.dumps(meta))
        for r in (d / "rows").glob("*.json"):
            r.write_text(r.read_text().replace(FAKE, other))
        with self.assertRaisesRegex(ValueError, "more than one commit"):
            self.s.score()


class Margins(LikeForLike):
    def rocks_scaled(self, w, k):
        """Dec RocksDB rates of workload w scaled by k, ratios untouched."""
        real = self.s.baseline

        def fake():
            b = real()
            for v in b.values():
                if v["workload"] == w:
                    c = v["cells"][f"{w}4"]
                    c["rates"]["o"] = {o: x * k for o, x in c["rates"]["o"].items()}
            return b

        self.s.baseline = fake

    def test_y5_misses_between_m_and_2m(self):
        self.six()
        m = self.pair(self.s.score(), "B", "Y5")["margin"]
        self.rocks_scaled("B", 1 / (1 + 1.5 * m))
        x = self.pair(self.s.score(), "B", "Y5")
        self.assertGreater(abs(x["change"]), m)
        self.assertLess(abs(x["change"]), 2 * m)
        self.assertIs(x["held"], False)

    def test_y5_holds_inside_m(self):
        self.six()
        m = self.pair(self.s.score(), "B", "Y5")["margin"]
        self.rocks_scaled("B", 1 / (1 + 0.5 * m))
        self.assertIs(self.pair(self.s.score(), "B", "Y5")["held"], True)

    def test_y4_pools_both_xeon_a_jobs(self):
        # A on the Xeon 6975P-C has two Dec 17 jobs. Raise one job's ratios by
        # half: the pooled median of the four per-order ratios moves far
        # enough that this job (a copy of the other) falls below 1 - m, where
        # its own Dec median alone would hold.
        jobs = ("49963570993", "49968659886")
        for mine, other in (jobs, jobs[::-1]):
            with self.subTest(job=mine):
                shutil.rmtree(self.tmp / "runner")
                (self.tmp / "runner").mkdir()
                self.order = []
                self.six(dict(XEON_JOB, A=mine))
                real = load().baseline

                def fake(other=other, real=real):
                    b = real()
                    c = b[other]["cells"]["A4"]
                    c["ratios"]["rate"] = {
                        o: x * 1.5 for o, x in c["ratios"]["rate"].items()
                    }
                    return b

                self.s.baseline = fake
                x = self.pair(self.s.score(), "A")
                b = fake()
                pooled = statistics.median(
                    b[j]["cells"]["A4"]["ratios"]["rate"][o]
                    for j in jobs
                    for o in self.s.ORDERS
                )
                self.assertEqual(x["dec_median"], pooled)
                own = statistics.median(
                    b[mine]["cells"]["A4"]["ratios"]["rate"].values()
                )
                now = [r * x["dec_median"] for r in x["over_dec"]]
                self.assertTrue(all(r / own >= 1 - x["margin"] for r in now))
                self.assertIs(x["held"], False)


class SecondAddendum(unittest.TestCase):
    def test_wording(self):
        text = flat((DIR / "prediction.md").read_text())
        self.assertIn("run at the head Verifier 1 clears", text)
        self.assertIn(
            "over both orders of every Dec 16–17 job of that workload on that model",
            text,
        )
        self.assertIn("a passing replacement still leaves Y7 missed", text)


class DryRunSummaries(unittest.TestCase):
    """The summary scripts on a Dec job cut to its first rounds: two rounds
    (both orders) summarise, one round cannot. So dry.sh's gate can pass."""

    def cut(self, w, rounds):
        s = load()
        src = None
        for jobs in s.BASE.values():
            for folder, j in jobs:
                if j == XEON_JOB[w]:
                    src = ROOT / "results" / folder / "runner" / j
        tmp = Path(tempfile.mkdtemp())
        self.addCleanup(shutil.rmtree, tmp)
        d = tmp / "job"
        shutil.copytree(src, d)
        keep = {f"r{r}-" for r in range(1, rounds + 1)}
        for r in (d / "rows").glob("*.json"):
            if not any(r.name.startswith(k) for k in keep):
                r.unlink()
        lines = (d / "runs.tsv").read_text().splitlines(keepends=True)
        (d / "runs.tsv").write_text(
            lines[0]
            + "".join(x for x in lines[1:] if any(x.startswith(k) for k in keep))
        )
        return s.table(w), d

    def test_two_rounds_summarise(self):
        for w in "ABC":
            with self.subTest(w=w):
                t, d = self.cut(w, 2)
                data = t.load(d)
                self.assertEqual(len(data["rows"]), 8)
                self.assertEqual(data["failed"], [])
                json.dumps(t.summarise(data))

    def test_one_round_cannot(self):
        for w in "ABC":
            with self.subTest(w=w):
                t, d = self.cut(w, 1)
                with self.assertRaises(statistics.StatisticsError):
                    t.summarise(t.load(d))


class ThirdAddendum(unittest.TestCase):
    def test_wording(self):
        text = flat((DIR / "prediction.md").read_text())
        self.assertIn("copies each job script with `ROUNDS=2`", text)
        self.assertIn(
            "a replacement for a failed job is dispatched only after all six first jobs are out",
            text,
        )


if __name__ == "__main__":
    unittest.main()
