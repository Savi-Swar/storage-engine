"""Tests for results/fillbench/2026-12-24-fill-500k-retry/score.py on
made-up job folders shaped as the Dec 22 job.sh leaves them. The Dec 22
scorer's own rules are exercised here through the retry scorer, which
calls it unchanged."""

import importlib.util
import tempfile
import unittest
import json
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
RUN = ROOT / "results/fillbench/2026-12-24-fill-500k-retry"
spec = importlib.util.spec_from_file_location("fill500k_retry_score", RUN / "score.py")
retry = importlib.util.module_from_spec(spec)
spec.loader.exec_module(retry)

C = "c" * 40
EPYC = "AMD EPYC 7763 64-Core Processor"
FAST = "Intel(R) Xeon(R) 6975P-C"
RECORDS = 8_000_000


def row(rate, held_us=2.3, mem_us=1.6, per_group=4.5, cpu_us=11.0):
    secs = RECORDS / rate
    return {
        "records": RECORDS,
        "verified": {"rows": RECORDS},
        "load": {
            "writes_per_sec": rate,
            "secs": secs,
            "cpu": {"process_secs": cpu_us * RECORDS / 1e6},
        },
        "engine_stats": {
            "wp_group_ns": held_us * 1e3 * RECORDS,
            "wp_mem_ns": mem_us * 1e3 * RECORDS,
            "wp_wal_ns": 0.65e3 * RECORDS,
            "wp_groups": RECORDS / per_group,
            "flushes": 31,
            "stalls": 0,
            "stall_micros": 0,
            "group_commits": int(RECORDS / per_group),
            "write_amplification": 4.3,
        },
    }


def job(d, name, b=330_000, c=420_000, cpu=EPYC, c_sha=C, b_sha=retry.B_SHA, rounds=6, s=(570_000, 600_000), c_rates=None, rc_of=None):
    """One job folder: B at `b` and C at `c` writes/s on fillrandom (with a
    little run-to-run spread), `s` the two builds' fillseq rates."""
    j = Path(d) / name
    (j / "rows").mkdir(parents=True)
    (j / "machine.txt").write_text(f"== lscpu\nModel name:                           {cpu}\nCPU(s):  4\n")
    (j / "builds.txt").write_text(f"B {b_sha}\nC {c_sha}\n")
    lines = ["run\tround\tfirst\tbuild\tcell\ttimed\trc\tstart\tsecs\tload_before"]

    def one(rd, first, build, cell, timed):
        nm = ("t" if timed else "") + f"r{rd}-{first}-{build}-{cell}"
        wobble = 1 + 0.004 * ((rd % 3) - 1)
        if cell == "R":
            rate = (b if build == "b" else (c_rates[rd - 1] if c_rates and not timed else c)) * wobble
        else:
            rate = (s[0] if build == "b" else s[1]) * wobble
        r = row(rate) if build == "b" else row(rate, held_us=1.09, mem_us=0.35, per_group=4.35, cpu_us=8.6)
        (j / "rows" / f"{nm}.json").write_text(json.dumps(r) + "\n")
        rc = (rc_of or {}).get(nm, 0)
        lines.append(f"{nm}\t{rd}\t{first}\t{build}\t{cell}\t{int(timed)}\t{rc}\t0\t20\t1 1 1")

    for rd in range(1, rounds + 1):
        first = "b" if rd % 2 else "c"
        for cell in "RS":
            for build in ("b", "c") if first == "b" else ("c", "b"):
                one(rd, first, build, cell, False)
    for rd in (1, 2):
        first = "b" if rd % 2 else "c"
        for build in ("b", "c") if first == "b" else ("c", "b"):
            one(rd, first, build, "R", True)
    (j / "runs.tsv").write_text("\n".join(lines) + "\n")
    (j / "job_rc.txt").write_text("0\n")
    return str(j)


class Retry(unittest.TestCase):
    def six(self, over=None):
        """Six jobs in a fresh folder; `over` maps a job number to keyword
        arguments for that job."""
        over = over or {}
        t = tempfile.TemporaryDirectory()
        self.addCleanup(t.cleanup)
        return [job(t.name, f"job-{i}", **over.get(i, {})) for i in range(1, 7)]

    def test_six_jobs_under_the_bar_do_not_meet_the_row_but_merge(self):
        s = retry.score(self.six(), C)
        self.assertFalse(s["row_met"])
        self.assertEqual(s["jobs_at_target"], 0)
        self.assertTrue(s["P7"])
        self.assertTrue(s["merge_rules_1_2"])
        self.assertEqual(s["c_sha"], C)
        self.assertEqual(s["b_sha"], retry.B_SHA)

    def test_the_row_needs_every_one_of_six_jobs(self):
        at = {"c": 520_000}
        self.assertTrue(retry.score(self.six({i: at for i in range(1, 7)}), C)["row_met"])

    def test_one_job_under_the_bar_fails_the_row(self):
        at = {"c": 520_000}
        over = {i: at for i in range(1, 7)}
        over[4] = {"c": 499_000}
        s = retry.score(self.six(over), C)
        self.assertFalse(s["row_met"])
        self.assertEqual(s["jobs_at_target"], 5)
        self.assertFalse(s["P7"])

    def test_five_jobs_never_meet_the_row_or_merge(self):
        dirs = self.six({i: {"c": 520_000} for i in range(1, 7)})[:5]
        s = retry.score(dirs, C)
        self.assertFalse(s["row_met"])
        self.assertFalse(s["merge_rules_1_2"])
        self.assertIsNone(s["P8"]["lowest_c_R_median"])
        self.assertFalse(s["P8"]["held"])

    def test_the_commit_given_is_c(self):
        """A job built at another commit than --commit has failed C."""
        other = "d" * 40
        s = retry.score(self.six({2: {"c_sha": other}}), C)
        self.assertFalse(s["jobs"][1]["builds_match"])
        self.assertTrue(s["jobs"][1]["c_failed"])
        self.assertFalse(s["merge_rules_1_2"])
        for i in (0, 2, 3, 4, 5):
            self.assertTrue(s["jobs"][i]["builds_match"])

    def test_b_is_main_a70ddcd(self):
        self.assertEqual(retry.B_SHA, "a70ddcdd0a77807340b192a0465fbd395a40b035")
        s = retry.score(self.six({5: {"b_sha": "e" * 40}}), C)
        self.assertTrue(s["jobs"][4]["c_failed"])

    def test_a_short_commit_is_refused(self):
        with self.assertRaises(SystemExit):
            retry.score(self.six(), "c" * 12)
        with self.assertRaises(SystemExit):
            retry.score(self.six(), "C" * 40)

    def test_the_retrys_ranges_are_the_ones_applied(self):
        # C/B here is 420/330 = 1.27 on R: inside the retry's P1, and it
        # would be inside Dec 22's too; P4 (0.35/1.6 = 0.22) is inside the
        # retry's range and far outside Dec 22's 0.80 to 1.60.
        s = retry.score(self.six(), C)
        self.assertTrue(s["predictions"]["P1"]["held"])
        self.assertTrue(s["predictions"]["P4"]["held"])
        self.assertEqual(s["predictions"]["P4"]["cells_inside"], 12)
        self.assertEqual(retry.base.RANGES, retry.RANGES)
        self.assertEqual(retry.base.P7_JOBS, (0, 3))

    def test_a_range_edge_is_inside_and_just_past_it_is_not(self):
        lo, hi = retry.RANGES["P1"]
        for ratio, want in ((hi + 0.03, False), (lo - 0.03, False), ((lo + hi) / 2, True)):
            t = tempfile.TemporaryDirectory()
            self.addCleanup(t.cleanup)
            dirs = [job(t.name, f"job-{i}", c=330_000 * ratio) for i in range(1, 7)]
            self.assertEqual(retry.score(dirs, C)["predictions"]["P1"]["held"], want, ratio)

    def test_p7_counts_jobs_at_the_bar(self):
        at = {"c": 520_000}
        for n, want in ((0, True), (3, True), (4, False)):
            t = tempfile.TemporaryDirectory()
            self.addCleanup(t.cleanup)
            dirs = [job(t.name, f"job-{i}", **(at if i <= n else {})) for i in range(1, 7)]
            s = retry.score(dirs, C)
            self.assertEqual(s["jobs_at_target"], n)
            self.assertEqual(s["P7"], want, n)

    def test_p8_is_the_lowest_job_median(self):
        s = retry.score(self.six({3: {"c": 400_000}, 6: {"c": 520_000}}), C)
        self.assertAlmostEqual(s["P8"]["lowest_c_R_median"], 400_000, delta=1)
        self.assertTrue(s["P8"]["held"])
        s = retry.score(self.six({3: {"c": 384_000, "b": 300_000}}), C)
        self.assertFalse(s["P8"]["held"])
        s = retry.score(self.six({i: {"c": 431_000} for i in range(1, 7)}), C)
        self.assertFalse(s["P8"]["held"])

    def test_the_secondary_claim_reads_only_its_cpu(self):
        fast_met = {"c": 560_000, "b": 430_000, "cpu": FAST}
        s = retry.score(self.six({2: fast_met, 5: fast_met}), C)
        self.assertEqual(s["secondary"]["status"], "met")
        self.assertEqual(s["secondary"]["jobs"], ["job-2", "job-5"])
        self.assertIn("2 of 6 jobs", s["secondary"]["wording"])
        # A met secondary claim never makes the row met.
        self.assertFalse(s["row_met"])

    def test_one_job_on_that_cpu_under_the_bar_fails_the_secondary_claim(self):
        fast_met = {"c": 560_000, "b": 430_000, "cpu": FAST}
        fast_miss = {"c": 490_000, "b": 380_000, "cpu": FAST}
        s = retry.score(self.six({2: fast_met, 5: fast_miss}), C)
        self.assertEqual(s["secondary"]["status"], "not met")

    def test_no_job_on_that_cpu_is_not_tested(self):
        # Jobs at the bar on another CPU do not stand in for it.
        s = retry.score(self.six({1: {"c": 560_000, "b": 430_000}}), C)
        self.assertEqual(s["secondary"]["status"], "not tested")
        self.assertEqual(s["secondary"]["jobs"], [])
        # Nor does the 6973P-C, a different model.
        s = retry.score(self.six({1: {"c": 560_000, "b": 430_000, "cpu": "Intel(R) Xeon(R) 6973P-C"}}), C)
        self.assertEqual(s["secondary"]["status"], "not tested")

    def test_a_failed_c_run_on_that_cpu_fails_the_secondary_claim(self):
        bad = {"c": 560_000, "b": 430_000, "cpu": FAST, "rc_of": {"r3-b-c-R": 1}}
        s = retry.score(self.six({2: bad}), C)
        self.assertTrue(s["jobs"][1]["c_failed"])
        self.assertEqual(s["secondary"]["status"], "not met")
        self.assertFalse(s["merge_rules_1_2"])

    def test_a_gain_inside_the_noise_floor_does_not_merge(self):
        # B's own fillrandom runs spread 0.8% here; C at 1.005x is inside.
        s = retry.score(self.six({4: {"c": 331_600}}), C)
        self.assertFalse(s["jobs"][3]["merge_rule_1"])
        self.assertFalse(s["merge_rules_1_2"])

    def test_a_fillseq_loss_past_the_floor_does_not_merge(self):
        s = retry.score(self.six({1: {"s": (570_000, 540_000)}}), C)
        self.assertTrue(s["jobs"][0]["merge_rule_1"])
        self.assertFalse(s["jobs"][0]["merge_rule_2"])
        self.assertFalse(s["merge_rules_1_2"])

    def test_the_median_of_six_runs_decides_a_job(self):
        rates = [505_000, 505_000, 505_000, 496_000, 496_000, 504_000]
        s = retry.score(self.six({1: {"c_rates": rates, "b": 400_000}}), C)
        self.assertTrue(s["jobs"][0]["row_met_here"])
        rates = [505_000, 505_000, 496_000, 496_000, 496_000, 504_000]
        s = retry.score(self.six({1: {"c_rates": rates, "b": 400_000}}), C)
        self.assertFalse(s["jobs"][0]["row_met_here"])

    def test_the_dec_22_scorer_file_is_the_one_called(self):
        self.assertEqual(
            Path(retry.base.__file__).resolve(),
            (ROOT / "results/fillbench/2026-12-22-fill-500k/score.py").resolve(),
        )
        self.assertEqual(retry.base.TARGET, 500_000)
        self.assertEqual(retry.base.ROUNDS, 6)


if __name__ == "__main__":
    unittest.main()
