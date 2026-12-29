"""Tests for results/fillbench/2026-12-29-leader-spin/score.py on made-up
job folders shaped as the Dec 22 job.sh leaves them (the folder helper is the
Dec 24 retry tests' own). The Dec 22 scorer runs unchanged underneath; these
pin what the leader-spin prediction adds: B, the paired merge rule M1 and M2,
P8 and the per-CPU-model report."""

import importlib.util
import json
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
RUN = ROOT / "results/fillbench/2026-12-29-leader-spin"
spec = importlib.util.spec_from_file_location("leader_spin_score", RUN / "score.py")
ls = importlib.util.module_from_spec(spec)
spec.loader.exec_module(ls)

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


def job(d, name, b=330_000, c=420_000, cpu=EPYC, c_sha=C, b_sha=ls.B_SHA, rounds=6, s=(570_000, 600_000), c_rates=None, rc_of=None):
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


def six(d, **kw):
    return [job(d, f"job-{i}", **kw) for i in range(1, 7)]


def five(d, **kw):
    return [job(d, f"job-{i}", **kw) for i in range(1, 6)]


class LeaderSpinScore(unittest.TestCase):
    def test_a_steady_five_percent_gain_merges_and_the_row_is_not_met(self):
        with tempfile.TemporaryDirectory() as d:
            out = ls.score(six(d, b=420_000, c=441_000), C)
        m = out["merge"]
        self.assertTrue(m["M1"]["held"] and m["M2"]["held"] and m["c_merges_by_rule"])
        self.assertEqual(m["M1"]["rounds"], 36)
        self.assertEqual(m["M1"]["above_1"], 36)
        self.assertAlmostEqual(m["M1"]["median"], 1.05, places=6)
        self.assertFalse(out["row_met"])
        self.assertEqual(out["b_sha"], ls.B_SHA)

    def test_m1_needs_the_median_at_1_02(self):
        with tempfile.TemporaryDirectory() as d:
            out = ls.score(six(d, b=420_000, c=420_000 * 1.019), C)
        self.assertFalse(out["merge"]["M1"]["held"])
        self.assertEqual(out["merge"]["M1"]["above_1"], 36)
        with tempfile.TemporaryDirectory() as d:
            out = ls.score(six(d, b=420_000, c=420_000 * 1.0201), C)
        self.assertTrue(out["merge"]["M1"]["held"])

    def test_m1_needs_27_of_36_rounds_above_1(self):
        b = 420_000
        # Half the rounds 6% up, half 1% down: median 1.025, 18 of 36 above.
        rates = [b * 1.06, b * 0.99] * 3
        with tempfile.TemporaryDirectory() as d:
            out = ls.score(six(d, b=b, c=b * 1.06, c_rates=rates), C)
        m1 = out["merge"]["M1"]
        self.assertGreaterEqual(m1["median"], 1.02)
        self.assertEqual(m1["above_1"], 18)
        self.assertFalse(m1["held"])
        # 5 of 6 rounds up in each job: 30 of 36.
        rates = [b * 1.06] * 5 + [b * 0.99]
        with tempfile.TemporaryDirectory() as d:
            out = ls.score(six(d, b=b, c=b * 1.06, c_rates=rates), C)
        self.assertEqual(out["merge"]["M1"]["above_1"], 30)
        self.assertTrue(out["merge"]["M1"]["held"])

    def test_m2_blocks_a_fillseq_loss_beyond_2_percent(self):
        with tempfile.TemporaryDirectory() as d:
            out = ls.score(six(d, b=420_000, c=441_000, s=(600_000, 600_000 * 0.979)), C)
        self.assertFalse(out["merge"]["M2"]["held"])
        self.assertFalse(out["merge"]["c_merges_by_rule"])
        with tempfile.TemporaryDirectory() as d:
            out = ls.score(six(d, b=420_000, c=441_000, s=(600_000, 600_000 * 0.981)), C)
        self.assertTrue(out["merge"]["M2"]["held"])

    def test_five_jobs_or_a_failed_job_never_merge(self):
        with tempfile.TemporaryDirectory() as d:
            dirs = six(d, b=420_000, c=460_000)
            self.assertFalse(ls.score(dirs[:5], C)["merge"]["c_merges_by_rule"])
        with tempfile.TemporaryDirectory() as d:
            dirs = five(d, b=420_000, c=460_000)
            dirs.append(job(d, "job-6", b=420_000, c=460_000, rc_of={"r3-b-c-R": 1}))
            out = ls.score(dirs, C)
        self.assertFalse(out["merge"]["M1"]["held"])
        self.assertFalse(out["merge"]["c_merges_by_rule"])

    def test_a_missing_pair_blocks_the_merge(self):
        # A failed B run does not fail C, but its round has no pair: M1 and
        # M2 need all 36.
        with tempfile.TemporaryDirectory() as d:
            dirs = five(d, b=420_000, c=460_000) + [job(d, "job-6", b=420_000, c=460_000, rc_of={"r2-c-b-R": 1, "r2-c-b-S": 1})]
            out = ls.score(dirs, C)
        self.assertFalse(out["jobs"][5]["c_failed"])
        self.assertEqual(out["merge"]["M1"]["rounds"], 35)
        self.assertEqual(out["merge"]["M2"]["rounds"], 35)
        self.assertFalse(out["merge"]["M1"]["held"])
        self.assertFalse(out["merge"]["M2"]["held"])

    def test_wrong_builds_fail_c(self):
        for kw in ({"c_sha": "d" * 40}, {"b_sha": "a70ddcdd0a77807340b192a0465fbd395a40b035"}):
            with tempfile.TemporaryDirectory() as d:
                dirs = five(d, b=420_000, c=460_000) + [job(d, "job-6", b=420_000, c=460_000, **kw)]
                out = ls.score(dirs, C)
            self.assertTrue(out["jobs"][5]["c_failed"], kw)
            self.assertFalse(out["merge"]["M1"]["held"], kw)
            self.assertFalse(out["merge"]["M2"]["held"], kw)
            self.assertFalse(out["merge"]["c_merges_by_rule"], kw)
            self.assertIsNone(out["P8"]["lowest_c_R_median"], kw)

    def test_the_row_needs_every_job_at_500k(self):
        with tempfile.TemporaryDirectory() as d:
            self.assertTrue(ls.score(six(d, b=480_000, c=520_000), C)["row_met"])
        with tempfile.TemporaryDirectory() as d:
            dirs = five(d, b=480_000, c=520_000) + [job(d, "job-6", b=470_000, c=495_000)]
            out = ls.score(dirs, C)
        self.assertFalse(out["row_met"])
        self.assertEqual(out["jobs_at_target"], 5)

    def test_p8_is_the_lowest_c_median(self):
        with tempfile.TemporaryDirectory() as d:
            dirs = five(d, b=420_000, c=460_000) + [job(d, "job-6", b=380_000, c=399_000)]
            out = ls.score(dirs, C)
        self.assertAlmostEqual(out["P8"]["lowest_c_R_median"], 399_000, delta=1)
        self.assertFalse(out["P8"]["held"])
        with tempfile.TemporaryDirectory() as d:
            out = ls.score(six(d, b=420_000, c=440_000), C)
        self.assertTrue(out["P8"]["held"])

    def test_each_cpu_model_gets_its_own_median(self):
        with tempfile.TemporaryDirectory() as d:
            dirs = [job(d, f"job-{i}", b=420_000, c=441_000, cpu=EPYC) for i in (1, 2, 3)]
            dirs += [job(d, f"job-{i}", b=600_000, c=660_000, cpu=FAST) for i in (4, 5, 6)]
            out = ls.score(dirs, C)
        bm = out["by_cpu_model"]
        self.assertEqual(set(bm), {EPYC, FAST})
        self.assertEqual(bm[EPYC]["rounds"], 18)
        self.assertAlmostEqual(bm[EPYC]["median_R"], 1.05, places=6)
        self.assertAlmostEqual(bm[FAST]["median_R"], 1.10, places=6)

    def test_pairs_are_within_a_round(self):
        b = 400_000
        rates = [b * x for x in (1.01, 1.02, 1.03, 1.04, 1.05, 1.06)]
        with tempfile.TemporaryDirectory() as d:
            out = ls.score([job(d, "job-1", b=b, c=b, c_rates=rates)], C)
        got = out["merge"]["pairs_R"]["job-1"]
        self.assertEqual([round(x, 6) for x in got], [1.01, 1.02, 1.03, 1.04, 1.05, 1.06])

    def test_the_scorer_restates_the_prediction(self):
        import re

        text = (RUN / "prediction.md").read_text()
        self.assertIn(f"**B** is main {ls.B_SHA}, passed as B_SHA.", text)
        self.assertIn(f"`B_SHA={ls.B_SHA}`", text)
        self.assertEqual(ls.B_SHA, "343b756689a924f36a9a2608f1c3b983cf66b1e9")
        table = dict(re.findall(r"^\| (P[1-6]) \| [^|]+ \| ([0-9.]+ to [0-9.]+) \|$", text, re.M))
        self.assertEqual(set(table), {f"P{i}" for i in range(1, 7)})
        for p, rng in table.items():
            lo, hi = (float(x) for x in rng.split(" to "))
            self.assertEqual(ls.RANGES[p], (lo, hi), p)
        p7 = re.search(r"^\| P7 \| [^|]+ \| (\d+) to (\d+) of the 6 \|$", text, re.M)
        self.assertEqual(ls.P7_JOBS, (int(p7[1]), int(p7[2])))
        p8 = re.search(r"^\| P8 \| [^|]+ \| ([0-9,]+) to ([0-9,]+) writes/s \|$", text, re.M)
        self.assertEqual(ls.P8_RANGE, tuple(int(x.replace(",", "")) for x in (p8[1], p8[2])))
        flat = " ".join(text.split())
        m1 = re.search(r"of the (\d+) paired fillrandom rounds .*? the median is at least ([0-9.]+) and C/B is above 1 in at least (\d+)\.", flat)
        self.assertEqual((ls.M1_ROUNDS, ls.M1_MEDIAN, ls.M1_ABOVE), (int(m1[1]), float(m1[2]), int(m1[3])))
        m2 = re.search(r"Of the (\d+) paired fillseq rounds, the median is at least ([0-9.]+)\.", flat)
        self.assertEqual((ls.M1_ROUNDS, ls.M2_MEDIAN), (int(m2[1]), float(m2[2])))
        # And the literal values, so a change to both files at once shows.
        self.assertEqual(
            (ls.RANGES, ls.P7_JOBS, ls.P8_RANGE, ls.M1_MEDIAN, ls.M1_ABOVE, ls.M1_ROUNDS, ls.M2_MEDIAN),
            (
                {"P1": (0.97, 1.17), "P2": (0.85, 1.20), "P3": (0.80, 1.10), "P4": (0.85, 1.15), "P5": (0.83, 1.03), "P6": (0.92, 1.10)},
                (0, 3), (400_000, 480_000), 1.02, 27, 36, 0.98,
            ),
        )

    def test_this_predictions_ranges_are_the_ones_applied(self):
        # P1 0.97 to 1.17 (Dec 22's was 1.25 to 1.80), P6 0.92 to 1.10, P7 0 to 3 jobs (Dec 22's 3 to 6).
        with tempfile.TemporaryDirectory() as d:
            out = ls.score(six(d, b=420_000, c=462_000, s=(600_000, 630_000)), C)
        self.assertTrue(out["predictions"]["P1"]["held"])
        self.assertTrue(out["predictions"]["P6"]["held"])
        self.assertTrue(out["P7"])
        with tempfile.TemporaryDirectory() as d:
            out = ls.score(six(d, b=420_000, c=504_000, s=(600_000, 690_000)), C)
        self.assertFalse(out["predictions"]["P1"]["held"])
        self.assertFalse(out["predictions"]["P6"]["held"])
        with tempfile.TemporaryDirectory() as d:
            dirs = [job(d, f"job-{i}", b=480_000, c=520_000) for i in (1, 2, 3, 4)]
            dirs += [job(d, f"job-{i}", b=420_000, c=441_000) for i in (5, 6)]
            out = ls.score(dirs, C)
        self.assertEqual(out["jobs_at_target"], 4)
        self.assertFalse(out["P7"])

    def test_m1_edge_at_27_of_36(self):
        b = 420_000
        up, down = b * 1.06, b * 0.99
        five_up = [up] * 5 + [down]
        four_up = [up] * 4 + [down] * 2
        with tempfile.TemporaryDirectory() as d:
            dirs = [job(d, f"job-{i}", b=b, c=up, c_rates=five_up) for i in (1, 2, 3)]
            dirs += [job(d, f"job-{i}", b=b, c=up, c_rates=four_up) for i in (4, 5, 6)]
            out = ls.score(dirs, C)
        self.assertEqual(out["merge"]["M1"]["above_1"], 27)
        self.assertTrue(out["merge"]["M1"]["held"])
        with tempfile.TemporaryDirectory() as d:
            dirs = [job(d, f"job-{i}", b=b, c=up, c_rates=five_up) for i in (1, 2)]
            dirs += [job(d, f"job-{i}", b=b, c=up, c_rates=four_up) for i in (3, 4, 5, 6)]
            out = ls.score(dirs, C)
        self.assertEqual(out["merge"]["M1"]["above_1"], 26)
        self.assertFalse(out["merge"]["M1"]["held"])

    def test_dec22_rules_are_reported_over_every_job(self):
        with tempfile.TemporaryDirectory() as d:
            self.assertTrue(ls.score(six(d, b=420_000, c=462_000), C)["dec22_rules_in_every_job"])
        with tempfile.TemporaryDirectory() as d:
            # One job's gain (0.3%) is under its noise floor (the fixture's spread).
            dirs = five(d, b=420_000, c=462_000) + [job(d, "job-6", b=420_000, c=420_000 * 1.003)]
            out = ls.score(dirs, C)
        self.assertFalse(out["jobs"][5]["merge_rule_1"])
        self.assertFalse(out["dec22_rules_in_every_job"])

    def test_the_commit_must_be_a_full_sha(self):
        with tempfile.TemporaryDirectory() as d:
            dirs = six(d)
            for bad in ("c" * 39, "C" * 40, "g" * 40):
                with self.assertRaises(SystemExit):
                    ls.score(dirs, bad)

    def test_the_command_line_writes_json(self):
        with tempfile.TemporaryDirectory() as d:
            dirs = six(d, b=420_000, c=441_000)
            p = subprocess.run(
                [sys.executable, "-I", str(RUN / "score.py"), "--commit", C, *dirs],
                capture_output=True, text=True, check=True,
            )
        out = json.loads(p.stdout)
        self.assertTrue(out["merge"]["c_merges_by_rule"])
        self.assertEqual(out["c_sha"], C)

    def test_the_committed_dec24_jobs_are_not_this_change(self):
        # Wired to real folders: their builds name another B and C, so C
        # failed in every job and nothing merges.
        dirs = sorted(str(p) for p in (ROOT / "results/fillbench/2026-12-24-fill-500k-retry/scored").iterdir())
        out = ls.score(dirs, C)
        self.assertEqual(len(out["jobs"]), 6)
        self.assertTrue(all(j["c_failed"] for j in out["jobs"]))
        self.assertFalse(out["merge"]["c_merges_by_rule"])
        self.assertFalse(out["row_met"])

    def test_the_exploration_table_matches_the_prediction(self):
        p = subprocess.run(
            [sys.executable, "-I", str(RUN / "explore/table.py")], capture_output=True, text=True, check=True
        )
        lm = json.loads(p.stdout)["lmax_over_base"]
        self.assertEqual(lm, {"rounds": 15, "min": 0.9829, "median": 1.0533, "max": 1.1598, "above_1": 14})
        o = json.loads(p.stdout)["others"]
        self.assertEqual(o["f*lmax"], {"rounds": 33, "min": 0.868, "max": 1.2129, "slower_than_lmax": "29 of 33"})
        self.assertEqual(o["l32"], {"rounds": 6, "min": 0.8993, "max": 1.0755})
        self.assertEqual(o["f32"], {"rounds": 6, "min": 0.9522, "max": 1.1222})


    def test_the_committed_score_is_what_score_py_gives_for_the_jobs(self):
        jobs = [RUN / "scored" / f"job-{i}" for i in range(1, 7)]
        got = ls.score(jobs, "bb7562dbd730269a90c45fcb60504711bad4f284")
        want = json.loads((RUN / "scored.json").read_text())
        self.assertEqual(json.loads(json.dumps(got)), want)

    def test_the_outcome_states_what_figures_py_prints(self):
        p = subprocess.run([sys.executable, "-I", str(RUN / "figures.py")], capture_output=True, text=True, check=True)
        d = json.loads(p.stdout)
        text = " ".join((RUN / "outcome.md").read_text().split())
        lo, hi = d["c_R_median"]
        self.assertIn(f"C's fillrandom medians were {lo:,.0f} to {hi:,.0f} writes/s", text)
        lo, hi = d["b_R_median"]
        self.assertIn(f"Main's own medians in the same jobs were {lo:,.0f} to {hi:,.0f}.", text)
        m1 = d["M1"]
        self.assertIn(f"C/B had a median of {m1['median']:.4f} and was above 1 in {m1['above_1']}", text)
        self.assertIn(f"had a median of {d['M2']['median']:.4f}", text)
        self.assertEqual((d["row_met"], d["jobs_at_target"], d["c_merges_by_rule"], d["dec22_rules_in_every_job"]), (False, 2, True, False))
        held = {"P1": "yes, 12 of 12 cells", "P5": "yes, 12 of 12"}
        for p_, v in d["predictions"].items():
            row = f"| {v['min']:.3f} to {v['max']:.3f} | " + (held[p_] if v["held"] else f"no, {v['inside']} of 12") + " |"
            self.assertIn(row, text, p_)
        self.assertIn(f"| P8 | lowest job's C fillrandom median | 400,000 to 480,000 | {d['P8']['lowest_c_R_median']:,.0f} | yes |", text)
        g = d["groups"]
        self.assertIn(f"averaged {g['timed_b']['min']:.2f} to {g['timed_b']['max']:.2f} records per group, and C's {g['timed_c']['min']:.2f} to {g['timed_c']['max']:.2f}", text)
        bo, co = d["pairs_R_by_order"]["B first"], d["pairs_R_by_order"]["C first"]
        self.assertEqual((bo["rounds"], co["rounds"]), (18, 18))
        self.assertIn(
            f"in B-first rounds the paired median was {bo['median']:.3f} ({bo['above_1']} of 18 above 1), "
            f"and in C-first rounds {co['median']:.3f} ({co['above_1']} of 18)",
            text,
        )
        held = d["timed_b_held_ns"]
        self.assertIn(f"{held[-1]:,.0f} ns held per write", text)
        self.assertIn(f"{held[0]:,.0f} to {held[-2]:,.0f} ns in every other B timed run", text)
        self.assertEqual(ls.RANGES["P2"], (0.85, 1.20))
        for r in d["job_rows"]:
            row = (
                f"| {r['job'].split('-')[1]} | {r['run']} | {r['cpu']} | {100 * r['floor']:.1f}% | "
                f"{r['b']:,.0f} | {r['c']:,.0f} | {'yes' if r['at_target'] else 'no'} |"
            )
            self.assertIn(row, text)
        lo, hi = d["floors_rules_held"]
        self.assertIn(f"held in the three EPYC 7763 jobs (floors {100 * lo:.1f}% to {100 * hi:.1f}%)", text)
        self.assertEqual({r["cpu"] for r in d["job_rows"] if all(r["rules"])}, {"AMD EPYC 7763"})
        self.assertEqual(sum(all(r["rules"]) for r in d["job_rows"]), 3)
        lo, hi = d["floors_rule1_failed"]
        self.assertIn(f"Rule 1 failed in the other three, whose floors were {100 * lo:.1f}% to {100 * hi:.1f}%", text)
        o = d["P2_outside"]
        self.assertIn(f"{o['min']:.2f}x to {o['max']:.2f}x as long per write in {o['cells']} of 12 cells (P2)", text)
        i = d["P2_inside"]
        self.assertEqual((i["job"], i["order"]), ("job-4", "B first"))
        self.assertIn(f"P2's one cell inside its range ({i['value']:.3f}, the 9V74 job's B-first order)", text)
        self.assertIn(f"{i['b_held_ns']:,.0f} ns held per write, against {i['b_held_ns_other_order']:,.0f} ns in that job's other order", text)
        at = sorted((r["c"] for r in d["job_rows"] if r["at_target"]), reverse=True)
        self.assertIn(f"both on AMD EPYC 9V45s ({at[0]:,.0f} and {at[1]:,.0f})", text)
        under = d["under_target"]
        self.assertIn(f"Four were under it ({under[0]:,} to {under[-1]:,}", text)
        a, b = d["pairs_R_range"]
        c, e = d["pairs_S_range"]
        self.assertIn(f"Paired rounds ranged {a:.3f} to {b:.3f} on fillrandom and {c:.3f} to {e:.3f} on fillseq", text)
        for r in d["job_rows"]:
            run_txt = (RUN / "scored" / r["job"] / "offload_run.txt").read_text()
            self.assertIn(f"offload run {r['run']} ", run_txt)
            self.assertEqual((RUN / "scored" / r["job"] / "job_rc.txt").read_text().strip(), "0")
        p4, p6 = d["predictions"]["P4"], d["predictions"]["P6"]
        self.assertIn(f"memtable time under the lock per record was {p4['min']:.3f}x to {p4['max']:.3f}x (P4)", text)
        self.assertIn(f"fillseq gained more than predicted (P6, {p6['min']:.3f} to {p6['max']:.3f})", text)
        self.assertIn(f"why fillrandom still rose about {round(100 * (d['M1']['median'] - 1))}% with more", text)
        created, completed = {}, {}
        for r in d["job_rows"]:
            first, second = (RUN / "scored" / r["job"] / "offload_run.txt").read_text().splitlines()
            created[r["job"]] = first.split(" created ")[1].strip()
            completed[r["job"]] = second.split(" completed ")[1].strip()
        hm = lambda s: s[11:19]  # noqa: E731
        w1 = [created[f"job-{i}"] for i in (1, 2, 3)]
        w2 = [created[f"job-{i}"] for i in (4, 5, 6)]
        done1 = max(completed[f"job-{i}"] for i in (1, 2, 3))
        self.assertLess(done1, min(w2), "the second wave went out before the first returned")
        self.assertIn(
            f"runs for jobs 1 to 3 were created at {hm(min(w1))}Z to {hm(max(w1))}Z and completed by {hm(done1)}Z, "
            f"and runs for jobs 4 to 6 were created at {hm(min(w2))}Z to {hm(max(w2))}Z",
            text,
        )
        self.assertIn("(job 162697948427) completed at 18:19:54Z", text)
        self.assertLess("2026-12-29T18:19:54Z", min(w1), "a scored run was created before CI's Linux test passed")
        self.assertIn("had failed at 18:12:53Z", text)
        for model, v in d["by_cpu_model"].items():
            short = model.split(" Processor")[0].rsplit(" ", 1)[0]
            self.assertIn(f"{short} {v['median_R']:.3f} ({v['min_R']:.3f} to {v['max_R']:.3f}, {v['rounds']}", text, model)

if __name__ == "__main__":
    unittest.main()
