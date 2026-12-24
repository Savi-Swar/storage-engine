"""results/pick-study/2026-12-23-v2/score.py applies its prediction.md as written.

The constants are read from the prediction's table; each rule's edge is
tested on both sides; rows that should be refused are refused.
"""

import copy
import importlib.util
import json
import os
import re
import tempfile
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
V2 = ROOT / "results/pick-study/2026-12-23-v2"
spec = importlib.util.spec_from_file_location("pick_v2_score", V2 / "score.py")
score = importlib.util.module_from_spec(spec)
spec.loader.exec_module(score)

GB = 10**9


def run(l2=0, wa=3.0, over=0, l1=2):
    return {
        "l2_parent_bytes": l2,
        "write_amplification": wa,
        "over_picks": over,
        "l1_picks": l1,
    }


def unit(wl, i, cfg, base, less, attempt="a1"):
    return {
        "workload": wl,
        "index": i,
        "config": cfg,
        "attempt": attempt,
        "base": base,
        "less": less,
    }


def study(fill, n=score.N_INDEXES):
    """Complete units for both workloads; fill(wl, i, cfg) -> (base, less)."""
    out = []
    for wl in score.WORKLOADS:
        for i in range(1, n + 1):
            for cfg in score.CONFIGS:
                b, l = fill(wl, i, cfg)
                out.append(unit(wl, i, cfg, b, l))
    return out


def merging(r_less, wa_b=4.0, wa_l=3.6):
    return lambda wl, i, cfg: (
        [run(GB, wa_b), run(GB, wa_b)],
        [run(int(GB * r_less), wa_l), run(int(GB * r_less), wa_l)],
    )


class Constants(unittest.TestCase):
    def test_every_constant_is_the_prediction_table_value(self):
        text = (V2 / "prediction.md").read_text()
        table = dict(re.findall(r"^\|\s*([A-Z][A-Z_0-9]+)\s*\|\s*([\d.]+)\s*\|$", text, re.M))
        self.assertEqual(
            set(table),
            {
                "N_INDEXES",
                "R_BAR",
                "WA_BAR",
                "ALPHA",
                "MIN_ELIGIBLE",
                "C1_MIN_PICKS",
                "BASE_SPREAD",
                "MIN_NONZERO",
            },
        )
        for k, v in table.items():
            self.assertEqual(getattr(score, k), type(getattr(score, k))(v), k)

    def test_the_power_files_are_for_these_rules(self):
        for flip in ("0.06", "0.15"):
            d = json.loads((V2 / f"power-flip{flip}.json").read_text())
            self.assertEqual(d["indexes"], score.N_INDEXES)
            self.assertEqual(d["flip"], float(flip))
            self.assertEqual(d["sims"], 4000)
            self.assertEqual(d["no_effect"]["all_c2_c3"], 0.0)
        text = (V2 / "prediction.md").read_text()
        d6 = json.loads((V2 / "power-flip0.06.json").read_text())
        d15 = json.loads((V2 / "power-flip0.15.json").read_text())
        for flip, d in (("0.06", d6), ("0.15", d15)):
            row = rf"^\|\s*true x0\.65 cut, FLIP {flip}\s*\|\s*{d['cut_0.65']['all_c2_c3']:.3f}\s*\|"
            self.assertRegex(text, re.compile(row, re.M), flip)
            worst = max(d["no_effect"][k] for k in score.CLAIMS_SIMULATED)
            row = rf"^\|\s*no effect, FLIP {flip}\s*\|\s*0\.000\s*\|\s*{worst:.3f} \("
            self.assertRegex(text, re.compile(row, re.M), flip)


class Addendum(unittest.TestCase):
    def test_power_at_other_cuts_is_the_files(self):
        d = json.loads((V2 / "power-cuts.json").read_text())["all_c2_c3_met"]
        text = (V2 / "prediction.md").read_text()
        from decimal import ROUND_HALF_UP, Decimal

        def r3(x):  # the JSON's decimal value, rounded half up
            return Decimal(str(x)).quantize(Decimal("0.001"), ROUND_HALF_UP)

        for cut in ("0.65", "0.75", "0.85", "0.90"):
            a, b = r3(d[f"flip 0.06, cut x{cut}"]), r3(d[f"flip 0.15, cut x{cut}"])
            row = rf"^\s*\|\s*x{cut}\s*\|\s*{a}\s*\|\s*{b}\s*\|$"
            self.assertRegex(text, re.compile(row, re.M), cut)

    def test_the_pushed_prediction_is_a_prefix(self):
        import subprocess

        pushed = subprocess.run(
            ["git", "show", "2540faa430f6b3416caea0492aa9ccb65ba3190d:results/pick-study/2026-12-23-v2/prediction.md"],
            capture_output=True, cwd=ROOT,
        )
        if pushed.returncode != 0:
            self.skipTest("2540faa not in this clone")
        self.assertTrue((V2 / "prediction.md").read_bytes().startswith(pushed.stdout))


class SignTest(unittest.TestCase):
    def test_exact_values_and_zeros_dropped(self):
        self.assertEqual(score.sign_test_p([-1] * 5), 1 / 32)
        self.assertEqual(score.sign_test_p([-1] * 5 + [0, 0, 0]), 1 / 32)
        self.assertEqual(score.sign_test_p([1] * 5), 1.0)
        self.assertAlmostEqual(score.sign_test_p([-1, -1, 1]), 4 / 8)
        self.assertEqual(score.sign_test_p([]), 1.0)
        self.assertEqual(score.sign_test_p([0, 0]), 1.0)


class C2(unittest.TestCase):
    def test_met_and_the_r_bar_edge_is_inclusive(self):
        v = score.verdicts(study(merging(0.90)))
        self.assertEqual(v["C2-a"], "met")
        self.assertAlmostEqual(v["cells"]["a"]["c2_R"], 0.90)
        v = score.verdicts(study(merging(0.9001)))
        self.assertEqual(v["C2-a"], "not met")

    def test_alpha_edge_is_inclusive(self):
        units = study(merging(0.5))
        p = score.verdicts(units)["cells"]["a"]["c2_p"]
        old = score.ALPHA
        try:
            score.ALPHA = p
            self.assertEqual(score.verdicts(units)["C2-a"], "met")
            score.ALPHA = p * 0.999
            self.assertEqual(score.verdicts(units)["C2-a"], "not met")
        finally:
            score.ALPHA = old

    def test_r_is_pooled_sums_not_a_mean_of_ratios(self):
        # Half the units: base 1 GB, change 0.1 GB; half: base 9 GB, change
        # 9 GB. Mean of ratios 0.55, pooled R = 9.1 / 10 = 0.91.
        def fill(wl, i, cfg):
            if cfg == "lsm-4-rr":
                return [run(GB), run(GB)], [run(GB // 10), run(GB // 10)]
            return [run(9 * GB), run(9 * GB)], [run(9 * GB - 1), run(9 * GB - 1)]

        v = score.verdicts(study(fill))
        self.assertAlmostEqual(v["cells"]["a"]["c2_R"], 0.91, places=6)
        self.assertEqual(v["C2-a"], "not met")

    def test_eligibility_treats_the_arms_alike(self):
        # Only the change runs merged: still eligible.
        def fill(wl, i, cfg):
            return [run(0), run(0)], [run(GB), run(0)]

        v = score.verdicts(study(fill))
        self.assertEqual(v["cells"]["a"]["eligible"], 2 * score.N_INDEXES)
        self.assertEqual(v["C2-a"], "not met")

    def test_base_only_merges_are_eligible_too(self):
        def fill(wl, i, cfg):
            return [run(GB), run(0)], [run(0), run(0)]

        v = score.verdicts(study(fill))
        self.assertEqual(v["cells"]["a"]["eligible"], 2 * score.N_INDEXES)
        self.assertEqual(v["C2-a"], "met")

    def test_min_nonzero_edge(self):
        # Every unit eligible; only n of them differ between arms.
        for n, want in ((score.MIN_NONZERO - 1, "inconclusive"), (score.MIN_NONZERO, "met")):

            def fill(wl, i, cfg, n=n):
                if cfg == "lsm-4-min" and i <= n:
                    return [run(GB), run(GB)], [run(0), run(0)]
                return [run(GB), run(GB)], [run(GB), run(GB)]

            old = score.R_BAR
            try:
                score.R_BAR = 1.0
                v = score.verdicts(study(fill))
            finally:
                score.R_BAR = old
            self.assertEqual(v["C2-a"], want, n)

    def test_min_eligible_edge(self):
        for n_merge, want in (
            (score.MIN_ELIGIBLE - 1, "inconclusive"),
            (score.MIN_ELIGIBLE, "met"),
        ):

            def fill(wl, i, cfg, n=n_merge):
                if cfg == "lsm-4-min" and i <= n:
                    return merging(0.5)(wl, i, cfg)
                return [run(0), run(0)], [run(0), run(0)]

            v = score.verdicts(study(fill))
            self.assertEqual(v["cells"]["a"]["eligible"], n_merge)
            self.assertEqual(v["C2-a"], want, n_merge)

    def test_base_spread_is_counted_not_gated(self):
        def fill(wl, i, cfg):
            return [run(GB), run(2 * GB)], [run(GB // 2), run(GB // 2)]

        v = score.verdicts(study(fill))
        self.assertEqual(v["cells"]["a"]["base_spread_over_bar"], 2 * score.N_INDEXES)
        self.assertEqual(v["C2-a"], "met")


class C3(unittest.TestCase):
    def test_alpha_edge_is_inclusive(self):
        units = study(merging(0.5))
        p = score.verdicts(units)["cells"]["a"]["c3_p"]
        old = score.ALPHA
        try:
            score.ALPHA = p
            self.assertEqual(score.verdicts(units)["C3-a"], "met")
            score.ALPHA = p * 0.999
            self.assertEqual(score.verdicts(units)["C3-a"], "not met")
        finally:
            score.ALPHA = old

    def test_wa_bar_edge_and_mean_not_median(self):
        # All change WA equal to base: no nonzero difference, inconclusive
        # (addendum: fewer than MIN_NONZERO).
        v = score.verdicts(study(merging(0.5, 4.0, 4.0)))
        self.assertEqual(v["C3-a"], "inconclusive")

        # Most units fall a little, a few rise a lot: median below 1,
        # mean above 1, so the sign test passes and WA_BAR fails.
        def fill(wl, i, cfg):
            wa_l = 3.9 if i <= 18 else 6.0
            return [run(GB, 4.0), run(GB, 4.0)], [
                run(GB // 2, wa_l),
                run(GB // 2, wa_l),
            ]

        v = score.verdicts(study(fill))
        self.assertLessEqual(v["cells"]["a"]["c3_p"], score.ALPHA)
        self.assertGreater(v["cells"]["a"]["c3_mean_r"], 1.0)
        self.assertEqual(v["C3-a"], "not met")

    def test_c3_is_a_mean_of_unit_ratios_not_a_ratio_of_means(self):
        # rr units: base 1, change 0.5 (r 0.5); min units: base 10, change
        # 14 (r 1.4). Mean of ratios 0.95; ratio of means 14.5 / 11 > 1.
        def fill(wl, i, cfg):
            b, l = (1.0, 0.5) if cfg == "lsm-4-rr" else (10.0, 14.0)
            return [run(GB, b), run(GB, b)], [run(GB, l), run(GB, l)]

        old = score.ALPHA
        try:
            score.ALPHA = 1.0
            v = score.verdicts(study(fill))
        finally:
            score.ALPHA = old
        self.assertAlmostEqual(v["cells"]["a"]["c3_mean_r"], 0.95)
        self.assertEqual(v["C3-a"], "met")

    def test_c3_reads_every_unit_not_only_eligible_ones(self):
        # Units that never merge carry the whole fall in write amplification.
        def fill(wl, i, cfg):
            if cfg == "lsm-4-rr":
                return [run(0, 4.0), run(0, 4.0)], [run(0, 3.0), run(0, 3.0)]
            return [run(GB, 4.0), run(GB, 4.0)], [run(GB, 4.0), run(GB, 4.0)]

        v = score.verdicts(study(fill))
        self.assertEqual(v["C3-a"], "met")

    def test_c3_min_nonzero_edge(self):
        for n, want in ((score.MIN_NONZERO - 1, "inconclusive"), (score.MIN_NONZERO, "met")):

            def fill(wl, i, cfg, n=n):
                wa_l = 3.0 if (cfg == "lsm-4-min" and i <= n) else 4.0
                return [run(GB, 4.0), run(GB, 4.0)], [run(GB, wa_l), run(GB, wa_l)]

            self.assertEqual(score.verdicts(study(fill))["C3-a"], want, n)

    def test_wa_bar_is_inclusive(self):
        def fill(wl, i, cfg):
            # Units alternate 0.9 and 1.1: mean exactly 1.00, every d nonzero.
            wa_l = 3.6 if (i + (cfg == "lsm-4-rr")) % 2 else 4.4
            return [run(GB, 4.0), run(GB, 4.0)], [run(GB, wa_l), run(GB, wa_l)]

        units = study(fill)
        old = score.ALPHA
        try:
            score.ALPHA = 1.0
            v = score.verdicts(units)
            self.assertAlmostEqual(v["cells"]["a"]["c3_mean_r"], 1.0)
            self.assertEqual(v["C3-a"], "met")
            score.WA_BAR, saved = 0.9999, score.WA_BAR
            try:
                self.assertEqual(score.verdicts(units)["C3-a"], "not met")
            finally:
                score.WA_BAR = saved
        finally:
            score.ALPHA = old


class Completeness(unittest.TestCase):
    def test_a_missing_unit_makes_its_workload_incomplete(self):
        units = study(merging(0.5))
        units = [u for u in units if not (u["workload"] == "f" and u["index"] == 7)]
        v = score.verdicts(units)
        self.assertEqual((v["C2-f"], v["C3-f"]), ("incomplete", "incomplete"))
        self.assertEqual(v["C2-a"], "met")

    def test_each_configuration_must_be_complete(self):
        for cfg in score.CONFIGS:
            units = [
                u
                for u in study(merging(0.5))
                if not (u["workload"] == "a" and u["index"] == 7 and u["config"] == cfg)
            ]
            v = score.verdicts(units)
            self.assertEqual((v["C2-a"], v["C3-a"]), ("incomplete", "incomplete"), cfg)
            self.assertEqual(v["all_c2_c3"], "not called", cfg)

    def test_all_c2_c3_needs_every_claim_met(self):
        # C2 met everywhere; C3-f decided and not met (WA rises in f).
        def fill(wl, i, cfg):
            wa_l = 3.6 if wl == "a" else 4.4
            return [run(GB, 4.0), run(GB, 4.0)], [run(GB // 2, wa_l), run(GB // 2, wa_l)]

        v = score.verdicts(study(fill))
        self.assertEqual((v["C2-a"], v["C2-f"], v["C3-a"], v["C3-f"]), ("met", "met", "met", "not met"))
        self.assertEqual(v["all_c2_c3"], "not met")
        self.assertEqual(score.verdicts(study(merging(0.5)))["all_c2_c3"], "met")

    def test_an_undecided_claim_makes_the_overall_not_called(self):
        # f never merges: C2-f inconclusive (no eligible unit), the rest met.
        def fill(wl, i, cfg):
            if wl == "f":
                return [run(0, 4.0), run(0, 4.0)], [run(0, 3.6), run(0, 3.6)]
            return merging(0.5)(wl, i, cfg)

        v = score.verdicts(study(fill))
        self.assertEqual((v["C2-a"], v["C3-a"], v["C3-f"]), ("met", "met", "met"))
        self.assertEqual(v["C2-f"], "inconclusive")
        self.assertEqual(v["all_c2_c3"], "not called")

    def test_arm_counts_are_reported(self):
        def fill(wl, i, cfg):
            return [run(GB, over=2), run(0, over=0)], [run(GB, over=0), run(GB, over=1)]

        c = score.verdicts(study(fill))["cells"]["a"]
        n = 2 * score.N_INDEXES
        self.assertEqual(c["merging_runs"], {"base": n, "less": 2 * n})
        self.assertEqual(c["over_picks"], {"base": 2 * n, "less": n})

    def test_units_come_from_complete_attempts_only_first_by_name(self):
        def rs(wl, cfg, arms, l2):
            return [
                {
                    "workload": wl,
                    "index": 1,
                    "config": cfg,
                    "arm": a,
                    "pos": k,
                    **run(l2),
                }
                for k, a in enumerate(arms)
            ]

        atts = {
            "a1": rs("a", "lsm-4-rr", ["base", "less", "less"], 5),  # partial
            "a2": rs("a", "lsm-4-rr", ["base", "less", "less", "base"], 7),
            "a3": rs("a", "lsm-4-rr", ["base", "less", "less", "base"], 9),
        }
        units = score.units_of(atts)
        self.assertEqual(len(units), 1)
        self.assertEqual(units[0]["attempt"], "a2")
        self.assertEqual(units[0]["base"][0]["l2_parent_bytes"], 7)


class C1AndAll(unittest.TestCase):
    def _atts(self, over=0, l1=2):
        out = {}
        for i in range(1, score.N_INDEXES + 1):
            rows = []
            for wl in score.WORKLOADS:
                for cfg in score.CONFIGS:
                    for k, arm in enumerate(["base", "less", "less", "base"]):
                        rows.append(
                            {
                                "workload": wl,
                                "index": i,
                                "config": cfg,
                                "arm": arm,
                                "pos": k,
                                **run(
                                    GB if arm == "base" else GB // 2,
                                    4.0 if arm == "base" else 3.5,
                                    over if arm == "less" else 2,
                                    l1,
                                ),
                            }
                        )
            out[f"att{i:02d}"] = rows
        return out

    def test_met(self):
        v = score.score(self._atts())
        self.assertEqual(v["C1"], "met")
        self.assertEqual(v["all"], "met")

    def test_one_over_pick_in_a_change_run(self):
        atts = self._atts()
        atts["att05"][1]["over_picks"] = 1
        v = score.score(atts)
        self.assertEqual(v["C1"], "not met")
        self.assertEqual(v["all"], "not met")

    def test_too_few_l1_picks_is_vacuous(self):
        atts = self._atts(l1=0)
        change = [r for rs in atts.values() for r in rs if r["arm"] == "less"]
        self.assertGreater(len(change), score.C1_MIN_PICKS)
        for r in change[: score.C1_MIN_PICKS - 1]:
            r["l1_picks"] = 1
        v = score.score(atts)
        self.assertEqual(v["c1_l1_picks"], score.C1_MIN_PICKS - 1)
        self.assertEqual(v["C1"], "vacuous")
        self.assertEqual(v["all_c2_c3"], "met")
        self.assertEqual(v["all"], "not called")
        change[-1]["l1_picks"] = 1  # one more reaches the minimum
        self.assertEqual(score.score(atts)["C1"], "met")

    def test_incomplete_and_empty(self):
        atts = self._atts()
        del atts["att03"]
        v = score.score(atts)
        self.assertEqual(v["C1"], "incomplete")
        self.assertEqual(v["all"], "not called")
        self.assertEqual(score.score({})["C1"], "incomplete")


def a_row(arm="less", wl="a", pick="min", seed=3):
    """A valid row: one merging pick from L1 that read 100 parent bytes."""
    less = arm == "less"
    picks = [
        {
            "level": 0,
            "trivial": False,
            "parent_bytes": 0,
            "level_size": 5,
            "level_target": 4,
            "level_in_flight": 0,
            "score": 5 / 4,
        },
        {
            "level": 1,
            "trivial": False,
            "parent_bytes": 100,
            "level_size": 300,
            "level_target": 100,
            "level_in_flight": 50,
            "score": (300 - (50 if less else 0)) / 100,
        },
    ]
    return {
        "engine": "lsm",
        "workload": wl,
        "existing": True,
        "load": None,
        "compaction_threads": 4,
        "compaction_pick": pick,
        "score_less_in_flight": less,
        "records": 1_000_000,
        "ops": 1_000_000,
        "value_size": 1000,
        "threads": 8,
        "seed": seed,
        "run": {
            "after_settle": {
                "process_write_amplification": 3.5,
                "engine_stats": {
                    "picks": picks,
                    "compaction_by_level": [
                        {},
                        {},
                        {"compactions": 1, "read_parent_bytes": 100},
                    ],
                },
            }
        },
    }


class Rows(unittest.TestCase):
    def setUp(self):
        self.d = tempfile.TemporaryDirectory()
        self.addCleanup(self.d.cleanup)

    def write(self, name, row):
        p = Path(self.d.name) / name
        p.write_text(json.dumps(row))
        return p

    def test_a_valid_row(self):
        r = score.run_of(self.write("2-a-lsm-4-min-less.json", a_row()))
        self.assertEqual(
            (r["workload"], r["index"], r["config"], r["arm"], r["pos"]),
            ("a", 3, "lsm-4-min", "less", 2),
        )
        self.assertEqual(
            (r["l2_parent_bytes"], r["merges_into_l2"], r["l1_picks"]), (100, 1, 1)
        )
        self.assertEqual(r["over_picks"], 0)
        b = score.run_of(self.write("1-a-lsm-4-min-base.json", a_row("base")))
        self.assertEqual(b["arm"], "base")

    def test_trivial_l1_picks_count_toward_c1s_floor(self):
        row = a_row()
        row["run"]["after_settle"]["engine_stats"]["picks"].append(
            {"level": 1, "trivial": True, "parent_bytes": 0, "level_size": 300, "level_target": 100,
             "level_in_flight": 0, "score": 3.0}
        )
        r = score.run_of(self.write("1-a-lsm-4-min-less.json", row))
        self.assertEqual((r["l1_picks"], r["merges_into_l2"]), (2, 1))

    def test_over_pick_is_strict(self):
        row = a_row()
        p = row["run"]["after_settle"]["engine_stats"]["picks"][1]
        p["level_in_flight"], p["score"] = 200, 1.0  # at target: not an over-pick
        self.assertEqual(
            score.run_of(self.write("1-a-lsm-4-min-less.json", row))["over_picks"], 0
        )
        p["level_in_flight"], p["score"] = 201, 0.99
        self.assertEqual(
            score.run_of(self.write("1-a-lsm-4-min-less.json", row))["over_picks"], 1
        )

    def test_refused_rows(self):
        def bad(name, row, why):
            with self.assertRaises(score.RowError, msg=why):
                score.run_of(self.write(name, row))

        bad("1-a-lsm-4-min.json", a_row(), "name without an arm")
        bad("1-a-lsm-4-min-less.json", a_row(wl="f"), "workload differs from its name")
        bad("1-a-lsm-4-rr-less.json", a_row(), "configuration differs from its name")
        bad("1-a-lsm-4-min-base.json", a_row(), "arm differs from the row's option")
        row = a_row("base")
        row["score_less_in_flight"] = True  # its scores still the base formula
        bad("1-a-lsm-4-min-base.json", row, "the flag alone differs from the arm")
        for k, v in (
            ("existing", False),
            ("load", {}),
            ("ops", 20_000),
            ("records", 20_000),
            ("threads", 4),
            ("value_size", 100),
            ("compaction_threads", 1),
        ):
            row = a_row()
            row[k] = v
            bad("1-a-lsm-4-min-less.json", row, k)
        row = a_row()
        del row["existing"]
        bad("1-a-lsm-4-min-less.json", row, "no existing field")
        for seed in (0, score.N_INDEXES + 1, "3"):
            bad("1-a-lsm-4-min-less.json", a_row(seed=seed), f"seed {seed!r}")
        row = a_row()
        row["run"]["after_settle"]["engine_stats"]["picks"] = []
        bad("1-a-lsm-4-min-less.json", row, "no pick trace")
        row = a_row()
        del row["run"]["after_settle"]["engine_stats"]["picks"]
        bad("1-a-lsm-4-min-less.json", row, "trace missing")
        # No trace in a run that never merged into L2: the counters agree
        # with an empty trace, so only the trace check refuses it.
        row = a_row()
        s = row["run"]["after_settle"]["engine_stats"]
        s["picks"] = []
        s["compaction_by_level"][2] = {"compactions": 0, "read_parent_bytes": 0}
        bad("1-a-lsm-4-min-less.json", row, "no trace, no merges")
        row = a_row()
        row["run"]["after_settle"]["engine_stats"]["picks"][1]["score"] = (
            3.0  # base formula
        )
        bad("1-a-lsm-4-min-less.json", row, "the option did not reach the engine")
        row = a_row()
        row["run"]["after_settle"]["engine_stats"]["compaction_by_level"][2][
            "read_parent_bytes"
        ] = 99
        bad("1-a-lsm-4-min-less.json", row, "trace and counters disagree")
        row = a_row()
        row["run"]["after_settle"]["engine_stats"]["compaction_by_level"][2][
            "compactions"
        ] = 2
        bad("1-a-lsm-4-min-less.json", row, "merge counts disagree")

    def test_attempts_skip_load_rows_and_need_commit_txt(self):
        att = Path(self.d.name) / "att01"
        (att / "rows").mkdir(parents=True)
        (att / "rows" / "1-a-lsm-4-min-less.json").write_text(json.dumps(a_row()))
        (att / "rows" / "load-a-min.json").write_text("{}")
        with self.assertRaises(score.RowError):
            score.attempts(self.d.name)
        (att / "commit.txt").write_text("x\n")
        got = score.attempts(self.d.name)
        self.assertEqual(list(got), ["att01"])
        self.assertEqual(len(got["att01"]), 1)


class Prediction(unittest.TestCase):
    def test_v1_is_kept_and_withdrawn(self):
        v1 = (ROOT / "results/pick-study/2026-12-23-scored/prediction.md").read_text()
        self.assertIn("withdrawn unscored on 2026-12-23", v1)
        self.assertIn("2026-12-23-v2/prediction.md", v1)

    def test_job_uses_the_prediction_flags_and_offloads_out(self):
        job = (V2 / "job.sh").read_text()
        self.assertIn("--existing --trace-picks --settle-after-run", job)
        self.assertIn(
            "--records 1000000 --value-size 1000 --threads 8 --ops 1000000", job
        )
        self.assertIn("--compaction-threads 4", job)
        self.assertIn('[ "$arm" = less ] && extra="--score-less-in-flight"', job)
        self.assertIn("ARMS=(base less less base)", job)
        self.assertIn("ARMS=(less base base less)", job)
        self.assertNotIn("OUT=$PWD", job)
        self.assertIn("2[0-4]", job)


if __name__ == "__main__":
    unittest.main()
