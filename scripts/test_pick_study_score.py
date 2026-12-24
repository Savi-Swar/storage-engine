"""Tests for results/pick-study/2026-12-23-scored/score.py, the pick
study's scorer, on made-up rows."""

import importlib.util
import json
import tempfile
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
RUN = ROOT / "results/pick-study/2026-12-23-scored"
spec = importlib.util.spec_from_file_location("pick_score", RUN / "score.py")
score = importlib.util.module_from_spec(spec)
spec.loader.exec_module(score)

GB = 1_000_000_000


def picks(parent_gb, merges=2, over=0, at_target=0):
    """Merging picks from L1 into L2 splitting parent_gb over `merges`,
    the first `over` made under target and the next `at_target` at it."""
    out = [
        {
            "level": 0,
            "out_level": 1,
            "trivial": False,
            "parent_bytes": 0,
            "input_bytes": 1,
            "level_size": 4,
            "level_in_flight": 0,
            "level_target": 4,
        }
    ]
    total = round(parent_gb * GB)
    for i in range(merges):
        share = total // merges + (total % merges if i == 0 else 0)
        if i < over:
            size = 200
        elif i < over + at_target:
            size = 300
        else:
            size = 400
        out.append(
            {
                "level": 1,
                "out_level": 2,
                "trivial": False,
                "parent_bytes": share,
                "input_bytes": 64,
                "level_size": size,
                "level_in_flight": 50,
                "level_target": 250,
            }
        )
    return out


def row(
    wl,
    pick,
    arm,
    seed,
    parent_gb,
    *,
    wa=3.0,
    merges=2,
    over=0,
    at_target=0,
    counter_gb=None,
    flag=None,
):
    p = picks(parent_gb, merges if parent_gb else 0, over, at_target)
    merging = [x for x in p if x["level"] == 1]
    counted = round((parent_gb if counter_gb is None else counter_gb) * GB)
    return {
        "engine": "lsm",
        "workload": wl,
        "seed": seed,
        "compaction_threads": 4,
        "compaction_pick": pick,
        "score_less_in_flight": (arm == "less") if flag is None else flag,
        "records": 1_000_000,
        "ops": 1_000_000,
        "value_size": 1000,
        "threads": 8,
        "run": {
            "after_settle": {
                "process_write_amplification": wa,
                "engine_stats": {
                    "picks": p,
                    "compaction_by_level": [
                        {"compactions": 0, "read_parent_bytes": 0},
                        {"compactions": 1, "read_parent_bytes": 0},
                        {"compactions": len(merging), "read_parent_bytes": counted},
                    ],
                },
            }
        },
    }


def write_attempt(root, name, rows):
    d = Path(root) / name / "rows"
    d.mkdir(parents=True)
    for fname, r in rows:
        (d / fname).write_text(json.dumps(r))


def job(
    wl,
    idx,
    rr=(1.0, 1.0, 0.8, 0.8),
    mn=(1.0, 1.0, 0.8, 0.8),
    wa_base=3.0,
    wa_less=2.9,
    over_less=0,
):
    """One job's 8 rows, in job.sh's order. rr/mn give the L2 parent GB of
    (first base, second base, first change, second change)."""
    if idx % 2:
        cfgs, arms = ("rr", "min"), ("base", "less", "less", "base")
    else:
        cfgs, arms = ("min", "rr"), ("less", "base", "base", "less")
    out, pos = [], 0
    for pick in cfgs:
        vals = rr if pick == "rr" else mn
        b = iter(vals[:2])
        c = iter(vals[2:])
        for arm in arms:
            pos += 1
            v = next(b) if arm == "base" else next(c)
            wa = wa_base if arm == "base" else wa_less
            over = over_less if arm == "less" and v else 0
            out.append(
                (
                    f"{pos}-lsm-4-{pick}-{arm}.json",
                    row(wl, pick, arm, idx, v, wa=wa, over=over),
                )
            )
    return out


def full(tmp, **kw):
    for wl in ("a", "f"):
        for idx in range(1, 7):
            write_attempt(tmp, f"{wl}-{idx}", job(wl, idx, **kw))
    return score.score(score.attempts(tmp))


class ScoreTest(unittest.TestCase):
    def test_a_clean_reduction_meets_every_claim(self):
        with tempfile.TemporaryDirectory() as t:
            out = full(t)
        self.assertEqual(out["C1"], "met")
        self.assertEqual(out["C2_all_cells"], "met")
        for name, c in out["cells"].items():
            self.assertTrue(c["complete"], name)
            self.assertAlmostEqual(c["R"], 0.8, places=6)
            self.assertAlmostEqual(c["R_AA"], 1.0, places=6)
            self.assertEqual(c["C3"], "met")
            self.assertAlmostEqual(c["wa_ratio_median"], 2.9 / 3.0, places=6)
            self.assertEqual(c["runs"], 24)

    def test_r_just_above_the_bar_is_not_met(self):
        with tempfile.TemporaryDirectory() as t:
            out = full(t, rr=(1.0, 1.0, 0.91, 0.91))
        self.assertEqual(out["cells"]["a/lsm-4-rr"]["C2"], "not met")
        self.assertEqual(out["cells"]["a/lsm-4-min"]["C2"], "met")
        self.assertEqual(out["C2_all_cells"], "not met")

    def test_r_at_the_bar_is_met(self):
        with tempfile.TemporaryDirectory() as t:
            out = full(t, mn=(1.0, 1.0, 0.9, 0.9))
        self.assertEqual(out["cells"]["f/lsm-4-min"]["C2"], "met")

    def test_noisy_base_arm_makes_the_cell_inconclusive(self):
        with tempfile.TemporaryDirectory() as t:
            out = full(t, rr=(1.0, 0.8, 0.5, 0.5))
        c = out["cells"]["a/lsm-4-rr"]
        self.assertAlmostEqual(c["R_AA"], 1.25, places=6)
        self.assertTrue(c["C2"].startswith("inconclusive"), c["C2"])

    def test_noise_just_inside_the_band_passes(self):
        with tempfile.TemporaryDirectory() as t:
            out = full(t, rr=(1.0, 1.1, 0.5, 0.5))
        c = out["cells"]["a/lsm-4-rr"]
        self.assertAlmostEqual(c["R_AA"], 1 / 1.1, places=6)
        self.assertEqual(c["C2"], "met")

    def test_no_l2_reads_in_the_base_arm_is_inconclusive(self):
        with tempfile.TemporaryDirectory() as t:
            out = full(t, rr=(0, 0, 0, 0))
        c = out["cells"]["f/lsm-4-rr"]
        self.assertIsNone(c["R"])
        self.assertTrue(c["C2"].startswith("inconclusive"), c["C2"])
        self.assertEqual(c["runs_merging_into_l2"], {"base": 0, "less": 0})

    def test_a_missing_job_index_is_incomplete(self):
        with tempfile.TemporaryDirectory() as t:
            for wl in ("a", "f"):
                for idx in range(1, 7):
                    if (wl, idx) != ("a", 4):
                        write_attempt(t, f"{wl}-{idx}", job(wl, idx))
            out = score.score(score.attempts(t))
        self.assertEqual(out["cells"]["a/lsm-4-rr"]["C2"], "incomplete")
        self.assertEqual(out["cells"]["a/lsm-4-rr"]["C3"], "incomplete")
        self.assertEqual(out["cells"]["f/lsm-4-rr"]["C2"], "met")

    def test_a_second_attempt_adds_its_runs(self):
        with tempfile.TemporaryDirectory() as t:
            for wl in ("a", "f"):
                for idx in range(1, 7):
                    write_attempt(t, f"{wl}-{idx}", job(wl, idx))
            write_attempt(t, "a-1-2", job("a", 1, rr=(1.0, 1.0, 1.0, 1.0)))
            out = score.score(score.attempts(t))
        c = out["cells"]["a/lsm-4-rr"]
        self.assertEqual(c["runs"], 28)
        self.assertAlmostEqual(c["R"], (0.8 * 12 + 2.0) / 14.0, places=6)

    def test_an_over_pick_in_a_change_run_fails_c1(self):
        with tempfile.TemporaryDirectory() as t:
            out = full(t, over_less=1)
        self.assertEqual(out["C1"], "not met")
        self.assertEqual(out["C1_over_picks_in_change_runs"], 48)

    def test_at_target_picks_are_counted_apart(self):
        with tempfile.TemporaryDirectory() as t:
            p = Path(t) / "a-1" / "rows"
            p.mkdir(parents=True)
            f = p / "2-lsm-4-rr-less.json"
            f.write_text(json.dumps(row("a", "rr", "less", 1, 1.0, at_target=1)))
            r = score.run_of(f)
        self.assertEqual((r["over_picks"], r["at_target_picks"]), (0, 1))

    def test_a_trace_that_disagrees_with_the_counter_is_refused(self):
        with tempfile.TemporaryDirectory() as t:
            f = Path(t) / "1-lsm-4-rr-base.json"
            f.write_text(json.dumps(row("a", "rr", "base", 1, 1.0, counter_gb=0.9)))
            with self.assertRaises(score.RowError):
                score.run_of(f)

    def test_a_row_whose_flag_disagrees_with_its_arm_is_refused(self):
        with tempfile.TemporaryDirectory() as t:
            f = Path(t) / "1-lsm-4-rr-less.json"
            f.write_text(json.dumps(row("a", "rr", "less", 1, 1.0, flag=False)))
            with self.assertRaises(score.RowError):
                score.run_of(f)

    def test_a_smoke_sized_row_is_refused(self):
        with tempfile.TemporaryDirectory() as t:
            r = row("a", "rr", "base", 1, 1.0)
            r["records"] = 20_000
            f = Path(t) / "1-lsm-4-rr-base.json"
            f.write_text(json.dumps(r))
            with self.assertRaises(score.RowError):
                score.run_of(f)

    def test_write_amplification_above_one_fails_c3(self):
        with tempfile.TemporaryDirectory() as t:
            out = full(t, wa_less=3.03)
        for c in out["cells"].values():
            self.assertEqual(c["C3"], "not met")


if __name__ == "__main__":
    unittest.main()
