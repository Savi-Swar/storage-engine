"""The amp-20 retry's outcome: summary.json is the frozen scorer's output
over the committed rows, analysis.json regenerates from them, every table
in outcome.md is the one analyse.py renders, and the verdict lines and
the figures its prose states are the ones in those two files."""

import importlib.util
import json
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
DIR = ROOT / "results" / "amp-20" / "2026-12-24-retry"
SHA = "2b20a574b734bc9bc12f7ae3abb9485b315f6008"


def load(name):
    spec = importlib.util.spec_from_file_location(
        f"amp20_retry_{name}", DIR / f"{name}.py"
    )
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


def table_rows(markdown):
    """Table rows as tuples of stripped cells: a formatter's padding is ignored."""
    out = []
    for line in markdown.splitlines():
        line = line.strip()
        if line.startswith("|") and line.endswith("|"):
            cells = tuple(c.strip() for c in line[1:-1].split("|"))
            if not all(set(c) <= set("-: ") for c in cells):
                out.append(cells)
    return out


def x(v):
    return f"{v:.3f}"


def name(c):
    return f"{c['workload'].upper()} {c['size']:,} {c['config']}"


class Amp20RetryOutcome(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.analyse = load("analyse")
        cls.summary = json.loads((DIR / "summary.json").read_text())
        cls.analysis = json.loads((DIR / "analysis.json").read_text())
        cls.raw = (DIR / "outcome.md").read_text()
        cls.text = " ".join(cls.raw.split())
        cls.cells = cls.summary["score"]["cells"]
        cls.claims = cls.summary["claims"]
        cls.fresh = json.loads(json.dumps(cls.analyse.analyse(), sort_keys=True))

    def says(self, phrase):
        self.assertIn(" ".join(phrase.split()), self.text)

    def test_summary_is_the_scorer_s_output(self):
        score = load("score")
        attempts = [
            score.base.read_attempt(d)
            for d in sorted((DIR / "scored").iterdir())
            if d.is_dir() and (d / "job.txt").exists()
        ]
        self.assertEqual(len(attempts), 12)
        self.assertEqual(
            json.loads(json.dumps(score.score(attempts, SHA))), self.summary
        )
        self.assertEqual(self.analyse.SHA, SHA)
        self.assertEqual(
            {a["commit"] for a in self.summary["score"]["attempts"]}, {SHA}
        )

    def test_analysis_regenerates_from_the_rows(self):
        fresh = dict(self.fresh)
        self.assertEqual(fresh.pop("score"), self.summary["score"])
        self.assertEqual(fresh.pop("claims"), self.summary["claims"])
        self.assertEqual(fresh, self.analysis)

    def test_every_table_is_the_rendered_one(self):
        rows = table_rows(self.raw)
        rendered = self.analyse.tables({**self.analysis, **self.summary})
        for label, table in rendered.items():
            want = table_rows(table)
            self.assertGreater(len(want), 1, label)
            # Two tables can share a header (the two days' job tables): find
            # the place where the whole table matches.
            starts = [i for i, r in enumerate(rows) if rows[i : i + len(want)] == want]
            self.assertTrue(starts, f"{label}: not in outcome.md")
        produced = {r for t in rendered.values() for r in table_rows(t)}
        self.assertEqual([r for r in rows if r not in produced], [])

    def test_expected_ranges_are_the_prediction_s(self):
        prediction = " ".join((DIR / "prediction.md").read_text().split())
        for label, (_, _, (mlo, mhi), (slo, shi)) in self.analyse.EXPECTED.items():
            self.assertIn(
                f"| {label} | {mlo:.2f}x to {mhi:.2f}x | {slo:.2f}x to {shi:.2f}x |",
                prediction,
            )
        for word in ("400 times or more", "under 100 times", "within 1.07x"):
            self.assertIn(word, prediction)
        self.assertEqual(
            (self.analyse.MANY, self.analyse.FEW, self.analyse.NEAR), (400, 100, 1.07)
        )
        e = self.analysis["against_expected"]
        outside = sum(
            v[k]
            for v in e.values()
            for k in (
                "medians_below",
                "medians_above",
                "singles_below",
                "singles_above",
            )
        )
        self.assertEqual(outside, 0)
        self.says(
            "All four expected ranges of cell medians held, and all four expected ranges of single ratios held"
        )

    def test_verdicts_and_their_wording(self):
        s, c = self.summary["score"], self.claims
        self.assertFalse(s["row_met"])
        self.assertEqual(
            (
                c["primary"]["met"],
                c["default_configuration"]["met"],
                c["write_at_1m"]["met"],
            ),
            (False, True, True),
        )
        self.assertEqual(
            (s["commit_mismatch"], s["unpaired"], s["flagged"]), ([], [], [])
        )
        self.assertEqual(
            s["passes_by_figure_and_size"],
            {
                "write 10000000": False,
                "write 1000000": True,
                "space 10000000": True,
                "space 1000000": True,
            },
        )
        self.assertTrue(
            all(cell[g]["n"] == 6 for cell in self.cells for g in ("write", "space"))
        )
        self.says("**The row is not met.**")
        self.says("**Claim 1, the row: not met.**")
        self.says("**Claim 2: met for the default configuration.**")
        self.says("**Claim 3: met for write at 1,000,000 operations.**")
        self.assertNotIn("row is met", self.text.lower())
        self.assertNotIn("row: met", self.text.lower())
        self.says(
            f"**A 1M write ratio above 1.20 in any configuration:** none. The largest is {x(max(w1_all := [r['ratio'] for cell in self.cells if cell['size'] == 1_000_000 for r in cell['write']['ratios']]))}x."
        )
        self.assertLessEqual(max(w1_all), 1.20)
        fails = c["primary"]["cells"]
        self.assertTrue(
            all(
                f["figure"] == "write"
                and f["size"] == 10_000_000
                and f["config"].endswith("-rr")
                for f in fails
            )
        )
        w10 = [
            r["ratio"]
            for cell in self.cells
            if cell["size"] == 10_000_000
            for r in cell["write"]["ratios"]
        ]
        self.says(
            f"{len(fails)} of the 32 cell verdicts fail, all on write at 10,000,000 operations with round-robin; "
            f"{sum(v > 1.20 for v in w10)} of the {len(w10)} write ratios at that size are above 1.20x. "
            f"The other {32 - len(fails)} verdicts pass."
        )
        for f in fails:
            self.says(f"- {name(f)}, largest ratio {x(f['max'])}")
        dmin = [cell for cell in self.cells if cell["config"] == "lsm-1-min"]
        dw = [r["ratio"] for cell in dmin for r in cell["write"]["ratios"]]
        ds = [r["ratio"] for cell in dmin for r in cell["space"]["ratios"]]
        self.says(
            f"passes its {len(dmin)} cells on write and on space: write {x(min(dw))}x to {x(max(dw))}x, space {x(min(ds))}x to {x(max(ds))}x, {len(dw)} ratios each"
        )
        self.assertLessEqual(max(dw + ds), 1.20)
        self.says(
            f"**Any `lsm-1-min` ratio above 1.20:** none. Its largest write ratio is {x(max(dw))}x and its largest space ratio {x(max(ds))}x."
        )
        one = [cell for cell in self.cells if cell["size"] == 1_000_000]
        w1 = [r["ratio"] for cell in one for r in cell["write"]["ratios"]]
        top = max(one, key=lambda cell: cell["write"]["max"])
        self.says(
            f"All {len(one)} cells pass on write: {sum(v > 1.20 for v in w1)} of {len(w1)} ratios above 1.20x, the largest {x(max(w1))}x ({name(top)})"
        )
        sp = [r["ratio"] for cell in self.cells for r in cell["space"]["ratios"]]
        self.says(
            f"Space passes in all 16 cells ({x(min(sp))}x to {x(max(sp))}x over {len(sp)} ratios)"
        )

    def test_stalls_and_the_10m_ratios(self):
        b = self.analysis["stalls_and_10m_ratios"]
        runs = [r for r in self.analysis["engine_runs"] if r["size"] == 10_000_000]
        few, many = b["lsm-1-rr"]["few"]["attempts"], b["lsm-1-rr"]["many"]["attempts"]
        for cfg in self.analyse.CONFIGS:
            self.assertEqual(
                (
                    b[cfg]["few"]["attempts"],
                    b[cfg]["many"]["attempts"],
                    b[cfg]["between"]["n"],
                ),
                (few, many, 0),
            )
        fs = [r["stalls"] for r in runs if r["attempt"] in few]
        ms = [r["stalls"] for r in runs if r["attempt"] in many]
        self.says(
            f"In {len(few)} jobs ({', '.join(few)}) every 10M run stalled {min(fs)} to {max(fs)} times; "
            f"in the other {len(many)} every 10M run stalled {min(ms):,} to {max(ms):,} times"
        )
        rr = [
            r["write_ratio"]
            for r in runs
            if r["attempt"] in many and r["config"].endswith("-rr")
        ]
        every = [r["write_ratio"] for r in runs if r["attempt"] in many]
        self.assertLessEqual(max(every), 1.07)
        self.says(
            f"All {len(rr)} round-robin runs in those {len(many)} jobs are at {x(min(rr))}x to {x(max(rr))}x, "
            f"and all {len(every)} runs of the four configurations are at most {x(max(every))}x"
        )
        one, four = b["lsm-1-rr"]["few"], b["lsm-4-rr"]["few"]
        self.says(f"held in {one['above_bar']} of {one['n']} runs, not in all")
        self.says(
            f"1 thread with round-robin is at {x(one['min'])} to {x(one['max'])} (median {x(one['median'])}) there"
        )
        self.says(
            f"it is at {x(four['min'])} to {x(four['max'])} (median {x(four['median'])}), {four['above_bar']} of {four['n']} above"
        )
        above = [r for r in runs if r["write_ratio"] > 1.20]
        self.assertTrue(all(r["attempt"] in few for r in above))
        st = [r["stalls"] for r in above]
        self.says(
            f"The {len(above)} ratios above the bar are all in runs that stalled {min(st)} to {max(st)} times, "
            f"in {len({r['attempt'] for r in above})} of the {len(few)} low-stall jobs"
        )
        self.assertEqual(one["cpus"], ["AMD EPYC 7763 64-Core Processor"])
        self.assertEqual(
            sorted(
                a for a, v in self.analysis["attempts"].items() if "7763" in v["cpu"]
            ),
            few,
        )
        self.assertTrue(
            all(r["stalls"] == r["load_stalls"] for r in runs if r["attempt"] in few)
        )
        self.says("In the low-stall runs every stall came during the load.")
        load = [r["load_stalls"] for r in runs if r["attempt"] in many]
        after = [r["stalls"] - r["load_stalls"] for r in runs if r["attempt"] in many]
        self.says(
            f"the load alone stalled {min(load)} to {max(load)} times and the run phase and settle added {min(after)} to {max(after):,}"
        )
        f4 = next(
            r for r in runs if r["attempt"] == "f-4" and r["config"] == "lsm-1-rr"
        )
        self.says(
            f"added {f4['stalls'] - f4['load_stalls']} after a load with {f4['load_stalls']}, and its ratio is {x(f4['write_ratio'])}x"
        )
        everything = [
            r["write_ratio"]
            for r in self.analysis["engine_runs"]
            if r["attempt"] in many
        ]
        self.says(
            f"the largest write ratio of any configuration at either size is {x(max(everything))}x"
        )

    def test_against_dec23(self):
        d = self.analysis["against_dec23"]
        reg = [c for c in d if c["write"]["change"] == "regressed"]
        imp = [c for c in d if c["write"]["change"] == "improved"]
        fails = {
            (f["config"], f["workload"], f["size"])
            for f in self.claims["primary"]["cells"]
        }
        self.assertEqual({(c["config"], c["workload"], c["size"]) for c in reg}, fails)
        self.assertTrue(all(c["space"]["change"] == "same verdict" for c in d))
        self.assertTrue(all(c["size"] == 1_000_000 for c in imp))
        one = [c for c in d if c["size"] == 1_000_000]
        ten = [c for c in d if c["size"] == 10_000_000]
        self.says(
            f"the {len(reg)} failing cells all passed on Dec 23, with a largest ratio of {x(max(c['write']['dec23_max'] for c in reg))}x"
        )
        self.says(
            f"Write at 10,000,000 had {sum(c['write']['dec23_above_bar'] for c in ten)} of 48 ratios above 1.20x then "
            f"and has {sum(c['write']['above_bar'] for c in ten)} now"
        )
        self.says(
            f"write at 1,000,000 failed in {sum(c['write']['dec23_status'] == 'fail' for c in one)} of 8 cells on Dec 23 "
            f"({sum(c['write']['dec23_above_bar'] for c in one)} of {sum(c['write']['dec23_n'] for c in one)} ratios above 1.20x, "
            f"up to {x(max(c['write']['dec23_max'] for c in one))}x) and fails in {sum(c['write']['status'] != 'pass' for c in one)} of 8 now"
        )
        for c in reg + imp:
            self.says(
                f"{name(c)} {x(c['write']['dec23_max'])} to {x(c['write']['max'])}"
            )
        b, b23 = (
            self.analysis["stalls_and_10m_ratios"],
            self.analysis["dec23_stalls_and_10m_ratios"],
        )
        few23 = b23["lsm-1-rr"]["few"]["attempts"]
        self.assertTrue(
            all(
                b23[cfg]["few"]["attempts"] == few23 and b23[cfg]["between"]["n"] == 0
                for cfg in b23
            )
        )
        self.says(f"Dec 23 also had {len(few23)} low-stall jobs of 12")
        self.says(
            f"**A cell that passed on Dec 23 and fails now:** {len(reg)} cells, each a regression in that cell"
        )
        self.assertEqual(len(few23), len(b["lsm-1-rr"]["few"]["attempts"]))
        for cfg, tail in (
            ("lsm-1-rr", " now: the two ranges overlap"),
            ("lsm-4-rr", ": every ratio now is above every Dec 23 one"),
        ):
            then, now = b23[cfg]["few"], b[cfg]["few"]
            self.says(
                f"{x(then['min'])} to {x(then['max'])} (median {x(then['median'])})"
            )
            self.says(
                f"{x(now['min'])} to {x(now['max'])} (median {x(now['median'])}){tail}"
            )
        self.assertGreater(b["lsm-4-rr"]["few"]["min"], b23["lsm-4-rr"]["few"]["max"])
        self.assertLess(b["lsm-1-rr"]["few"]["min"], b23["lsm-1-rr"]["few"]["max"])
        explore = " ".join(
            (DIR.parent / "2026-12-24-explore" / "README.md").read_text().split()
        )
        self.assertIn("1 thread is at 1.205x on main", explore)
        self.says("had one run of main at 1.205x on such a runner")

    def test_reported_figures(self):
        a = self.analysis
        c = a["checks"]
        self.assertEqual((c["runs"], a["runs_total"]), (96, 120))
        self.says(
            f"was {c['process_over_own'][0]:.6f} to {c['process_over_own'][1]:.6f}, inside [0.995, 1.005]"
        )
        self.says(
            f"were {c['off_tree_bytes'][0]:,} to {c['off_tree_bytes'][1]:,} B, under 60 MB"
        )
        end = a["end_of_run"]
        self.assertEqual(end["write 1000000"]["above_bar"], 0)
        self.says(
            f"space is above 1.20 in {end['space 1000000']['above_bar'] + end['space 10000000']['above_bar']} of 96 runs"
        )
        self.says(
            f"above 1.20 in {end['write 10000000']['above_bar']} runs, both at 10,000,000"
        )
        load = a["load_write_amplification"]
        hi, lo = (sum(v.get(k, 0) for v in load.values()) for k in ("2.69", "2.22"))
        self.assertEqual(hi + lo, 96)
        self.says(f"2.69 in {hi} of 96 runs and 2.22 in {lo}")
        st = a["stalls_per_run"]
        lsm = [st[k] for k in self.analyse.CONFIGS]
        self.says(
            f"was {min(v['min'] for v in lsm):,} to {max(v['max'] for v in lsm):,} per run"
        )
        self.says(f"were {st['rocksdb']['min']} to {st['rocksdb']['max']} per run")
        m = a["write_misses"]
        self.assertEqual(len(m), sum(cell["write"]["above_bar"] for cell in self.cells))
        rng = lambda v, d=2: f"{min(v):.{d}f} to {max(v):.{d}f}"
        l2 = lambda k: [v["lsm_levels"]["2"][k] for v in m]
        self.says(
            f"this engine wrote {rng(l2('write_gb'))} GB and RocksDB {m[0]['rocksdb_levels']['2']['write_gb']:.2f} GB"
        )
        fold = [
            v["lsm_levels"]["2"]["read_parent_gb"]
            / v["lsm_levels"]["2"]["read_input_gb"]
            for v in m
        ]
        self.says(
            f"read {rng(l2('read_parent_gb'))} GB of data already in L2 for {rng(l2('read_input_gb'))} GB of input from L1, "
            f"{rng(fold, 1)} times their input"
        )
        self.says(
            f"({rng([v['extra_gb'] for v in m])} GB), {rng([v['l2_down_write_minus_rocksdb_gb'] for v in m])} GB are into L2 and below "
            f"and {rng([v['l1_write_minus_rocksdb_gb'] for v in m])} GB into L1. "
            f"The remaining {rng(c['rocksdb_unit']['misses_extra_minus_l1_l2_differences_gb'])} GB"
        )

    def test_attempts_and_dispatch(self):
        a = self.analysis["attempts"]
        self.assertEqual(sorted(a), [f"{w}-{i}" for w in "af" for i in range(1, 7)])
        self.assertEqual({v["label"] for v in a.values()}, {"ubuntu-24.04"})
        self.assertEqual({v["job_rc"] for v in a.values()}, {0})
        self.assertEqual(
            {
                (v["harness_tests"]["passed"], v["harness_tests"]["failed"])
                for v in a.values()
            },
            {(29, 0)},
        )
        log = (DIR / "scored" / "dispatch.log").read_text().splitlines()
        self.assertIn(f"start: 12 jobs at {SHA}", log[0])
        self.assertEqual(
            [l.split()[2] for l in log if " dispatch " in l],
            [f"{w}-{i}" for i in range(1, 7) for w in "af"],
        )
        self.says(f"dispatched by that SHA from {log[0].split()[0]}")
        self.says(f"The last one was collected at {log[-1].split()[0]}")
        for name_, v in a.items():
            self.assertIn(f"{name_}: run {v['offload_run']}", "\n".join(log))


if __name__ == "__main__":
    unittest.main()
