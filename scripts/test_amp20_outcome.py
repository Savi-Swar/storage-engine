"""The amp-20 outcome: summary.json regenerates from the committed rows, and
the figures outcome.md states are the ones in it."""

import importlib.util
import json
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
DIR = ROOT / "results" / "amp-20" / "2026-12-23-scored"


def load_analyse():
    spec = importlib.util.spec_from_file_location("amp20_analyse", DIR / "analyse.py")
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


class Amp20Outcome(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.summary = json.loads((DIR / "summary.json").read_text())
        cls.text = " ".join((DIR / "outcome.md").read_text().split())

    def test_summary_regenerates_from_the_rows(self):
        fresh = json.loads(json.dumps(load_analyse().analyse(), sort_keys=True))
        self.assertEqual(fresh, self.summary)

    def test_verdict(self):
        s = self.summary["score"]
        self.assertFalse(s["row_met"])
        self.assertEqual(
            s["passes_by_figure_and_size"],
            {
                "write 10000000": True,
                "write 1000000": False,
                "space 10000000": True,
                "space 1000000": True,
            },
        )
        self.assertEqual(s["commit_mismatch"], [])
        self.assertEqual(s["unpaired"], [])
        self.assertEqual(s["flagged"], [])
        self.assertIn("**Not met.**", self.text)

    def test_failing_cells_and_counts(self):
        cells = self.summary["score"]["cells"]
        fails = sorted(
            (c["workload"], c["config"])
            for c in cells
            for g in ("write", "space")
            if c[g]["status"] == "fail"
        )
        self.assertEqual(
            fails,
            [
                ("a", "lsm-1-rr"),
                ("a", "lsm-4-rr"),
                ("f", "lsm-1-rr"),
                ("f", "lsm-4-min"),
                ("f", "lsm-4-rr"),
            ],
        )
        self.assertTrue(
            all(c["size"] == 1_000_000 for c in cells if c["write"]["status"] == "fail")
        )
        self.assertTrue(all(c[g]["n"] == 6 for c in cells for g in ("write", "space")))
        above = sum(c["write"]["above_bar"] for c in cells)
        self.assertIn(
            f"above 1.20x in {above} of 48 ratios, in 5 of its 8 cells", self.text
        )

    def test_every_cell_row_in_the_table(self):
        def fig(x):
            above = f" ({x['above_bar']} above)" if x["above_bar"] else ""
            return f"{x['status']}{above}, {x['median']:.3f} ({x['min']:.3f} to {x['max']:.3f})"

        for c in self.summary["score"]["cells"]:
            cell = f"| {c['workload'].upper()} | {c['size']:,} | {c['config']} | {fig(c['write'])} | {fig(c['space'])} |"
            self.assertIn(cell, self.text)

    def test_granularity_words(self):
        misses = self.summary["write_misses"]
        self.assertEqual(len(misses), 8)
        one_more = [
            m["attempt"]
            for m in misses
            if m["more_compactions_than_rocksdb"]["2"] == 1
            and m["more_compactions_than_rocksdb"]["1"] == 0
        ]
        self.assertEqual(one_more, ["a-1"])
        self.assertIn("only a-1's 1.355x is granularity", self.text)
        extra = [m["extra_gb"] for m in misses]
        self.assertIn(f"{min(extra):.2f} to {max(extra):.2f} GB", self.text)
        l2 = [m["lsm_levels"]["2"]["write_gb"] for m in misses]
        self.assertIn(f"writes {min(l2):.2f} to {max(l2):.2f} GB", self.text)
        lvl = self.summary["write_by_output_level"]["1000000 lsm-1-min"][
            "lsm_l2_down_gb"
        ]["median"]
        self.assertIn(
            f"writes {lvl:.2f} GB there and passes all 8 of its cells", self.text
        )

    def test_checks_and_end_of_run(self):
        c = self.summary["checks"]
        self.assertEqual(c["runs"], 96)
        self.assertIn(
            f"{c['off_tree_bytes'][0]:,} to {c['off_tree_bytes'][1]:,} B", self.text
        )
        lo, hi = c["process_over_own"]
        self.assertIn(f"({lo:.6f} to {hi:.6f})", self.text)
        end = self.summary["end_of_run"]
        space_above = (
            end["space 1000000"]["above_bar"] + end["space 10000000"]["above_bar"]
        )
        self.assertIn(f"space is above 1.20 in {space_above} of 96 runs", self.text)

    def test_load_modes(self):
        load = self.summary["load_write_amplification"]
        hi = sum(v.get("2.69", 0) for v in load.values())
        lo = sum(v.get("2.22", 0) for v in load.values())
        self.assertEqual(hi + lo, 96)
        self.assertIn(f"2.69 in {hi} of 96 runs and 2.22 in {lo}", self.text)

    def test_attempts(self):
        a = self.summary["attempts"]
        self.assertEqual(len(a), 13)
        self.assertEqual({v["label"] for v in a.values()}, {"ubuntu-24.04"})
        self.assertEqual([k for k, v in a.items() if v["job_rc"] != 0], ["a-4"])
        self.assertEqual(a["a-4"]["job_rc"], 101)
        self.assertIn("a-4 ran nothing.", self.text)


if __name__ == "__main__":
    unittest.main()
