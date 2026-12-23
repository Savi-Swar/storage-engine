"""The pick study v2 outcome against its committed runs and scorer.

- outcome.md's generated block equals outcome.py's output;
- every figure in its prose is score.json's or read from the runs;
- the runs are the 24 dispatched attempts, all at the frozen commit, rc 0;
- the frozen files are byte-equal to the commit the jobs ran.
"""

import json
import re
import subprocess
import sys
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
V2 = ROOT / "results/pick-study/2026-12-23-v2"
RUNS = ROOT / "results/pick-study/2026-12-23-v2-runs"
FROZEN = "3bb39210c0ea3d76c5d096d470dfba6f9f22b3dd"
sys.path.insert(0, str(V2))
import outcome  # noqa: E402
import score  # noqa: E402

TEXT = (V2 / "outcome.md").read_text()
V = json.loads((V2 / "score.json").read_text())


def attempt_dirs():
    return sorted(p for p in RUNS.iterdir() if p.is_dir())


class Block(unittest.TestCase):
    def test_generated_block_is_outcome_py_output(self):
        m = re.search(r"<!-- BEGIN GENERATED \(outcome.py\) -->\n(.*)<!-- END GENERATED -->", TEXT, re.S)
        self.assertIsNotNone(m)
        self.assertEqual(m.group(1), outcome.block(RUNS))

    def test_score_json_is_the_scorer_on_the_runs(self):
        self.assertEqual(V, json.loads(json.dumps(score.score(score.attempts(RUNS)))))


class Prose(unittest.TestCase):
    def cell(self, wl):
        return V["cells"][wl]

    def test_verdicts(self):
        for k in ("C1", "C2-a", "C2-f", "C3-a", "C3-f", "all_c2_c3", "all"):
            self.assertEqual(V[k], "met", k)
        self.assertIn("All five claims are met, and so are `all_c2_c3` and `all`.", TEXT)

    def test_r_and_wa_figures(self):
        a, f = self.cell("a"), self.cell("f")
        self.assertIn(f"R {a['c2_R']:.3f}\n  and {f['c2_R']:.3f}", TEXT)
        self.assertIn(f"measured {a['c2_R']:.3f} (A) and {f['c2_R']:.3f} (F).", TEXT)
        self.assertIn(f"measured {a['c3_mean_r']:.3f}\n    (A) and {f['c3_mean_r']:.3f} (F).", TEXT)
        cut = round(100 * (1 - (a["c2_R"] + f["c2_R"]) / 2))
        self.assertIn(f"about {cut}% of L2 parent bytes", TEXT)

    def test_counts(self):
        a, f = self.cell("a"), self.cell("f")
        mr = f"({a['merging_runs']['base']} and {a['merging_runs']['less']} in A, {f['merging_runs']['base']} and {f['merging_runs']['less']} in F)"
        self.assertIn(mr, TEXT.replace("\n  ", " "))
        self.assertIn(
            f"over-picks ({a['over_picks']['base']} and {f['over_picks']['base']} in base runs,\n  {a['over_picks']['less']} in change runs)",
            TEXT,
        )
        self.assertEqual((a["over_picks"]["less"], f["over_picks"]["less"]), (0, 0))
        self.assertIn(f"well over 20 picks from L1: {V['c1_l1_picks']}.", TEXT)
        self.assertIn(f"eligible units of 24: **{a['eligible_by_config']['lsm-4-rr']}**", TEXT)
        nz = [sum(x != 0 for x in self.cell(w)["c2_d"]) for w in ("a", "f")]
        self.assertIn(f"C2's sign tests had {nz[0]} (A) and {nz[1]} (F) nonzero differences", TEXT)

    def test_c3_sign_figures(self):
        units = score.units_of(score.attempts(RUNS))
        for wl, words in (("a", "C3-a, did not happen ("), ("f", "C3-f is the weakest result (")):
            d3 = [
                score._mean(u["less"], "write_amplification") - score._mean(u["base"], "write_amplification")
                for u in units
                if u["workload"] == wl
            ]
            lo, hi = sum(x < 0 for x in d3), sum(x > 0 for x in d3)
            p = self.cell(wl)["c3_p"]
            ptxt = f"{p:.5f}".rstrip("0") if p < 0.01 else f"{p:.3f}"
            self.assertIn(f"{words}{lo} units lower, {hi} higher, p {ptxt}".replace("units lower", "units lower" if wl == "a" else "lower"), TEXT.replace("\n    ", " "))

    def test_determinism_figures(self):
        units = score.units_of(score.attempts(RUNS))
        eq_b = sum(u["base"][0]["l2_parent_bytes"] == u["base"][1]["l2_parent_bytes"] for u in units)
        eq_l = sum(u["less"][0]["l2_parent_bytes"] == u["less"][1]["l2_parent_bytes"] for u in units)
        flat = TEXT.replace("\n  ", " ")
        self.assertIn(f"were equal in {eq_b} of {len(units)} units, and the 2 change runs in {eq_l} of {len(units)}", flat)
        rows = outcome.attempt_rows(RUNS, units)
        r7 = [r for r in rows if r[5].startswith("AMD EPYC 7763")]
        self.assertIn(
            f"base pairs were equal in {sum(r[7] for r in r7)} of {sum(r[6] for r in r7)} and the change pairs in {sum(r[8] for r in r7)} of {sum(r[6] for r in r7)}",
            flat,
        )


class Runs(unittest.TestCase):
    def test_24_attempts_at_the_frozen_commit_rc_0(self):
        dirs = attempt_dirs()
        self.assertEqual(len(dirs), 24)
        for d in dirs:
            lines = (d / "commit.txt").read_text().splitlines()
            self.assertEqual(lines[0], FROZEN, d.name)
            self.assertIn(f"IDX={lines[1].split('=')[1]}", (d / "offload.txt").read_text())
            self.assertEqual(json.loads((d / "offload.json").read_text())["rc"], 0, d.name)
            self.assertRegex((d / "offload.txt").read_text(), r"(?m)^--- rc=0 seconds=\d+$")
        idx = sorted(int(re.search(r"IDX=(\d+)", (d / "offload.txt").read_text()).group(1)) for d in dirs)
        self.assertEqual(idx, list(range(1, 25)))

    def test_attempts_record_lists_exactly_the_folders(self):
        ids = [line.split()[2] for line in (RUNS / "attempts.txt").read_text().splitlines()]
        self.assertEqual(sorted(ids), [d.name for d in attempt_dirs()])
        self.assertEqual(len(ids), len(set(ids)), "one attempt per index")

    def test_frozen_files_unchanged(self):
        for name in ("prediction.md", "score.py", "job.sh", "power.py", "power-flip0.06.json", "power-flip0.15.json"):
            pushed = subprocess.run(
                ["git", "show", f"{FROZEN}:results/pick-study/2026-12-23-v2/{name}"], capture_output=True, cwd=ROOT
            )
            if pushed.returncode != 0:
                self.skipTest(f"{FROZEN} not in this clone")
            self.assertEqual((V2 / name).read_bytes(), pushed.stdout, name)


if __name__ == "__main__":
    unittest.main()
