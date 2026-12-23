"""The pick study v2 outcome against its committed runs and scorer.

- outcome.md's generated block equals outcome.py's output;
- every figure in its prose is score.json's or read from the runs;
- the runs are the 24 dispatched attempts, all at the frozen commit, rc 0;
- the frozen files are byte-equal to the commit the jobs ran.
"""

import hashlib
import json
import re
import sys
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
V2 = ROOT / "results/pick-study/2026-12-23-v2"
RUNS = ROOT / "results/pick-study/2026-12-23-v2-runs"
FROZEN = "3bb39210c0ea3d76c5d096d470dfba6f9f22b3dd"
# git blob ids of the frozen files at FROZEN (`git rev-parse FROZEN:path`), so the
# check runs in CI's shallow clone too.
FROZEN_BLOBS = {
    "prediction.md": "40232cde4dcd6af6cf2d8a4754c2112202c9729e",
    "score.py": "6630b54cb4156ea8d9e8ccdb706f7eff7321d895",
    "job.sh": "ec9ce9a5cbf7bc760114a9406d26ccc5a418b9d7",
    "power.py": "4eace4a52de65599e9c2eefb4e455648d9baa047",
    "power-flip0.06.json": "2b345a6c38c6fc90788c577fc6c895e58a858e59",
    "power-flip0.15.json": "7131b8ba7eba38c7a1f5b9271cc386e862d4929a",
}
sys.path.insert(0, str(V2))
import outcome  # noqa: E402
import score  # noqa: E402

TEXT = (V2 / "outcome.md").read_text()
FLAT = re.sub(r"\n\s*", " ", TEXT)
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
        self.assertIn(f"(R {a['c2_R']:.3f} and {f['c2_R']:.3f})", FLAT)
        self.assertIn(f"measured {a['c2_R']:.3f} (A) and {f['c2_R']:.3f} (F).", TEXT)
        self.assertIn(f"measured {a['c3_mean_r']:.3f}\n    (A) and {f['c3_mean_r']:.3f} (F).", TEXT)
        cut = round(100 * (1 - (a["c2_R"] + f["c2_R"]) / 2))
        self.assertIn(f"about {cut}% of L2 parent bytes", TEXT)

    def test_counts(self):
        a, f = self.cell("a"), self.cell("f")
        mr = f"({a['merging_runs']['base']} and {a['merging_runs']['less']} in A, {f['merging_runs']['base']} and {f['merging_runs']['less']} in F)"
        self.assertIn(mr, FLAT)
        self.assertIn(
            f"over-picks ({a['over_picks']['base']} and {f['over_picks']['base']} in base runs, {a['over_picks']['less']} in change runs)",
            FLAT,
        )
        self.assertEqual((a["over_picks"]["less"], f["over_picks"]["less"]), (0, 0))
        self.assertIn(f"well over 20 picks from L1: {V['c1_l1_picks']}.", TEXT)
        self.assertIn(f"eligible units of 24: **{a['eligible_by_config']['lsm-4-rr']}**", TEXT)
        nz = [sum(x != 0 for x in self.cell(w)["c2_d"]) for w in ("a", "f")]
        self.assertIn(f"C2's sign tests had {nz[0]} (A) and {nz[1]} (F) nonzero differences", TEXT)

    def merges(self):
        units = score.units_of(score.attempts(RUNS))
        out = {}
        for wl in ("a", "f"):
            mine = [u for u in units if u["workload"] == wl]
            for arm in ("base", "less"):
                n = sum(r["merges_into_l2"] for u in mine for r in u[arm])
                b = sum(r["l2_parent_bytes"] for u in mine for r in u[arm])
                out[wl, arm] = (n, b / n / 1e6)
        return out

    def test_merge_mechanism(self):
        m = self.merges()
        a, f = self.cell("a"), self.cell("f")
        self.assertIn(
            f"about half as many merges from L1 into L2 ({m['a', 'base'][0]} to {m['a', 'less'][0]} in A, "
            f"{m['f', 'base'][0]} to {m['f', 'less'][0]} in F)",
            FLAT,
        )
        self.assertIn(
            f"({m['a', 'base'][1]:.1f} to {m['a', 'less'][1]:.1f} MB in A, {m['f', 'base'][1]:.1f} to {m['f', 'less'][1]:.1f} MB in F)",
            FLAT,
        )
        rises = [round(100 * (m[w, "less"][1] / m[w, "base"][1] - 1)) for w in ("a", "f")]
        self.assertIn(f"each reading {min(rises)}% to {max(rises)}% more parent bytes", FLAT)
        self.assertIn(f"bytes per merge rose {min(rises)}% to {max(rises)}%", FLAT)
        left = (m["a", "base"][0] - a["over_picks"]["base"], m["f", "base"][0] - f["over_picks"]["base"])
        self.assertIn(f"is {left[0]} and {left[1]}; the change arm's {m['a', 'less'][0]} and {m['f', 'less'][0]}", FLAT)
        for w in ("a", "f"):
            self.assertLess(m[w, "less"][0], m[w, "base"][0])
            self.assertGreater(m[w, "less"][1], m[w, "base"][1])
        self.assertNotIn("came from fewer bytes per merge, not", FLAT)

    def test_cpu_figures(self):
        units = score.units_of(score.attempts(RUNS))
        rows = outcome.attempt_rows(RUNS, units)
        cpu_of = {r[1]: r[5] for r in rows}
        is7763 = lambda u: cpu_of[u["attempt"]].startswith("AMD EPYC 7763")  # noqa: E731

        def apart(pair):
            x, y = pair[0]["l2_parent_bytes"], pair[1]["l2_parent_bytes"]
            return abs(x - y) > 0.10 * max(x, y)

        off = [u for u in units if not is7763(u)]
        self.assertEqual(sum(apart(u["base"]) + apart(u["less"]) for u in units if is7763(u)), 0)
        self.assertIn(
            f"happened only off the 7763: {sum(apart(u['base']) for u in off)} base pairs and {sum(apart(u['less']) for u in off)} change pairs",
            FLAT,
        )
        d7 = sorted(
            (abs(u[arm][0]["l2_parent_bytes"] - u[arm][1]["l2_parent_bytes"]) for u in units if is7763(u) for arm in ("base", "less")
             if u[arm][0]["l2_parent_bytes"] != u[arm][1]["l2_parent_bytes"]),
            reverse=True,
        )
        self.assertIn("differ by only " + " and ".join(f"{x:,}" for x in d7) + " bytes", FLAT)
        p6975 = [r for r in rows if r[5].startswith("Intel(R) Xeon(R) 6975P")]
        self.assertEqual(sum(r[7] for r in p6975), sum(r[6] for r in p6975))
        self.assertIn(f"the 6975P's base pairs were equal in {sum(r[7] for r in p6975)} of {sum(r[6] for r in p6975)}", FLAT)
        arr = [u for u in units if u["workload"] == "a" and u["config"] == "lsm-4-rr"]
        el = lambda u: any(r["l2_parent_bytes"] > 0 for r in u["base"] + u["less"])  # noqa: E731
        on, offr = [u for u in arr if is7763(u)], [u for u in arr if not is7763(u)]
        self.assertIn(
            f"the 7763 had {sum(map(el, on))} of {len(on)} and the other four CPU models {sum(map(el, offr))} of {len(offr)}", FLAT
        )

    def test_exploratory_c3_figures(self):
        block = outcome.block(RUNS)
        c2 = {wl: re.search(rf"(?m)^\| {wl} \| \d+ \| \d+ \| [\d.]+ \| (\d+), (\d+), ", block).groups() for wl in ("a", "f")}
        self.assertIn(f"({c2['a'][0]} lower and {c2['a'][1]} higher in A, {c2['f'][0]} and {c2['f'][1]} in F)", FLAT)
        for name, wl, prose in (
            ("both pairs equal", "a", "A {lo} lower and {hi} higher"),
            ("both pairs equal", "f", "F {lo} and {hi}"),
        ):
            lo, hi, _ = re.search(rf"\| {name} \| {wl} \| \d+ \| (\d+), (\d+), ([\d.e-]+) \|", block).groups()
            self.assertIn(prose.format(lo=lo, hi=hi), FLAT)
        for wl, w in (("a", "A"), ("f", "F")):
            p = re.search(rf"\| EPYC 7763 attempts \| {wl} \| \d+ \| \d+, \d+, ([\d.e-]+) \|", block).group(1)
            self.assertIn(f"{w} p {p}", FLAT)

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
            cmd = re.search(r"(?m)^cmd: IDX=(\d+) bash results/pick-study/2026-12-23-v2/job\.sh$", (d / "offload.txt").read_text())
            self.assertIsNotNone(cmd, d.name)
            self.assertEqual(lines[1], f"IDX={cmd.group(1)}", d.name)
            self.assertEqual(json.loads((d / "offload.json").read_text())["rc"], 0, d.name)
            self.assertRegex((d / "offload.txt").read_text(), r"(?m)^--- rc=0 seconds=\d+$")
        idx = sorted(int(re.search(r"IDX=(\d+)", (d / "offload.txt").read_text()).group(1)) for d in dirs)
        self.assertEqual(idx, list(range(1, 25)))

    def test_attempts_record_lists_exactly_the_folders(self):
        rec = [line.split() for line in (RUNS / "attempts.txt").read_text().splitlines()]
        self.assertEqual(sorted(r[2] for r in rec), [d.name for d in attempt_dirs()])
        self.assertEqual(sorted(int(r[0]) for r in rec), list(range(1, 25)), "one attempt per index")
        for idx, tries, run, rc, *rest in rec:
            self.assertEqual((tries, rc), ("1", "0"), run)
            off = (RUNS / run / "offload.txt").read_text()
            self.assertRegex(off, rf"(?m)^cmd: IDX={idx} bash ")
            self.assertEqual(json.loads((RUNS / run / "offload.json").read_text())["rc"], int(rc), run)

    def test_frozen_files_unchanged(self):
        for name, blob in FROZEN_BLOBS.items():
            data = (V2 / name).read_bytes()
            got = hashlib.sha1(b"blob %d\0" % len(data) + data).hexdigest()
            self.assertEqual(got, blob, name)


if __name__ == "__main__":
    unittest.main()
