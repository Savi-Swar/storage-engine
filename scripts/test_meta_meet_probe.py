"""results/meta-admin-meet/2026-12-23/README.md, recomputed from its raw lines."""

import importlib.util
import re
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
DIR = ROOT / "results" / "meta-admin-meet" / "2026-12-23"
RUN = re.compile(r"RUN (\S+) i=\d+ rc=(\d+) (ok|FAIL) ")


def margins():
    spec = importlib.util.spec_from_file_location("margins", DIR / "margins.py")
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


def norm(text):
    return re.sub(r" *\| *", " | ", " ".join(text.split()))


def loops(folder):
    """{label: (runs, passed)}. The test passed when its own line says ok,
    or when the binary exited 0 (every test in it passed): the 16-burner
    loop's line check missed lines split by printed timestamps, and a
    full-binary run exits 101 when another test fails."""
    out = {}
    for line in (DIR / folder / "lines.txt").read_text().splitlines():
        m = RUN.match(line)
        if m:
            runs, passed = out.get(m[1], (0, 0))
            out[m[1]] = (runs + 1, passed + (m[3] == "ok" or m[2] == "0"))
    return out


class MetaMeetProbe(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.readme = norm((DIR / "README.md").read_text())
        cls.m = margins()
        cls.rows = cls.m.table()

    def says(self, phrase):
        self.assertIn(norm(phrase), self.readme)

    def test_timing_table(self):
        for line in self.m.lines()[2:]:
            self.says(line)
        self.assertEqual([r["unmet"] for r in self.rows], [0, 0, 0])
        self.assertTrue(all(r["margin"] > 0 for r in self.rows))

    def test_slow_tick_beats_fast_moves(self):
        full = self.rows[2]
        self.assertGreater(full["prelude"][2], full["moves"][0])
        self.says(
            f"the slowest leader calls ({full['prelude'][2]} ms) took longer than the "
            f"fastest three moves ({full['moves'][0]} ms) in the same set of runs"
        )
        lo_pre, hi_pre = self.rows[0]["prelude"][2], full["prelude"][2]
        moves_min = sorted(r["moves"][0] for r in self.rows)
        self.says(
            f"The slowest leader calls grew from {lo_pre} to {hi_pre} ms, while the fastest "
            f"three moves stayed between {moves_min[0]} and {moves_min[-1]} ms."
        )
        # The test's own comment cites the same two figures.
        # Comment markers (//, ///, //!) are dropped so a sentence reads across lines.
        test = (ROOT / "tests" / "meta_admin.rs").read_text()
        prose = " ".join(re.sub(r"^\s*//[/!]?", " ", ln) for ln in test.splitlines())
        prose = " ".join(prose.split())
        self.assertIn(f"took up to {hi_pre} ms on a loaded runner", prose)
        self.assertIn(f"the three moves took as little as {full['moves'][0]} ms", prose)

    def test_flake_table(self):
        rows = [
            ("probe1", "plain-load", "release", "test alone, 4 burners (`plain-load`)"),
            ("probe1", "probe-load", "release", "instrumented, test alone, 4 burners"),
            ("probe2-rate", "full-load4", "release", "all 13 tests at once, 4 burners"),
            (
                "probe2-mech",
                "single-load16",
                "release",
                "instrumented, test alone, 16 burners",
            ),
            (
                "probe2-mech",
                "full-load4-probe",
                "release",
                "instrumented, all 13 tests at once, 4 burners",
            ),
            ("probe3-debug", "debug-single-load16", "debug", "test alone, 16 burners"),
            (
                "probe3-debug",
                "debug-full-load4",
                "debug",
                "all 13 tests at once, 4 burners",
            ),
        ]
        total = failed = 0
        for folder, label, build, how in rows:
            runs, passed = loops(folder)[label]
            total += runs
            failed += runs - passed
            self.says(f"| `{folder}/` | {build} | {how} | {runs} | {passed} |")
        self.says(f"{total} runs, {failed} failures.")
        # The 16-burner loop's FAIL verdicts are the probe's check, not the test.
        verdicts = (DIR / "probe2-mech" / "lines.txt").read_text()
        self.assertEqual(
            len(re.findall(r"RUN single-load16 i=\d+ rc=0 FAIL", verdicts)), 82
        )
        self.says("Each of those 82 runs exited 0")
        # The one other test that failed, and where.
        failed = [
            (f.parent.name, line)
            for f in sorted(DIR.glob("*/lines.txt"))
            for line in f.read_text().splitlines()
            if line.endswith("... FAILED")
        ]
        self.assertEqual(
            failed,
            [("probe2-mech", "test a_failed_cluster_step_is_judged_by_the_map ... FAILED")],
        )
        self.says("`a_failed_cluster_step_is_judged_by_the_map` failed once")

    def test_symmetric_hold_verification(self):
        run = re.compile(r"^RUN (\S+) i=\d+ rc=(\d+) (ok|FAIL) ")
        claim = re.compile(r"\| (\S+) i=\d+ \| test (\w+) \.\.\. first claim: the (\w+) admin")
        orders = {}
        for folder, build in (("verify2-release", "release"), ("verify2-debug", "debug")):
            log = (DIR / folder / "full.log").read_text()
            counts = {}
            for line in log.splitlines():
                m = run.match(line)
                if m:
                    n, ok = counts.get(m[1], (0, 0))
                    counts[m[1]] = (n + 1, ok + (m[3] == "ok"))
                m = claim.search(line)
                if m and m[1].endswith("three-load16"):
                    key = (m[2], m[3])
                    orders[key] = orders.get(key, 0) + 1
            for how, label in (
                ("the three tests, 16 burners", f"{build}-three-load16"),
                ("all 15 tests at once, 4 burners", f"{build}-full-load4"),
            ):
                runs, passed = counts[label]
                self.assertEqual(runs, passed, label)
                self.says(f"| `{folder}/` | {build} | {how} | {runs} | {passed} |")
            rec = (DIR / folder / "offload.json").read_text()
            self.assertIn('"rc": 0', rec, folder)
            self.assertIn('"commit": "3d68ec9', rec, folder)
        both = orders[("a_rebalance_and_a_tick_at_once_stop_at_a_balanced_map_then_merge_small_merges", "rebalance")]
        tick = orders[("a_tick_that_claims_first_holds_its_claim_until_the_rebalance_admin_waits", "tick")]
        reb = orders[("a_rebalance_that_claims_first_holds_its_claim_until_the_tick_admin_waits", "rebalance")]
        self.assertEqual(sum(orders.values()), both + tick + reb, orders)
        self.says(
            f"both at once, the rebalance admin in {both} of {both}; the rebalance admin 1 s "
            f"late, the tick admin in {tick} of {tick}; the tick admin 1 s late, the "
            f"rebalance admin in {reb} of {reb}."
        )

    def test_verification_table(self):
        for folder, label, build, how in (
            ("verify-release", "release-single-load16", "release", "test alone, 16 burners"),
            ("verify-release", "release-full-load4", "release", "all 13 tests at once, 4 burners"),
            ("verify-debug", "debug-single-load16", "debug", "test alone, 16 burners"),
            ("verify-debug", "debug-full-load4", "debug", "all 13 tests at once, 4 burners"),
        ):
            runs, passed = loops(folder)[label]
            self.assertEqual(runs, passed, label)
            self.says(f"| `{folder}/` | {build} | {how} | {runs} | {passed} |")
        for folder in ("verify-release", "verify-debug"):
            rec = (DIR / folder / "offload.json").read_text()
            self.assertIn('"rc": 0', rec, folder)
            self.assertIn('"commit": "ccb7905', rec, folder)

    def test_offload_records(self):
        for folder, commit in (
            ("probe1", "82bc39f"),
            ("probe2-rate", "82bc39f"),
            ("probe2-mech", "82bc39f"),
            ("probe3-debug", "ffe29d8"),
        ):
            rec = (DIR / folder / "offload.json").read_text()
            self.assertIn('"rc": 0', rec, folder)
            self.assertIn(f'"commit": "{commit}', rec, folder)


if __name__ == "__main__":
    unittest.main()
