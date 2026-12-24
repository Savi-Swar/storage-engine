"""The test-weak-negatives results README against its kept outputs."""

import re
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
DIR = ROOT / "results" / "test-weak-negatives" / "2026-12-23"


def verdict(path):
    """ok or FAILED, from the run's own cargo test summary."""
    results = re.findall(r"^test result: (ok|FAILED)\.", path.read_text(), re.MULTILINE)
    assert len(results) == 1, path
    return results[0]


def failed_tests(path):
    return re.findall(r"^test (\w+) \.\.\. FAILED$", path.read_text(), re.MULTILINE)


class WeakNegatives(unittest.TestCase):
    def setUp(self):
        self.text = (DIR / "README.md").read_text()

    def test_old_new_table(self):
        rows = []
        for line in self.text.splitlines():
            cells = [c.strip() for c in line.strip().strip("|").split("|")]
            if line.startswith("|") and re.fullmatch(r"W\d(\+M[BF])?( .*)?", cells[0]):
                rows.append(cells)
        names = [r[0].split()[0] for r in rows]
        self.assertEqual(names, ["W1", "W1+MB", "W2", "W2+MB", "W3", "W3+MF"])
        for name, (_, old, new) in zip(names, rows):
            self.assertEqual(verdict(DIR / "runs" / f"old-{name}.txt"), old, name)
            self.assertEqual(verdict(DIR / "runs" / f"new-{name}.txt"), new, name)
        self.assertEqual([r[1] for r in rows], ["ok"] * 6)
        self.assertEqual([r[2] for r in rows], ["ok", "FAILED"] * 3)

    def test_counter_mutant(self):
        self.assertEqual(
            sorted(failed_tests(DIR / "runs" / "new-MC-rebalance.txt")),
            [
                "a_held_export_served_after_a_split_is_refused_not_clipped",
                "a_held_read_served_after_a_split_is_redirected",
            ],
        )
        self.assertEqual(
            failed_tests(DIR / "runs" / "new-MC-merge_held_reads.txt"),
            ["a_held_read_served_during_a_merge_waits_for_the_absorbed_rows"],
        )
        none = (DIR / "runs" / "new-MC-rebalance-matched-none.txt").read_text()
        self.assertIn("running 0 tests", none)
        self.assertIn("matched no test", " ".join(self.text.split()))

    def test_behind_gate(self):
        runs = DIR / "runs"
        self.assertEqual(verdict(runs / "new-gate-without-behind.txt"), "FAILED")
        self.assertEqual(verdict(runs / "new-gate-unit.txt"), "ok")
        self.assertIn("Some(Timeout), behind", (runs / "new-gate-without-behind.txt").read_text())
        self.assertIn("`new-gate-without-behind.txt`", self.text)


if __name__ == "__main__":
    unittest.main()
