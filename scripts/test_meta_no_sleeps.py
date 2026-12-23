"""The meta-admin-no-sleeps results README against its kept outputs."""

import re
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
DIR = ROOT / "results" / "meta-admin-no-sleeps" / "2026-12-23"


def norm(s):
    return " ".join(s.split())


def verdict(path):
    """ok or FAILED, from the run's own cargo test summary."""
    results = re.findall(r"^test result: (ok|FAILED)\.", path.read_text(), re.MULTILINE)
    assert len(results) == 1, path
    return results[0]


class MetaNoSleeps(unittest.TestCase):
    def setUp(self):
        self.readme = norm((DIR / "README.md").read_text())

    def says(self, phrase):
        self.assertIn(norm(phrase), self.readme)

    def test_injection_table(self):
        rows = re.findall(r"\| (I\d) ([^|]+?) \| (\w+) \| (\w+) \|", self.readme)
        self.assertEqual([r[0] for r in rows], ["I1", "I2", "I3", "I4", "I5"])
        for i, _, before, after in rows:
            self.assertEqual(verdict(DIR / "inject-before" / f"{i}.txt"), before, i)
            self.assertEqual(verdict(DIR / "inject-after" / f"{i}.txt"), after, i)

    def test_mutant_table(self):
        rows = re.findall(r"\| (N\d|control)[^|]* \| [^|]+ \| (\w+) \|", self.readme)
        self.assertEqual(len(rows), 8)
        for name, result in rows:
            self.assertEqual(verdict(DIR / "mutants" / f"{name}.txt"), result, name)
        self.assertEqual([r[1] for r in rows], ["FAILED"] * 7 + ["ok"])

    def test_no_sleep_left(self):
        test = (ROOT / "tests" / "meta_admin.rs").read_text()
        sleeps = re.findall(r"thread::sleep\(Duration::from_millis\((\d+)\)\)", test)
        self.assertEqual(sleeps, ["20"])  # serves_the_map's poll interval

    def test_other_files_counts(self):
        table = (DIR / "other-tests-sleeps.md").read_text()
        classes = re.findall(r"^\| tests/[^|]+ \| [^|]+ \| ([A-Z-]+) \|", table, re.MULTILINE)
        self.assertEqual(len(classes), 96)
        n = {c: classes.count(c) for c in set(classes)}
        self.says(
            f"{n['POLL']} poll loops, {n['DELAY-TOLERANT']} delays the outcome does not "
            f"depend on, {n['NEGATIVE-CHECK']} negative checks, {n['SLEEP-THEN-ACT']} of "
            f"this sleep-then-act kind and {n['UNSURE']} unsure"
        )


if __name__ == "__main__":
    unittest.main()
