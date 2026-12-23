"""The test-sleep-races results README against its kept outputs."""

import re
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
DIR = ROOT / "results" / "test-sleep-races" / "2026-12-23"


def norm(s):
    return " ".join(s.split())


def verdict(path):
    """ok or FAILED, from the run's own cargo test summary."""
    results = re.findall(r"^test result: (ok|FAILED)\.", path.read_text(), re.MULTILINE)
    assert len(results) == 1, path
    return results[0]


def rows(text, first):
    """Table rows whose first cell matches `first`, as lists of stripped cells."""
    out = []
    for line in text.splitlines():
        if not line.startswith("|"):
            continue
        cells = [c.strip() for c in line.strip().strip("|").split("|")]
        if re.fullmatch(first, cells[0]):
            out.append(cells)
    return out


class SleepRaces(unittest.TestCase):
    def setUp(self):
        self.text = (DIR / "README.md").read_text()
        self.readme = norm(self.text)

    def says(self, phrase):
        self.assertIn(norm(phrase), self.readme)

    def test_injection_table(self):
        table = rows(self.text, r"J\d")
        self.assertEqual([r[0] for r in table], ["J1", "J2", "J3", "J4", "J5", "J6"])
        for name, _, before, after in table:
            self.assertEqual(
                verdict(DIR / "inject-before" / f"{name}.txt"), before, name
            )
            self.assertEqual(verdict(DIR / "inject-after" / f"{name}.txt"), after, name)
        self.assertEqual(
            [(r[2], r[3]) for r in table],
            [("FAILED", "ok")] * 4 + [("ok", "ok"), ("FAILED", "ok")],
        )

    def test_other_j5_versions_passed_both(self):
        for v in ["J5-backoff", "J5-keepqueue", "J5-lossless50"]:
            self.says(f"`{v}.txt`")
            for side in ["inject-before", "inject-after"]:
                self.assertEqual(verdict(DIR / side / f"{v}.txt"), "ok", (side, v))
        self.says("All four passed before and after.")

    def test_mutant_table(self):
        table = rows(self.text, r"(K\d .*|control: .*)")
        self.assertEqual(len(table), 7)
        for cells in table:
            name = cells[0].split()[0].rstrip(":")
            self.assertEqual(verdict(DIR / "mutants" / f"{name}.txt"), cells[2], name)
        self.assertEqual([r[2] for r in table], ["FAILED"] * 6 + ["ok"])

    def test_first_k4_survived(self):
        self.assertEqual(verdict(DIR / "mutants" / "K4-serve-bounds.txt"), "ok")
        self.says("survived")

    def test_lock_retry_load(self):
        log = (DIR / "lock-retry-load.txt").read_text()
        m = re.search(r"under (\d+) burners: pass=(\d+) fail=(\d+) in (\d+) s", log)
        burners, ok, failed, secs = map(int, m.groups())
        self.assertEqual(failed, 0)
        cpus = int(re.search(r" nproc (\d+)", log).group(1))
        load = re.findall(r"load average: ([\d.]+),", log)[-1]
        self.says(
            f"it passed {ok} of {ok + failed} under {burners} burners on {cpus} CPUs "
            f"(load average {load} at the end), about {secs / ok:.1f} s per run"
        )
        self.assertIn("--- rc=0", log)


if __name__ == "__main__":
    unittest.main()
