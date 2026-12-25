"""Committed host records name process categories, never programs."""

import unittest
from pathlib import Path

import host_categories as hc

ROOT = Path(__file__).resolve().parent.parent

RAW = """== before 22:17:20Z
17:17  up 21 days,  3:59, 1 user, load averages: 3.17 7.00 6.78
Now drawing from 'AC Power'
 %CPU    RSS COMM
 54.0  20288 /sbin/launchd
 10.2   5040 top
  1.4 134784 /Applications/Some Bot.app/Contents/MacOS/Some Bot
  0.7 302160 /Users/x/Library/Application Support/Claude/claude-code/2.1/claude.app/Contents/MacOS/claude
  0.2 237680 /Applications/Google Chrome.app/Contents/Frameworks/Helpers/Google Chrome Helper
  3.0  90000 /Users/x/.rustup/toolchains/stable/bin/rustc
  2.0  80000 /Applications/Docker.app/Contents/MacOS/com.docker.backend
  9.9  12345 /Users/x/work/bins/c/rkv
== after 22:18:45Z
17:18  up 21 days, 4 hrs, 1 user, load averages: 2.44 5.90 6.38
Now drawing from 'AC Power'
 %CPU    RSS COMM
  0.8 540544 /Applications/Claude.app/Contents/MacOS/Claude
"""


class HostCategories(unittest.TestCase):
    def test_each_command_becomes_its_category_and_the_figures_stay(self):
        out = hc.rewrite(RAW)
        lines = out.splitlines()
        self.assertEqual(lines[0], "== before 22:17:20Z")
        self.assertEqual(lines[1], RAW.splitlines()[1])
        self.assertEqual(lines[2], "Now drawing from 'AC Power'")
        got = [tuple(l.split(None, 2)) for l in lines[4:12]]
        self.assertEqual(
            got,
            [
                ("54.0", "20288", "system"),
                ("10.2", "5040", "system"),
                ("1.4", "134784", "other"),
                ("0.7", "302160", "claude/session"),
                ("0.2", "237680", "browser"),
                ("3.0", "90000", "build/compile"),
                ("2.0", "80000", "docker/vm"),
                ("9.9", "12345", "other"),
            ],
        )
        self.assertEqual(lines[12], "== after 22:18:45Z")
        self.assertEqual(lines[16].split(None, 2), ["0.8", "540544", "claude/session"])
        self.assertEqual(len(lines), len(RAW.splitlines()))

    def test_a_rewritten_record_holds_only_categories(self):
        self.assertTrue(set(hc.process_values(hc.rewrite(RAW))) <= set(hc.CATEGORIES))
        # and the check below is not vacuous: the raw record fails it
        self.assertFalse(set(hc.process_values(RAW)) <= set(hc.CATEGORIES))

    def test_committed_host_records_hold_only_categories(self):
        files = sorted(ROOT.glob("results/**/*.host-categories.txt"))
        for path in files:
            values = hc.process_values(path.read_text())
            self.assertTrue(values, f"{path}: no process line read")
            bad = sorted(set(values) - set(hc.CATEGORIES))
            self.assertEqual(bad, [], f"{path}: process value outside the category set")

    def test_no_raw_host_record_is_committed_beside_a_rewritten_one(self):
        for path in ROOT.glob("results/**/*.host-categories.txt"):
            raw = path.with_name(path.name.replace(".host-categories.txt", ".host.txt"))
            self.assertFalse(raw.exists(), f"{raw} is a raw host record")


if __name__ == "__main__":
    unittest.main()
