"""A README passage citing an older result of a kind must name its date.

Run: python3 -I -m unittest discover -s scripts -p 'test_result_kinds.py'
"""

import json
import unittest
from pathlib import Path

import result_kinds as rk

ROOT = Path(__file__).resolve().parent.parent
OLD = "results/2026-12-03/ycsb.jsonl"
NEW = "results/2026-12-10-laptop-statsoff/laptop/ycsb.jsonl"


def claim(text, *paths):
    return {
        "text": text,
        "checks": [{"value": "1", "expr": f"str(len(jsonl('{p}')))"} for p in paths],
    }


class StaleCitations(unittest.TestCase):
    def test_the_fixture_files_are_an_older_and_the_newest_ycsb_pass(self):
        self.assertEqual(rk.recorded_date(OLD), "2026-12-03")
        self.assertEqual(rk.newest("ycsb"), [NEW])

    def test_an_undated_passage_citing_an_older_pass_fails(self):
        readme = "## Results\n\nIntro.\n\n### Gaps\n\nC is 1.28x behind.\n"
        got = rk.stale_citations(readme, [claim("C is 1.28x behind.", OLD)])
        self.assertEqual(len(got), 1)
        self.assertIn(
            "(ycsb, recorded 2026-12-03); the newest ycsb result is from 2026-12-10", got[0]
        )
        self.assertIn("say 'Dec 3'", got[0])

    def test_a_date_in_the_subsection_or_the_section_intro_is_enough(self):
        for readme in (
            "## Results\n\nIntro.\n\n### Gaps in the Dec 3 pass\n\nC is 1.28x behind.\n",
            "## Results\n\nMeasured on Dec 3.\n\n### Gaps\n\nC is 1.28x behind.\n",
            "## Results\n\n### Gaps\n\nThe pass in `results/2026-12-03/` ran first. C is 1.28x behind.\n",
        ):
            self.assertEqual(
                rk.stale_citations(readme, [claim("C is 1.28x behind.", OLD)]),
                [],
                readme,
            )

    def test_a_longer_day_in_scope_does_not_date_the_older_pass(self):
        # "Dec 30" contains "Dec 3"; stale_citations must still flag the Dec 3 file.
        readme = "## Results\n\nMeasured on Dec 30.\n\n### Gaps\n\nC is 1.28x behind.\n"
        got = rk.stale_citations(readme, [claim("C is 1.28x behind.", OLD)])
        self.assertEqual(len(got), 1)
        self.assertIn("say 'Dec 3'", got[0])

    def test_a_date_in_another_subsection_or_after_the_passage_does_not_count(self):
        for readme in (
            "## Results\n\n### Earlier\n\nDec 3 was cold.\n\n### Gaps\n\nC is 1.28x behind.\n",
            "## Results\n\n### Gaps\n\nC is 1.28x behind. That was Dec 3.\n",
        ):
            self.assertEqual(
                len(rk.stale_citations(readme, [claim("C is 1.28x behind.", OLD)])),
                1,
                readme,
            )

    def test_a_table_row_needs_the_date_in_the_row(self):
        c = claim("within 1.28x", OLD)
        undated = "## Status, first written Dec 3\n\n| Row | Measured |\n|---|---|\n| YCSB | within 1.28x |\n"
        dated = "## Status\n\n| Row | Measured |\n|---|---|\n| YCSB | on Dec 3, within 1.28x |\n"
        self.assertEqual(len(rk.stale_citations(undated, [c])), 1)
        self.assertEqual(rk.stale_citations(dated, [c]), [])

    def test_a_passage_that_also_cites_the_newest_pass_passes(self):
        readme = "## Results\n\nC went from 1.28x to 1.54x.\n"
        self.assertEqual(
            rk.stale_citations(
                readme, [claim("C went from 1.28x to 1.54x.", OLD, NEW)]
            ),
            [],
        )

    def test_a_directory_cited_whole_counts_its_files(self):
        readme = "## Backup\n\nThree laptop runs.\n"
        c = {
            "text": "Three laptop runs.",
            "checks": [
                {"value": "Three", "expr": "str(len(files('results/backup/')))"}
            ],
        }
        self.assertEqual(len(rk.stale_citations(readme, [c])), 1)

    def test_the_readme_names_the_date_of_every_older_result_it_cites(self):
        manifest = json.loads((ROOT / "scripts/readme_numbers.json").read_text())
        self.assertEqual(
            rk.stale_citations((ROOT / "README.md").read_text(), manifest["claims"]), []
        )

    def test_date_words(self):
        self.assertEqual(rk.date_words("2026-12-03"), "Dec 3")
        self.assertEqual(rk.date_words("2027-01-24"), "Jan 24")

    def test_a_longer_day_does_not_date_a_shorter_one(self):
        self.assertFalse(rk.says_date("measured Dec 30 on a runner", "2026-12-03"))
        self.assertFalse(rk.says_date("Dec 24 and Dec 29", "2026-12-02"))
        self.assertFalse(rk.says_date("PDec 3", "2026-12-03"))
        for ok in ("on Dec 3, a pass", "(Dec 3)", "Dec 3.", "ends Dec 3", "on 2026-12-03"):
            self.assertTrue(rk.says_date(ok, "2026-12-03"), ok)

    def test_a_record_file_s_unix_time_beats_its_directory_name(self):
        # The runner fsync directory is named by the local day the run started;
        # its records were written on Dec 10 UTC.
        p = "results/tpcc/2026-12-09-runner-fsync/baseline-48469969385/sync-t1-r1/1796877221.json"
        self.assertEqual(rk.recorded_date(p), "2026-12-10")
        self.assertEqual(rk.recorded_date("results/2026-12-03/ycsb.jsonl"), "2026-12-03")

    def test_rel_does_not_depend_on_the_cwd(self):
        import os
        import tempfile

        here = os.getcwd()
        os.chdir(tempfile.gettempdir())
        try:
            self.assertEqual(rk.rel("results/2026-12-03/ycsb.jsonl"), "results/2026-12-03/ycsb.jsonl")
        finally:
            os.chdir(here)


if __name__ == "__main__":
    unittest.main()
