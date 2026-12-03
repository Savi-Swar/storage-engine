"""Self-test for check_readme_numbers.py: it must catch drift, not just pass.

Run: python3 -I -m unittest discover -s scripts -p 'test_*.py'
"""

import json
import unittest
from pathlib import Path

import check_readme_numbers as c

ROOT = Path(__file__).resolve().parent.parent
README = (ROOT / "README.md").read_text()
MANIFEST = json.loads((ROOT / "scripts/readme_numbers.json").read_text())


def errors(text, manifest=MANIFEST):
    return c.check(text, manifest)[0]


class CheckReadmeNumbers(unittest.TestCase):
    def test_committed_readme_passes(self):
        self.assertEqual(errors(README), [])

    def test_new_unmapped_number_fails(self):
        text = README.replace("## Limits", "Reads are 7x faster now.\n\n## Limits")
        self.assertTrue(any("unmapped number '7'" in e for e in errors(text)))

    def test_number_changed_in_prose_fails(self):
        text = README.replace(
            "median 120 ms, 64 to 591 ms", "median 65 ms, 64 to 591 ms"
        )
        errs = errors(text)
        # The edited passage no longer matches, so its numbers are unmapped.
        self.assertTrue(any("manifest passage not in README" in e for e in errs))
        self.assertTrue(any("unmapped number '65'" in e for e in errs))

    def test_value_disagreeing_with_data_fails(self):
        text = README.replace("703 writes and 704 reads", "803 writes and 704 reads")
        m = json.loads(json.dumps(MANIFEST))
        for claim in m["claims"]:
            if claim["text"].startswith("703 writes"):
                claim["text"] = claim["text"].replace("703", "803")
                claim["checks"][0]["value"] = "803"
        self.assertTrue(any("data says '703'" in e for e in errors(text, m)))

    def test_number_without_a_check_fails(self):
        m = json.loads(json.dumps(MANIFEST))
        for claim in m["claims"]:
            if claim["text"].startswith("703 writes"):
                claim["checks"] = claim["checks"][1:]
        self.assertTrue(
            any("'703'" in e and "has no check" in e for e in errors(README, m))
        )

    def test_edited_generated_block_fails(self):
        start = README.index(c.START)
        i = README.index("| lsm |", start)
        text = README[:i] + "| lsm | 999k" + README[i + len("| lsm |") :]
        self.assertTrue(any("generated YCSB block differs" in e for e in errors(text)))

    def test_code_and_names_are_exempt(self):
        text = README.replace(
            "## Limits", "Run `--rows 12345`; L0 and LZ4 are names.\n\n## Limits"
        )
        self.assertEqual(errors(text), [])


if __name__ == "__main__":
    unittest.main()
