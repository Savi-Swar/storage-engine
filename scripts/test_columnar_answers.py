"""Every committed columnar run answers each query as DuckDB did in the same
run directory: a faster wrong answer must fail a test, not only show "no"
on the site (build_site.py's "Same answer" column)."""

import glob
import json
import os
import sys
import unittest

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from build_site import norm_result

ROOT = os.path.join(
    os.path.dirname(os.path.abspath(__file__)), "..", "results", "columnar"
)


def rows(path):
    with open(path) as f:
        return [json.loads(line) for line in f if line.strip()]


def run_dirs():
    """Directories holding both engine and DuckDB query results."""
    dirs = [os.path.join(ROOT, ".")] + sorted(glob.glob(os.path.join(ROOT, "*/")))
    for d in dirs:
        duck = glob.glob(os.path.join(d, "query-duckdb-*.jsonl"))
        lsm = glob.glob(os.path.join(d, "query-lsm-*.jsonl"))
        if duck and lsm:
            yield d, duck, lsm


class ColumnarAnswers(unittest.TestCase):
    def test_there_are_runs_to_compare(self):
        self.assertGreaterEqual(len(list(run_dirs())), 2)

    def test_the_engine_answers_as_duckdb_did(self):
        for d, duck, lsm in run_dirs():
            self.assertEqual(len(duck), 1, d)
            want = {r["query"]: norm_result(r["result"]) for r in rows(duck[0])}
            for p in lsm:
                got = rows(p)
                self.assertEqual(sorted(r["query"] for r in got), sorted(want), p)
                for r in got:
                    with self.subTest(file=os.path.relpath(p, ROOT), query=r["query"]):
                        self.assertEqual(norm_result(r["result"]), want[r["query"]])

    def test_a_count_off_by_one_is_a_different_answer(self):
        self.assertNotEqual(
            norm_result([15625001, 2351251919]), norm_result([15625000, 2351251919])
        )
        self.assertEqual(
            norm_result([15625000.0, "2351251919"]), norm_result([15625000, 2351251919])
        )


if __name__ == "__main__":
    unittest.main()
