import json
import tempfile
import unittest
from pathlib import Path

import membench_table as mt


def row(rd, arm, insert, seek, first=None):
    first = first or ("seq" if rd % 2 == 1 else "alloc")
    return {
        "round": rd,
        "arm": arm,
        "first": first,
        "insert_ns": insert,
        "seek_ns": seek,
        "entries": 262144,
        "position": 1,
    }


def job(rounds):
    rows = []
    for rd, (seq, rand, alloc, sseq, srand) in enumerate(rounds, start=1):
        rows += [
            row(rd, "seq", seq, sseq),
            row(rd, "rand", rand, srand),
            row(rd, "alloc", alloc, None),
        ]
    return rows


class MembenchTable(unittest.TestCase):
    def test_e_share_and_alloc_per_round(self):
        s = mt.summarise(job([(150, 650, 50, 100, 600), (130, 730, 60, 110, 710)]))
        r1, r2 = s["per_round"]
        self.assertEqual((r1["order"], r1["E_ns"]), ("seq_first", 500))
        self.assertAlmostEqual(r1["search_share"], 1.0)
        self.assertAlmostEqual(r1["alloc_over_rand"], 50 / 650)
        self.assertEqual((r2["order"], r2["E_ns"]), ("alloc_first", 600))
        self.assertAlmostEqual(r2["search_share"], 1.0)

    def test_each_order_is_scored_on_its_own_rounds(self):
        s = mt.summarise(
            job(
                [
                    (100, 600, 50, 100, 600),
                    (200, 1200, 50, 200, 1200),
                    (100, 700, 50, 100, 700),
                    (200, 1000, 50, 200, 1000),
                ]
            )
        )
        self.assertEqual(s["ratios"]["seq_first"]["E_ns"], 550)
        self.assertEqual(s["ratios"]["alloc_first"]["E_ns"], 900)
        self.assertEqual(s["ratios"]["all"]["E_ns"], 850 - 150)
        self.assertEqual(s["arms"]["seq_first"]["rand"]["insert_ns"]["n"], 2)

    def test_noise_floor_is_the_widest_arm_in_one_order(self):
        s = mt.summarise(
            job(
                [
                    (100, 600, 50, 100, 600),
                    (100, 600, 50, 100, 600),
                    (110, 600, 50, 100, 600),
                    (100, 600, 50, 100, 600),
                ]
            )
        )
        # seq in seq_first: 100 and 110 around a median of 105.
        self.assertAlmostEqual(s["noise_floor"], 10 / 105)

    def test_no_gain_from_random_keys_gives_no_share(self):
        s = mt.summarise(job([(150, 150, 50, 100, 600)]))
        self.assertIsNone(s["per_round"][0]["search_share"])
        self.assertIsNone(s["ratios"]["all"]["search_share"])
        self.assertIsNone(s["arms"]["alloc_first"])

    def test_a_round_missing_an_arm_is_refused(self):
        rows = job([(150, 650, 50, 100, 600)])[:2]
        with self.assertRaises(ValueError):
            mt.summarise(rows)

    def test_reads_a_jobs_rows_and_prints_text(self):
        with tempfile.TemporaryDirectory() as d:
            (Path(d) / "rows.jsonl").write_text(
                "\n".join(json.dumps(r) for r in job([(150, 650, 50, 100, 600)])) + "\n"
            )
            s = mt.summarise(mt.load(d))
            self.assertEqual(s["rounds"], 1)
            self.assertIn("E 500 ns, search share 1.00", mt.text(s))


if __name__ == "__main__":
    unittest.main()
