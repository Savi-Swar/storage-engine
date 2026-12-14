import json
import tempfile
import unittest
from pathlib import Path

import inline_ab_table as ab


def fill_row(wps, flushes=16, wa=2.3):
    return {
        "records": 100,
        "verified": {"rows": 100},
        "load": {"writes_per_sec": wps},
        "engine_stats": {"flushes": flushes},
        "write_amplification": wa,
    }


def make_job(d, rounds):
    """rounds: list of (b_rand_ns, c_rand_ns, b_R, c_R); odd rounds b first."""
    d = Path(d)
    (d / "mem").mkdir()
    (d / "rows").mkdir()
    tsv = ["run\trc"]
    for rd, (bm, cm, bf, cf) in enumerate(rounds, start=1):
        first = "b" if rd % 2 == 1 else "c"
        for b, ns, wps in (("b", bm, bf), ("c", cm, cf)):
            lines = [
                {"arm": "seq", "insert_ns": 150.0, "seek_ns": 120.0},
                {"arm": "rand", "insert_ns": ns, "seek_ns": ns * 1.2},
                {"arm": "alloc", "insert_ns": 50.0, "seek_ns": None},
            ]
            (d / "mem" / f"r{rd}-{first}-{b}.jsonl").write_text(
                "\n".join(json.dumps(x) for x in lines) + "\n"
            )
            for c in ("R", "N", "S"):
                name = f"r{rd}-{first}-{b}-{c}"
                (d / "rows" / f"{name}.json").write_text(json.dumps(fill_row(wps)))
                tsv.append(f"{name}\t0")
    (d / "runs.tsv").write_text("\n".join(tsv) + "\n")
    return d


class InlineAB(unittest.TestCase):
    def test_paired_ratios_per_order(self):
        with tempfile.TemporaryDirectory() as d:
            make_job(d, [(1000, 700, 200e3, 220e3), (900, 720, 210e3, 210e3)])
            s = ab.summarise(ab.load(d))
        self.assertAlmostEqual(
            s["membench"]["b_first"]["rand"]["insert_ns"]["c_over_b"]["median"], 0.7
        )
        self.assertAlmostEqual(
            s["membench"]["c_first"]["rand"]["insert_ns"]["c_over_b"]["median"], 0.8
        )
        self.assertAlmostEqual(s["fill"]["b_first"]["R"]["c_over_b"]["median"], 1.1)
        self.assertAlmostEqual(s["fill"]["c_first"]["R"]["c_over_b"]["median"], 1.0)
        self.assertAlmostEqual(s["fill"]["all"]["R"]["c_over_b"]["median"], 1.05)
        self.assertEqual(s["fill"]["all"]["R"]["flushes"], {"b": [16], "c": [16]})
        self.assertIsNone(s["membench"]["all"]["alloc"].get("seek_ns"))

    def test_noise_floor_is_one_binary_in_one_order(self):
        with tempfile.TemporaryDirectory() as d:
            make_job(
                d,
                [
                    (1000, 700, 200e3, 220e3),
                    (900, 700, 200e3, 220e3),
                    (1100, 700, 200e3, 220e3),
                    (900, 700, 200e3, 220e3),
                ],
            )
            s = ab.summarise(ab.load(d))
        # B's rand in b_first: 1000 and 1100 around 1050.
        self.assertAlmostEqual(s["noise_floor"], 100 / 1050)

    def test_a_failed_run_is_listed_and_an_unverified_row_refused(self):
        with tempfile.TemporaryDirectory() as d:
            make_job(d, [(1000, 700, 200e3, 220e3)])
            tsv = Path(d) / "runs.tsv"
            tsv.write_text(tsv.read_text().replace("r1-b-c-S\t0", "r1-b-c-S\t1"))
            self.assertEqual(ab.load(d)["failed"], ["r1-b-c-S"])
            row = Path(d) / "rows" / "r1-b-b-N.json"
            r = json.loads(row.read_text())
            r["verified"]["rows"] = 99
            row.write_text(json.dumps(r))
            with self.assertRaises(ValueError):
                ab.load(d)

    def test_text(self):
        with tempfile.TemporaryDirectory() as d:
            make_job(d, [(1000, 700, 200e3, 220e3), (900, 720, 210e3, 210e3)])
            t = ab.text(ab.summarise(ab.load(d)))
        self.assertIn("b_first fill R: B 200.0k/s, C 220.0k/s, C/B 1.100", t)


if __name__ == "__main__":
    unittest.main()
