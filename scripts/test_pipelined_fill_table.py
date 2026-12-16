"""Tests for pipelined_fill_table.py on small hand-made jobs."""

import json
import sys
import tempfile
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))
import pipelined_fill_table as pft

N = 1000


def row(wps, group_ns=500_000, mem_ns=300_000, groups=250, verified=N):
    secs = N / wps
    return {
        "records": N,
        "verified": {"rows": verified},
        "load": {
            "writes_per_sec": wps,
            "secs": secs,
            "cpu": {"process_secs": 2 * secs},
        },
        "engine_stats": {
            "flushes": 1,
            "group_commits": groups,
            "wp_groups": groups,
            "wp_group_ns": group_ns,
            "wp_wal_ns": 100_000,
            "wp_mem_ns": mem_ns,
        },
    }


def make_job(d, pairs):
    """pairs: per round, (B writes/s, C writes/s) for every cell."""
    d = Path(d)
    (d / "rows").mkdir()
    lines = ["run\tround\tfirst\tbin\tcell\trc"]
    for rd, (b, c) in enumerate(pairs, 1):
        first = "b" if rd % 2 else "c"
        for cell in ("R", "Rt", "S"):
            for binary, wps in (("b", b), ("c", c)):
                name = f"r{rd}-{first}-{binary}-{cell}"
                (d / "rows" / f"{name}.json").write_text(json.dumps(row(wps)))
                lines.append(f"{name}\t{rd}\t{first}\t{binary}\t{cell}\t0")
    (d / "runs.tsv").write_text("\n".join(lines) + "\n")


class Measures(unittest.TestCase):
    def test_per_write_measures_and_the_gap(self):
        m = pft.measures(row(250_000.0))
        self.assertAlmostEqual(m["wall"], 4000.0)
        self.assertAlmostEqual(m["serial"], 500.0)
        self.assertAlmostEqual(m["gap"], 3500.0)
        self.assertAlmostEqual(m["wal"], 100.0)
        self.assertAlmostEqual(m["mem"], 300.0)
        self.assertAlmostEqual(m["cpu"], 8000.0)
        self.assertAlmostEqual(m["group"], 4.0)

    def test_untimed_or_partly_timed_rows_are_refused(self):
        r = row(1.0)
        r["engine_stats"]["wp_groups"] = 0
        with self.assertRaises(ValueError):
            pft.measures(r)
        r["engine_stats"]["wp_groups"] = 3
        with self.assertRaises(ValueError):
            pft.measures(r)


class Summary(unittest.TestCase):
    def test_ratios_per_order_and_the_floor(self):
        with tempfile.TemporaryDirectory() as d:
            make_job(
                d, [(100.0, 150.0), (100.0, 120.0), (110.0, 132.0), (100.0, 130.0)]
            )
            s = pft.summarise(pft.load(d))
        r = s["cells"]["R"]
        self.assertAlmostEqual(r["b_first"]["c_over_b"], 1.35)
        self.assertAlmostEqual(r["c_first"]["c_over_b"], 1.25)
        self.assertAlmostEqual(r["all"]["c_over_b"], 1.25)
        self.assertAlmostEqual(
            s["cells"]["Rt"]["b_first"]["measures_c_over_b"]["wall"],
            (1 / 1.5 + 1 / 1.2) / 2,
        )
        # The widest: C's writes/s in the b_first rounds, 150 and 132.
        self.assertAlmostEqual(s["noise_floor"], 18 / 141)

    def test_an_unverified_row_is_refused_and_a_failed_run_listed(self):
        with tempfile.TemporaryDirectory() as d:
            make_job(d, [(100.0, 110.0)])
            tsv = Path(d) / "runs.tsv"
            tsv.write_text(
                tsv.read_text().replace(
                    "r1-b-c-S\t1\tb\tc\tS\t0", "r1-b-c-S\t1\tb\tc\tS\t1"
                )
            )
            self.assertEqual(pft.load(d)["failed"], ["r1-b-c-S"])
            p = Path(d) / "rows" / "r1-b-b-R.json"
            p.write_text(json.dumps(row(100.0, verified=N - 1)))
            with self.assertRaises(ValueError):
                pft.load(d)


if __name__ == "__main__":
    unittest.main()
