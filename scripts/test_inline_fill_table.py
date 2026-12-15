import json
import tempfile
import unittest
from pathlib import Path

import inline_fill_table as ift


def fill_row(wps, mem=3e6, flushes=16, timed=False):
    r = {
        "records": 1000,
        "verified": {"rows": 1000},
        "load": {"secs": 1000 / wps, "writes_per_sec": wps},
        "engine_stats": {"flushes": flushes, "group_commits": 250, "stall_micros": 0},
    }
    if timed:
        r["engine_stats"].update(
            {
                "wp_groups": 250,
                "wp_group_ns": 5e6,
                "wp_wal_ns": 1e6,
                "wp_wal_encode_ns": 1e5,
                "wp_mem_ns": mem,
                "wp_wake_ns": 2e6,
                "wp_lock_wait_ns": 1e6,
            }
        )
    return r


def make_job(d, rounds):
    """rounds: list of (b_R, c_R, b_S, c_S, b_mem, c_mem); odd rounds B first."""
    d = Path(d)
    (d / "rows").mkdir()
    tsv = ["run\trc"]
    for rd, (bR, cR, bS, cS, bm, cm) in enumerate(rounds, start=1):
        first = "b" if rd % 2 == 1 else "c"
        for b, R, S, mem in (("b", bR, bS, bm), ("c", cR, cS, cm)):
            for cell, wps, timed in (("R", R, False), ("Rt", R, True), ("S", S, False)):
                name = f"r{rd}-{first}-{b}-{cell}"
                (d / "rows" / f"{name}.json").write_text(
                    json.dumps(fill_row(wps, mem, timed=timed))
                )
                tsv.append(f"{name}\t0")
    (d / "runs.tsv").write_text("\n".join(tsv) + "\n")
    return d


class InlineFill(unittest.TestCase):
    def test_paired_ratios_per_order_and_the_mem_part(self):
        with tempfile.TemporaryDirectory() as d:
            make_job(
                d,
                [
                    (200.0, 220.0, 400.0, 400.0, 3e6, 2.4e6),
                    (200.0, 230.0, 400.0, 440.0, 3e6, 2.7e6),
                    (210.0, 231.0, 400.0, 400.0, 3e6, 2.4e6),
                    (200.0, 230.0, 400.0, 440.0, 3e6, 2.7e6),
                ],
            )
            s = ift.summarise(ift.load(d))
            t = ift.text(s)
        R = s["cells"]["R"]
        self.assertAlmostEqual(R["b_first"]["c_over_b"], 1.1)
        self.assertAlmostEqual(R["c_first"]["c_over_b"], 1.15)
        self.assertAlmostEqual(
            s["cells"]["Rt"]["b_first"]["parts_c_over_b"]["mem"], 0.8
        )
        self.assertAlmostEqual(
            s["cells"]["Rt"]["c_first"]["parts_c_over_b"]["mem"], 0.9
        )
        self.assertEqual(R["all"]["flushes"], {"b": [16], "c": [16]})
        # B's R in b_first: 200 and 210 around 205; S never moves.
        self.assertAlmostEqual(s["noise_floor"], 10 / 205)
        self.assertIn("C/B 1.100", t)

    def test_the_timed_cell_does_not_set_the_floor(self):
        with tempfile.TemporaryDirectory() as d:
            make_job(d, [(200.0, 220.0, 400.0, 400.0, 3e6, 2.4e6)] * 4)
            rt = Path(d) / "rows" / "r1-b-b-Rt.json"
            r = json.loads(rt.read_text())
            r["load"]["writes_per_sec"] = 100.0
            rt.write_text(json.dumps(r))
            s = ift.summarise(ift.load(d))
        self.assertEqual(s["noise_floor"], 0.0)

    def test_a_failed_run_is_listed_and_an_unverified_row_refused(self):
        with tempfile.TemporaryDirectory() as d:
            make_job(d, [(200.0, 220.0, 400.0, 400.0, 3e6, 2.4e6)])
            tsv = Path(d) / "runs.tsv"
            tsv.write_text(tsv.read_text().replace("r1-b-c-S\t0", "r1-b-c-S\t1"))
            self.assertEqual(ift.load(d)["failed"], ["r1-b-c-S"])
            row = Path(d) / "rows" / "r1-b-b-R.json"
            r = json.loads(row.read_text())
            r["verified"]["rows"] = 999
            row.write_text(json.dumps(r))
            with self.assertRaises(ValueError):
                ift.load(d)


if __name__ == "__main__":
    unittest.main()
