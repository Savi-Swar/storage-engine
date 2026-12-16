"""Tests for scripts/h2h_reads_table.py on synthetic job folders."""

import json
import sys
import tempfile
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))
import h2h_reads_table as hr


def row(cell, engine, rate, p99, ops=1_000_000, secs=1.0, **over):
    r = {
        "engine": "rocksdb" if engine == "o" else "lsm",
        "threads": 8,
        "rocksdb_stats": "off" if engine == "o" else None,
        "workload": cell.lower(),
        "records": 1_000_000,
        "ops": ops,
        "value_size": 1000,
        "settle_l0_empty": True,
        "run": {
            "ops_per_sec": rate,
            "secs": secs,
            "per_op": {
                "read": {"count": ops - ops // 20, "p99_us": p99},
                "insert": {"count": ops // 20, "p99_us": 30.0},
            },
        },
    }
    r.update(over)
    return r


def job(rows, failed=(), ops=None):
    d = Path(tempfile.mkdtemp())
    if ops is not None:
        (d / "ops.txt").write_text(f"{ops}\n")
    (d / "rows").mkdir()
    lines = ["run\tround\tfirst\tengine\tcell\trc"]
    for name, r in rows.items():
        (d / "rows" / f"{name}.json").write_text(json.dumps(r))
        lines.append(f"{name}\t1\to\to\tB\t{1 if name in failed else 0}")
    (d / "runs.tsv").write_text("\n".join(lines) + "\n")
    return d


def full():
    """6 rounds. B: this engine 1.2x RocksDB's ops/s and 4x its p99 in
    every round. C: 0.8x in RocksDB-first rounds and 1.05x in the others.
    D: equal, except RocksDB's ops/s is 110 in round 3."""
    rows = {}
    for rd in range(1, 7):
        first = "o" if rd % 2 else "l"
        for e in "ol":
            l = e == "l"
            rows[f"r{rd}-{first}-{e}-B"] = row("B", e, 120.0 if l else 100.0, 40.0 if l else 10.0)
            c_rate = (80.0 if first == "o" else 105.0) if l else 100.0
            rows[f"r{rd}-{first}-{e}-C"] = row("C", e, c_rate, 10.0)
            d_rate = 110.0 if (rd, e) == (3, "o") else 100.0
            rows[f"r{rd}-{first}-{e}-D"] = row("D", e, d_rate, 10.0)
    return rows


class Summary(unittest.TestCase):
    def test_ratios_floors_and_verdicts(self):
        s = hr.summarise(hr.load(job(full())))
        b = s["cells"]["B"]
        self.assertEqual(b["verdicts"], {"rate": "this engine faster", "read_p99": "this engine's read p99 higher"})
        self.assertAlmostEqual(b["orders"]["o_first"]["l_over_o"]["rate"], 1.2)
        self.assertEqual(b["floors"], {"rate": 0.0, "read_p99": 0.0})
        c = s["cells"]["C"]
        self.assertAlmostEqual(c["orders"]["o_first"]["l_over_o"]["rate"], 0.8)
        self.assertEqual(c["verdicts"]["rate"], "no difference beyond the noise")
        d = s["cells"]["D"]
        # RocksDB's D in RocksDB-first rounds (1, 3, 5): 100, 110, 100.
        self.assertAlmostEqual(d["floors"]["rate"], 0.1)
        self.assertEqual(d["verdicts"]["rate"], "no difference beyond the noise")
        self.assertEqual(s["failed_runs"], [])

    def test_both_orders_past_1_but_inside_the_floor_is_no_difference(self):
        o = hr.ORDERS
        self.assertEqual(hr.verdict({o[0]: 1.05, o[1]: 1.08}, 0.10), "no difference beyond the noise")
        self.assertEqual(hr.verdict({o[0]: 0.95, o[1]: 0.92}, 0.10), "no difference beyond the noise")
        self.assertEqual(hr.verdict({o[0]: 1.11, o[1]: 1.12}, 0.10), "this engine faster")
        self.assertEqual(hr.verdict({o[0]: 0.89, o[1]: 0.88}, 0.10), "RocksDB faster")
        # One order past the floor is not enough.
        self.assertEqual(hr.verdict({o[0]: 1.20, o[1]: 1.05}, 0.10), "no difference beyond the noise")
        self.assertEqual(hr.verdict({o[0]: 0.80, o[1]: 0.95}, 0.10), "no difference beyond the noise")

    def test_floors_are_per_cell(self):
        rows = full()
        # A noisy D must not widen B's floor.
        for rd in (1, 3, 5):
            rows[f"r{rd}-o-o-D"] = row("D", "o", 50.0 * rd, 10.0)
        s = hr.summarise(hr.load(job(rows)))
        self.assertEqual(s["cells"]["B"]["floors"]["rate"], 0.0)
        self.assertGreater(s["cells"]["D"]["floors"]["rate"], 1.0)

    def test_rocksdb_faster_in_both_orders(self):
        rows = full()
        for rd in range(1, 7):
            first = "o" if rd % 2 else "l"
            rows[f"r{rd}-{first}-l-C"] = row("C", "l", 70.0, 10.0)
        s = hr.summarise(hr.load(job(rows)))
        self.assertEqual(s["cells"]["C"]["verdicts"]["rate"], "RocksDB faster")

    def test_rows_that_ran_the_wrong_thing_are_refused(self):
        bad = {
            "r1-o-o-B": row("B", "o", 1.0, 1.0, rocksdb_stats="on"),
            "r1-o-l-C": row("C", "l", 1.0, 1.0, settle_l0_empty=False),
            "r1-o-o-D": row("C", "o", 1.0, 1.0),
            "r1-o-l-B": row("B", "l", 1.0, 1.0, threads=4),
        }
        for name, r in bad.items():
            with self.subTest(name=name):
                rows = full()
                rows[name] = r
                with self.assertRaises(ValueError):
                    hr.summarise(hr.load(job(rows)))

    def test_an_unexpected_file_is_refused(self):
        rows = full()
        rows["r1-o-o-A"] = row("A", "o", 1.0, 1.0)
        with self.assertRaises(ValueError):
            hr.load(job(rows))

    def test_failed_runs_are_listed_and_text_has_every_cell(self):
        d = job(full(), failed={"r2-l-o-C"})
        s = hr.summarise(hr.load(d))
        self.assertEqual(s["failed_runs"], ["r2-l-o-C"])
        t = hr.text(s)
        for c in "BCD":
            self.assertIn(f"\n{c}: floors", "\n" + t)


class LongPhases(unittest.TestCase):
    OPS = 40_000_000

    def long_rows(self):
        return {
            n: row(r["workload"].upper(), "o" if r["engine"] == "rocksdb" else "l", r["run"]["ops_per_sec"],
                   r["run"]["per_op"]["read"]["p99_us"], ops=self.OPS, secs=30.0 + i)
            for i, (n, r) in enumerate(full().items())
        }

    def test_a_job_with_ops_txt_takes_that_many_operations(self):
        s = hr.summarise(hr.load(job(self.long_rows(), ops=self.OPS)))
        self.assertEqual(s["ops"], self.OPS)
        self.assertEqual(s["run_secs"], {"min": 30.0, "max": 30.0 + len(full()) - 1})
        self.assertEqual(s["cells"]["B"]["verdicts"]["rate"], "this engine faster")

    def test_rows_of_another_length_are_refused(self):
        for ops in (None, 1_000_000, 20_000_000):
            with self.subTest(ops=ops):
                with self.assertRaises(ValueError):
                    hr.summarise(hr.load(job(full() if ops is None else self.long_rows(), ops=ops if ops else self.OPS)))

    def test_a_short_job_has_no_run_secs_field(self):
        s = hr.summarise(hr.load(job(full())))
        self.assertNotIn("run_secs", s)


class ThreadCells(unittest.TestCase):
    """C4 and C8: YCSB C at 4 and 8 client threads in one job."""

    def rows(self, c4_threads=4, c8_threads=8):
        rows = {}
        for rd in range(1, 7):
            first = "o" if rd % 2 else "l"
            for e in "ol":
                l = e == "l"
                rows[f"r{rd}-{first}-{e}-C4"] = row("C", e, 100.0, 12.0 if l else 10.0, ops=40_000_000, threads=c4_threads)
                rows[f"r{rd}-{first}-{e}-C8"] = row("C", e, 87.0 if l else 100.0, 150.0 if l else 10.0, ops=40_000_000, threads=c8_threads)
        return rows

    def test_both_thread_counts_are_summarised_as_their_own_cells(self):
        s = hr.summarise(hr.load(job(self.rows(), ops=40_000_000)))
        self.assertEqual(sorted(s["cells"]), ["C4", "C8"])
        self.assertAlmostEqual(s["cells"]["C4"]["orders"]["o_first"]["l_over_o"]["read_p99"], 1.2)
        self.assertAlmostEqual(s["cells"]["C8"]["orders"]["l_first"]["l_over_o"]["read_p99"], 15.0)
        self.assertEqual(s["cells"]["C8"]["verdicts"]["rate"], "RocksDB faster")
        self.assertEqual(s["cells"]["C4"]["verdicts"]["rate"], "no difference beyond the noise")

    def test_a_row_on_the_wrong_thread_count_is_refused(self):
        for over in ({"c4_threads": 8}, {"c8_threads": 4}):
            with self.subTest(**over):
                with self.assertRaises(ValueError):
                    hr.load(job(self.rows(**over), ops=40_000_000))

    def test_plain_c_still_means_8_threads(self):
        r = row("C", "l", 1.0, 1.0, threads=4)
        with self.assertRaises(ValueError):
            hr.figures("C", "l", r, 1_000_000)
        self.assertEqual(hr.figures("C", "l", row("C", "l", 1.0, 1.0), 1_000_000)["rate"], 1.0)


class BDCells(unittest.TestCase):
    """B4, B8, D4 and D8: YCSB B and D at 4 and 8 client threads."""

    def rows(self, w, t8=8):
        rows = {}
        for rd in range(1, 7):
            first = "o" if rd % 2 else "l"
            for e in "ol":
                l = e == "l"
                rows[f"r{rd}-{first}-{e}-{w}4"] = row(w, e, 100.0, 11.0 if l else 10.0, ops=40_000_000, threads=4)
                rows[f"r{rd}-{first}-{e}-{w}8"] = row(w, e, 100.0, 80.0 if l else 10.0, ops=40_000_000, threads=t8)
        return rows

    def test_b_and_d_cells_are_summarised(self):
        for w in "BD":
            with self.subTest(w=w):
                s = hr.summarise(hr.load(job(self.rows(w), ops=40_000_000)))
                self.assertEqual(sorted(s["cells"]), [f"{w}4", f"{w}8"])
                self.assertAlmostEqual(s["cells"][f"{w}4"]["orders"]["o_first"]["l_over_o"]["read_p99"], 1.1)
                self.assertAlmostEqual(s["cells"][f"{w}8"]["orders"]["l_first"]["l_over_o"]["read_p99"], 8.0)

    def test_the_workload_and_thread_count_are_checked(self):
        with self.assertRaises(ValueError):
            hr.load(job(self.rows("B", t8=4), ops=40_000_000))
        r = row("D", "l", 1.0, 1.0, threads=4)
        with self.assertRaises(ValueError):
            hr.figures("B4", "l", r, 1_000_000)
        self.assertEqual(hr.figures("D4", "l", r, 1_000_000)["rate"], 1.0)


if __name__ == "__main__":
    unittest.main()
