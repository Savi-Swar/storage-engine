"""Tests for scripts/h2h_table.py on synthetic job folders."""

import json
import sys
import tempfile
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))
import h2h_table as h

FILL = {
    "S1": ("fillseq", 8_000_000, 100),
    "R1": ("fillrandom", 8_000_000, 100),
    "S2": ("fillseq", 1_000_000, 1000),
    "R2": ("fillrandom", 1_000_000, 1000),
}


def row(cell, engine, rate, amp_or_p99=2.0, **over):
    """One row as the harness writes it, with only the fields the table reads."""
    r = {
        "engine": "rocksdb" if engine == "o" else "lsm",
        "threads": 8,
        "rocksdb_stats": "off" if engine == "o" else None,
    }
    if cell in FILL:
        wl, n, vs = FILL[cell]
        r.update(
            workload=wl,
            records=n,
            value_size=vs,
            verified={"rows": n, "point_reads": 1000},
            load={"writes_per_sec": rate},
            process_write_amplification=amp_or_p99,
        )
    else:
        r.update(
            workload=cell.lower(),
            records=1_000_000,
            ops=1_000_000,
            value_size=1000,
            settle_l0_empty=True,
            run={
                "ops_per_sec": rate,
                "per_op": {
                    "read": {"count": 500_000, "p99_us": amp_or_p99},
                    "update": {"count": 500_000, "p99_us": 30.0},
                },
            },
        )
    r.update(over)
    return r


def job(rows, failed=()):
    """A job folder: rows is {run name: row}."""
    d = Path(tempfile.mkdtemp())
    (d / "rows").mkdir()
    lines = ["run\tround\tfirst\tengine\tcell\trc"]
    for name, r in rows.items():
        (d / "rows" / f"{name}.json").write_text(json.dumps(r))
        rd, first, e, c = name[1:].split("-")
        lines.append(f"{name}\t{rd}\t{first}\t{e}\t{c}\t{1 if name in failed else 0}")
    (d / "runs.tsv").write_text("\n".join(lines) + "\n")
    return d


def full(cells=("S1", "A"), lsm_gain=1.5):
    """4 rounds, odd ones RocksDB first. RocksDB runs at 100 or 110 by round;
    this engine at lsm_gain times RocksDB's rate in that round."""
    rows = {}
    for rd in range(1, 5):
        first = "o" if rd % 2 else "l"
        base = 100.0 if rd <= 2 else 110.0
        for c in cells:
            rows[f"r{rd}-{first}-o-{c}"] = row(c, "o", base, 2.0 if c in FILL else 10.0)
            rows[f"r{rd}-{first}-l-{c}"] = row(
                c, "l", base * lsm_gain, 3.0 if c in FILL else 40.0
            )
    return rows


class Summary(unittest.TestCase):
    def test_ratios_per_order_and_the_floor(self):
        s = h.summarise(h.load(job(full())))
        self.assertEqual(set(s["cells"]), {"S1", "A"})
        for c in ("S1", "A"):
            for o in h.ORDERS:
                cell = s["cells"][c][o]
                self.assertAlmostEqual(cell["l_over_o"]["rate"], 1.5)
                self.assertEqual(len(cell["l_over_o_rounds"]["rate"]), 2)
                self.assertEqual(cell["per_engine"]["rate"]["o"]["min"], 100.0)
                self.assertEqual(cell["per_engine"]["rate"]["o"]["max"], 110.0)
        self.assertAlmostEqual(
            s["cells"]["S1"]["o_first"]["l_over_o"]["write_amp"], 1.5
        )
        self.assertAlmostEqual(s["cells"]["A"]["l_first"]["l_over_o"]["read_p99"], 4.0)
        # One engine's rate ranges 100 to 110 within each order: 10/105.
        self.assertAlmostEqual(s["noise_floor"], 10 / 105)
        self.assertEqual(s["failed_runs"], [])

    def test_the_orders_are_kept_apart(self):
        rows = full(("R1",))
        # Only the rounds this engine ran first are slower.
        for rd in (2, 4):
            rows[f"r{rd}-l-l-R1"]["load"]["writes_per_sec"] /= 3
        s = h.summarise(h.load(job(rows)))
        self.assertAlmostEqual(s["cells"]["R1"]["o_first"]["l_over_o"]["rate"], 1.5)
        self.assertAlmostEqual(s["cells"]["R1"]["l_first"]["l_over_o"]["rate"], 0.5)

    def test_failed_runs_are_listed(self):
        s = h.summarise(h.load(job(full(("B",)), failed={"r3-o-l-B"})))
        self.assertEqual(s["failed_runs"], ["r3-o-l-B"])

    def test_rows_that_ran_something_else_are_refused(self):
        bad = [
            ("r1-o-o-S1", {"rocksdb_stats": "on"}),
            ("r1-o-l-S1", {"engine": "rocksdb"}),
            ("r1-o-o-R2", {"records": 4_000_000}),
            ("r1-o-l-S2", {"verified": {"rows": 999_999}}),
            ("r1-o-o-A", {"settle_l0_empty": False}),
            ("r1-o-l-B", {"workload": "a"}),
            ("r1-o-l-A", {"threads": 4}),
        ]
        for name, over in bad:
            c, e = name.split("-")[3], name.split("-")[2]
            r = row(c, e, 100.0)
            r.update(over)
            with self.subTest(name=name), self.assertRaises(ValueError):
                h.load(job({name: r}))

    def test_a_short_run_phase_is_refused(self):
        r = row("A", "l", 100.0)
        r["run"]["per_op"]["read"]["count"] -= 1
        with self.assertRaises(ValueError):
            h.load(job({"r1-o-l-A": r}))

    def test_an_unexpected_file_is_refused(self):
        d = job(full(("S1",)))
        (d / "rows" / "r1-o-x-S1.json").write_text("{}")
        with self.assertRaises(ValueError):
            h.load(d)

    def test_text_and_main(self):
        d = job(full(("S2", "B")))
        t = h.text(h.summarise(h.load(d)))
        self.assertIn("noise floor", t)
        self.assertIn(
            "S2 o_first: RocksDB 105/s, this engine 158/s; rate l/o 1.500, write_amp l/o 1.500",
            t,
        )
        self.assertEqual(h.main([str(d)]), 0)
        self.assertEqual(h.main([]), 2)


if __name__ == "__main__":
    unittest.main()
