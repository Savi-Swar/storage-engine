"""Tests for scripts/h2h_aef_table.py on synthetic job folders, and that
scripts/h2h_reads_table.py still gives the committed runs' summaries."""

import contextlib
import io
import json
import re
import sys
import tempfile
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "scripts"))
import h2h_aef_table as ha  # noqa: E402
import h2h_reads_table as hr  # noqa: E402

OPS = 12_000_000
NOISE = "no difference beyond the noise"
# workload -> its two histograms: (name in the row, share of the operations)
HISTS = {
    "A": (("read", 0.5), ("update", 0.5)),
    "E": (("scan", 0.95), ("insert", 0.05)),
    "F": (("read", 0.5), ("rmw", 0.5)),
}
# workload -> its two latency figures and the words in their verdicts
P99 = {
    "A": (("read_p99", "read"), ("update_p99", "update")),
    "E": (("scan_p99", "scan"), ("insert_p99", "insert")),
    "F": (("read_p99", "read"), ("rmw_p99", "read-modify-write")),
}


def row(cell, engine, rate, first=10.0, second=10.0, ops=OPS, secs=40.0, **over):
    """A row of `cell`; `first` and `second` are the p99s of the workload's
    two histograms, in HISTS order."""
    (h1, share), (h2, _) = HISTS[cell[0]]
    n1 = int(ops * share)
    r = {
        "engine": "rocksdb" if engine == "o" else "lsm",
        "threads": int(cell[1:]),
        "rocksdb_stats": "off" if engine == "o" else None,
        "workload": cell[0].lower(),
        "records": 1_000_000,
        "ops": ops,
        "value_size": 1000,
        "settle_l0_empty": True,
        "run": {
            "ops_per_sec": rate,
            "secs": secs,
            "per_op": {
                h1: {"count": n1, "p99_us": first},
                h2: {"count": ops - n1, "p99_us": second},
            },
        },
    }
    r.update(over)
    return r


def job(rows, failed=(), ops=OPS, absent=()):
    d = Path(tempfile.mkdtemp())
    if ops is not None:
        (d / "ops.txt").write_text(f"{ops}\n")
    (d / "rows").mkdir()
    lines = ["run\tround\tfirst\tengine\tcell\trc"]
    for name, r in rows.items():
        if name not in absent:
            (d / "rows" / f"{name}.json").write_text(json.dumps(r))
        lines.append(f"{name}\t1\to\to\tA4\t{1 if name in failed else 0}")
    (d / "runs.tsv").write_text("\n".join(lines) + "\n")
    return d


def build(w, f=None):
    """6 rounds of cells <w>4 and <w>8. f(cell, order, engine, round) gives
    row()'s keyword arguments for one run; by default every run is 100 ops/s
    with both p99s at 10 us."""
    rows = {}
    for rd in range(1, 7):
        first = "o" if rd % 2 else "l"
        for c in (f"{w}4", f"{w}8"):
            for e in "ol":
                kw = {"rate": 100.0}
                kw.update((f(c, first + "_first", e, rd) or {}) if f else {})
                rows[f"r{rd}-{first}-{e}-{c}"] = row(c, e, **kw)
    return rows


def summary(w, f=None, **kw):
    return ha.summarise(ha.load(job(build(w, f), **kw)))


def scaled(k, by_order, cell_n="4"):
    """f for build(): this engine's figure k is by_order[order] times
    RocksDB's in the 4-thread cell; RocksDB's is 100, 110, 100 over an
    order's three rounds, so both engines' spread in an order is 0.1."""

    def f(c, order, e, rd):
        if c[1:] != cell_n:
            return None
        base = 110.0 if rd in (3, 4) else 100.0
        return {k: base * (by_order[order] if e == "l" else 1.0)}

    return f


class Summary(unittest.TestCase):
    def test_each_workload_has_its_cells_and_figures(self):
        for w in "AEF":
            (k1, n1), (k2, n2) = P99[w]

            def f(c, order, e, rd):
                if e == "o":
                    return None
                if c.endswith("4"):
                    # 1.1x, 1.2x and 1.3x RocksDB's ops/s over an order's rounds.
                    return {
                        "rate": 100.0 + 10.0 * ((rd + 1) // 2),
                        "first": 20.0,
                        "second": 5.0,
                    }
                return {"rate": 90.0 if order == "o_first" else 105.0}

            with self.subTest(w=w):
                s = summary(w, f)
                self.assertEqual(list(s["cells"]), [f"{w}4", f"{w}8"])
                c4, c8 = s["cells"][f"{w}4"], s["cells"][f"{w}8"]
                self.assertEqual(ha.FIGURES[w], ("rate", k1, k2))
                self.assertEqual(
                    c4["verdicts"],
                    {
                        "rate": "this engine faster",
                        k1: f"this engine's {n1} p99 higher",
                        k2: f"this engine's {n2} p99 lower",
                    },
                )
                self.assertEqual(c8["verdicts"], {"rate": NOISE, k1: NOISE, k2: NOISE})
                for o in ha.ORDERS:
                    v = c4["orders"][o]
                    self.assertEqual(v["l_over_o_rounds"]["rate"], [1.1, 1.2, 1.3])
                    self.assertEqual(v["l_over_o"], {"rate": 1.2, k1: 2.0, k2: 0.5})
                    self.assertEqual(
                        v["per_engine"]["rate"]["l"],
                        {
                            "median": 120.0,
                            "min": 110.0,
                            "max": 130.0,
                            "spread": 20.0 / 120.0,
                        },
                    )
                    self.assertEqual(
                        v["per_engine"]["rate"]["o"],
                        {"median": 100.0, "min": 100.0, "max": 100.0, "spread": 0.0},
                    )
                    self.assertEqual(v["per_engine"][k1]["l"]["median"], 20.0)
                    self.assertEqual(v["per_engine"][k2]["o"]["median"], 10.0)
                self.assertEqual(c4["floors"], {"rate": 20.0 / 120.0, k1: 0.0, k2: 0.0})
                self.assertAlmostEqual(c8["orders"]["o_first"]["l_over_o"]["rate"], 0.9)
                self.assertAlmostEqual(
                    c8["orders"]["l_first"]["l_over_o"]["rate"], 1.05
                )
                self.assertEqual(s["failed_runs"], [])
                self.assertEqual(s["ops"], OPS)

    def test_a_p99_comes_from_its_own_histogram(self):
        for w in "AEF":
            (k1, _), (k2, _) = P99[w]
            r = ha.figures(
                f"{w}4", "l", row(f"{w}4", "l", 7.0, first=3.0, second=4.0), OPS
            )
            with self.subTest(w=w):
                self.assertEqual(r, {"rate": 7.0, "run_secs": 40.0, k1: 3.0, k2: 4.0})

    def test_a_verdict_needs_both_orders_beyond_the_floor(self):
        cases = (
            ((1.12, 1.12), "higher"),
            ((0.88, 0.88), "lower"),
            ((1.08, 1.08), None),  # past 1 in both orders, inside the 10% floor
            ((0.92, 0.92), None),
            ((1.30, 1.08), None),  # one order is not enough
            ((1.08, 1.30), None),
            ((0.70, 0.92), None),
            ((0.92, 0.70), None),
            ((1.30, 0.70), None),
        )
        for w in "AEF":
            for k, kw in zip(ha.FIGURES[w], ("rate", "first", "second")):
                for (a, b), want in cases:
                    with self.subTest(w=w, k=k, a=a, b=b):
                        s = summary(w, scaled(kw, {"o_first": a, "l_first": b}))
                        cell = s["cells"][f"{w}4"]
                        self.assertAlmostEqual(cell["floors"][k], 0.1)
                        self.assertEqual(
                            cell["verdicts"][k], ha.words(k)[want] if want else NOISE
                        )
                        # The other figures and the other cell are untouched.
                        for other in ha.FIGURES[w]:
                            if other != k:
                                self.assertEqual(cell["floors"][other], 0.0)
                                self.assertEqual(cell["verdicts"][other], NOISE)
                        self.assertEqual(s["cells"][f"{w}8"]["floors"][k], 0.0)

    def test_the_words_of_each_verdict(self):
        self.assertEqual(
            ha.words("rate"),
            {"higher": "this engine faster", "lower": "RocksDB faster"},
        )
        for k, name in (
            ("read_p99", "read"),
            ("update_p99", "update"),
            ("scan_p99", "scan"),
            ("insert_p99", "insert"),
            ("rmw_p99", "read-modify-write"),
        ):
            self.assertEqual(
                ha.words(k),
                {
                    "higher": f"this engine's {name} p99 higher",
                    "lower": f"this engine's {name} p99 lower",
                },
            )

    def test_floors_are_per_cell_and_per_figure(self):
        def f(c, order, e, rd):
            # RocksDB's first p99 in the 8-thread cell: 10, 30, 10 us in the RocksDB-first rounds.
            if (c[1:], e, rd) == ("8", "o", 3):
                return {"first": 30.0}

        for w in "AEF":
            k1, k2 = P99[w][0][0], P99[w][1][0]
            with self.subTest(w=w):
                s = summary(w, f)
                self.assertEqual(
                    s["cells"][f"{w}8"]["floors"], {"rate": 0.0, k1: 2.0, k2: 0.0}
                )
                self.assertEqual(
                    s["cells"][f"{w}4"]["floors"], {"rate": 0.0, k1: 0.0, k2: 0.0}
                )


class Within(unittest.TestCase):
    """RocksDB's ops/s at most 1.5 times this engine's, in both orders."""

    def rates(self, o_first, l_first):
        """RocksDB's ops/s per order in the 4-thread cell; this engine's is 100."""
        by = {"o_first": o_first, "l_first": l_first}
        return lambda c, order, e, rd: (
            {"rate": by[order]} if (c[1:], e) == ("4", "o") else None
        )

    def test_the_bound_is_inclusive_and_needs_both_orders(self):
        for w in "AEF":
            for (a, b), holds in (
                ((150.0, 150.0), True),  # exactly 1.5x
                ((150.1, 150.0), False),
                ((150.0, 150.1), False),
                ((149.9, 149.9), True),
                ((300.0, 100.0), False),
                ((100.0, 300.0), False),
                ((100.0, 100.0), True),
                ((30.0, 30.0), True),  # this engine 3.3x faster is within the bound
            ):
                with self.subTest(w=w, a=a, b=b):
                    x = summary(w, self.rates(a, b))["cells"][f"{w}4"]["within_1_5x"]
                    self.assertIs(x["holds"], holds)
                    self.assertAlmostEqual(x["rocksdb_over_this"]["o_first"], a / 100.0)
                    self.assertAlmostEqual(x["rocksdb_over_this"]["l_first"], b / 100.0)

    def test_the_bound_itself(self):
        o1, o2 = ha.ORDERS
        self.assertEqual(ha.WITHIN, 1.5)
        self.assertTrue(ha.within({o1: 1 / 1.5, o2: 1 / 1.5}))
        self.assertTrue(ha.within({o1: 100.0 / 150.0, o2: 2.0}))
        self.assertFalse(ha.within({o1: 1 / 1.5 - 1e-9, o2: 1.0}))
        self.assertFalse(ha.within({o1: 1.0, o2: 1 / 1.5 - 1e-9}))
        self.assertFalse(ha.within({o1: 0.5, o2: 0.5}))

    def test_it_does_not_use_the_floor_or_the_verdict(self):
        # RocksDB 1.4x faster beyond a zero floor: "RocksDB faster", and within 1.5x.
        c = summary("A", self.rates(140.0, 140.0))["cells"]["A4"]
        self.assertEqual(c["verdicts"]["rate"], "RocksDB faster")
        self.assertTrue(c["within_1_5x"]["holds"])

        # RocksDB 1.6x faster in a cell too noisy for a verdict: not within 1.5x.
        def f(c, order, e, rd):
            if c[1:] != "4":
                return None
            base = 300.0 if rd in (3, 4) else 100.0
            return {"rate": base * (1.6 if e == "o" else 1.0)}

        c = summary("F", f)["cells"]["F4"]
        self.assertEqual(c["verdicts"]["rate"], NOISE)
        self.assertFalse(c["within_1_5x"]["holds"])

    def test_the_8_thread_cell_has_its_own_result(self):
        f = lambda c, order, e, rd: (
            {"rate": 200.0} if (c[1:], e) == ("8", "o") else None
        )
        s = summary("E", f)
        self.assertTrue(s["cells"]["E4"]["within_1_5x"]["holds"])
        self.assertFalse(s["cells"]["E8"]["within_1_5x"]["holds"])


class Refusals(unittest.TestCase):
    def refused(self, rows, msg, **kw):
        with self.assertRaises(ValueError) as cm:
            ha.summarise(ha.load(job(rows, **kw)))
        self.assertIn(msg, str(cm.exception))

    def test_a_row_without_one_of_its_figures_is_refused(self):
        for w in "AEF":
            for i in (0, 1):
                hist = HISTS[w][i][0]
                rows = build(w)
                r = rows[f"r2-l-o-{w}8"]
                # The other histogram takes every operation, so only the figure is missing.
                del r["run"]["per_op"][hist]
                r["run"]["per_op"][HISTS[w][1 - i][0]]["count"] = OPS
                with self.subTest(w=w, hist=hist):
                    self.refused(rows, f"a {w}8 row has no {hist} histogram")

    def test_rows_that_ran_the_wrong_thing_are_refused(self):
        bad = {
            "r1-o-o-A4": (row("A4", "o", 1.0, rocksdb_stats="on"), "statistics on"),
            "r1-o-l-A4": (row("A4", "l", 1.0, settle_l0_empty=False), "empty L0"),
            "r1-o-o-A8": (row("F8", "o", 1.0), "ran f"),
            "r1-o-l-A8": (row("A8", "l", 1.0, threads=4), "on 4 threads"),
            "r2-l-l-A4": (row("A4", "l", 1.0, threads=8), "on 8 threads"),
            "r2-l-o-A4": (row("A4", "l", 1.0), "ran lsm"),
            "r2-l-l-A8": (
                row("A8", "l", 1.0, ops=OPS // 2),
                f"ran a 1000000 {OPS // 2}",
            ),
            "r3-o-l-A4": (row("A4", "l", 1.0, records=2_000_000), "ran a 2000000"),
            "r3-o-l-A8": (row("A8", "l", 1.0, value_size=100), "ran a 1000000"),
        }
        for name, (r, msg) in bad.items():
            with self.subTest(name=name):
                rows = build("A")
                rows[name] = r
                self.refused(rows, msg)

    def test_a_row_that_did_not_finish_its_operations_is_refused(self):
        rows = build("E")
        rows["r4-l-l-E4"]["run"]["per_op"]["scan"]["count"] -= 1
        self.refused(rows, f"did {OPS - 1} of {OPS} operations")

    def test_a_job_without_ops_txt_is_refused(self):
        self.refused(build("A"), "no ops.txt", ops=None)

    def test_ops_txt_is_the_count_every_row_must_have(self):
        self.refused(build("A"), "ran a 1000000", ops=OPS + 1)

    def test_cells_of_the_other_scripts_are_refused(self):
        for name in ("r1-o-o-B4", "r1-o-o-C8", "r1-o-o-A", "r1-o-o-A16", "r1-x-o-A4"):
            rows = build("A")
            rows[name] = row("A4", "o", 1.0)
            with self.subTest(name=name):
                self.refused(rows, f"unexpected file {name}.json")


class FailedRuns(unittest.TestCase):
    def test_a_failed_run_is_listed(self):
        s = summary("F", failed={"r2-l-o-F8", "r5-o-l-F4"})
        self.assertEqual(s["failed_runs"], ["r2-l-o-F8", "r5-o-l-F4"])
        self.assertTrue(ha.text(s).startswith("failed runs 2;"))
        self.assertTrue(ha.text(summary("F")).startswith("failed runs 0;"))

    def test_a_failed_run_that_left_no_row_is_listed_and_its_round_is_not_paired(self):
        f = lambda c, order, e, rd: {"rate": 100.0 + rd} if e == "l" else None
        s = summary("A", f, failed={"r3-o-l-A4"}, absent={"r3-o-l-A4"})
        self.assertEqual(s["failed_runs"], ["r3-o-l-A4"])
        v = s["cells"]["A4"]["orders"]["o_first"]
        self.assertEqual(v["l_over_o_rounds"]["rate"], [1.01, 1.05])
        self.assertEqual(
            s["cells"]["A4"]["orders"]["l_first"]["l_over_o_rounds"]["rate"],
            [1.02, 1.04, 1.06],
        )
        self.assertEqual(
            s["cells"]["A8"]["orders"]["o_first"]["l_over_o_rounds"]["rate"],
            [1.01, 1.03, 1.05],
        )


class RunPhases(unittest.TestCase):
    def test_run_phase_lengths_and_the_count_under_30_s(self):
        def f(c, order, e, rd):
            if c == "E4":
                return {
                    "secs": 29.99
                    if (e, rd) == ("o", 1)
                    else 30.0
                    if (e, rd) == ("l", 1)
                    else 45.0
                }
            return {"secs": 61.5 if (e, rd) == ("l", 6) else 50.0}

        s = summary("E", f)
        self.assertEqual(s["run_secs"], {"min": 29.99, "max": 61.5, "under_30": 1})
        self.assertEqual(
            s["cells"]["E4"]["run_secs"], {"min": 29.99, "max": 45.0, "under_30": 1}
        )
        self.assertEqual(
            s["cells"]["E8"]["run_secs"], {"min": 50.0, "max": 61.5, "under_30": 0}
        )
        self.assertIn("run phases 30.0 to 61.5 s, 1 under 30 s", ha.text(s))


class Text(unittest.TestCase):
    def test_text_has_every_cell_figure_order_and_the_bound(self):
        for w in "AEF":
            (_, n1), (_, n2) = P99[w]

            def f(c, order, e, rd):
                # RocksDB at 8 threads: 160 ops/s when it runs first, 125 when second.
                if (c[1:], e) == ("8", "o"):
                    return {"rate": 160.0 if order == "o_first" else 125.0}

            lat = f"{n1} p99 RocksDB 10 this 10 ratio 1.000; {n2} p99 RocksDB 10 this 10 ratio 1.000"
            with self.subTest(w=w):
                self.assertEqual(
                    ha.text(summary(w, f)).splitlines(),
                    [
                        f"failed runs 0; {OPS:,} operations per run phase; run phases 40.0 to 40.0 s, 0 under 30 s",
                        f"{w}4: within 1.5x of RocksDB: yes (RocksDB's ops/s 1.00x and 1.00x this engine's)",
                        f"  ops/s: floor 0.0%; {NOISE}",
                        f"  {n1} p99: floor 0.0%; {NOISE}",
                        f"  {n2} p99: floor 0.0%; {NOISE}",
                        f"  o_first: ops/s RocksDB 100 this 100 ratio 1.000; {lat}",
                        f"  l_first: ops/s RocksDB 100 this 100 ratio 1.000; {lat}",
                        f"{w}8: within 1.5x of RocksDB: NO (RocksDB's ops/s 1.60x and 1.25x this engine's)",
                        "  ops/s: floor 0.0%; RocksDB faster",
                        f"  {n1} p99: floor 0.0%; {NOISE}",
                        f"  {n2} p99: floor 0.0%; {NOISE}",
                        f"  o_first: ops/s RocksDB 160 this 100 ratio 0.625; {lat}",
                        f"  l_first: ops/s RocksDB 125 this 100 ratio 0.800; {lat}",
                    ],
                )

    def test_text_of_a_summary_read_back_from_json_is_the_same(self):
        s = summary("F", lambda c, order, e, rd: {"second": 30.0} if e == "l" else None)
        self.assertEqual(
            ha.text(json.loads(json.dumps(s, indent=1, sort_keys=True))), ha.text(s)
        )
        self.assertIn(
            "  read-modify-write p99: floor 0.0%; this engine's read-modify-write p99 higher",
            ha.text(s),
        )

    def test_main(self):
        d = job(build("A"))
        for argv, want in (
            ([str(d)], json.dumps(ha.summarise(ha.load(d)), indent=1, sort_keys=True)),
            (["--text", str(d)], ha.text(ha.summarise(ha.load(d)))),
        ):
            out = io.StringIO()
            with contextlib.redirect_stdout(out):
                self.assertEqual(ha.main(argv), 0)
            self.assertEqual(out.getvalue(), want + "\n")
        err = io.StringIO()
        with contextlib.redirect_stderr(err):
            self.assertEqual(ha.main([]), 2)
        self.assertIn("usage:", err.getvalue())


class ExistingCells(unittest.TestCase):
    """The cells of scripts/h2h_reads_table.py are as they were: its tuples,
    and the committed summaries of the runs it scored, byte for byte."""

    RUNS = (
        "2026-12-16-rocksdb-reads-hwcrc",
        "2026-12-16-rocksdb-reads-hwcrc-long",
        "2026-12-16-c-at-vcpus",
        "2026-12-16-bd-at-vcpus",
    )

    def test_its_tuples_and_row_names(self):
        self.assertEqual(hr.CELLS, ("B", "C", "D"))
        self.assertEqual(hr.THREAD_CELLS, ("C4", "C8"))
        self.assertEqual(hr.BD_CELLS, ("B4", "B8", "D4", "D8"))
        self.assertEqual(hr.FIGURES, ("rate", "read_p99"))
        self.assertEqual(
            hr.ROW.pattern, r"^r(\d+)-([ol])-([ol])-(B|C|D|C4|C8|B4|B8|D4|D8)\.json$"
        )

    def test_committed_summaries_regenerate_byte_for_byte(self):
        jobs = [
            d
            for run in self.RUNS
            for d in sorted((ROOT / "results" / run / "runner").iterdir())
            if (d / "summary.json").exists()
        ]
        self.assertEqual(len(jobs), 15)
        cells = set()
        for d in jobs:
            with self.subTest(job=str(d.relative_to(ROOT))):
                s = hr.summarise(hr.load(d))
                cells |= set(s["cells"])
                self.assertEqual(
                    json.dumps(s, indent=1, sort_keys=True) + "\n",
                    (d / "summary.json").read_text(),
                )
        self.assertEqual(cells, set(hr.CELLS + hr.THREAD_CELLS + hr.BD_CELLS))

    def test_neither_script_reads_the_others_cells(self):
        with self.assertRaises(ValueError):
            hr.load(job(build("A")))
        bd = ROOT / "results/2026-12-16-bd-at-vcpus/runner/49898032217"
        with self.assertRaises(ValueError) as cm:
            ha.load(bd)
        self.assertIn("unexpected file", str(cm.exception))
        self.assertFalse(
            set(ha.AEF_CELLS) & set(hr.CELLS + hr.THREAD_CELLS + hr.BD_CELLS)
        )
        self.assertEqual(ha.AEF_CELLS, ("A4", "A8", "E4", "E8", "F4", "F8"))


class Job(unittest.TestCase):
    """results/2026-12-17-aef-at-vcpus/job.sh runs the cells this script
    reads, and its header's sizing follows from calibration.tsv."""

    RUN = ROOT / "results/2026-12-17-aef-at-vcpus"
    OPS = {"A": 17_000_000, "E": 4_000_000, "F": 17_000_000}

    def setUp(self):
        self.job = (self.RUN / "job.sh").read_text()
        self.cal = {}
        for line in (self.RUN / "calibration.tsv").read_text().splitlines():
            if line.startswith(("#", "cell\t")):
                continue
            f = line.split("\t")
            self.cal[(f[0], f[1])] = {
                "threads": int(f[2]),
                "ops": int(f[3]),
                "rate": int(f[4]),
                "peak_du_mib": int(f[11]),
            }

    def test_the_cells_and_their_flags(self):
        cells = re.findall(
            r'^    ([A-Z]\d)\) echo "--workload ([a-z]) --ops \$OPS --settle-l0-empty --threads (\d)" ;;$',
            self.job,
            re.M,
        )
        self.assertEqual(tuple(c for c, _, _ in cells), ha.AEF_CELLS)
        for c, w, n in cells:
            self.assertEqual((c[0].lower(), c[1]), (w, n))
        self.assertIn('CELLS="${W}4 ${W}8"', self.job)
        self.assertIn('echo "$OPS" > "$OUT/ops.txt"', self.job)
        self.assertIn(
            '[ "$(nproc)" = 4 ] || { echo "nproc is $(nproc), not 4"; exit 106; }',
            self.job,
        )
        self.assertIn("Fast CRC32 supported: Supported on x86", self.job)
        self.assertEqual(self.job.count("python3 -I scripts/h2h_aef_table.py"), 2)
        self.assertNotIn("h2h_reads_table.py", self.job)

    def test_the_operation_counts(self):
        counts = dict(re.findall(r"^  ([AEF])\) OPS=(\d+) ;;$", self.job, re.M))
        self.assertEqual({w: int(n) for w, n in counts.items()}, self.OPS)
        self.assertIn(
            f"# Operations per run phase: A {self.OPS['A']:,}, F {self.OPS['F']:,}, E {self.OPS['E']:,}",
            self.job,
        )

    def test_the_header_sizing_is_the_calibrations(self):
        self.assertEqual(
            sorted(self.cal),
            sorted((c, e) for c in ha.AEF_CELLS for e in ("lsm", "rocksdb")),
        )
        for (c, e), x in self.cal.items():
            self.assertEqual(x["threads"], int(c[1]))
        for w in "AFE":
            l, o = (
                self.cal[(f"{w}4", "lsm")]["rate"],
                self.cal[(f"{w}4", "rocksdb")]["rate"],
            )
            n = self.OPS[w]
            with self.subTest(w=w):
                self.assertIn(
                    f"#   {w}4 there: this engine {l:>7,} ops/s, RocksDB {o:>7,} -> {n / l:.1f} and {n / o:.1f} s",
                    self.job,
                )
                # 30 to 60 s at 4 threads on both engines, at the calibration's rates.
                for rate in (l, o):
                    self.assertTrue(30.0 <= n / rate <= 60.0, (w, n / rate))
        self.assertIn(
            f"up to {self.OPS['A'] // 30:,} ops/s on A and F and\n# {self.OPS['E'] // 30:,} ops/s on E",
            self.job,
        )
        self.assertEqual(self.OPS["A"], self.OPS["F"])
        peak = max(x["peak_du_mib"] for x in self.cal.values())
        self.assertIn(f"database directory peaked at {peak:,} MiB", self.job)

    def test_the_disk_bound(self):
        self.assertIn("MIN_FREE_GB=40\n", self.job)
        # The most a committed 10,000,000-operation A or F run wrote in all.
        most = 0
        for line in (
            (
                ROOT
                / "results/compaction/2026-12-10-linux-statsoff/runner/ycsb-10m.jsonl"
            )
            .read_text()
            .splitlines()
        ):
            r = json.loads(line)
            if r["workload"] in ("a", "f") and r["ops"] == 10_000_000:
                most = max(most, r["run"]["process_bytes_written_total"])
        self.assertIn(f"is {most:,} B (this engine,", self.job)
        scaled = most * self.OPS["A"] / 10_000_000
        self.assertLess(scaled, 36e9)
        self.assertIn("that is under 36 GB even if no file were ever deleted", self.job)
        # MIN_FREE_GB is in GiB (df -BG): more than that bound.
        self.assertGreater(40 * 2**30, scaled)


if __name__ == "__main__":
    unittest.main()
