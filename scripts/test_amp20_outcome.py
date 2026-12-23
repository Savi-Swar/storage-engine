"""The amp-20 outcome: summary.json regenerates from the committed rows,
every table in outcome.md is the one analyse.py renders from it, and the
figures its prose states are the ones in it."""

import importlib.util
import json
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
DIR = ROOT / "results" / "amp-20" / "2026-12-23-scored"


def load_analyse():
    spec = importlib.util.spec_from_file_location("amp20_analyse", DIR / "analyse.py")
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


def table_rows(markdown):
    """Every table row in `markdown` as a tuple of stripped cells, so the
    comparison ignores the column padding a formatter adds."""
    out = []
    for line in markdown.splitlines():
        line = line.strip()
        if line.startswith("|") and line.endswith("|"):
            cells = tuple(c.strip() for c in line[1:-1].split("|"))
            if not all(set(c) <= set("-: ") for c in cells):
                out.append(cells)
    return out


def rng(xs, d=2):
    return f"{min(xs):.{d}f} to {max(xs):.{d}f}"


class Amp20Outcome(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.analyse = load_analyse()
        cls.summary = json.loads((DIR / "summary.json").read_text())
        cls.raw = (DIR / "outcome.md").read_text()
        cls.text = " ".join(cls.raw.split())
        cls.cells = cls.summary["score"]["cells"]
        cls.misses = cls.summary["write_misses"]

    def says(self, phrase):
        self.assertIn(" ".join(phrase.split()), self.text)

    def test_summary_regenerates_from_the_rows(self):
        fresh = json.loads(json.dumps(self.analyse.analyse(), sort_keys=True))
        self.assertEqual(fresh, self.summary)

    def test_every_table_is_the_rendered_one(self):
        rows = table_rows(self.raw)
        rendered = self.analyse.tables(self.summary)
        for name, table in rendered.items():
            want = table_rows(table)
            self.assertGreater(len(want), 1, name)
            start = rows.index(want[0]) if want[0] in rows else -1
            self.assertGreaterEqual(start, 0, f"{name}: header not in outcome.md")
            self.assertEqual(rows[start : start + len(want)], want, name)
        # No table in outcome.md that the renderer did not produce.
        produced = {r for t in rendered.values() for r in table_rows(t)}
        self.assertEqual([r for r in rows if r not in produced], [])

    def test_expected_ranges_are_the_prediction_s(self):
        prediction = " ".join((DIR / "prediction.md").read_text().split())
        for (fig, size), (mlo, mhi, slo, shi) in self.analyse.EXPECTED.items():
            label = {10_000_000: "10M", 1_000_000: "1M"}[size]
            self.assertIn(
                f"| {fig}, {label} settled | {mlo:.2f}x to {mhi:.2f}x | {slo:.2f}x to {shi:.2f}x |",
                " ".join(prediction.replace("  ", " ").split()),
            )

    def test_verdict(self):
        s = self.summary["score"]
        self.assertFalse(s["row_met"])
        self.assertEqual(
            s["passes_by_figure_and_size"],
            {
                "write 10000000": True,
                "write 1000000": False,
                "space 10000000": True,
                "space 1000000": True,
            },
        )
        self.assertEqual(
            (s["commit_mismatch"], s["unpaired"], s["flagged"]), ([], [], [])
        )
        fails = [c for c in self.cells if c["write"]["status"] == "fail"]
        above = sum(c["write"]["above_bar"] for c in self.cells)
        rr = sum(c["config"].endswith("-rr") for c in fails)
        self.assertEqual((len(fails), above, rr), (5, 8, 4))
        self.assertTrue(all(c["size"] == 1_000_000 for c in fails))
        self.says(
            f"above 1.20x in {above} of 48 ratios, in {len(fails)} of its 8 cells"
        )
        self.says(f"round-robin is in {rr} of the {len(fails)} failing cells")
        self.assertTrue(
            all(c[g]["n"] == 6 for c in self.cells for g in ("write", "space"))
        )

    def test_expected_prose(self):
        e = self.summary["against_expected"]
        low = [
            c
            for c in self.cells
            if c["size"] == 1_000_000 and not 1.00 <= c["write"]["median"] <= 1.30
        ]
        self.assertEqual(len(low), 1)
        self.says(
            f"{low[0]['workload'].upper()} {low[0]['size']:,} {low[0]['config']} at {low[0]['write']['median']:.3f}x"
        )
        self.says(
            f"The {e['write 1000000']['singles_outside']} single ratios outside the range are all below 0.95x"
        )
        self.assertLess(e["write 1000000"]["singles"][1], 1.40)
        s10 = [
            c
            for c in self.cells
            if c["size"] == 10_000_000 and c["space"]["median"] < 0.92
        ]
        self.says(
            " and ".join(
                f"{c['workload'].upper()} {c['size']:,} {c['config']}" for c in s10
            )
            + " have medians below 0.92x"
        )
        self.says(
            f"{e['space 10000000']['singles_outside']} single ratios are below 0.85x"
        )

    def test_level_two_account(self):
        m = self.misses
        self.assertEqual(len(m), 8)
        one_more = [
            x["attempt"]
            for x in m
            if x["more_compactions_than_rocksdb"]["2"] == 1
            and x["more_compactions_than_rocksdb"]["1"] == 0
        ]
        self.assertEqual(one_more, ["a-1"])
        self.says("only a-1's 1.355x is granularity")
        lv = lambda e, lvl, k: [x[e][lvl][k] for x in m]  # noqa: E731
        tm = [x["lsm_trivial_moves"] for x in m]
        self.says(
            f"this engine {rng(lv('lsm_levels', '2', 'moved_gb'))} GB ({min(tm)} to {max(tm)} trivial moves), RocksDB {rng(lv('rocksdb_levels', '2', 'moved_gb'))} GB"
        )
        self.says(
            f"This engine writes {rng(lv('lsm_levels', '2', 'write_gb'))} GB there, and RocksDB {rng(lv('rocksdb_levels', '2', 'write_gb'))} GB"
        )
        fold = [
            x["lsm_levels"]["2"]["read_parent_gb"]
            / x["lsm_levels"]["2"]["read_input_gb"]
            for x in m
        ]
        self.says(
            f"read {rng(lv('lsm_levels', '2', 'read_parent_gb'))} GB of data already in L2 for "
            f"{rng(lv('lsm_levels', '2', 'read_input_gb'))} GB of input from L1, {rng(fold, 1)} times their input"
        )
        b = self.summary["write_by_output_level"]
        heavy = [
            b[f"1000000 {c}"]["lsm_l2_write"]["median"]
            for c in ("lsm-1-rr", "lsm-4-rr", "lsm-4-min")
        ]
        self.says(
            f"write {min(heavy):.2f} to {max(heavy):.2f} GB into L2 and below (medians), against RocksDB's {b['1000000 lsm-1-rr']['rdb_l2_write']['median']:.2f}"
        )
        mins = [c for c in self.cells if c["config"] == "lsm-1-min"]
        self.assertEqual(len(mins), 4)
        self.assertTrue(
            all(c[g]["status"] == "pass" for c in mins for g in ("write", "space"))
        )
        w = sorted(c["write"]["median"] for c in mins if c["size"] == 1_000_000)
        self.says(
            f"writes {b['1000000 lsm-1-min']['lsm_l2_write']['median']:.2f} GB there and passes all 4 of its cells on both figures; its 1M write medians are {w[0]:.3f}x and {w[1]:.3f}x"
        )

    def test_counts_in_the_level_two_prose(self):
        by = {(x["attempt"], x["config"]): x for x in self.misses}
        a1 = by[("a-1", "lsm-1-rr")]
        self.assertEqual((a1["lsm_levels"]["2"]["compactions"], a1["rocksdb_levels"]["2"]["compactions"]), (2, 1))
        self.assertEqual(a1["lsm_levels"]["1"]["compactions"], a1["rocksdb_levels"]["1"]["compactions"])
        self.says("(2 against 1), with the same L0-to-L1 count")
        f1 = by[("f-1", "lsm-1-rr")]
        self.assertEqual((f1["lsm_levels"]["2"]["compactions"], f1["rocksdb_levels"]["2"]["compactions"]), (4, 4))
        self.says("f-1 did as many compactions into L2 as RocksDB (4 and 4)")
        four = [x for x in self.misses if x["config"].startswith("lsm-4")]
        self.assertEqual({x["lsm_levels"]["2"]["compactions"] for x in four}, {8, 9})
        self.assertEqual({x["rocksdb_levels"]["2"]["compactions"] for x in four}, {1, 2})
        self.says("did 8 or 9 compactions into L2 against RocksDB's 1 or 2")
        reads = {(round(x["rocksdb_levels"]["2"]["read_input_gb"], 2), round(x["rocksdb_levels"]["2"]["read_parent_gb"], 2)) for x in self.misses if x["attempt"] != "f-1"}
        self.assertEqual(reads, {(0.11, 0.11)})
        f1r = (f1["rocksdb_levels"]["2"]["read_input_gb"], f1["rocksdb_levels"]["2"]["read_parent_gb"])
        self.says(f"RocksDB's read about 0.11 GB from each level, and {f1r[0]:.2f} and {f1r[1]:.2f} GB in f-1")

    def test_l1_and_l2_differences_and_low_l2_runs(self):
        m = self.misses
        lv = lambda e, lvl, k: [x[e][lvl][k] for x in m]  # noqa: E731
        l1d = [x["l1_write_minus_rocksdb_gb"] for x in m]
        l2d = [x["l2_down_write_minus_rocksdb_gb"] for x in m]
        resid = [x["extra_gb"] - a - b for x, a, b in zip(m, l1d, l2d)]
        self.assertEqual(self.summary["checks"]["rocksdb_unit"]["misses_extra_minus_l1_l2_differences_gb"], [min(resid), max(resid)])
        self.assertLess(max(abs(r) for r in resid), 0.01)
        self.says(f"this engine writes {rng(l2d)} GB more than RocksDB into L2 and below, and {rng(l1d)} GB more into L1")
        self.says(
            f"equal the run's extra bytes ({rng([x['extra_gb'] for x in m])} GB) to within the table's resolution: "
            "the residual computed from the printed figures is under 0.01 GB, and RocksDB's two figures are each resolved to about 0.11 GB"
        )
        self.says(
            f"this engine writes {rng(lv('lsm_levels', '1', 'write_gb'))} GB against RocksDB's {rng(lv('rocksdb_levels', '1', 'write_gb'))} GB"
        )
        one = sorted(x["l1_write_minus_rocksdb_gb"] for x in m if x["config"].startswith("lsm-1"))
        four = [-x["l1_write_minus_rocksdb_gb"] for x in m if x["config"].startswith("lsm-4")]
        self.assertTrue(all(v > 0 for v in one + four))
        self.says(f"{one[0]:.2f} and {one[1]:.2f} GB more in the two 1-thread runs, {rng(four)} GB less in the 4-thread runs")
        b = self.summary["write_by_output_level"]
        mins = {c: b[f"1000000 {c}"]["lsm_l2_write"]["min"] for c in ("lsm-1-rr", "lsm-4-rr", "lsm-4-min")}
        self.assertEqual(round(mins["lsm-4-rr"], 2), round(mins["lsm-4-min"], 2))
        self.says(f"The 4-thread ranges start at {mins['lsm-4-rr']:.2f}; lsm-1-rr's starts at {mins['lsm-1-rr']:.2f}.")
        low = self.summary["low_l2_runs"]
        counts = ", ".join(f"{n} {c}" for c in self.analyse.CONFIGS if (n := sum(r["config"] == c for r in low)))
        self.assertTrue(all(r["write_ratio"] <= 1.20 for r in low))
        self.says(f"The {len(low)} runs that wrote under 0.05 GB there ({counts}) all pass; their largest write ratio is {max(r['write_ratio'] for r in low):.3f}x")

    def test_typed_provenance_figures(self):
        u = self.summary["checks"]["rocksdb_unit"]
        self.assertEqual(round(u["disk_gib"], 2), u["sum_size_printed"])
        self.assertNotEqual(round(u["disk_gb"], 2), u["sum_size_printed"])
        self.says(f"Sum size, {u['sum_size_printed']:.2f}, matches the directory's bytes in GiB ({u['disk_bytes']:,} B in a-1's 1M run)")
        self.assertEqual(self.summary["runs_total"], 120)
        self.says(f"that ran give {self.summary['runs_total']} runs: 96 of this engine and 24 of RocksDB")
        t = self.summary["attempts"]["a-4"]["harness_tests"]
        self.says(f"failed ({t['passed']} passed, {t['failed']} failed)")
        self.assertEqual({k: v["harness_tests"] for k, v in self.summary["attempts"].items() if k != "a-4"}, {k: {"passed": 26, "failed": 0} for k in self.summary["attempts"] if k != "a-4"})

    def test_positions_prose(self):
        p = self.summary["by_rocksdb_position"]
        with_above = sum(p[f"write 1000000 position {i}"]["above_bar"] > 0 for i in range(5))
        self.says(f"ratios above the bar fall in {with_above} of the 5 positions")
        self.assertEqual(p["write 1000000 position 4"]["n"], 16)
        self.says("which is why that column has 16 ratios")
        self.assertTrue(all(p[f"{g} {s} position {i}"]["above_bar"] == 0 for g, s in (("space", 1000000), ("space", 10000000), ("write", 10000000)) for i in range(5)))

    def test_checks_end_of_run_load_stalls(self):
        c = self.summary["checks"]
        self.assertEqual(c["runs"], 96)
        self.says(f"{c['off_tree_bytes'][0]:,} to {c['off_tree_bytes'][1]:,} B")
        self.says(f"({c['process_over_own'][0]:.6f} to {c['process_over_own'][1]:.6f})")
        end = self.summary["end_of_run"]
        self.says(
            f"space is above 1.20 in {end['space 1000000']['above_bar'] + end['space 10000000']['above_bar']} of 96 runs"
        )
        self.says(
            f"above 1.20 in {end['write 1000000']['above_bar'] + end['write 10000000']['above_bar']} runs, all at 1,000,000"
        )
        self.assertEqual(end["write 10000000"]["above_bar"], 0)
        top = max(self.cells, key=lambda x: x["space"]["max"])
        self.says(
            f"largest space ratio is {top['space']['max']:.3f}x ({top['workload'].upper()} {top['size']:,} {top['config']}), under 1.20"
        )
        load = self.summary["load_write_amplification"]
        hi = sum(v.get("2.69", 0) for v in load.values())
        lo = sum(v.get("2.22", 0) for v in load.values())
        self.assertEqual(hi + lo, 96)
        self.says(f"2.69 in {hi} of 96 runs and 2.22 in {lo}")
        st = self.summary["stalls_per_run"]
        lsm = [st[k] for k in self.analyse.CONFIGS]
        self.says(
            f"{min(x['min'] for x in lsm):,} to {max(x['max'] for x in lsm):,} per run (median {min(x['median'] for x in lsm):g} to {max(x['median'] for x in lsm):g} by configuration)"
        )
        self.says(f"were {st['rocksdb']['min']} to {st['rocksdb']['max']} per run")

    def test_attempts(self):
        a = self.summary["attempts"]
        self.assertEqual(len(a), 13)
        self.assertEqual({v["label"] for v in a.values()}, {"ubuntu-24.04"})
        self.assertEqual(
            {k: v["job_rc"] for k, v in a.items() if v["job_rc"]}, {"a-4": 101}
        )
        self.says("a-4 ran nothing.")


if __name__ == "__main__":
    unittest.main()
