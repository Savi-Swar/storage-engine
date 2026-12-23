"""Tests for results/amp-20/2026-12-23-scored/score.py, the amplification
row's scorer, on made-up rows and on committed Dec 10 settled rows."""

import importlib.util
import json
import tempfile
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
RUN = ROOT / "results/amp-20/2026-12-23-scored"
spec = importlib.util.spec_from_file_location("amp20_score", RUN / "score.py")
score = importlib.util.module_from_spec(spec)
spec.loader.exec_module(score)

LSM_CFGS = ("lsm-1-rr", "lsm-1-min", "lsm-4-rr", "lsm-4-min")


def row(cfg, wl, size, write, space, *, seed=1, proc_over_own=1.0, offtree=0):
    """A minimal ycsb row with the fields score.py reads."""
    own = 1_000_000_000
    levels_bytes = 900_000_000
    r = {
        "engine": "rocksdb" if cfg == "rocksdb" else "lsm",
        "workload": wl,
        "ops": size,
        "records": 1_000_000,
        "value_size": 1000,
        "threads": 8,
        "seed": seed,
        "rocksdb_stats": "off" if cfg == "rocksdb" else None,
        "load": {"write_amplification": 2.5},
        "run": {
            "process_write_amplification": write,
            "space_amplification": space,
            "after_settle": {
                "process_write_amplification": write,
                "space_amplification": space,
                "bytes_written_total": own,
                "process_bytes_written_total": round(own * proc_over_own),
                "disk_bytes": levels_bytes + offtree,
                "engine_stats": (
                    {"cfstats": "** Compaction Stats **", "dbstats": "Cumulative stall: 0"}
                    if cfg == "rocksdb"
                    else {
                        "levels": [[2, 400_000_000], [3, 500_000_000]],
                        "compactions": 7,
                        "trivial_moves": 2,
                        "stalls": 0,
                        "stall_micros": 0,
                        "compaction_by_level": [{"compactions": 3}],
                    }
                ),
            },
        },
    }
    if cfg in score.LSM:
        r["compaction_threads"], r["compaction_pick"] = score.LSM[cfg]
    return r


def attempt(wl, idx, ratio=1.10, *, name=None, skip=(), override=None, **kw):
    """One attempt with every run, this engine at `ratio` x RocksDB's 3.0 / 1.0."""
    rows = {}
    for size in score.SIZES:
        for cfg in score.CONFIGS:
            if (size, cfg) in skip:
                continue
            if cfg == "rocksdb":
                rows[(size, cfg)] = row(cfg, wl, size, 3.0, 1.0, seed=idx)
            else:
                rt = (override or {}).get((size, cfg), ratio)
                rows[(size, cfg)] = row(cfg, wl, size, 3.0 * rt, 1.0 * rt, seed=idx, **kw)
    positions = {(size, "rocksdb"): (4 - (idx - 1)) % 5 for size in score.SIZES}
    return {
        "name": name or f"{wl}-{idx}",
        "workload": wl,
        "index": idx,
        "rows": rows,
        "positions": positions,
    }


def full(ratio=1.10):
    return [attempt(wl, i, ratio) for wl in score.WORKLOADS for i in range(1, 7)]


def cell(s, cfg, wl, size):
    return next(
        c
        for c in s["cells"]
        if (c["config"], c["workload"], c["size"]) == (cfg, wl, size)
    )


class Rules(unittest.TestCase):
    def test_all_inside_is_met(self):
        s = score.score(full(1.10))
        self.assertTrue(s["row_met"])
        self.assertEqual(len(s["cells"]), 16)
        for c in s["cells"]:
            for fig in score.FIGURES:
                self.assertEqual(c[fig]["status"], "pass")
                self.assertEqual(c[fig]["n"], 6)
                self.assertAlmostEqual(c[fig]["median"], 1.10)

    def test_exactly_the_bar_passes_and_just_above_fails(self):
        self.assertTrue(score.score(full(1.20))["row_met"])
        s = score.score(full(1.2001))
        self.assertFalse(s["row_met"])
        self.assertEqual(cell(s, "lsm-1-rr", "a", 1_000_000)["write"]["status"], "fail")

    def test_one_run_above_fails_its_cell_even_with_an_inside_median(self):
        att = full(1.00)
        att[0] = attempt("a", 1, 1.00, override={(1_000_000, "lsm-1-rr"): 1.25})
        s = score.score(att)
        c = cell(s, "lsm-1-rr", "a", 1_000_000)
        self.assertEqual(c["write"]["status"], "fail")
        self.assertLess(c["write"]["median"], 1.20)
        self.assertEqual(c["write"]["above_bar"], 1)
        self.assertEqual(
            cell(s, "lsm-1-rr", "a", 10_000_000)["write"]["status"], "pass"
        )
        self.assertFalse(s["row_met"])
        self.assertTrue(s["passes_by_figure_and_size"]["write 10000000"])
        self.assertFalse(s["passes_by_figure_and_size"]["write 1000000"])

    def test_two_attempts_of_one_index_both_count(self):
        # The second attempt's ratios add to the first's; neither replaces the other.
        att = full(1.10) + [attempt("f", 3, 1.15, name="f-3-again")]
        s = score.score(att)
        c = cell(s, "lsm-4-min", "f", 10_000_000)
        self.assertEqual(c["write"]["n"], 7)
        self.assertEqual(c["write"]["status"], "pass")
        self.assertEqual(
            sorted({x["attempt"] for x in c["write"]["ratios"]}),
            sorted([*(f"f-{i}" for i in range(1, 7)), "f-3-again"]),
        )
        # A second attempt above the bar fails the cell although the first was inside.
        s = score.score(full(1.10) + [attempt("f", 3, 1.30, name="f-3-again")])
        self.assertEqual(
            cell(s, "lsm-4-min", "f", 10_000_000)["write"]["status"], "fail"
        )
        self.assertFalse(s["row_met"])

    def test_a_cell_missing_an_index_is_incomplete_not_passed(self):
        att = [a for a in full(1.10) if (a["workload"], a["index"]) != ("a", 5)]
        s = score.score(att)
        for cfg in LSM_CFGS:
            for size in score.SIZES:
                c = cell(s, cfg, "a", size)
                self.assertEqual(c["write"]["status"], "incomplete")
                self.assertEqual(c["write"]["missing_indexes"], [5])
            self.assertEqual(cell(s, cfg, "f", 1_000_000)["write"]["status"], "pass")
        self.assertFalse(s["row_met"])

    def test_missing_index_with_a_ratio_above_is_fail(self):
        att = [a for a in full(1.10) if (a["workload"], a["index"]) != ("a", 5)]
        att[0] = attempt("a", 1, 1.10, override={(10_000_000, "lsm-4-rr"): 1.21})
        self.assertEqual(
            cell(score.score(att), "lsm-4-rr", "a", 10_000_000)["write"]["status"],
            "fail",
        )

    def test_a_run_with_no_rocksdb_pair_gives_no_ratio_and_is_listed(self):
        att = full(1.10)
        att[1] = attempt("a", 2, 1.10, skip={(1_000_000, "rocksdb")})
        s = score.score(att)
        self.assertEqual(len(s["unpaired"]), 4)
        self.assertEqual({u["size"] for u in s["unpaired"]}, {1_000_000})
        c = cell(s, "lsm-1-min", "a", 1_000_000)
        self.assertEqual(c["space"]["status"], "incomplete")
        self.assertEqual(c["space"]["missing_indexes"], [2])
        self.assertEqual(
            cell(s, "lsm-1-min", "a", 10_000_000)["space"]["status"], "pass"
        )
        self.assertFalse(s["row_met"])

    def test_a_failed_check_is_flagged_and_still_counts(self):
        att = full(1.10)
        att[6] = attempt("f", 1, 1.10, proc_over_own=1.01, offtree=70_000_000)
        s = score.score(att)
        self.assertEqual(len(s["flagged"]), 8)
        f = s["flagged"][0]
        self.assertEqual(f["attempt"], "f-1")
        self.assertEqual(len(f["flags"]), 2)
        self.assertAlmostEqual(f["process_over_own"], 1.01)
        self.assertEqual(f["offtree_bytes"], 70_000_000)
        self.assertEqual(cell(s, "lsm-1-rr", "f", 10_000_000)["write"]["n"], 6)
        self.assertTrue(s["row_met"])

    def test_check_edges(self):
        inside = row(
            "lsm-1-rr",
            "a",
            1_000_000,
            3.0,
            1.0,
            proc_over_own=1.005,
            offtree=59_999_999,
        )
        self.assertEqual(score.checks(inside)["flags"], [])
        outside = row(
            "lsm-1-rr",
            "a",
            1_000_000,
            3.0,
            1.0,
            proc_over_own=0.994,
            offtree=60_000_000,
        )
        self.assertEqual(len(score.checks(outside)["flags"]), 2)

    def test_space_is_scored_apart_from_write(self):
        att = full(1.10)
        a = attempt("a", 4, 1.10)
        a["rows"][(10_000_000, "lsm-1-rr")]["run"]["after_settle"][
            "space_amplification"
        ] = 1.5
        att[3] = a
        s = score.score(att)
        c = cell(s, "lsm-1-rr", "a", 10_000_000)
        self.assertEqual((c["write"]["status"], c["space"]["status"]), ("pass", "fail"))
        self.assertFalse(s["row_met"])

    def test_rocksdb_position_is_carried_on_each_ratio(self):
        s = score.score(full(1.10))
        pos = {
            x["index"]: x["rocksdb_position"]
            for x in cell(s, "lsm-1-rr", "a", 1_000_000)["write"]["ratios"]
        }
        self.assertEqual(pos, {1: 4, 2: 3, 3: 2, 4: 1, 5: 0, 6: 4})

    def test_process_check_edges_both_sides(self):
        for proc, flagged in ((0.995, False), (0.9949, True), (1.005, False), (1.0051, True)):
            r = row("lsm-1-rr", "a", 1_000_000, 3.0, 1.0, proc_over_own=proc)
            self.assertEqual(bool(score.checks(r)["flags"]), flagged, proc)

    def test_an_unpaired_run_is_still_checked(self):
        att = full(1.10)
        a = attempt("a", 3, 1.10, skip={(10_000_000, "rocksdb")}, offtree=80_000_000)
        att[2] = a
        s = score.score(att)
        flagged_10m = [f for f in s["flagged"] if f["attempt"] == "a-3" and f["size"] == 10_000_000]
        self.assertEqual(len(flagged_10m), 4)
        unpaired = [u for u in s["unpaired"] if u["attempt"] == "a-3"]
        self.assertEqual({(u["size"], u["config"]) for u in unpaired}, {(10_000_000, c) for c in LSM_CFGS})

    def test_a_nan_ratio_fails(self):
        att = full(1.10)
        a = attempt("f", 6, 1.10)
        a["rows"][(1_000_000, "lsm-4-min")]["run"]["after_settle"]["process_write_amplification"] = float("nan")
        att[11] = a
        s = score.score(att)
        self.assertEqual(cell(s, "lsm-4-min", "f", 1_000_000)["write"]["status"], "fail")
        self.assertFalse(s["row_met"])

    def test_commit_mismatch_is_listed_and_does_not_change_the_verdict(self):
        att = full(1.10)
        for a in att:
            a["commit"] = "c" * 40
        att[4]["commit"] = "d" * 40
        s = score.score(att, "c" * 40)
        self.assertEqual(s["commit_mismatch"], ["a-5"])
        self.assertTrue(s["row_met"])
        self.assertEqual(score.score(att)["commit_mismatch"], [])

    def test_reported_figures_are_carried_and_not_scored(self):
        s = score.score(full(1.10))
        self.assertEqual(len(s["reported"]), 12 * 10)
        mine = next(x for x in s["reported"] if x["config"] == "lsm-1-rr")
        self.assertEqual(
            {k: mine[k] for k in ("load_write_amplification", "compactions", "trivial_moves", "stalls", "stall_micros")},
            {"load_write_amplification": 2.5, "compactions": 7, "trivial_moves": 2, "stalls": 0, "stall_micros": 0},
        )
        self.assertEqual(mine["compaction_by_level"], [{"compactions": 3}])
        rock = next(x for x in s["reported"] if x["config"] == "rocksdb")
        self.assertIn("Compaction Stats", rock["cfstats"])
        self.assertIn("Cumulative stall", rock["dbstats"])


class Files(unittest.TestCase):
    def write_attempt(self, root, a, folder=None):
        d = root / (folder or a["name"])
        (d / "rows").mkdir(parents=True)
        (d / "job.txt").write_text(f"{a['workload']} {a['index']}\n")
        lines = ["size\tconfig\tposition\trc\tstart\tsecs\tload_before"]
        for (size, cfg), r in a["rows"].items():
            (d / "rows" / f"{size}-{cfg}.json").write_text(json.dumps(r) + "\n")
            pos = a["positions"].get((size, cfg), 0)
            lines.append(f"{size}\t{cfg}\t{pos}\t0\t0\t1\t0.1 0.1 0.1")
        (d / "runs.tsv").write_text("\n".join(lines) + "\n")

    def refused(self, root, a, mutate, folder):
        mutate(a)
        self.write_attempt(root, a, folder=folder)
        with self.assertRaises(score.RowError):
            score.read_attempt(root / folder)

    def test_rows_that_are_not_the_scored_setup_are_refused(self):
        with tempfile.TemporaryDirectory() as t:
            root = Path(t)
            k = (1_000_000, "lsm-1-min")
            rk = (10_000_000, "rocksdb")

            def setr(key, field, value):
                return lambda a: a["rows"][key].__setitem__(field, value)

            cases = {
                "records": setr(k, "records", 50_000),
                "other-workload": setr(k, "workload", "f"),
                "other-engine": setr(k, "engine", "rocksdb"),
                "rocksdb-as-lsm": setr(rk, "engine", "lsm"),
                "value-size": setr(k, "value_size", 100),
                "threads": setr(k, "threads", 4),
                "seed": setr(k, "seed", 1),
                "stats-on": setr(rk, "rocksdb_stats", "on"),
            }
            for name, mutate in cases.items():
                with self.subTest(name):
                    self.refused(root, attempt("a", 2, 1.10), mutate, name)

    def test_a_row_file_with_two_lines_is_refused(self):
        with tempfile.TemporaryDirectory() as t:
            root = Path(t)
            self.write_attempt(root, attempt("a", 1, 1.10))
            p = root / "a-1" / "rows" / "10000000-lsm-4-rr.json"
            p.write_text(p.read_text() + p.read_text())
            with self.assertRaises(score.RowError):
                score.read_attempt(root / "a-1")

    def test_commit_txt_is_read(self):
        with tempfile.TemporaryDirectory() as t:
            root = Path(t)
            self.write_attempt(root, attempt("f", 4, 1.10))
            (root / "f-4" / "commit.txt").write_text("e" * 40 + "\n")
            self.assertEqual(score.read_attempt(root / "f-4")["commit"], "e" * 40)

    def test_reads_folders_and_takes_workload_and_index_from_job_txt(self):
        with tempfile.TemporaryDirectory() as t:
            root = Path(t)
            for i, a in enumerate(full(1.10)):
                self.write_attempt(root, a, folder=f"job-{i:02d}")
            self.write_attempt(root, attempt("a", 6, 1.30), folder="zz-second-try")
            atts = [score.read_attempt(d) for d in sorted(root.iterdir())]
            s = score.score(atts)
            self.assertEqual(len(s["attempts"]), 13)
            self.assertEqual(
                cell(s, "lsm-1-rr", "a", 1_000_000)["write"]["status"], "fail"
            )
            self.assertEqual(
                cell(s, "lsm-1-rr", "f", 1_000_000)["write"]["status"], "pass"
            )
            out = root / "s.json"
            self.assertEqual(score.main([t, "--json", str(out)]), 0)
            self.assertFalse(json.loads(out.read_text())["row_met"])

    def test_a_row_that_is_not_the_run_its_name_says_is_refused(self):
        with tempfile.TemporaryDirectory() as t:
            root = Path(t)
            a = attempt("a", 1, 1.10)
            a["rows"][(1_000_000, "lsm-4-rr")]["compaction_pick"] = "min"
            self.write_attempt(root, a)
            with self.assertRaises(score.RowError):
                score.read_attempt(root / "a-1")
            b = attempt("f", 2, 1.10)
            b["rows"][(10_000_000, "rocksdb")]["ops"] = 1_000_000
            self.write_attempt(root, b)
            with self.assertRaises(score.RowError):
                score.read_attempt(root / "f-2")

    def test_an_empty_row_file_is_a_missing_run(self):
        with tempfile.TemporaryDirectory() as t:
            root = Path(t)
            self.write_attempt(root, attempt("a", 1, 1.10))
            (root / "a-1" / "rows" / "1000000-rocksdb.json").write_text("")
            a = score.read_attempt(root / "a-1")
            self.assertNotIn((1_000_000, "rocksdb"), a["rows"])


class Committed(unittest.TestCase):
    """Committed Dec 10 settled rows (1M records, 1M operations) carry every
    field score.py reads, for both engines."""

    def test_dec10_settled_rows(self):
        src = ROOT / "results/compaction/2026-12-10-offtree/runner/ycsb.jsonl"
        rows = [json.loads(l) for l in src.read_text().splitlines() if l.strip()]
        seen = set()
        with tempfile.TemporaryDirectory() as t:
            d = Path(t) / "dec10-a"
            (d / "rows").mkdir(parents=True)
            (d / "job.txt").write_text("a 1\n")
            for r in rows:
                if r["workload"] != "a":
                    continue
                if r["engine"] == "rocksdb":
                    cfg = "rocksdb"
                else:
                    cfg = f"lsm-{r['compaction_threads']}-{r['compaction_pick']}"
                if cfg in seen:
                    continue
                seen.add(cfg)
                (d / "rows" / f"1000000-{cfg}.json").write_text(json.dumps(r) + "\n")
            self.assertEqual(seen, set(score.CONFIGS))
            s = score.score([score.read_attempt(d)])
        ratios = [
            x["ratio"]
            for c in s["cells"]
            if c["size"] == 1_000_000 and c["workload"] == "a"
            for x in c["write"]["ratios"]
        ]
        self.assertEqual(len(ratios), 4)
        self.assertTrue(all(0.8 < x < 1.6 for x in ratios), ratios)
        self.assertEqual(s["unpaired"], [])
        for c in s["cells"]:
            if c["workload"] == "a" and c["size"] == 1_000_000:
                # One run per configuration: "fail" if its ratio is above
                # the bar (the Dec 10 settled 1M runs reached 1.36x),
                # otherwise "incomplete", never "pass".
                want = "fail" if c["write"]["max"] > score.BAR else "incomplete"
                self.assertEqual(c["write"]["status"], want)


if __name__ == "__main__":
    unittest.main()
