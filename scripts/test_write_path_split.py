import json
import tempfile
import unittest
from pathlib import Path

import write_path_split as wps


def row(wps_, secs=10.0, n=1000, groups=250, wal=2e6, mem=3e6, stall_us=100, group=6e6):
    return {
        "records": n,
        "verified": {"rows": n},
        "load": {"secs": secs, "writes_per_sec": wps_},
        "engine_stats": {
            "group_commits": groups,
            "wp_groups": groups,
            "wp_group_ns": group,
            "wp_wal_ns": wal,
            "wp_wal_encode_ns": wal / 4,
            "wp_mem_ns": mem,
            "wp_wake_ns": 5e5,
            "wp_lock_wait_ns": 4e6,
            "stall_micros": stall_us,
        },
    }


def make_job(d, rounds):
    d = Path(d)
    (d / "rows").mkdir()
    tsv = ["run\trc"]
    for rd, (t_wps, u_wps) in enumerate(rounds, start=1):
        first = "t" if rd % 2 == 1 else "u"
        for a, w in (("t", t_wps), ("u", u_wps)):
            for c in ("R", "N", "S"):
                name = f"r{rd}-{first}-{a}-{c}"
                (d / "rows" / f"{name}.json").write_text(json.dumps(row(w)))
                tsv.append(f"{name}\t0")
    (d / "runs.tsv").write_text("\n".join(tsv) + "\n")
    return d


class WritePathSplit(unittest.TestCase):
    def test_the_serial_parts_add_up_to_the_wall_time(self):
        f = wps.split(row(100.0))
        self.assertAlmostEqual(f["wall"], 1e7)
        self.assertAlmostEqual(f["wal"], 2000)
        self.assertAlmostEqual(f["mem"], 3000)
        self.assertAlmostEqual(f["wal_encode"], 500)
        self.assertAlmostEqual(f["wal_write"], 1500)
        self.assertAlmostEqual(f["stall"], 100)
        self.assertAlmostEqual(f["other"], 900)
        self.assertAlmostEqual(f["gap"], 1e7 - 6000)
        self.assertAlmostEqual(sum(f[k] for k in wps.PARTS), f["wall"])
        self.assertAlmostEqual(f["group_size"], 4)

    def test_a_row_with_untimed_groups_is_refused(self):
        r = row(100.0)
        r["engine_stats"]["wp_groups"] = 249
        with self.assertRaises(ValueError):
            wps.split(r)

    def test_an_unverified_row_is_refused_and_a_failed_run_listed(self):
        with tempfile.TemporaryDirectory() as d:
            make_job(d, [(100.0, 110.0)])
            tsv = Path(d) / "runs.tsv"
            tsv.write_text(tsv.read_text().replace("r1-t-u-S\t0", "r1-t-u-S\t1"))
            self.assertEqual(wps.load(d)["failed"], ["r1-t-u-S"])
            p = Path(d) / "rows" / "r1-t-t-R.json"
            r = json.loads(p.read_text())
            r["verified"]["rows"] = 999
            p.write_text(json.dumps(r))
            with self.assertRaises(ValueError):
                wps.load(d)

    def test_summary_per_order_with_the_timers_cost(self):
        with tempfile.TemporaryDirectory() as d:
            make_job(d, [(100.0, 110.0), (100.0, 104.0), (100.0, 120.0)])
            s = wps.summarise(wps.load(d))
            t = wps.text(s)
        r = s["cells"]["R"]
        self.assertEqual(r["all"]["rounds"], 3)
        self.assertEqual(r["t_first"]["rounds"], 2)
        self.assertAlmostEqual(r["all"]["untimed_over_timed"], 1.10)
        self.assertAlmostEqual(r["t_first"]["untimed_over_timed"], 1.15)
        self.assertAlmostEqual(r["u_first"]["untimed_over_timed"], 1.04)
        self.assertEqual(r["all"]["biggest"], "gap")
        self.assertIn("biggest gap", t)


class Committed(unittest.TestCase):
    """The Dec 15 write-path split's committed results."""

    ROOT = (
        Path(__file__).resolve().parent.parent
        / "results"
        / "fillbench"
        / "2026-12-15-write-path-split"
    )
    JOBS = ("49611744038", "49611771524", "49611798285")

    def score(self):
        import importlib.util

        spec = importlib.util.spec_from_file_location(
            "wp_score", self.ROOT / "score.py"
        )
        m = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(m)
        return m

    def test_each_summary_regenerates_from_its_rows(self):
        for run_id in self.JOBS:
            d = self.ROOT / "runner" / run_id
            got = json.loads(json.dumps(wps.summarise(wps.load(d))))
            self.assertEqual(got, json.loads((d / "summary.json").read_text()), run_id)

    def test_scored_regenerates(self):
        got = json.loads(json.dumps(self.score().score(), sort_keys=True))
        self.assertEqual(got, json.loads((self.ROOT / "scored.json").read_text()))

    def test_the_outcome_names_each_readings_pick(self):
        scored = json.loads((self.ROOT / "scored.json").read_text())
        names = {"mem": "memtable insert", None: "nothing"}
        r, a = (scored["readings"][k]["pick"] for k in ("R", "any"))
        prose = " ".join((self.ROOT / "outcome.md").read_text().split())
        want = (
            f"The plan picks: {names[r]} (reading R) / {names[a]} (reading any cell)."
        )
        self.assertIn(want, prose)
        self.assertEqual(prose.count("The plan picks:"), 1)
        self.assertEqual(scored["largest_in_R_on_every_job_and_order"], "mem")

    def test_the_used_columns_follow_the_timers_cost(self):
        scored = json.loads((self.ROOT / "scored.json").read_text())
        rows = [
            [c.strip() for c in line.strip().strip("|").split("|")]
            for line in (self.ROOT / "outcome.md").read_text().splitlines()
            if line.startswith("| ") and line.split("|")[1].strip() in ("1", "2", "3")
        ][:3]
        for n, run_id in enumerate(self.JOBS):
            used = scored["jobs"][run_id]["timers_ok"]
            self.assertEqual(rows[n][1], run_id)
            self.assertTrue(
                rows[n][4].startswith("yes" if used["R"] else "no"), rows[n]
            )
            self.assertTrue(
                rows[n][5].startswith("yes" if used["any"] else "no"), rows[n]
            )

    def test_a_job_with_a_failed_run_or_exit_code_is_not_used(self):
        score = self.score()
        self.assertTrue(score.usable({"rc": 0, "failed_runs": []}))
        self.assertFalse(score.usable({"rc": 1, "failed_runs": []}))
        self.assertFalse(score.usable({"rc": 0, "failed_runs": ["r1-t-t-R"]}))

    def test_the_wait_is_in_the_score_not_typed(self):
        score = self.score()
        jobs = {"a": {"biggest_R": {"t_first": "mem", "u_first": "gap"}}}
        self.assertIsNone(score.pick(jobs, ["a"]))
        self.assertIsNone(score.pick(jobs, []))
        jobs["a"]["biggest_R"]["u_first"] = "mem"
        self.assertEqual(score.pick(jobs, ["a"]), "mem")
        s = {
            "cells": {
                c: {o: {"untimed_over_timed": 1.0} for o in score.ORDERS}
                for c in score.CELLS
            }
        }
        self.assertTrue(score.timers_ok(s, score.CELLS))
        s["cells"]["N"]["u_first"]["untimed_over_timed"] = 1.051
        self.assertFalse(score.timers_ok(s, score.CELLS))
        self.assertTrue(score.timers_ok(s, ("R",)))


if __name__ == "__main__":
    unittest.main()
