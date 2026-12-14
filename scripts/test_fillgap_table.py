"""Tests for scripts/fillgap_table.py."""

import json
import math
import os
import sys
import tempfile
import unittest
from pathlib import Path

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import fillgap_table as fg

N = 4_000_000


def row(engine, cell, wps, client=8.0, background=2.0, stall=0.0, records=N, verified=None):
    secs = records / wps
    stats = (
        {"stall_micros": int(stall * 1e6), "stalls": 0}
        if engine == "l"
        else {"dbstats": f"** DB Stats **\nCumulative stall: 00:00:{stall:.3f} H:M:S, 0.0 percent\n"}
    )
    return {
        "engine": "lsm" if engine == "l" else "rocksdb",
        "records": records,
        "commit": "abc",
        "machine": {"cpu": "Test CPU", "ncpu": "4"},
        "settings": {"compaction": "off" if cell == "N" else "on"},
        "load": {
            "secs": secs,
            "writes_per_sec": wps,
            "latency": {"p50_us": 20.0, "p99_us": 60.0},
            "cpu": {"process_secs": client + background, "client_secs": client, "background_secs": background},
        },
        "process_write_amplification": 3.0,
        "engine_stats": stats,
        "verified": {"rows": records if verified is None else verified},
    }


def write(d, runs):
    """runs: (round, first, engine, cell, rc, row or None)."""
    os.makedirs(os.path.join(d, "rows"), exist_ok=True)
    lines = ["run\tround\tfirst\tengine\tcell\trc\tstart\tsecs\tload_before"]
    for rd, first, e, c, rc, r in runs:
        name = f"r{rd}-{first}-{e}-{c}"
        lines.append(f"{name}\t{rd}\t{first}\t{e}\t{c}\t{rc}\t0\t30\t1.0 1.0 1.0")
        if r is not None:
            Path(d, "rows", name + ".json").write_text(json.dumps(r) + "\n")
    Path(d, "runs.tsv").write_text("\n".join(lines) + "\n")


def rounds(table):
    """table: {round: (first, {cell: (o writes/s, l writes/s)})}."""
    out = []
    for rd, (first, cells) in table.items():
        for c, (o, l) in cells.items():
            out.append((rd, first, "o", c, 0, row("o", c, o)))
            out.append((rd, first, "l", c, 0, row("l", c, l)))
    return out


class FillGap(unittest.TestCase):
    def summary(self, runs):
        with tempfile.TemporaryDirectory() as d:
            write(d, runs)
            return fg.summarise(fg.load_runs(d))

    def test_the_gap_is_split_per_round_from_that_rounds_own_pair(self):
        s = self.summary(
            rounds(
                {
                    1: ("o", {"R": (300e3, 200e3), "N": (330e3, 264e3), "S": (400e3, 500e3)}),
                    2: ("l", {"R": (280e3, 200e3), "N": (300e3, 250e3), "S": (360e3, 480e3)}),
                }
            )
        )
        p = {x["round"]: x for x in s["per_round"]}
        self.assertAlmostEqual(p[1]["T"], 1.5)
        self.assertAlmostEqual(p[1]["W"], 1.25)
        self.assertAlmostEqual(p[1]["C"], 1.2)
        self.assertAlmostEqual(p[1]["K"], 0.8)
        self.assertAlmostEqual(p[2]["T"], 1.4)
        self.assertAlmostEqual(p[2]["W"], 1.2)
        self.assertEqual((p[1]["first"], p[2]["first"]), ("o", "l"))
        # log T = log W + log C in every round.
        for x in p.values():
            self.assertAlmostEqual(math.log(x["T"]), math.log(x["W"]) + math.log(x["C"]))

    def test_each_run_order_is_scored_on_its_own(self):
        s = self.summary(
            rounds(
                {
                    1: ("o", {"R": (300e3, 200e3), "N": (300e3, 200e3)}),
                    3: ("o", {"R": (320e3, 200e3), "N": (320e3, 200e3)}),
                    2: ("l", {"R": (220e3, 200e3), "N": (200e3, 200e3)}),
                    4: ("l", {"R": (240e3, 200e3), "N": (200e3, 200e3)}),
                }
            )
        )
        r = s["ratios"]
        self.assertAlmostEqual(r["o_first"]["T"]["median"], 1.55)
        self.assertAlmostEqual(r["l_first"]["T"]["median"], 1.15)
        self.assertEqual((r["o_first"]["T"]["n"], r["l_first"]["T"]["n"], r["all"]["T"]["n"]), (2, 2, 4))
        # With RocksDB first the whole gap is the write path's; with this
        # engine first none of it is. The pooled figure hides that.
        self.assertAlmostEqual(r["o_first"]["write_path_share"], 1.0)
        self.assertAlmostEqual(r["l_first"]["write_path_share"], 0.0)
        w = s["cells"]["R"]["o"]["writes_per_sec"]
        self.assertEqual(w["o_first"]["median"], 310e3)
        self.assertEqual(w["l_first"]["median"], 230e3)

    def test_the_share_is_log_w_over_log_t(self):
        s = self.summary(rounds({1: ("o", {"R": (400e3, 200e3), "N": (300e3, 200e3)})}))
        self.assertAlmostEqual(s["ratios"]["all"]["write_path_share"], math.log(1.5) / math.log(2.0))

    def test_no_share_when_there_is_no_gap_to_split(self):
        s = self.summary(rounds({1: ("o", {"R": (201e3, 200e3), "N": (300e3, 200e3)})}))
        self.assertIsNone(s["ratios"]["all"]["write_path_share"])

    def test_cpu_per_write_cores_and_stalls_come_from_the_row(self):
        runs = [
            (1, "o", "o", "R", 0, row("o", "R", 400e3, client=30.0, background=6.0, stall=1.25)),
            (1, "o", "l", "R", 0, row("l", "R", 200e3, client=20.0, background=10.0, stall=0.5)),
        ]
        c = self.summary(runs)["cells"]["R"]
        self.assertAlmostEqual(c["o"]["client_cpu_us_per_write"]["all"]["median"], 7.5)
        self.assertAlmostEqual(c["o"]["background_cpu_us_per_write"]["all"]["median"], 1.5)
        # 36 CPU seconds over a 10 s load.
        self.assertAlmostEqual(c["o"]["cores_busy"]["all"]["median"], 3.6)
        self.assertAlmostEqual(c["l"]["cores_busy"]["all"]["median"], 1.5)
        self.assertAlmostEqual(c["o"]["stall_secs"]["all"]["median"], 1.25)
        self.assertAlmostEqual(c["l"]["stall_secs"]["all"]["median"], 0.5)

    def test_a_row_without_the_cpu_split_or_stall_table_gives_none(self):
        r = row("o", "R", 300e3)
        del r["load"]["cpu"]
        r["engine_stats"] = {}
        f = fg.figures(r)
        self.assertIsNone(f["client_cpu_us_per_write"])
        self.assertIsNone(f["cores_busy"])
        self.assertIsNone(f["stall_secs"])

    def test_a_failed_run_is_named_and_its_round_gives_no_ratio(self):
        runs = rounds({1: ("o", {"R": (300e3, 200e3), "N": (300e3, 250e3)})})
        runs += [
            (2, "l", "l", "R", 0, row("l", "R", 200e3)),
            (2, "l", "o", "R", 101, None),
            # Exit code 0 but no row; too few rows verified; the wrong setting.
            (2, "l", "l", "N", 0, None),
            (2, "l", "o", "N", 0, row("o", "N", 300e3, verified=N - 1)),
            (2, "l", "l", "S", 0, {**row("l", "S", 500e3), "settings": {"compaction": "off"}}),
        ]
        s = self.summary(runs)
        self.assertEqual(
            s["not_used"],
            {
                "r2-l-o-R": "exit code 101",
                "r2-l-l-N": "0 rows",
                "r2-l-o-N": f"verified {N - 1} of {N} rows",
                "r2-l-l-S": "cell S ran with compaction off",
            },
        )
        self.assertEqual((s["runs"], s["used"]), (9, 5))
        p = {x["round"]: x for x in s["per_round"]}
        self.assertEqual((p[2]["T"], p[2]["W"], p[2]["C"]), (None, None, None))
        self.assertEqual(s["ratios"]["all"]["T"]["n"], 1)

    def test_the_noise_floor_is_the_widest_spread_within_one_order(self):
        s = self.summary(
            rounds(
                {
                    1: ("o", {"R": (300e3, 200e3)}),
                    3: ("o", {"R": (330e3, 200e3)}),
                    2: ("l", {"R": (100e3, 200e3)}),
                    4: ("l", {"R": (100e3, 210e3)}),
                }
            )
        )
        # RocksDB with RocksDB first: (330 - 300) / 315. The jump between
        # the orders (300k against 100k) is not noise within an order.
        self.assertAlmostEqual(s["noise_floor"]["widest_spread_of_one_cell_engine_order"], 30 / 315)

    def test_the_text_table_names_every_cell_and_order(self):
        s = self.summary(
            rounds(
                {
                    1: ("o", {"R": (300e3, 200e3), "N": (330e3, 264e3), "S": (400e3, 500e3)}),
                    2: ("l", {"R": (280e3, 200e3), "N": (300e3, 250e3), "S": (360e3, 480e3)}),
                }
            )
        )
        t = fg.text(s)
        for want in ("o_first: T 1.500", "l_first: T 1.400", "all: T 1.450", "noise floor", "R    o", "S    l"):
            self.assertIn(want, t)


class Committed(unittest.TestCase):
    """The committed jobs' summaries are what the script makes of their rows."""

    ROOT = Path(__file__).resolve().parent.parent / "results" / "fillbench" / "2026-12-14-gap-split"

    def test_each_committed_summary_regenerates_from_its_rows(self):
        dirs = sorted(p.parent for p in self.ROOT.glob("runner/*/summary.json"))
        self.assertEqual([d.name for d in dirs], ["49309774822", "49312449275"])
        for d in dirs:
            want = json.loads((d / "summary.json").read_text())
            got = json.loads(json.dumps(fg.summarise(fg.load_runs(d)), sort_keys=True))
            self.assertEqual(got, want, d)
            self.assertEqual((want["runs"], want["used"], want["not_used"]), (36, 36, {}), d)

    def test_the_scored_figures_regenerate_from_the_summaries(self):
        import importlib.util

        spec = importlib.util.spec_from_file_location("gap_score", self.ROOT / "score.py")
        score = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(score)
        want = json.loads((self.ROOT / "scored.json").read_text())
        got = json.loads(json.dumps({run_id: score.job(run_id) for run_id in score.JOBS}, sort_keys=True))
        self.assertEqual(got, want)
        # The two machines, and what each says about the gap.
        b, a2 = want["49309774822"], want["49312449275"]
        self.assertEqual((b["cpu"], a2["cpu"]), (["AMD EPYC 9V45 96-Core Processor"], ["Intel(R) Xeon(R) 6975P-C"]))
        self.assertEqual((b["rounds_with_T_above_1"], a2["rounds_with_T_above_1"]), (0, 6))

    def test_the_job_that_stopped_at_its_tests_has_no_rows(self):
        d = self.ROOT / "runner" / "49309743564"
        self.assertEqual(json.loads((d / "offload.json").read_text())["rc"], 101)
        self.assertFalse((d / "rows").exists())
        self.assertIn("no_compaction_leaves_this_engine_with_its_flushes_in_l0 ... FAILED", (d / "logs" / "bench-tests.log").read_text())


if __name__ == "__main__":
    unittest.main()
