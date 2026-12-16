"""Tests for scripts/shard_measure_table.py on synthetic job folders."""

import json
import sys
import tempfile
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))
import shard_measure_table as sm


def cache(shards, scan_lookups=0, scan_hits=0, point_lookups=0, point_hits=0, comp_lookups=0, evictions=None, contended=(0, 0, 0, 0), wait=(0, 0, 0, 0)):
    ev = evictions or [10] * shards
    per = []
    for i in range(shards):
        first = i == 0
        per.append({
            "lookups": [0, point_lookups if first else 0, scan_lookups if first else 0, comp_lookups if first else 0],
            "hits": [0, point_hits if first else 0, scan_hits if first else 0, 0],
            "inserts": [0, 0, 0, 0],
            "evictions": ev[i],
            "evicted_charge": ev[i] * 4096,
        })
    return {"shards": shards, "capacity_per_shard": (256 << 20) // shards, "per_shard": per,
            "usage": [0] * shards, "entries": [0] * shards, "contended": list(contended), "contended_wait_ns": list(wait)}


def row(cell, shards, rate, p99=100.0, insert_p99=50.0, scan_lookups=13_000, scan_hits=6_000, runq=(9e9, 1e9), **over):
    wl, threads, ops = sm.CELLS[cell]
    if wl == "e":
        per_op = {"scan": {"count": 1000, "p99_us": p99}, "insert": {"count": ops - 1000, "p99_us": insert_p99}}
        c = cache(shards, scan_lookups=scan_lookups, scan_hits=scan_hits, comp_lookups=1_000, contended=(0, 0, 50, 0), wait=(0, 0, 3_000_000, 0))
    else:
        per_op = {"read": {"count": ops, "p99_us": p99}}
        c = cache(shards, point_lookups=1_000_000, point_hits=600_000, contended=(0, 400, 0, 0), wait=(0, 9_000_000, 0, 0))
    r = {
        "engine": "lsm", "cache_stats": True, "block_cache_shards": shards, "workload": wl, "threads": threads,
        "ops": ops, "records": 1_000_000, "value_size": 1000, "settle_l0_empty": True,
        "run": {"ops_per_sec": rate, "per_op": per_op, "cache_stats": {"block": c, "table": c},
                "client_sched": {"cpu_ns": int(runq[0]), "runqueue_wait_ns": int(runq[1])}},
    }
    r.update(over)
    return r


def job(rows, failed=()):
    d = Path(tempfile.mkdtemp())
    (d / "rows").mkdir()
    lines = ["run\tround\tfirst\tarm\trc"]
    for name, r in rows.items():
        (d / "rows" / f"{name}.json").write_text(json.dumps(r))
        lines.append(f"{name}\t1\ts16\ts16\t{1 if name in failed else 0}")
    (d / "runs.tsv").write_text("\n".join(lines) + "\n")
    return d


def full(cell="E8", s64_p99=1.6, s64_runq=2.0):
    """6 rounds; s64's p99 is s64_p99 times s16's and its run-queue wait
    s64_runq times, in every round; s16's rate is 100 except 110 in round 3."""
    rows = {}
    for rd in range(1, 7):
        first = "s16" if rd % 2 else "s64"
        rows[f"r{rd}-{first}-s16-{cell}"] = row(cell, 16, 110.0 if rd == 3 else 100.0, p99=500.0)
        rows[f"r{rd}-{first}-s64-{cell}"] = row(cell, 64, 100.0, p99=500.0 * s64_p99, runq=(9e9, 1e9 * s64_runq))
    return rows


class Summary(unittest.TestCase):
    def test_ratios_floors_and_derived_figures(self):
        s = sm.summarise(sm.load(job(full())))
        self.assertEqual(s["cell"], "E8")
        o = s["orders"]["s16_first"]
        self.assertAlmostEqual(o["s64_over_s16"]["p99_scan"], 1.6)
        self.assertAlmostEqual(o["s64_over_s16"]["runq_ns_per_op"], 2.0)
        self.assertAlmostEqual(o["per_arm"]["blocks_per_scan"]["s16"]["median"], 13.0)
        self.assertAlmostEqual(o["per_arm"]["scan_hit_rate"]["s16"]["median"], 6 / 13)
        self.assertAlmostEqual(o["per_arm"]["runq_share"]["s16"]["median"], 0.1)
        self.assertAlmostEqual(o["per_arm"]["compaction_share"]["s16"]["median"], 1_000 / 14_000)
        # s16's rate in s16-first rounds (1, 3, 5): 100, 110, 100.
        self.assertAlmostEqual(s["floors"]["rate"], 0.1)
        self.assertEqual(s["floors"]["p99_scan"], 0.0)

    def test_c_rows_give_point_figures(self):
        s = sm.summarise(sm.load(job(full("C8"))))
        a = s["orders"]["s64_first"]["per_arm"]
        self.assertAlmostEqual(a["point_hit_rate"]["s64"]["median"], 0.6)
        self.assertIn("p99_read", a)
        self.assertNotIn("p99_scan", a)

    def test_rows_that_ran_the_wrong_thing_are_refused(self):
        bad = {
            "r1-s16-s16-E8": row("E8", 64, 1.0),
            "r1-s16-s64-E8": row("E8", 64, 1.0, threads=4),
            "r2-s64-s16-E8": row("E8", 16, 1.0, cache_stats=False),
            "r2-s64-s64-E8": row("E8", 64, 1.0, settle_l0_empty=False),
        }
        for name, r in bad.items():
            with self.subTest(name=name):
                rows = full()
                rows[name] = r
                with self.assertRaises(ValueError):
                    sm.summarise(sm.load(job(rows)))

    def test_mixed_cells_and_unexpected_files_are_refused(self):
        rows = full()
        rows["r1-s16-s16-E4"] = row("E4", 16, 1.0)
        with self.assertRaises(ValueError):
            sm.load(job(rows))
        rows = full()
        rows["r1-s16-s32-E8"] = row("E8", 32, 1.0)
        with self.assertRaises(ValueError):
            sm.load(job(rows))

    def test_shard_eviction_spread(self):
        r = row("E8", 4, 1.0)
        r["run"]["cache_stats"]["block"] = cache(4, scan_lookups=13, scan_hits=6, evictions=[10, 10, 10, 30])
        self.assertAlmostEqual(sm.figures("E8", 4, r)["shard_evict_spread"], 20 / 15)

    def test_failed_runs_are_listed_and_text_names_figures(self):
        s = sm.summarise(sm.load(job(full(), failed={"r2-s64-s64-E8"})))
        self.assertEqual(s["failed_runs"], ["r2-s64-s64-E8"])
        t = sm.text(s)
        for k in ("p99_scan", "runq_share", "blocks_per_scan", "contended_per_1k"):
            self.assertIn(k, t)


if __name__ == "__main__":
    unittest.main()
