"""Tests for spin_fill_table.py on small hand-made jobs."""

import json
import sys
import tempfile
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))
import spin_fill_table as sft

N = 1000


def row(wps, binary="b", groups=250, verified=N, spun=(200, 600)):
    """A fill row; C rows carry the spin counters. spun: (leaders that
    took the lock while spinning, followers whose result came while they
    spun)."""
    secs = N / wps
    stats = {
        "flushes": 1,
        "group_commits": groups,
        "wp_groups": groups,
        "wp_group_ns": 500_000,
        "wp_wal_ns": 100_000,
        "wp_mem_ns": 300_000,
        "wp_wake_ns": 200_000,
        "wp_lock_wait_ns": 400_000,
    }
    if binary == "c":
        stats["hs_leader_spun"] = spun[0]
        stats["hs_leader_parked"] = groups - spun[0]
        stats["hs_follower_spun"] = spun[1]
        stats["hs_follower_parked"] = N - groups - spun[1]
    return {
        "records": N,
        "verified": {"rows": verified},
        "load": {
            "writes_per_sec": wps,
            "secs": secs,
            "cpu": {"process_secs": 2 * secs},
        },
        "engine_stats": stats,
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
                (d / "rows" / f"{name}.json").write_text(json.dumps(row(wps, binary)))
                lines.append(f"{name}\t{rd}\t{first}\t{binary}\t{cell}\t0")
    (d / "runs.tsv").write_text("\n".join(lines) + "\n")


class Measures(unittest.TestCase):
    def test_per_write_measures_the_gap_and_its_share(self):
        m = sft.measures(row(250_000.0))
        self.assertAlmostEqual(m["wall"], 4000.0)
        self.assertAlmostEqual(m["serial"], 500.0)
        self.assertAlmostEqual(m["gap"], 3500.0)
        self.assertAlmostEqual(m["gap_share"], 0.875)
        self.assertAlmostEqual(m["wal"], 100.0)
        self.assertAlmostEqual(m["mem"], 300.0)
        self.assertAlmostEqual(m["cpu"], 8000.0)
        self.assertAlmostEqual(m["group"], 4.0)
        self.assertAlmostEqual(m["wake"], 200.0)
        self.assertAlmostEqual(m["lock_wait"], 400.0)

    def test_untimed_or_partly_timed_rows_are_refused(self):
        r = row(1.0)
        r["engine_stats"]["wp_groups"] = 0
        with self.assertRaises(ValueError):
            sft.measures(r)
        r["engine_stats"]["wp_groups"] = 3
        with self.assertRaises(ValueError):
            sft.measures(r)

    def test_spin_shares_and_their_counts(self):
        self.assertIsNone(sft.spin(row(1.0)))
        s = sft.spin(row(1.0, "c", spun=(200, 600)))
        self.assertAlmostEqual(s["leader"], 200 / 250)
        self.assertAlmostEqual(s["follower"], 600 / 750)
        # Counters that do not cover every group and every write are refused.
        r = row(1.0, "c")
        r["engine_stats"]["hs_leader_parked"] += 1
        with self.assertRaises(ValueError):
            sft.spin(r)
        r = row(1.0, "c")
        r["engine_stats"]["hs_follower_parked"] -= 1
        with self.assertRaises(ValueError):
            sft.spin(r)


class Summary(unittest.TestCase):
    def test_ratios_per_order_the_floor_and_the_spin_shares(self):
        with tempfile.TemporaryDirectory() as d:
            make_job(
                d, [(100.0, 150.0), (100.0, 120.0), (110.0, 132.0), (100.0, 130.0)]
            )
            s = sft.summarise(sft.load(d))
        r = s["cells"]["R"]
        self.assertAlmostEqual(r["b_first"]["c_over_b"], 1.35)
        self.assertAlmostEqual(r["c_first"]["c_over_b"], 1.25)
        self.assertAlmostEqual(r["all"]["c_over_b"], 1.25)
        rt = s["cells"]["Rt"]["b_first"]
        self.assertAlmostEqual(rt["measures_c_over_b"]["wall"], (1 / 1.5 + 1 / 1.2) / 2)
        self.assertAlmostEqual(rt["spin_c"]["leader"], 0.8)
        self.assertAlmostEqual(rt["spin_c"]["follower"], 0.8)
        # The widest: C's writes/s in the b_first rounds, 150 and 132.
        self.assertAlmostEqual(s["noise_floor"], 18 / 141)

    def test_a_timed_c_row_without_spin_counters_is_refused(self):
        with tempfile.TemporaryDirectory() as d:
            make_job(d, [(100.0, 110.0)])
            p = Path(d) / "rows" / "r1-b-c-Rt.json"
            p.write_text(json.dumps(row(110.0, "b")))
            with self.assertRaises(ValueError):
                sft.summarise(sft.load(d))

    def test_an_unverified_row_is_refused_and_a_failed_run_listed(self):
        with tempfile.TemporaryDirectory() as d:
            make_job(d, [(100.0, 110.0)])
            tsv = Path(d) / "runs.tsv"
            tsv.write_text(
                tsv.read_text().replace(
                    "r1-b-c-S\t1\tb\tc\tS\t0", "r1-b-c-S\t1\tb\tc\tS\t1"
                )
            )
            self.assertEqual(sft.load(d)["failed"], ["r1-b-c-S"])
            p = Path(d) / "rows" / "r1-b-b-R.json"
            p.write_text(json.dumps(row(100.0, verified=N - 1)))
            with self.assertRaises(ValueError):
                sft.load(d)


class Baseline(unittest.TestCase):
    """The prediction's table of B, rebuilt from the Dec 16 B arm."""

    REPO = Path(__file__).resolve().parents[1]
    JOBS = ("49692223704", "49692243281", "49692262984")

    def test_the_b_table(self):
        import statistics

        pred = (
            self.REPO / "results/fillbench/2026-12-16-spin-handoff/prediction.md"
        ).read_text()
        runner = self.REPO / "results/fillbench/2026-12-16-pipelined-commit/runner"
        med = []
        for j in self.JOBS:
            rt = [
                r
                for r in sft.load(runner / j)["rows"]
                if r["cell"] == "Rt" and r["bin"] == "b"
            ]
            med.append(
                {
                    k: statistics.median(r["measures"][k] for r in rt)
                    for k in sft.MEASURES
                }
            )
        rows = {
            "wall, ns": ("wall", "{:.0f}"),
            "serial (lock held), ns": ("serial", "{:.0f}"),
            "gap (wall - serial), ns": ("gap", "{:.0f}"),
            "gap share of wall": ("gap_share", "{:.3f}"),
            "wake (after release), ns": ("wake", "{:.0f}"),
            "leader's lock wait, ns": ("lock_wait", "{:.0f}"),
            "process CPU, ns": ("cpu", "{:.0f}"),
            "records per group": ("group", "{:.2f}"),
        }
        for label, (k, fmt) in rows.items():
            cells = [fmt.format(m[k]) for m in med]
            line = next(x for x in pred.splitlines() if x.startswith(f"| {label} "))
            self.assertEqual([c.strip() for c in line.split("|")[2:5]], cells, label)
        flat = " ".join(pred.split())
        share = [m["gap_share"] for m in med]
        self.assertIn(f"from B's {min(share):.2f} to {max(share):.2f}", flat)
        per_group = [m["serial"] * m["group"] / 1000 for m in med]
        self.assertIn(
            f"{min(per_group):.1f} to {max(per_group):.0f} µs per group", flat
        )


if __name__ == "__main__":
    unittest.main()
