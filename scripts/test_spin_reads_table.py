#!/usr/bin/env python3
"""Tests for spin_reads_table.py on hand-made rows."""

import json
import sys
import tempfile
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))
import spin_reads_table as srt


def ycsb_row(wl, ops, read_p99, update_p99, n=1000):
    return {
        "workload": wl,
        "sync": False,
        "settle_l0_empty": True,
        "ops": n,
        "run": {
            "ops_per_sec": ops,
            "per_op": {
                "read": {"count": n // 2, "p99_us": read_p99},
                "update": {"count": n - n // 2, "p99_us": update_p99},
            },
        },
    }


def fill_row(wps, cpu_secs, spin=None, n=1000, groups=250):
    s = {
        "wp_groups": groups,
        "group_commits": groups,
        "wp_group_ns": 1000 * n,
        "wp_wal_ns": 0,
        "wp_mem_ns": 0,
        "wp_wake_ns": 0,
        "wp_lock_wait_ns": 0,
    }
    if spin is not None:
        s.update(spin)
    return {
        "workload": "fillrandom",
        "sync": True,
        "records": n,
        "verified": {"rows": n},
        "load": {
            "writes_per_sec": wps,
            "secs": n / wps,
            "cpu": {"process_secs": cpu_secs},
        },
        "engine_stats": s,
    }


# C's counters for 1000 writes in 250 groups: every leader spun, and
# 150 of the 750 followers.
SPUN = {
    "hs_leader_spun": 250,
    "hs_leader_parked": 0,
    "hs_follower_spun": 150,
    "hs_follower_parked": 600,
}


def write_job(d, rows, failed=()):
    d = Path(d)
    (d / "rows").mkdir()
    lines = ["run\tround\tfirst\tbin\tcell\trc"]
    for name, r in rows.items():
        (d / "rows" / f"{name}.json").write_text(json.dumps(r))
        lines.append(f"{name}\t0\tb\tb\tA\t{1 if name in failed else 0}")
    (d / "runs.tsv").write_text("\n".join(lines) + "\n")


def full_job():
    """Two rounds per order. C is 10% faster on A's ops and 20% slower on
    A's read p99; B and Y are identical; one B-first A ops differs."""
    rows = {}
    for rd in (1, 2, 3, 4):
        first = "b" if rd % 2 else "c"
        for b in "bc":
            a_ops = (
                100.0
                * (1.1 if b == "c" else 1.0)
                * (1.05 if (rd, b) == (3, "b") else 1.0)
            )
            rows[f"r{rd}-{first}-{b}-A"] = ycsb_row(
                "a", a_ops, 20.0 * (1.2 if b == "c" else 1.0), 50.0
            )
            rows[f"r{rd}-{first}-{b}-B"] = ycsb_row("b", 200.0, 10.0, 40.0)
            rows[f"r{rd}-{first}-{b}-Y"] = fill_row(
                1000.0, 0.002, SPUN if b == "c" else None
            )
    return rows


class Summary(unittest.TestCase):
    def summary(self, rows, failed=()):
        with tempfile.TemporaryDirectory() as d:
            write_job(d, rows, failed)
            return srt.summarise(srt.load(d))

    def test_ratios_floors_and_spin_shares(self):
        s = self.summary(full_job())
        a = s["cells"]["A"]["b_first"]
        self.assertAlmostEqual(a["c_over_b"]["read_p99"], 1.2)
        self.assertAlmostEqual(a["c_over_b"]["update_p99"], 1.0)
        # Round 1: 110 / 100; round 3: 110 / 105.
        self.assertAlmostEqual(a["c_over_b"]["ops"], (1.1 + 110 / 105) / 2)
        self.assertAlmostEqual(s["cells"]["A"]["c_first"]["c_over_b"]["ops"], 1.1)
        self.assertAlmostEqual(s["cells"]["B"]["c_first"]["c_over_b"]["read_p99"], 1.0)
        # B's A ops in B-first rounds: 100 and 105, spread 5 / 102.5.
        self.assertAlmostEqual(s["ops_floor"], 5 / 102.5)
        self.assertEqual(s["p99_floor"], 0.0)
        y = s["cells"]["Y"]["c_first"]
        self.assertAlmostEqual(y["c_over_b"]["ops"], 1.0)
        self.assertAlmostEqual(y["spin_c"]["follower"], 0.2)
        self.assertAlmostEqual(y["spin_c"]["leader"], 1.0)
        self.assertEqual(s["failed_runs"], [])

    def test_a_failed_run_is_listed(self):
        s = self.summary(full_job(), failed={"r2-c-b-B"})
        self.assertEqual(s["failed_runs"], ["r2-c-b-B"])

    def test_the_p99_floor_reads_only_a_and_b(self):
        rows = full_job()
        rows["r1-b-c-B"]["run"]["per_op"]["read"]["p99_us"] = 13.0
        s = self.summary(rows)
        self.assertAlmostEqual(s["p99_floor"], 3 / 11.5)

    def test_rows_that_ran_something_else_are_refused(self):
        bad = {
            "unsynced Y": lambda r: r["r1-b-b-Y"].update(sync=False),
            "synced A": lambda r: r["r1-b-b-A"].update(sync=True),
            "wrong workload": lambda r: r["r1-b-b-B"].update(workload="a"),
            "L0 not emptied": lambda r: r["r1-b-b-A"].update(settle_l0_empty=False),
            "ops short": lambda r: r["r1-b-b-A"]["run"]["per_op"]["read"].update(
                count=1
            ),
            "unverified": lambda r: r["r1-b-c-Y"]["verified"].update(rows=999),
            "C without counters": lambda r: r.update(
                {"r1-b-c-Y": fill_row(1000.0, 0.002)}
            ),
            "B-arm counters wrong": lambda r: r.update(
                {"r1-b-c-Y": fill_row(1000.0, 0.002, {**SPUN, "hs_follower_spun": 1})}
            ),
        }
        for name, change in bad.items():
            rows = full_job()
            change(rows)
            with self.assertRaises(ValueError, msg=name):
                self.summary(rows)

    def test_an_unexpected_file_name_is_refused(self):
        rows = full_job()
        rows["r1-b-b-Z"] = rows.pop("r1-b-b-A")
        with self.assertRaises(ValueError):
            self.summary(rows)


if __name__ == "__main__":
    unittest.main()
