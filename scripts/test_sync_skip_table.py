#!/usr/bin/env python3
"""Tests for sync_skip_table.py on hand-made rows."""

import json
import sys
import tempfile
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))
import sync_skip_table as sst

PERMS = ("bcp", "cbp", "pbc", "pcb", "bpc", "cpb")


def row(workload, sync, wps, cpu_secs=None, spin=None, n=1000, groups=250):
    r = {
        "workload": workload,
        "sync": sync,
        "records": n,
        "verified": {"rows": n},
        "load": {"writes_per_sec": wps, "secs": n / wps},
    }
    if cpu_secs is not None:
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
        r["load"]["cpu"] = {"process_secs": cpu_secs}
        r["engine_stats"] = s
    return r


def counters(follower_spun, leader_spun, n=1000, groups=250):
    return {
        "hs_leader_spun": leader_spun,
        "hs_leader_parked": groups - leader_spun,
        "hs_follower_spun": follower_spun,
        "hs_follower_parked": n - groups - follower_spun,
    }


def write_job(d, rows, failed=()):
    d = Path(d)
    (d / "rows").mkdir()
    lines = ["run\tround\tperm\tbin\tcell\trc"]
    for name, r in rows.items():
        (d / "rows" / f"{name}.json").write_text(json.dumps(r))
        lines.append(f"{name}\t0\tbcp\tb\tY\t{1 if name in failed else 0}")
    (d / "runs.tsv").write_text("\n".join(lines) + "\n")


def full_job():
    """Six rounds, one per order of the three engines. In Y, B uses 3 ms
    of CPU per 1000 writes, C 1 ms and P 0.8 ms; C writes 10% slower than
    B, and P's writes/s is 900 except 990 in round 3. R and S are equal
    except that C's R is 5% faster in round 2."""
    rows = {}
    for rd, perm in enumerate(PERMS, start=1):
        for b in "bcp":
            wps = {"b": 1000.0, "c": 900.0, "p": 990.0 if rd == 3 else 900.0}[b]
            cpu = {"b": 0.003, "c": 0.001, "p": 0.0008}[b]
            spin = {
                "b": counters(1, 100),
                "c": counters(0, 120),
                "p": None,
            }[b]
            rows[f"r{rd}-{perm}-{b}-Y"] = row("fillrandom", True, wps, cpu, spin)
            if b != "p":
                r_wps = 2000.0 * (1.05 if (rd, b) == (2, "c") else 1.0)
                rows[f"r{rd}-{perm}-{b}-R"] = row("fillrandom", False, r_wps)
                rows[f"r{rd}-{perm}-{b}-S"] = row("fillseq", False, 3000.0)
    return rows


class Summary(unittest.TestCase):
    def summary(self, rows, failed=()):
        with tempfile.TemporaryDirectory() as d:
            write_job(d, rows, failed)
            return sst.summarise(sst.load(d))

    def test_ratios_floors_and_spin_shares(self):
        s = self.summary(full_job())
        y = s["cells"]["Y"]
        for o in ("b_first", "c_first"):
            self.assertAlmostEqual(y["c_over_b"][o]["ratio"]["cpu"], 1 / 3)
            self.assertAlmostEqual(y["c_over_b"][o]["ratio"]["ops"], 0.9)
            self.assertAlmostEqual(y["c_over_b"][o]["spin"]["c"]["follower"], 0.0)
            self.assertAlmostEqual(y["c_over_b"][o]["spin"]["c"]["leader"], 120 / 250)
            self.assertAlmostEqual(y["c_over_b"][o]["spin"]["b"]["follower"], 1 / 750)
        for o in ("c_first", "p_first"):
            self.assertAlmostEqual(y["c_over_p"][o]["ratio"]["cpu"], 1.25)
            self.assertNotIn("p", y["c_over_p"][o]["spin"])
        # C before P in rounds 1, 2 and 6; P first in 3, 4 and 5, where
        # round 3's P is 990: ratios 900/990, 1, 1.
        self.assertAlmostEqual(y["c_over_p"]["c_first"]["ratio"]["ops"], 1.0)
        self.assertAlmostEqual(y["c_over_p"]["p_first"]["ratio"]["ops"], 1.0)
        self.assertEqual(y["c_over_p"]["p_first"]["per_bin"]["ops"]["p"]["max"], 990.0)
        # C's R in C-first rounds (2, 4, 6): 2100, 2000, 2000.
        r = s["cells"]["R"]["c_over_b"]
        self.assertAlmostEqual(r["c_first"]["ratio"]["ops"], 1.0)
        self.assertAlmostEqual(r["c_first"]["per_bin"]["ops"]["c"]["spread"], 0.05)
        self.assertAlmostEqual(r["b_first"]["ratio"]["ops"], 1.0)
        self.assertEqual(set(s["cells"]["R"]), {"c_over_b"})
        # Widest ops spread: P's 900 to 990 in P-first rounds, 90 / 900.
        self.assertAlmostEqual(s["ops_floor"], 0.1)
        self.assertEqual(s["cpu_floor"], 0.0)
        self.assertEqual(s["failed_runs"], [])

    def test_failed_runs_are_listed(self):
        s = self.summary(full_job(), failed={"r1-bcp-b-Y"})
        self.assertEqual(s["failed_runs"], ["r1-bcp-b-Y"])

    def test_rows_that_ran_the_wrong_thing_are_refused(self):
        bad = [
            ("r1-bcp-b-R", row("fillrandom", True, 1.0)),
            ("r1-bcp-b-S", row("fillrandom", False, 1.0)),
            ("r1-bcp-b-Y", row("fillrandom", False, 1.0, 0.001, counters(0, 1))),
            ("r1-bcp-p-R", row("fillrandom", False, 1.0)),
            ("r1-bbp-b-R", row("fillrandom", False, 1.0)),
            ("r1-bcp-p-Y", row("fillrandom", True, 1.0, 0.001, counters(0, 1))),
            ("r1-bcp-c-Y", row("fillrandom", True, 1.0, 0.001)),
        ]
        for name, r in bad:
            with self.subTest(name=name):
                rows = full_job()
                rows[name] = r
                with self.assertRaises(ValueError):
                    self.summary(rows)

    def test_an_unverified_row_is_refused(self):
        rows = full_job()
        rows["r2-cbp-c-S"]["verified"]["rows"] = 999
        with self.assertRaises(ValueError):
            self.summary(rows)

    def test_text_names_both_pairs(self):
        t = sst.text(self.summary(full_job()))
        self.assertIn("Y c_over_p p_first", t)
        self.assertIn("C spun follower 0.000", t)
        self.assertIn("R c_over_b c_first", t)


if __name__ == "__main__":
    unittest.main()
