"""Tests for the TPC-C per-transaction-type phase table."""

import os
import sys
import unittest
from pathlib import Path

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, HERE)

import tpcc_phase_table

MS = {
    "total": 100.0,
    "tso": 10.0,
    "read_excluding_lock_wait": 60.0,
    "lock_wait": 2.0,
    "prewrite": 8.0,
    "commit": 9.0,
    "rollback": 1.0,
    "backoff": 3.0,
    "other": 7.0,
}


def report(**over) -> dict:
    d = {
        "nodes": 5,
        "warehouses": 10,
        "terminals": 32,
        "fsync": False,
        "batched_reads": True,
        "tpmc_equivalent": 1234.4,
        "transactions_per_sec": 45.67,
        "phases": {
            "new_order": {
                "commits": 200,
                "attempts": 270,
                "ms_per_commit": dict(MS),
                "per_commit": {"reads": 31.7, "read_rounds": 3.0, "tso_calls": 2.3},
            },
            "payment": {
                "commits": 100,
                "attempts": 100,
                "ms_per_commit": dict(MS, total=40.0),
                "per_commit": {"reads": 3.0, "read_rounds": 1.0, "tso_calls": 2.0},
            },
        },
        "per_kind": {
            "new_order": {"conflict_retries": 70, "p50_ms": 90.0, "p99_ms": 400.0},
            "payment": {"conflict_retries": 0, "p50_ms": 30.0, "p99_ms": 80.0},
        },
    }
    d.update(over)
    return d


def cells(line: str) -> list[str]:
    return [c.strip() for c in line.strip().strip("|").split("|")]


class TableTest(unittest.TestCase):
    def rows(self, d: dict) -> dict:
        lines = tpcc_phase_table.table(d, "run").splitlines()
        head = cells(lines[2])
        self.assertEqual(len(cells(lines[3])), len(head))
        return {cells(x)[0]: dict(zip(head, cells(x))) for x in lines[4:]}

    def test_each_column_holds_its_own_figure(self):
        r = self.rows(report())["new-order"]
        self.assertEqual(r["commits"], "200")
        self.assertEqual(r["attempts per commit"], "1.35")
        self.assertEqual(r["conflict retries"], "70")
        self.assertEqual((r["p50 ms"], r["p99 ms"]), ("90.0", "400.0"))
        self.assertEqual(r["total ms"], "100.00")
        self.assertEqual(r["tso ms"], "10.00")
        self.assertEqual(r["read ms"], "60.00")
        self.assertEqual(r["lock wait ms"], "2.00")
        self.assertEqual(r["prewrite ms"], "8.00")
        self.assertEqual(r["commit ms"], "9.00")
        self.assertEqual(r["rollback ms"], "1.00")
        self.assertEqual(r["backoff ms"], "3.00")
        self.assertEqual(r["other ms"], "7.00")
        self.assertEqual(r["reads"], "31.7")
        self.assertEqual(r["read requests"], "3.0")
        self.assertEqual(r["tso calls"], "2.3")

    def test_the_hold_phase_is_its_own_column_and_zero_in_an_older_report(self):
        self.assertEqual(self.rows(report())["new-order"]["hold ms"], "0.00")
        d = report()
        d["phases"]["new_order"]["ms_per_commit"]["hold"] = 4.5
        r = self.rows(d)["new-order"]
        self.assertEqual(r["hold ms"], "4.50")
        self.assertEqual(r["rollback ms"], "1.00")
        self.assertEqual(r["backoff ms"], "3.00")

    def test_types_come_in_tpcc_order_and_absent_ones_are_left_out(self):
        rows = self.rows(report())
        self.assertEqual(list(rows), ["new-order", "payment"])
        self.assertEqual(rows["payment"]["total ms"], "40.00")
        self.assertEqual(rows["payment"]["attempts per commit"], "1.00")

    def test_an_older_report_counts_one_request_per_read(self):
        d = report()
        del d["batched_reads"]
        for p in d["phases"].values():
            del p["per_commit"]["read_rounds"]
        r = self.rows(d)["new-order"]
        self.assertEqual(r["read requests"], r["reads"])
        self.assertNotIn("reads,", tpcc_phase_table.header(d, "run"))

    def test_the_header_names_the_run(self):
        h = tpcc_phase_table.header(report(), "sync-batched")
        self.assertEqual(
            h,
            "sync-batched, 5 nodes, 10 warehouses, 32 terminals, fsync off, "
            "batched reads, 1234 tpmC-equivalent, 45.7 tx/s",
        )
        h = tpcc_phase_table.header(report(fsync=True, batched_reads=False), "x")
        self.assertIn("fsync on, single reads,", h)
        h = tpcc_phase_table.header(report(row_holds=True), "x")
        self.assertIn("batched reads, row holds, 1234 tpmC-equivalent", h)
        h = tpcc_phase_table.header(report(row_holds=False), "x")
        self.assertIn("batched reads, no row holds, 1234 tpmC-equivalent", h)

    def test_conflict_causes_are_listed_per_type_most_frequent_first(self):
        d = report()
        self.assertEqual(tpcc_phase_table.causes(d), "")
        d["per_kind"]["payment"]["conflict_causes"] = {
            "district: locked": 3,
            "warehouse: newer commit": 40,
            "warehouse: locked": 40,
        }
        d["per_kind"]["new_order"]["conflict_causes"] = {"district: newer commit": 70}
        self.assertEqual(
            tpcc_phase_table.causes(d),
            "new-order conflicts: district: newer commit 70\n"
            "payment conflicts: warehouse: locked 40, warehouse: newer commit 40, "
            "district: locked 3",
        )

    def test_a_report_is_named_by_its_directory_when_its_file_is_a_timestamp(self):
        self.assertEqual(
            tpcc_phase_table.name_of(Path("out/after-t32-r1/1765200000.json")),
            "after-t32-r1",
        )
        self.assertEqual(tpcc_phase_table.name_of(Path("out/base.json")), "base")


if __name__ == "__main__":
    unittest.main()
