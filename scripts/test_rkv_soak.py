"""Tests for scripts/rkv_soak.py: the ledger's rules, and a worker run
against fake drivers that keep, lose, delay or go back on writes."""

import json
import os
import random
import re
import sys
import tempfile
import textwrap
import threading
import unittest
from pathlib import Path

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

import rkv_soak as soak

SEED, SIZE = 1, 64


def put_version(w, i, start=1):
    """The first version from `start` on that is a put."""
    v = start
    while soak.is_delete(SEED, w, i, v):
        v += 1
    return v


def delete_version(w, i, start=1):
    v = start
    while not soak.is_delete(SEED, w, i, v):
        v += 1
    return v


class Values(unittest.TestCase):
    def test_a_value_names_its_key_and_version(self):
        v = soak.value(SEED, 3, 17, 42, SIZE)
        self.assertEqual(len(v), SIZE)
        self.assertEqual(soak.version_of(v), 42)
        self.assertNotEqual(v, soak.value(SEED, 3, 18, 42, SIZE))
        self.assertNotEqual(v, soak.value(SEED, 4, 17, 42, SIZE))
        self.assertIsNone(soak.version_of(b"not one of ours"))

    def test_keys_sort_by_index_and_parse_back(self):
        self.assertLess(soak.key(2, 9), soak.key(2, 10))
        self.assertLess(soak.key(2, 999_999), soak.key(3, 0))
        self.assertEqual(soak.index_of(2, soak.key(2, 10)), 10)
        self.assertIsNone(soak.index_of(3, soak.key(2, 10)))
        self.assertIsNone(soak.index_of(2, b"rkv-cluster/ready"))

    def test_about_one_version_in_ten_is_a_delete_and_version_zero_is_absent(self):
        self.assertTrue(soak.is_delete(SEED, 0, 0, 0))
        n = sum(soak.is_delete(SEED, 1, 5, v) for v in range(1, 2001))
        self.assertTrue(120 < n < 280, n)


class Reads(unittest.TestCase):
    def read(self, got, floor, ceiling, w=1, i=5):
        return soak.check_read(SEED, w, i, got, floor, ceiling, SIZE)

    def test_the_acknowledged_version_is_legal_and_reported(self):
        v = put_version(1, 5)
        self.assertEqual(self.read(soak.value(SEED, 1, 5, v, SIZE), v, v), (None, v))

    def test_an_older_version_than_was_acknowledged_is_stale(self):
        old = put_version(1, 5)
        new = put_version(1, 5, old + 1)
        problem, ver = self.read(soak.value(SEED, 1, 5, old, SIZE), new, new)
        self.assertIn("stale", problem)
        self.assertEqual(ver, old)

    def test_a_version_nobody_tried_yet_is_refused(self):
        v = put_version(1, 5)
        later = put_version(1, 5, v + 1)
        problem, _ = self.read(soak.value(SEED, 1, 5, later, SIZE), v, v)
        self.assertIn("highest ever tried", problem)

    def test_an_unacknowledged_newer_version_is_legal_for_another_reader(self):
        v = put_version(1, 5)
        later = put_version(1, 5, v + 1)
        self.assertEqual(
            self.read(soak.value(SEED, 1, 5, later, SIZE), v, later), (None, later)
        )

    def test_another_keys_value_is_refused(self):
        v = put_version(1, 6)
        problem, _ = self.read(soak.value(SEED, 1, 6, v, SIZE), 0, v + 5)
        self.assertIn("never wrote", problem)
        problem, _ = self.read(b"garbage", 0, 5)
        self.assertIn("never wrote", problem)

    def test_a_truncated_value_is_refused(self):
        v = put_version(1, 5)
        problem, _ = self.read(soak.value(SEED, 1, 5, v, SIZE)[:-1], v, v)
        self.assertIn("never wrote", problem)

    def test_absent_is_legal_only_if_a_delete_may_be_current(self):
        put = put_version(1, 5)
        self.assertIn("acknowledged", self.read(None, put, put)[0])
        d = delete_version(1, 5)
        self.assertEqual(self.read(None, d, d), (None, None))
        # Never written.
        self.assertEqual(self.read(None, 0, 0), (None, None))
        # A put acknowledged, a delete tried after it: either may be current.
        d2 = delete_version(1, 5, put + 1)
        self.assertEqual(self.read(None, put, d2), (None, None))
        # Only puts between the two: absent cannot be right.
        p2 = put + 1
        while soak.is_delete(SEED, 1, 5, p2) or soak.is_delete(SEED, 1, 5, p2 + 1):
            p2 += 1
        self.assertIn("no version", self.read(None, p2, p2 + 1)[0])


class Scans(unittest.TestCase):
    def setUp(self):
        # Keys 10..15 of worker 2, each at its first put version, except 12
        # (at a delete) and 14 (never written).
        self.at = {i: put_version(2, i) for i in (10, 11, 13)}
        self.at[12] = delete_version(2, 12)
        self.at[14] = 0
        self.kvs = [
            (soak.key(2, i), soak.value(SEED, 2, i, self.at[i], SIZE))
            for i in (10, 11, 13)
        ]
        self.bounds = [self.at[i] for i in range(10, 15)]

    def scan(self, kvs, limit=100, floors=None, ceilings=None, skip=()):
        return soak.check_scan(
            SEED,
            2,
            10,
            15,
            limit,
            kvs,
            floors or self.bounds,
            ceilings or self.bounds,
            SIZE,
            skip,
        )

    def test_a_complete_scan_passes_and_reports_what_it_saw(self):
        problems, seen = self.scan(self.kvs)
        self.assertEqual(problems, [])
        self.assertEqual(seen, {i: self.at[i] for i in (10, 11, 13)})

    def test_a_missing_acknowledged_key_is_a_problem(self):
        problems, _ = self.scan([self.kvs[0], self.kvs[2]])
        self.assertEqual(len(problems), 1)
        self.assertIn("key 11", problems[0])

    def test_a_deleted_key_that_comes_back_is_a_problem(self):
        ghost = (soak.key(2, 12), soak.value(SEED, 2, 12, put_version(2, 12), SIZE))
        kvs = sorted([*self.kvs, ghost])
        problems, _ = self.scan(kvs)
        self.assertEqual(len(problems), 1)
        self.assertIn("key 12", problems[0])

    def test_order_repeats_and_strays_are_problems(self):
        problems, _ = self.scan([self.kvs[1], self.kvs[0], self.kvs[2]])
        self.assertTrue(any("out of order" in p for p in problems), problems)
        problems, _ = self.scan([self.kvs[0], self.kvs[0], self.kvs[1], self.kvs[2]])
        self.assertTrue(any("repeated" in p for p in problems), problems)
        stray = (soak.key(2, 15), soak.value(SEED, 2, 15, put_version(2, 15), SIZE))
        problems, _ = self.scan([*self.kvs, stray])
        self.assertTrue(any("outside the range" in p for p in problems), problems)
        other = (soak.key(3, 11), soak.value(SEED, 3, 11, put_version(3, 11), SIZE))
        problems, _ = self.scan([self.kvs[0], self.kvs[1], self.kvs[2], other])
        self.assertTrue(any("outside the range" in p for p in problems), problems)

    def test_a_scan_cut_by_its_limit_is_checked_up_to_its_last_row_only(self):
        # Two rows asked for: 10 and 11 come back; 13 was not looked at.
        self.assertEqual(self.scan(self.kvs[:2], limit=2)[0], [])
        # But a row skipped before the last one returned is still missing.
        problems, _ = self.scan([self.kvs[0], self.kvs[2]], limit=2)
        self.assertEqual(len(problems), 1)
        self.assertIn("key 11", problems[0])
        # A limit of 0 returns nothing and checks nothing.
        self.assertEqual(self.scan([], limit=0), ([], {}))
        # More rows than the limit is its own problem.
        self.assertTrue(
            any("over the limit" in p for p in self.scan(self.kvs, limit=2)[0])
        )

    def test_a_short_scan_under_its_limit_must_account_for_every_key(self):
        # One row back with room for 100: keys 11 and 13 are missing.
        problems, _ = self.scan(self.kvs[:1])
        self.assertEqual(len(problems), 2)

    def test_dropped_keys_are_not_checked(self):
        self.assertEqual(self.scan([self.kvs[0], self.kvs[2]], skip={11})[0], [])


class LedgerFile(unittest.TestCase):
    def test_a_saved_ledger_loads_back_with_its_shape_and_what_was_acknowledged(self):
        lg = soak.Ledger(7, 2, 5, 128)
        lg.slices[0].acked[3] = 9
        lg.slices[1].dropped.add(4)
        lg.segments = 3
        with tempfile.TemporaryDirectory() as d:
            p = Path(d) / "ledger.json"
            lg.save(p)
            back = soak.Ledger.load(p)
        self.assertEqual(back.shape(), lg.shape())
        self.assertEqual(back.segments, 3)
        self.assertEqual(back.slices[0].acked, [0, 0, 0, 9, 0])
        # What was tried is at least what was acknowledged, so the next
        # write of the key is a new version.
        self.assertEqual(back.slices[0].tried[3], 9)
        self.assertEqual(back.slices[1].dropped, {4})


class Faults(unittest.TestCase):
    def test_a_seed_gives_the_same_schedule_and_every_kind_of_fault(self):
        def plan(seed):
            rng = random.Random(seed)
            return [soak.plan_fault(rng, 3, 2, soak.FAULTS) for _ in range(200)]

        a = plan("1/0/nemesis")
        self.assertEqual(a, plan("1/0/nemesis"))
        self.assertNotEqual(a, plan("1/1/nemesis"))
        self.assertEqual({k for k, _, _ in a}, set(soak.FAULTS))
        self.assertEqual({n for _, n, _ in a}, {1, 2, 3})
        self.assertTrue(all(2 <= s <= 15 for _, _, s in a))
        # About half hit the leader (node 2) directly, plus a third of the rest.
        on_leader = sum(n == 2 for _, n, _ in a)
        self.assertTrue(100 < on_leader < 165, on_leader)

    def test_without_a_leader_any_node_is_picked(self):
        rng = random.Random(5)
        nodes = {soak.plan_fault(rng, 3, None, ("kill",))[1] for _ in range(50)}
        self.assertEqual(nodes, {1, 2, 3})


FAKE = textwrap.dedent(
    """
    import json, random, sys
    mode, rng, kv, late, n = sys.argv[1], random.Random(7), {}, [], 0
    busy = {"ok": False, "error": "unavailable", "message": "fake"}
    def apply(r):
        if r["op"] == "put":
            kv[r["key"]] = r["value"]
        else:
            kv.pop(r["key"], None)
    for line in sys.stdin:
        r, n = json.loads(line), n + 1
        op = r["op"]
        for item in [x for x in late if x[0] <= n]:
            late.remove(item)
            apply(item[1])           # a write that lands long after its reply
        if op in ("put", "delete"):
            if mode in ("flaky", "late") and rng.random() < 0.2:
                if mode == "late":
                    late.append((n + 6, r))
                elif rng.random() < 0.5:
                    apply(r)         # unknown outcome: sometimes it did happen
                out = busy
            else:
                lost = (mode == "lossy" and op == "put" and n % 40 == 0) or (
                    mode == "undead" and op == "delete"
                )
                if not lost:
                    apply(r)
                out = {"ok": True}
        elif op == "get":
            if mode == "flaky" and rng.random() < 0.1:
                out = busy
            else:
                out = {"ok": True, "value": kv.get(r["key"])}
        elif op == "scan":
            keys = sorted(k for k in kv if k >= r["start"] and (r["end"] is None or k < r["end"]))
            if mode == "holes" and len(keys) > 2:
                del keys[1]
            out = {"ok": True, "kvs": [[k, kv[k]] for k in keys[: r["limit"]]]}
        print(json.dumps(out), flush=True)
    """
)


class WorkerRun(unittest.TestCase):
    """One worker, the only client of a fake store, for 3,000 operations and
    then the end-of-segment settle and read-back."""

    def run_worker(self, mode, steps=3000):
        with tempfile.TemporaryDirectory() as d:
            fake = Path(d) / "fake.py"
            fake.write_text(FAKE)
            ledger = soak.Ledger(SEED, 1, 30, SIZE)
            stats = soak.Stats()
            w = soak.Worker(
                0,
                ledger,
                f"{sys.executable} -I {fake} {mode}",
                ["127.0.0.1:1"],
                stats,
                threading.Event(),
                threading.Event(),
                False,
                2000,
            )
            try:
                rng = random.Random(3)
                for _ in range(steps):
                    w.step(rng)
                w.settle()
                w.read_back("read back at the end")
            finally:
                if w.d is not None:
                    w.d.close()
            return stats, ledger

    def test_an_honest_store_passes(self):
        stats, ledger = self.run_worker("honest")
        counts, failed = stats.snapshot()
        self.assertEqual(
            failed, {"data": 0, "harness": 0, "heal": 0}, stats.failures[:3]
        )
        self.assertGreater(counts["write"], 800)
        self.assertGreater(counts["scan"], 100)
        self.assertEqual(counts["read back at the end"], 30)
        self.assertGreater(sum(ledger.slices[0].acked), 800)

    def test_unknown_outcomes_are_not_failures(self):
        # A fifth of the writes answer "unavailable", and half of those
        # were applied anyway. Nothing here is the store's fault.
        stats, ledger = self.run_worker("flaky")
        counts, failed = stats.snapshot()
        self.assertEqual(
            failed, {"data": 0, "harness": 0, "heal": 0}, stats.failures[:3]
        )
        self.assertGreater(counts["write unavailable"], 100)
        self.assertEqual(ledger.slices[0].pending, set())
        self.assertEqual(counts["read back at the end"], 30)

    def test_a_lost_acknowledged_write_is_caught(self):
        stats, _ = self.run_worker("lossy")
        self.assertGreater(stats.snapshot()[1]["data"], 0)
        self.assertTrue(
            any("stale" in f["detail"] for f in stats.failures), stats.failures[:3]
        )

    def test_a_delete_that_did_not_happen_is_caught(self):
        stats, _ = self.run_worker("undead")
        self.assertGreater(stats.snapshot()[1]["data"], 0)

    def test_a_write_that_lands_after_a_newer_acknowledged_one_is_caught(self):
        # What a client without session numbers lets happen: the cluster
        # applies an old attempt after the write that replaced it.
        stats, _ = self.run_worker("late")
        self.assertGreater(stats.snapshot()[1]["data"], 0)

    def test_a_scan_that_skips_a_row_is_caught(self):
        stats, _ = self.run_worker("holes")
        details = [f["detail"] for f in stats.failures]
        self.assertTrue(any("scan" in d for d in details), details[:3])

    def test_a_driver_that_dies_is_a_harness_failure_and_its_unknown_keys_are_dropped(
        self,
    ):
        with tempfile.TemporaryDirectory() as d:
            dead = Path(d) / "dead.py"
            dead.write_text("import sys\nsys.stdin.readline()\n")
            ledger = soak.Ledger(SEED, 1, 5, SIZE)
            stats = soak.Stats()
            w = soak.Worker(
                0,
                ledger,
                f"{sys.executable} -I {dead}",
                ["127.0.0.1:1"],
                stats,
                threading.Event(),
                threading.Event(),
                False,
                2000,
            )
            self.assertFalse(w.write(2))
            self.assertEqual(stats.snapshot()[1]["harness"], 1)
            self.assertEqual(ledger.slices[0].dropped, {2})
            self.assertEqual(ledger.slices[0].pending, set())
            # A dropped key is never written or checked again.
            self.assertFalse(w.write(2))
            self.assertTrue(w.read_own(2))
            self.assertEqual(stats.snapshot()[1]["harness"], 1)
            if w.d is not None:
                w.d.close()


class Summary(unittest.TestCase):
    def report(self, d, segment, verdict="pass", failed=None):
        p = Path(d) / f"soak-report-{segment}"
        p.mkdir()
        doc = {
            "segment": segment,
            "load_s": 1800.0,
            "counts": {"write": 10, "scan": 2},
            "failed": failed or {"data": 0, "harness": 0, "heal": 0},
            "failures": [],
            "faults": [{"fault": "kill"}],
            "read_back_after_restart": segment > 0,
            "slowest_whole_after_s": 1.5 + segment,
            "longest_write_gap_s": 3.0,
            "versions_acknowledged": 100 * (segment + 1),
            "dropped_keys": 0,
            "node_rss_peak_kb": {"1": 1000, "2": 2000 + segment},
            "cluster_dir_kb": 500,
            "verdict": verdict,
        }
        (p / "soak.json").write_text(json.dumps(doc))

    def test_segments_add_up(self):
        with tempfile.TemporaryDirectory() as d:
            for s in range(3):
                self.report(d, s)
            got = soak.summarize(d, planned=3)
        self.assertEqual(got["verdict"], "pass")
        self.assertEqual(got["load_hours"], 1.5)
        self.assertEqual(got["counts"], {"write": 30, "scan": 6})
        self.assertEqual(got["faults"], 3)
        self.assertEqual(got["restarts_read_back"], 2)
        self.assertEqual(got["slowest_whole_after_s"], 3.5)
        self.assertEqual(got["versions_acknowledged"], 300)
        self.assertEqual(got["node_rss_peak_kb"], 2002)

    def test_a_missing_or_failed_segment_fails_the_soak(self):
        with tempfile.TemporaryDirectory() as d:
            self.report(d, 0)
            self.report(d, 2)
            got = soak.summarize(d, planned=3)
            self.assertEqual(got["verdict"], "FAIL")
            self.assertEqual(got["segments_missing"], [1])
        with tempfile.TemporaryDirectory() as d:
            self.report(d, 0)
            self.report(d, 1, "FAIL", {"data": 1, "harness": 0, "heal": 0})
            got = soak.summarize(d, planned=2)
            self.assertEqual(got["verdict"], "FAIL")
            self.assertEqual(got["failed"]["data"], 1)
        with tempfile.TemporaryDirectory() as d:
            self.assertEqual(soak.summarize(d, planned=1)["verdict"], "FAIL")


class SoakWorkflow(unittest.TestCase):
    """The chain in .github/workflows/soak.yml is ten jobs written out by
    hand: each must start from the one before it."""

    def test_each_segment_follows_the_previous_one(self):
        text = (Path(__file__).resolve().parent.parent / ".github/workflows/soak.yml").read_text()
        jobs = re.findall(
            r"^  seg(\d+):\n    needs: (.+)\n    uses: \./\.github/workflows/soak-segment\.yml\n"
            r"    with:\n      segment: (\d+)\n      previous: (-?\d+)\n"
            r"      minutes: \$\{\{ fromJSON\(needs\.plan\.outputs\.minutes\) \}\}\n"
            r"      seed: \$\{\{ fromJSON\(needs\.plan\.outputs\.seed\) \}\}\n",
            text,
            flags=re.M,
        )
        self.assertEqual(len(jobs), 10)
        for n, (name, needs, segment, previous) in enumerate(jobs):
            self.assertEqual((int(name), int(segment), int(previous)), (n, n, n - 1))
            self.assertEqual(needs, "plan" if n == 0 else f"[plan, seg{n - 1}]")
        every = ", ".join(f"seg{n}" for n in range(10))
        self.assertIn(f"needs: [plan, {every}]", text)
        self.assertIn("--planned 10", text)
        self.assertIn("minutes=$(( hours * 60 / 10 ))", text)


if __name__ == "__main__":
    unittest.main()
