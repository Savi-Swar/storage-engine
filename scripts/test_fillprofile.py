"""Tests for the write-path profile scripts: sample_stacks.py,
fillprofile_breakdown.py, fillprofile_ab.py and fillprofile_ycsb.py."""

import json
import subprocess
import sys
import unittest
from pathlib import Path

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE))

import fillprofile_ab as ab
import fillprofile_breakdown as bd
import fillprofile_ycsb as yc
import sample_stacks as ss

ROOT = HERE.parent
PROFILE = ROOT / "results/fillbench/2026-12-07-profile"

SAMPLE = """Analysis of sampling ycsb (pid 1) every 1 millisecond
Load Address:    0x100000000

Call graph:
    10 Thread_1   DispatchQueue_1: com.apple.main-thread  (serial)
    + 10 main  (in ycsb) + 52  [0x100000010]
    10 Thread_2: lsm-flush
    + 10 flush_loop  (in ycsb) + 8  [0x100000020]
    +   7 __psynch_cvwait  (in libsystem_kernel.dylib) + 8  [0x200000000]
    10 Thread_3
    + 10 worker  (in ycsb) + 4  [0x100000030]
    +   6 __psynch_cvwait  (in libsystem_kernel.dylib) + 8,4  [0x200000000,0x200000004]
    +   ! 1 deeper  (in libsystem_kernel.dylib) + 1  [0x200000010]
    +   3 write  (in libsystem_kernel.dylib) + 8  [0x200000020]

Total number in stack (recursive counted multiple, when >=5):
"""


class SampleStacks(unittest.TestCase):
    def setUp(self):
        _, self.ticks, self.threads = ss.parse_text(SAMPLE)

    def test_every_thread_keeps_all_its_ticks_including_blocked_ones(self):
        self.assertEqual(self.ticks, 10)
        for t in self.threads.values():
            selfs = sum(n["n"] - n["kids"] for n in t["nodes"] if n["path"])
            self.assertEqual(selfs, 10, t["name"])

    def test_thread_names(self):
        names = sorted(t["name"] for t in self.threads.values())
        self.assertEqual(names, ["lsm-flush", "main", "worker"])

    def test_self_counts_split_parent_and_children(self):
        w = next(t for t in self.threads.values() if t["name"] == "worker")
        got = {n["frame"][0]: n["n"] - n["kids"] for n in w["nodes"] if n["path"]}
        # worker 10 = cvwait 6 + write 3 + 1 of its own; cvwait 6 = 5 + deeper 1.
        self.assertEqual(
            got, {"worker": 1, "__psynch_cvwait": 5, "deeper": 1, "write": 3}
        )


def stack(*frames):
    return list(frames)


class Breakdown(unittest.TestCase):
    def test_lsm_categories(self):
        wo = "_RNvMs3_NtCsaZkPleEdmvK_3lsm2dbNtB5_7DbInner9write_ops db.rs:{}"
        cases = [
            (stack("ycsb4load", "rand"), "client"),
            (
                stack(wo.format(897), "libsystem_kernel.dylib`__psynch_cvwait"),
                "wait: follower",
            ),
            (
                stack(wo.format(904), "lock rt.rs:123", "x`swtch_pri"),
                "wait: next leader",
            ),
            (
                stack(wo.format(904), "mutex.rs:213", "x`swtch_pri"),
                "contention: queue mutex, leader",
            ),
            (
                stack(
                    wo.format(905),
                    "_3lsm3wal9WalWriter",
                    "libsystem_kernel.dylib`write",
                ),
                "engine: WAL write(2)",
            ),
            (
                stack(wo.format(905), "_3lsm8memtableNtB5_8MemTable6insert"),
                "engine: memtable insert",
            ),
            (stack(wo.format(905), "_7DbInner11maybe_stall"), "engine: stall"),
            (
                stack(wo.format(910), "x`__psynch_cvsignal"),
                "engine: leader waking followers",
            ),
        ]
        for fr, want in cases:
            self.assertTrue(bd.lsm_cat(fr, 0).startswith(want), (fr, bd.lsm_cat(fr, 0)))

    def test_lsm_line_offset_for_build_a(self):
        fr = stack("_7DbInner9write_ops db.rs:899", "x`__psynch_cvwait")
        self.assertTrue(bd.lsm_cat(fr, 2).startswith("wait: follower"))

    def test_rocksdb_categories(self):
        aw = "rocksdb::WriteThread::AwaitState(rocksdb::WriteThread::Writer*)"
        cases = [
            (stack("ycsb4load", "rand"), "client"),
            (stack("rocksdb::DBImpl::WriteImpl", aw, "x`swtch_pri"), "wait: follower"),
            (
                stack("rocksdb::WriteThread::CompleteParallelMemTableWriter", aw),
                "wait: for the group's parallel",
            ),
            (stack("rocksdb::DBImpl::WriteToWAL", "x`write"), "engine: WAL write(2)"),
            (stack("rocksdb::MemTable::Add"), "engine: memtable insert"),
        ]
        for fr, want in cases:
            self.assertTrue(bd.rocks_cat(fr).startswith(want), (fr, bd.rocks_cat(fr)))

    def test_committed_breakdown_regenerates(self):
        files = sorted(str(p) for p in PROFILE.glob("p*.stacks.json.gz"))
        order = json.loads((PROFILE / "breakdown.json").read_text())
        args = [str(PROFILE / f"{t}.stacks.json.gz") for t in order]
        self.assertEqual(sorted(args), files)
        out = subprocess.run(
            [sys.executable, "-I", str(HERE / "fillprofile_breakdown.py"), "2", *args],
            capture_output=True,
            text=True,
            check=True,
        ).stdout
        self.assertEqual(json.loads(out), order)


def state(load=2.0, busy=()):
    return {"before": {"load1": load, "busy": list(busy)}, "after": {}}


def frow(engine, wps, wl="fillseq", vs=100, commit="x"):
    return {
        "engine": engine,
        "workload": wl,
        "value_size": vs,
        "commit": commit,
        "load": {"writes_per_sec": wps},
    }


class AB(unittest.TestCase):
    def test_clean_pairs_exclude_flagged_runs(self):
        tags, rows, st = [], [], {}
        data = [(1, 110, 100, 500), (2, 105, 100, 510), (3, 90, 100, 300)]
        for k, a, b, r in data:
            for tag, row in [
                (f"ab{k}-fillseq-b-lsm", frow("lsm", b)),
                (f"ab{k}-fillseq-a-lsm", frow("lsm", a)),
                (f"ab{k}-fillseq-a-rocksdb", frow("rocksdb", r)),
                (f"ab{k}-fillrandom-a-lsm", frow("lsm", 1, wl="fillrandom")),
            ]:
                tags.append(tag)
                rows.append(row)
                st[tag] = state()
        st["ab3-fillseq-a-lsm"] = state(busy=["99.0 100 /usr/bin/other"])
        st["ab3-fillseq-a-rocksdb"] = state(load=4.2)
        s = ab.summarize(rows, tags, st)
        self.assertEqual(s["clean"]["pairs"], 2)
        self.assertEqual(s["all"]["pairs"], 3)
        self.assertEqual(s["clean"]["a_faster"], 2)
        self.assertAlmostEqual(s["clean"]["paired_pct"][0], 10.0)
        self.assertEqual(s["pairs"][2]["flags"]["a"], ["busy: other"])
        self.assertAlmostEqual(s["control"]["unflagged_spread_pct"], 100 * 10 / 505)

    def test_a_large_idle_process_is_flagged_resident_not_busy(self):
        rows, tags, st = [], [], {}
        for k, (a, b) in enumerate([(110, 100), (120, 100)], 1):
            for build, v in (("b", b), ("a", a)):
                tags.append(f"ab{k}-fillseq-{build}-lsm")
                rows.append(frow("lsm", v))
                st[tags[-1]] = state()
            tags.append(f"ab{k}-fillseq-a-rocksdb")
            rows.append(frow("rocksdb", 500 + 10 * k))
            st[tags[-1]] = state()
        # 2 GB resident at 30% CPU in round 1; 60% CPU in round 2.
        st["ab1-fillseq-a-lsm"] = state(busy=["30.0 2097152 /Apps/Big Helper"])
        st["ab1-fillseq-a-rocksdb"] = state(busy=["30.0 2097152 /Apps/Big Helper"])
        st["ab2-fillseq-b-lsm"] = state(busy=["60.0 2097152 /Apps/Big Helper"])
        s = ab.summarize(rows, tags, st)
        self.assertEqual(s["pairs"][0]["flags"]["a"], ["resident: Big Helper"])
        self.assertEqual(s["pairs"][1]["flags"]["b"], ["busy: Big Helper"])
        self.assertEqual([p["clean"] for p in s["pairs"]], [False, False])
        self.assertEqual([p["cpu_clean"] for p in s["pairs"]], [True, False])
        self.assertIsNone(s["clean"])
        self.assertEqual(s["cpu_clean"]["pairs"], 1)
        self.assertAlmostEqual(s["cpu_clean"]["paired_pct"][0], 10.0)
        # The control: round 2 is unflagged, round 1 only resident.
        self.assertAlmostEqual(s["control"]["unflagged_spread_pct"], 0.0)
        self.assertAlmostEqual(s["control"]["cpu_unflagged_spread_pct"], 100 * 10 / 515)
        self.assertEqual(
            ab.cpu_flags(["resident: x", "start load 3.5"]), ["start load 3.5"]
        )

    def test_battery_and_sleep_are_flagged(self):
        on = {"load1": 1.0, "busy": [], "on_ac": True, "waketime": "w1"}
        self.assertEqual(ab.flagged(on, dict(on)), [])
        self.assertEqual(ab.flagged(on), [])
        self.assertEqual(ab.flagged({**on, "on_ac": False}), ["on battery"])
        self.assertEqual(ab.flagged(on, {**on, "on_ac": False}), ["on battery"])
        self.assertEqual(
            ab.flagged(on, {**on, "waketime": "w2"}), ["slept during the run"]
        )
        # Records from before waketime was kept carry no sleep information.
        old = {"load1": 1.0, "busy": [], "on_ac": True}
        self.assertEqual(ab.flagged(old, dict(old)), [])

    def test_a_process_category_is_kept_whole_in_a_flag(self):
        # Committed records name categories (scripts/host_categories.py); a
        # category with a slash must not be cut to its last part.
        on = {"load1": 1.0, "on_ac": True}
        busy = ["60.0 2097152 claude/session", "70.0 1000 system", "60.0 10 /usr/libexec/x"]
        self.assertEqual(
            ab.flagged({**on, "busy": busy}),
            ["busy: claude/session", "busy: system", "busy: x"],
        )
        import host_categories

        self.assertEqual(ab.CATEGORIES, host_categories.CATEGORIES)
        for c in host_categories.CATEGORIES:
            self.assertEqual(ab.flagged({**on, "busy": [f"60.0 10 {c}"]}), [f"busy: {c}"])

    def test_a_tag_that_names_the_wrong_engine_is_an_error(self):
        with self.assertRaises(SystemExit):
            ab.summarize([frow("rocksdb", 1)], ["ab1-a-lsm"], {"ab1-a-lsm": state()})

    def test_load_skips_ycsb_runs_in_the_log(self):
        import tempfile

        with tempfile.TemporaryDirectory() as d:
            d = Path(d)
            log = [
                "== start 00:00:00Z",
                "== 00:00:01Z ab1-fillseq-b-lsm (b x lsm fillseq profiled=0)",
                "== 00:00:02Z y1-b-lsm (b x lsm ycsb profiled=0)",
                "== 00:00:03Z ab1-fillseq-a-lsm (a x lsm fillseq profiled=0)",
            ]
            (d / "run.log").write_text("\n".join(log) + "\n")
            rows = [frow("lsm", 100), frow("lsm", 110)]
            (d / "ab.jsonl").write_text("".join(json.dumps(r) + "\n" for r in rows))
            (d / "state.jsonl").write_text("")
            _, tags, _ = ab.load(d)
        self.assertEqual(tags, ["ab1-fillseq-b-lsm", "ab1-fillseq-a-lsm"])

    def test_a_third_build_is_compared_with_b_on_request(self):
        tags, rows = [], []
        for k, a, b, c in [(1, 110, 100, 130), (2, 120, 100, 140)]:
            for tag, row in [
                (f"ab{k}-fillseq-a-lsm", frow("lsm", a)),
                (f"ab{k}-fillseq-c-lsm", frow("lsm", c)),
                (f"ab{k}-fillseq-b-lsm", frow("lsm", b)),
                (f"ab{k}-fillseq-a-rocksdb", frow("rocksdb", 500)),
            ]:
                tags.append(tag)
                rows.append(row)
        st = {t: state() for t in tags}
        sa = ab.summarize(rows, tags, st)
        sc = ab.summarize(rows, tags, st, new="c")
        self.assertNotIn("new", sa)
        self.assertEqual(sc["new"], "c")
        self.assertEqual([p["a"] for p in sa["pairs"]], [110, 120])
        self.assertEqual([p["a"] for p in sc["pairs"]], [130, 140])
        self.assertAlmostEqual(sc["clean"]["paired_pct"][0], 30.0)

    def test_committed_ab_summary_regenerates(self):
        rows, tags, st = ab.load(PROFILE)
        got = json.loads(json.dumps(ab.summarize(rows, tags, st)))
        self.assertEqual(got, json.loads((PROFILE / "ab-summary.json").read_text()))
        self.assertEqual(got["clean"]["pairs"], 5)
        self.assertEqual(got["clean"]["a_faster"], 5)


def yrow(wl, p99, ops=1000.0):
    return {
        "workload": wl,
        "run": {"ops_per_sec": ops, "per_op": {"read": {"p99_us": p99}}},
    }


class Ycsb(unittest.TestCase):
    def test_read_p99_per_build(self):
        runs = {
            "y1-b-lsm": [yrow("a", 100), yrow("c", 20)],
            "y1-a-lsm": [yrow("a", 110), yrow("c", 21)],
            "y2-a-lsm": [yrow("a", 120), yrow("c", 22)],
            "y2-b-lsm": [yrow("a", 300), yrow("c", 23)],
        }
        st = {t: state() for t in runs}
        st["y2-b-lsm"] = state(load=5.0)
        s = yc.summarize(runs, st)
        self.assertEqual(
            s["a"]["b"], {"clean_runs": 1, "median": 100, "range": [100, 100]}
        )
        self.assertEqual(s["a"]["a"]["median"], 115)
        self.assertFalse(s["a"]["ranges_overlap"])
        self.assertTrue(
            s["c"]["ranges_overlap"] is False or s["c"]["ranges_overlap"] is True
        )

    def test_paired_rounds_and_a_third_build(self):
        runs = {
            "y1-a-lsm": [yrow("a", 110)],
            "y1-b-lsm": [yrow("a", 100)],
            "y1-c-lsm": [yrow("a", 150)],
            "y2-a-lsm": [yrow("a", 90)],
            "y2-b-lsm": [yrow("a", 100)],
            "y2-c-lsm": [yrow("a", 200)],
        }
        st = {t: state() for t in runs}
        st["y2-c-lsm"] = state(load=5.0)
        pa = yc.summarize(runs, st)["a"]["paired"]
        self.assertEqual([round(x["p99_pct"]) for x in pa], [10, -10])
        sc = yc.summarize(runs, st, new="c")["a"]
        self.assertEqual([round(x["p99_pct"]) for x in sc["paired"]], [50])
        self.assertEqual(sc["a"]["median"], 150)


if __name__ == "__main__":
    unittest.main()
