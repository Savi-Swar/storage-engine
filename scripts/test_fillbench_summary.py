"""Tests for scripts/fillbench_summary.py."""

import json
import os
import sys
import tempfile
import unittest

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

import fillbench_summary as fs


def row(engine, wps, wa=3.0, sa=1.1, seed=1, wl="fillrandom", vs=100, pwa=3.1):
    return {
        "engine": engine,
        "workload": wl,
        "value_size": vs,
        "records": 8000000,
        "seed": seed,
        "commit": "abc",
        "load": {"writes_per_sec": wps},
        "write_amplification": wa,
        "process_write_amplification": pwa,
        "space_amplification": sa,
    }


def slot(step, quiet=True, bg=False, load=1.0):
    return {"step": step, "quiet_gate_met": quiet, "bg_work": bg, "start_load1": load}


class FillbenchSummary(unittest.TestCase):
    def test_medians_ranges_and_ratio(self):
        rows = [
            row("lsm", w, wa=a, seed=i + 1)
            for i, (w, a) in enumerate([(100, 4.0), (300, 5.0), (200, 6.0)])
        ]
        rows += [
            row("rocksdb", w, wa=2.5, seed=i + 1) for i, w in enumerate([400, 500, 450])
        ]
        s = fs.summarise(rows, [])
        c = s["cells"][0]
        lsm = c["engines"]["lsm"]
        self.assertEqual(lsm["runs"], 3)
        self.assertEqual(lsm["writes_per_sec"]["median"], 200)
        self.assertEqual(
            (lsm["writes_per_sec"]["min"], lsm["writes_per_sec"]["max"]), (100, 300)
        )
        self.assertAlmostEqual(c["lsm_over_rocksdb"]["writes_per_sec"], 200 / 450)
        self.assertAlmostEqual(c["lsm_over_rocksdb"]["write_amplification"], 5.0 / 2.5)
        self.assertEqual(c["throughput"], "rocksdb faster")

    def test_overlapping_ranges_are_within_noise(self):
        rows = [row("lsm", w, seed=i) for i, w in enumerate([100, 200, 300])]
        rows += [row("rocksdb", w, seed=i) for i, w in enumerate([250, 300, 400])]
        self.assertEqual(
            fs.summarise(rows, [])["cells"][0]["throughput"],
            "within noise (ranges overlap)",
        )

    def test_touching_ranges_count_as_overlap(self):
        rows = [row("lsm", w, seed=i) for i, w in enumerate([100, 200, 300])]
        rows += [row("rocksdb", w, seed=i) for i, w in enumerate([300, 350, 400])]
        self.assertEqual(
            fs.summarise(rows, [])["cells"][0]["throughput"],
            "within noise (ranges overlap)",
        )

    def test_lsm_faster_when_its_minimum_beats_rocksdbs_maximum(self):
        rows = [row("lsm", w, seed=i) for i, w in enumerate([500, 510, 520])]
        rows += [row("rocksdb", w, seed=i) for i, w in enumerate([400, 410, 420])]
        self.assertEqual(fs.summarise(rows, [])["cells"][0]["throughput"], "lsm faster")

    def test_no_verdict_from_too_few_or_unequal_runs(self):
        one_each = [row("lsm", 500), row("rocksdb", 400)]
        c = fs.summarise(one_each, [])["cells"][0]
        self.assertTrue(
            c["throughput"].startswith("not called: 1 lsm and 1 rocksdb runs"),
            c["throughput"],
        )
        self.assertAlmostEqual(c["lsm_over_rocksdb"]["writes_per_sec"], 500 / 400)
        unequal = [row("lsm", w, seed=i) for i, w in enumerate([500, 510, 520])]
        unequal += [
            row("rocksdb", w, seed=i) for i, w in enumerate([400, 410, 420, 430])
        ]
        c = fs.summarise(unequal, [])["cells"][0]
        self.assertTrue(
            c["throughput"].startswith("not called: 3 lsm and 4 rocksdb runs"),
            c["throughput"],
        )

    def test_cells_split_by_workload_and_value_size(self):
        rows = [row("lsm", 1, wl="fillseq"), row("lsm", 2, vs=1000), row("lsm", 3)]
        cells = fs.summarise(rows, [])["cells"]
        self.assertEqual(
            [(c["workload"], c["value_size"]) for c in cells],
            [("fillrandom", 100), ("fillrandom", 1000), ("fillseq", 100)],
        )
        self.assertEqual(cells[0]["engines"]["lsm"]["runs"], 1)

    def test_noisy_and_unrecorded_runs_are_flagged_not_dropped(self):
        rows = [
            row("lsm", 1, seed=1),
            row("lsm", 2, seed=2),
            row("lsm", 3, seed=3),
            row("lsm", 4, seed=4),
        ]
        slots = [
            slot("fillrandom-100-lsm-r1"),
            slot("fillrandom-100-lsm-r2", quiet=False, load=3.4),
            slot("fillrandom-100-lsm-r3", bg=True),
        ]
        s = fs.summarise(rows, slots)
        self.assertEqual(s["cells"][0]["engines"]["lsm"]["runs"], 4)
        why = {f["step"]: f["why"] for f in s["flagged_runs"]}
        self.assertEqual(
            set(why),
            {"fillrandom-100-lsm-r2", "fillrandom-100-lsm-r3", "fillrandom-100-lsm-r4"},
        )
        self.assertIn("start load 3.4", why["fillrandom-100-lsm-r2"])
        self.assertEqual(why["fillrandom-100-lsm-r3"], "bg_work")
        self.assertEqual(why["fillrandom-100-lsm-r4"], "no slot record")

    def test_a_step_run_with_the_gate_not_met_is_flagged_and_kept(self):
        rows = [row("lsm", 1, seed=1), row("lsm", 2, seed=2)]
        held = slot("fillrandom-100-lsm-r2")
        held["gate_met"] = False
        held["gate_busy"] = "free 60%, compressor 4400 MB; busy: none"
        s = fs.summarise(rows, [slot("fillrandom-100-lsm-r1"), held])
        self.assertEqual(s["cells"][0]["engines"]["lsm"]["runs"], 2)
        why = [f["why"] for f in s["flagged_runs"] if f["step"] == "fillrandom-100-lsm-r2"]
        self.assertEqual(len(why), 1)
        self.assertIn("compressor 4400 MB", why[0])

    def test_duplicates_orphans_failures_swap_and_commit_mix_are_flagged(self):
        a = row("lsm", 1, seed=1)
        b = dict(row("lsm", 2, seed=1), commit="def")
        c = row("lsm", 3, seed=2)
        slots = [
            slot("fillrandom-100-lsm-r1"),
            dict(
                slot("fillrandom-100-lsm-r2"),
                exit_code=3,
                swap_growth_ok=False,
                swap_growth_mb=2048,
            ),
            dict(slot("fillseq-1000-rocksdb-r1"), exit_code=101),
        ]
        s = fs.summarise([a, b, c], slots)
        why = [(f["step"], f["why"]) for f in s["flagged_runs"]]
        self.assertIn(
            ("fillrandom-100-lsm-r1", "duplicate: 2 runs with this name"), why
        )
        self.assertIn(
            ("fillseq-1000-rocksdb-r1", "slot record with no run (exit code 101)"), why
        )
        self.assertIn(("fillrandom-100-lsm-r2", "exit code 3"), why)
        self.assertIn(("fillrandom-100-lsm-r2", "swap grew 2048 MB"), why)
        self.assertEqual(s["flags"], ["runs from 2 commits: abc, def"])

    def test_runs_whose_power_or_thermal_state_changed_stay_out_of_the_medians(self):
        rows = [row("lsm", w, seed=i) for i, w in ((1, 100), (2, 110), (3, 999))] + [
            row("rocksdb", w, seed=i) for i, w in ((1, 200), (2, 210), (3, 220))
        ]
        slots = [slot(f"fillrandom-100-{e}-r{i}") for e in ("lsm", "rocksdb") for i in (1, 2, 3)]
        slots[2]["therm_changed"] = True  # lsm r3, the 999 outlier
        slots[5]["ac_lost"] = True  # rocksdb r3
        out = fs.summarise(rows, slots)
        c = out["cells"][0]
        lsm, rocks = c["engines"]["lsm"], c["engines"]["rocksdb"]
        self.assertEqual((lsm["runs"], lsm["excluded"]), (2, 1))
        self.assertEqual(lsm["writes_per_sec"]["values"], [100, 110])
        self.assertEqual(rocks["writes_per_sec"]["values"], [200, 210])
        self.assertIn("not called: 2 lsm and 2 rocksdb runs", c["throughput"])
        whys = {(f["step"], f["why"]) for f in out["flagged_runs"]}
        self.assertIn(("fillrandom-100-lsm-r3", "thermal or performance state changed during the step (left out of the medians)"), whys)
        self.assertIn(("fillrandom-100-rocksdb-r3", "AC power lost during the step (left out of the medians)"), whys)

    def test_an_engine_with_only_unsteady_runs_has_no_numbers(self):
        rows = [row("lsm", 100), row("rocksdb", 200)]
        slots = [slot("fillrandom-100-lsm-r1"), slot("fillrandom-100-rocksdb-r1")]
        slots[0]["therm_changed"] = True
        c = fs.summarise(rows, slots)["cells"][0]
        self.assertEqual(c["engines"]["lsm"], {"runs": 0, "excluded": 1})
        self.assertNotIn("lsm_over_rocksdb", c)

    def test_a_missing_os_counter_leaves_that_metric_out(self):
        rows = [row("lsm", 1, pwa=None), row("rocksdb", 1)]
        c = fs.summarise(rows, [])["cells"][0]
        self.assertNotIn("process_write_amplification", c["engines"]["lsm"])
        self.assertNotIn("process_write_amplification", c["lsm_over_rocksdb"])

    def test_main_writes_summary_json(self):
        with tempfile.TemporaryDirectory() as d:
            os.mkdir(os.path.join(d, "slot"))
            with open(os.path.join(d, "fill.jsonl"), "w") as f:
                f.writelines(
                    json.dumps(r) + "\n" for r in [row("lsm", 100), row("rocksdb", 200)]
                )
            with open(os.path.join(d, "slot", "a.json"), "w") as f:
                json.dump(slot("fillrandom-100-lsm-r1"), f)
            with open(os.devnull, "w") as null:
                old, sys.stdout = sys.stdout, null
                try:
                    rc = fs.main([d])
                finally:
                    sys.stdout = old
            self.assertEqual(rc, 0)
            with open(os.path.join(d, "summary.json")) as f:
                s = json.load(f)
            self.assertEqual(s["runs"], 2)
            self.assertEqual(s["commits"], ["abc"])
            self.assertEqual(
                [f["step"] for f in s["flagged_runs"]], ["fillrandom-100-rocksdb-r1"]
            )


class CommittedSlots(unittest.TestCase):
    """Every committed slot's summary.json is what its raw runs give, so a
    README number checked against summary.json is a number from fill.jsonl."""

    def test_each_committed_summary_regenerates_from_its_runs(self):
        root = os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "results", "fillbench")
        slots = sorted(d for d in os.listdir(root) if os.path.isfile(os.path.join(root, d, "summary.json")))
        self.assertTrue(slots)
        for d in slots:
            with self.subTest(slot=d):
                rows, sidecars = fs.read(os.path.join(root, d))
                want = json.loads(json.dumps(fs.summarise(rows, sidecars), sort_keys=True))
                with open(os.path.join(root, d, "summary.json")) as f:
                    self.assertEqual(json.load(f), want)


if __name__ == "__main__":
    unittest.main()
