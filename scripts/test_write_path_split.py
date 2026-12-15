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


if __name__ == "__main__":
    unittest.main()
