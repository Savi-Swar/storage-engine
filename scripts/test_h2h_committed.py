"""The Dec 16 head-to-head against RocksDB, read from its committed rows:
each job's summary and scored.json must regenerate exactly, and the
outcome's and README's words must match the verdicts."""

import importlib.util
import json
import sys
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
RUN = ROOT / "results/fillbench/2026-12-16-rocksdb-h2h"
sys.path.insert(0, str(ROOT / "scripts"))
import h2h_table as h

spec = importlib.util.spec_from_file_location("h2h_score", RUN / "score.py")
score = importlib.util.module_from_spec(spec)
spec.loader.exec_module(score)

FILLS = ("S1", "R1", "S2", "R2")


class Committed(unittest.TestCase):
    def setUp(self):
        self.scored = json.loads((RUN / "scored.json").read_text())

    def test_each_summary_regenerates_from_its_rows(self):
        for job in score.JOBS:
            d = RUN / "runner" / job
            with self.subTest(job=job):
                got = json.loads(json.dumps(h.summarise(h.load(d))))
                self.assertEqual(got, json.loads((d / "summary.json").read_text()))

    def test_scored_json_regenerates(self):
        got = json.loads(json.dumps(score.score(), sort_keys=True))
        self.assertEqual(got, self.scored)

    def test_every_job_and_run_succeeded_at_the_prediction_commit(self):
        for job, j in self.scored["jobs"].items():
            with self.subTest(job=job):
                self.assertEqual(j["job_rc"], 0)
                self.assertEqual(j["failed_runs"], [])
                self.assertEqual(j["cpu"], score.JOBS[job])
                for p in (RUN / "runner" / job / "rows").glob("*.json"):
                    row = json.loads(p.read_text())
                    self.assertEqual(
                        row["commit"], "e302fc43923b2695a2ecbd8a0b4c43dcd849b55d"
                    )

    def test_the_fill_verdicts_the_text_states(self):
        v = [
            (j["cpu"], c, cell["verdict"])
            for j in self.scored["jobs"].values()
            for c, cell in j["cells"].items()
            if c in FILLS
        ]
        faster = [x for x in v if x[2] == "this engine faster"]
        self.assertEqual((len(faster), len(v)), (10, 12))
        rest = sorted(x for x in v if x not in faster)
        self.assertEqual(
            rest,
            [
                ("Intel(R) Xeon(R) 6975P-C", "R2", "no difference beyond the noise"),
                ("Intel(R) Xeon(R) 6975P-C", "S2", "no difference beyond the noise"),
            ],
        )
        self.assertFalse([x for x in v if x[2] == "RocksDB faster"])
        out = (RUN / "outcome.md").read_text()
        self.assertIn("10 of the 12 fill results", " ".join(out.split()))

    def test_ycsb_verdicts_the_text_states(self):
        v = {
            (j["cpu"], c): cell["verdict"]
            for j in self.scored["jobs"].values()
            for c, cell in j["cells"].items()
            if c in ("A", "B")
        }
        not_faster = sorted(k for k, x in v.items() if x != "this engine faster")
        self.assertEqual(not_faster, [("Intel(R) Xeon(R) 6975P-C", "B")])


if __name__ == "__main__":
    unittest.main()


HW = ROOT / "results/fillbench/2026-12-16-rocksdb-h2h-hwcrc"
_hw_spec = importlib.util.spec_from_file_location("h2h_hw_score", HW / "score.py")
hw = importlib.util.module_from_spec(_hw_spec)
_hw_spec.loader.exec_module(hw)


class CommittedHardwareCrc(unittest.TestCase):
    """The rerun with RocksDB's hardware CRC32C, which the README uses."""

    def setUp(self):
        self.scored = json.loads((HW / "scored.json").read_text())

    def test_each_summary_regenerates_from_its_rows(self):
        for job in hw.JOBS:
            d = HW / "runner" / job
            with self.subTest(job=job):
                got = json.loads(json.dumps(h.summarise(h.load(d))))
                self.assertEqual(got, json.loads((d / "summary.json").read_text()))

    def test_scored_json_regenerates(self):
        got = json.loads(json.dumps(hw.score(), sort_keys=True))
        self.assertEqual(got, self.scored)

    def test_every_job_ran_the_hardware_crc_build_at_the_prediction_commit(self):
        for job, j in self.scored["jobs"].items():
            with self.subTest(job=job):
                self.assertEqual(j["job_rc"], 0)
                self.assertEqual(j["failed_runs"], [])
                self.assertEqual(j["cpu"], hw.JOBS[job])
                self.assertEqual(j["build"], "hwcrc " + hw.HWCRC)
                self.assertEqual(j["rocksdb_crc32c"], "Supported on x86")
                for p in (HW / "runner" / job / "rows").glob("*.json"):
                    row = json.loads(p.read_text())
                    self.assertEqual(
                        row["commit"], "b98cb11cce3c9d8f9d8ac8312ea6ad129f901ea1"
                    )

    def test_the_probe_shows_the_first_runs_build_had_software_crc(self):
        p = self.scored["probe"]
        self.assertEqual(p["build"], "default")
        self.assertEqual(p["rocksdb_crc32c"], "Not supported on x86")
        self.assertEqual(p["job_rc"], 0)

    def test_rocksdbs_options_are_the_same_on_every_runner(self):
        q6 = self.scored["predictions"]["Q6"]
        self.assertTrue(q6["log_options"])
        self.assertTrue(q6["options_file"])
        lines = hw.log_options(hw.PROBE)
        for want in (
            "Options.compression: NoCompression",
            "Options.manual_wal_flush: 0",
            "Options.use_fsync: 0",
            "checksum: 4",
            "block_size: 4096",
        ):
            self.assertIn(want, lines)

    def test_the_verdicts_the_text_states(self):
        v = {
            (j["cpu"], c): cell["verdict"]
            for j in self.scored["jobs"].values()
            for c, cell in j["cells"].items()
        }
        faster = "this engine faster"
        none = "no difference beyond the noise"
        # 100 B: faster on every job.
        self.assertEqual({x for (_, c), x in v.items() if c in ("S1", "R1")}, {faster})
        # 1000 B: no difference on two Xeons, faster on the 8370C.
        k = {cpu: (v[(cpu, "S2")], v[(cpu, "R2")]) for cpu, c in v if c == "S2"}
        self.assertEqual(
            k,
            {
                "Intel(R) Xeon(R) 6975P-C": (none, none),
                "INTEL(R) XEON(R) PLATINUM 8573C": (none, none),
                "Intel(R) Xeon(R) Platinum 8370C CPU @ 2.80GHz": (faster, faster),
            },
        )
        self.assertNotIn("RocksDB faster", v.values())


class VerdictRule(unittest.TestCase):
    """prediction.md's rule: a side wins only if both orders are beyond the floor."""

    def test_both_orders_must_be_beyond_the_floor(self):
        v = score.verdict
        self.assertEqual(v({"o_first": 1.2, "l_first": 1.3}, 0.1), "this engine faster")
        self.assertEqual(v({"o_first": 0.8, "l_first": 0.85}, 0.1), "RocksDB faster")
        for one_order in (
            {"o_first": 0.5, "l_first": 1.0},
            {"o_first": 1.0, "l_first": 0.5},
        ):
            self.assertEqual(v(one_order, 0.1), "no difference beyond the noise")
        for one_order in (
            {"o_first": 1.5, "l_first": 1.0},
            {"o_first": 1.0, "l_first": 1.5},
        ):
            self.assertEqual(v(one_order, 0.1), "no difference beyond the noise")
        self.assertEqual(
            v({"o_first": 1.1, "l_first": 1.2}, 0.1), "no difference beyond the noise"
        )


class ReadmeCitesTheRerun(unittest.TestCase):
    """README's write-throughput row links the rerun, never the superseded run."""

    def test_the_row_links_the_hwcrc_folder_only(self):
        row = next(
            line
            for line in (ROOT / "README.md").read_text().splitlines()
            if line.startswith("| Write throughput against RocksDB")
        )
        self.assertIn("](results/fillbench/2026-12-16-rocksdb-h2h-hwcrc/", row)
        self.assertNotIn("](results/fillbench/2026-12-16-rocksdb-h2h/", row)
