"""The L0 probe's README, recomputed from its raw lines and the saved logs."""

import re
import unittest
from collections import Counter
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
DIR = ROOT / "results" / "l0-probe" / "2026-12-23"
TEST = "no_compaction_leaves_rocksdb_with_its_flushes_in_l0"


def lines(path):
    return [
        dict(re.findall(r"(\w+)=(\S+)", line)) for line in path.read_text().splitlines()
    ]


def readme():
    text = " ".join((DIR / "README.md").read_text().split())
    # Table cells compared without a formatter's padding.
    return re.sub(r" *\| *", " | ", text)


class L0Probe(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.probe = lines(DIR / "probe-lines.txt")
        cls.v150 = lines(DIR / "verify-150k" / "probe-lines.txt")
        cls.readme = readme()

    def says(self, phrase):
        self.assertIn(" ".join(phrase.split()), self.readme)

    def row(self, rs, records):
        off = Counter(int(r["off_l0"]) for r in rs)
        mode, n_mode = off.most_common(1)[0]
        files = f"{min(off)} to {max(off)}"
        if records == "40,000":
            files += f" ({mode} in {n_mode})"
        same = sum(r["off_l0"] == r["off_flush_jobs"] for r in rs)
        stops = sum(r["memtable_stops"] != "0" for r in rs)
        deeper = "0 in all" if all(r["off_deeper"] == "0" for r in rs) else "not 0"
        on_ok = sum(int(r["on_l0"]) < 4 and int(r["on_deeper"]) >= 1 for r in rs)
        return f"| {records} | {len(rs)} | {files} | {same} | {stops} | {deeper} | {on_ok} |"

    def test_each_table_row_whole(self):
        p40 = [r for r in self.probe if r["records"] == "40000"]
        p100 = [r for r in self.probe if r["records"] == "100000"]
        self.assertEqual(
            (len(self.probe), len(p40), len(p100), len(self.v150)), (300, 150, 150, 150)
        )
        self.assertEqual({r["records"] for r in self.v150}, {"150000"})
        for rs, records in ((p40, "40,000"), (p100, "100,000"), (self.v150, "150,000")):
            self.assertIn(self.row(rs, records), self.readme, records)
        self.assertEqual({r["rc"] for r in p40}, {"0"})
        self.assertEqual({r["rc"] for r in p100}, {"101"})
        self.assertEqual({r["rc"] for r in self.v150}, {"0"})

    def test_stops_are_the_fewest_files(self):
        rs = [r for r in self.probe if r["records"] == "40000"]
        stopped = [int(r["off_l0"]) for r in rs if r["memtable_stops"] != "0"]
        fewest = min(int(r["off_l0"]) for r in rs)
        self.assertEqual(stopped, [fewest] * len(stopped))
        self.assertEqual(sum(int(r["off_l0"]) == fewest for r in rs), len(stopped))
        self.says(
            f"The {len(stopped)} runs with stops at 40,000 are the {len(stopped)} with {fewest} files"
        )
        no_stop = [int(r["off_l0"]) for r in rs if r["memtable_stops"] == "0"]
        six_seven = sum(n in (6, 7) for n in no_stop)
        self.says(
            f"the same fill made 6 or 7 flushes in {six_seven} of the probe's 150 runs"
        )

    def test_margin(self):
        # Each file holds at least one memtable and at most 3: the bound is
        # ceil(fewest files / 3), over every run of the size.
        for rs, records, bound in (
            ([r for r in self.probe if r["records"] == "40000"], "40,000", 2),
            ([r for r in self.probe if r["records"] == "100000"], "100,000", 5),
            (self.v150, "150,000", 8),
        ):
            self.assertEqual(-(-min(int(r["off_l0"]) for r in rs) // 3), bound, records)
        lo, hi = (
            min(int(r["off_l0"]) for r in self.v150),
            max(int(r["off_l0"]) for r in self.v150),
        )
        self.says(
            f"so the {lo} or {hi} files at 150,000 records mean at least {lo} memtables"
        )
        self.says("So even if every job took 3, L0 would hold at least 8 files.")
        self.says(
            "By the same count the bound is 5 at 100,000 records, one above the trigger, and 2 at 40,000."
        )

    def test_saved_runs(self):
        # Every saved file under results/ with the test's line, read from the
        # tree (the pre-push gate runs on a `git archive` copy, no .git).
        pat = re.compile(rf"{TEST} \.\.\. (ok|FAILED)")
        runs = sorted(
            str(f.relative_to(ROOT))
            for f in (ROOT / "results").rglob("*")
            if f.is_file()
            and f.name != "offload.log"
            and "l0-probe" not in f.parts
            and f.suffix in (".txt", ".log")
            and pat.search(f.read_text(errors="replace"))
        )
        names = Counter(Path(p).name for p in runs)
        failed = [
            p
            for p in runs
            if f"{TEST} ... FAILED" in (ROOT / p).read_text(errors="replace")
        ]
        self.assertEqual(
            failed, ["results/amp-20/2026-12-23-scored/scored/a-4/logs/tests.log"]
        )
        logs = [p for p in runs if Path(p).name == "bench-tests.log"]
        fill = sum(p.startswith("results/fillbench/") for p in logs)
        ycsb = [p for p in logs if p.startswith("results/2026-12-30-ycsb-h2h-")]
        ltm = sum(p.startswith("results/2027-01-01-ltm-tuned-h2h/") for p in logs)
        self.assertEqual(fill + len(ycsb) + ltm, names["bench-tests.log"])
        ycsb = len(ycsb)
        self.says(
            f"The test's line is in {len(runs)} saved runs under `results/` ({names['bench-tests.txt']} `bench-tests.txt`, "
            f"{names['offload-log.txt']} fillbench `offload-log.txt`, {names['tests.log']} amp-20 `tests.log`, "
            f"{fill} fillbench, {ycsb} YCSB and {ltm} larger-than-memory `bench-tests.log`; "
            f"`offload.log` copies of the same lines are not counted): {len(failed)} failure in {len(runs)}."
        )

    def test_the_ycsb_logs(self):
        # Every scored job, and the three-job run's dry run, ran the bench
        # tests first.
        one = ROOT / "results/2026-12-30-ycsb-h2h-main"
        three = ROOT / "results/2026-12-30-ycsb-h2h-3job"
        first = sorted((one / "runner").glob("*/logs/bench-tests.log"))
        jobs = sorted((three / "runner").glob("*/logs/bench-tests.log"))
        dry = sorted((three / "dry-run").rglob("bench-tests.log"))
        self.assertEqual((len(first), len(jobs), len(dry)), (6, 18, 3))
        for f in first + jobs + dry:
            self.assertIn(f"{TEST} ... ok", f.read_text(errors="replace"))
        self.says(
            f"The {len(first + jobs + dry)} YCSB `bench-tests.log` files are the Dec 30 YCSB rerun's "
            f"{len(first)} scored jobs (`results/2026-12-30-ycsb-h2h-main/`) and the three-job run's "
            f"{len(jobs)} scored jobs and {len(dry)} dry-run cells "
            "(`results/2026-12-30-ycsb-h2h-3job/`), added later; all passed."
        )

    def test_the_larger_than_memory_logs(self):
        d = ROOT / "results/2027-01-01-ltm-tuned-h2h"
        dry = sorted((d / "dry-run").rglob("bench-tests.log"))
        jobs = sorted((d / "runner").rglob("bench-tests.log"))
        self.assertEqual(len(dry), 1)
        for f in dry + jobs:
            self.assertIn(f"{TEST} ... ok", f.read_text(errors="replace"))
        self.says(
            f"The larger-than-memory `bench-tests.log` files are from {len(dry)} dry run and "
            f"{len(jobs)} scored jobs of `results/2027-01-01-ltm-tuned-h2h/`, added later; all passed."
        )

    def test_the_failure(self):
        log = (
            ROOT / "results/amp-20/2026-12-23-scored/scored/a-4/logs/tests.log"
        ).read_text()
        # The row is inside the failure's JSON, its newlines escaped.
        l0 = re.search(r"\\n\s+L0\s+(\d+)/0\s+([\d.]+) MB([^\\]*)", log)
        self.assertEqual(l0.group(1), "4")
        self.says(f"left exactly 4 files in L0 ({l0.group(2)} MB)")
        self.assertEqual(
            l0.group(3).split()[12], "4"
        )  # Comp(cnt), after Score..CompMergeCPU
        self.assertIn("memtable-limit-stops: 1,", log)
        self.says("RocksDB's table counted 4 flush jobs and one memtable-limit stop")

    def test_verification_counts(self):
        v100 = (DIR / "verify" / "summary.txt").read_text()
        v150 = (DIR / "verify-150k" / "summary.txt").read_text()
        self.assertIn("REPEAT pass=100 fail=0", v100)
        self.assertIn("REPEAT pass=150 fail=0", v150)
        self.assertIn("M1 (flag ignored): failed 5 of 5", v100)
        self.assertIn("M1 (flag ignored): failed 5 of 5", v150)
        clip = (DIR / "verify" / "clippy-run-summary.txt").read_text()
        for summary in (clip, v100, v150):
            self.assertIn("test result: ok. 26 passed; 0 failed", summary)
        self.assertIn("clippy rc=0", clip)
        self.assertIn("clippy rc=0", v150)
        self.says(
            "rc 0, and the harness tests with RocksDB 26 of 26. Its script then stopped"
        )
        self.says("an Intel Xeon 6975P-C): the harness tests 26 of 26,")
        self.says(
            "EPYC 7763): clippy with the feature rc 0, the harness tests 26 of 26,"
        )
        self.says("made to leave auto compactions on, the test failed 5 of 5, at the")
        self.says("then the RocksDB test alone 100 times, 100 passed")
        self.says(
            "the RocksDB test alone 150 times, 150 passed, and the same mutant failed 5 of 5"
        )


if __name__ == "__main__":
    unittest.main()
