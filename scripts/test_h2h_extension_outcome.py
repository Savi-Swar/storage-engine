"""The 1000 B fills and the three-job YCSB runs against RocksDB, as committed:
scored.json is what each frozen score.py makes of the committed runner files,
and each outcome.md carries that scorer's tables and its headline figures."""

import json
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
FILLS = ROOT / "results/fillbench/2026-12-30-rocksdb-h2h-1000b"
YCSB = ROOT / "results/2026-12-30-ycsb-h2h-3job"
sys.path.insert(0, str(ROOT / "scripts"))
from check_readme_numbers import down, span, up


def flat(text):
    return " ".join(text.split())


def scored(d):
    return json.loads((d / "scored.json").read_text())


class Tables(unittest.TestCase):
    def check(self, d):
        """Run the scorer; its table lines must all be in outcome.md, and
        scored.json must come out as committed."""
        before = (d / "scored.json").read_bytes()
        with tempfile.TemporaryDirectory() as tmp:
            try:
                out = subprocess.run(
                    [sys.executable, "-B", str(d / "score.py")],
                    capture_output=True,
                    check=False,
                    text=True,
                    cwd=ROOT,
                    env={"PATH": "/usr/bin:/bin:/usr/local/bin", "TMPDIR": tmp},
                )
                after = (d / "scored.json").read_bytes()
            finally:
                (d / "scored.json").write_bytes(before)
        self.assertEqual(out.returncode, 0, out.stderr[-2000:])
        self.assertEqual(after, before)
        return out.stdout

    def test_fills(self):
        out = self.check(FILLS)
        page = (FILLS / "outcome.md").read_text().splitlines()
        rows = [x for x in out.splitlines() if x.startswith("| ") and "| held" in x]
        self.assertGreaterEqual(len(rows), 24)
        for r in rows:
            self.assertIn(r, page)

    def test_ycsb(self):
        out = self.check(YCSB)
        page = (YCSB / "outcome.md").read_text().splitlines()
        rows = [x for x in out.splitlines() if x[:5] in {f"| {w} |" for w in "ABCDEF"}]
        self.assertGreaterEqual(len(rows), 6)
        for r in rows:
            self.assertIn(r, page)


class Words(unittest.TestCase):
    def test_predictions_point_at_the_outcome(self):
        for d in (FILLS, YCSB):
            tail = (d / "prediction.md").read_text().rpartition("\n## Outcome\n")[2]
            self.assertEqual(tail, "\nIn [outcome.md](outcome.md).\n")

    def test_fill_headline(self):
        page = flat((FILLS / "outcome.md").read_text())
        jobs = scored(FILLS)["jobs"].values()

        def r(cpu, cell):
            v = [
                x
                for j in jobs
                if cpu in j["cpu"]
                for x in j["cells"][cell]["l_over_o"]["rate"].values()
            ]
            return span(min(v), max(v), down)

        self.assertIn(f"order at {r('6975P-C', 'R2')} RocksDB's rate", page)
        self.assertIn(f"at {r('8573C', 'R2')} on the Xeon Platinum", page)
        self.assertIn(f"{r('EPYC', 'R2')} in random order", page)
        self.assertIn(f"{r('EPYC', 'S2')} in key order", page)
        for j in jobs:
            want = (
                "no difference beyond the noise"
                if "xeon" in j["cpu"].lower()
                else "this engine faster"
            )
            self.assertEqual({j["cells"][c]["verdict"] for c in ("S2", "R2")}, {want})
        status = [p["status"] for p in scored(FILLS)["predictions"].values()]
        self.assertEqual((status.count("held"), status.count("not measured")), (9, 2))

    def test_ycsb_headline(self):
        page = flat((YCSB / "outcome.md").read_text())
        s = scored(YCSB)
        w4 = [(v, v["cells"][v["workload"] + "4"]) for v in s["jobs"].values()]
        n = [c["verdicts"]["rate"] for _, c in w4]
        self.assertEqual(
            (n.count("this engine faster"), n.count("RocksDB faster"), len(n)),
            (7, 2, 18),
        )
        self.assertIn("faster beyond the noise in 7 of the 18 jobs", page)
        slower = {
            (v["workload"], v["cpu"])
            for v, c in w4
            if c["verdicts"]["rate"] == "RocksDB faster"
        }
        cpu = "Intel(R) Xeon(R) 6975P-C"
        self.assertEqual(slower, {("B", cpu), ("C", cpu)})
        rates = [x for _, c in w4 for x in c["ratios"]["rate"].values()]
        self.assertIn(f"ratio of the run is {down(min(rates), '.2f')}x", page)
        self.assertIn(f"The highest is {down(max(rates), '.2f')}x", page)
        missed = [k for k, p in s["predictions"].items() if p["status"] == "missed"]
        self.assertEqual(missed, ["Z3"])
        for w, model, job in (
            ("C", "6975P-C", "up to {} RocksDB's on C"),
            ("C", "8573C", "up to {} on C"),
        ):
            p = max(
                x
                for v in s["jobs"].values()
                if v["workload"] == w and model in v["cpu"]
                for x in v["cells"][w + "8"]["ratios"]["read_p99"].values()
            )
            self.assertIn(job.format(up(p, ".2f") + "x"), page)


if __name__ == "__main__":
    unittest.main()
