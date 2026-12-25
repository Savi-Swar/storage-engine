"""The Dec 24 500k retry's outcome.md against the scorer's output: the
committed scored.json is what score.py gives on the committed job
folders, and every table row and verdict in outcome.md is that file's."""

import importlib.util
import json
import re
import subprocess
import sys
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
RUN = ROOT / "results/fillbench/2026-12-24-fill-500k-retry"
C = "4dbb4d6ed9ddad1f98cc5f8250a0b6a9d6896856"
B = "a70ddcdd0a77807340b192a0465fbd395a40b035"
spec = importlib.util.spec_from_file_location("fill500k_retry_figures", RUN / "figures.py")
figures_mod = importlib.util.module_from_spec(spec)
spec.loader.exec_module(figures_mod)


def table_rows(text, header_starts):
    """The body rows of the markdown table whose header starts so."""
    lines = text.splitlines()
    start = next(i for i, line in enumerate(lines) if line.startswith(header_starts))
    rows = []
    for line in lines[start + 2 :]:
        if not line.startswith("|"):
            break
        rows.append([c.strip() for c in line.strip("|").split("|")])
    return rows


def n(x):
    return f"{x:,}"


class Outcome(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.text = (RUN / "outcome.md").read_text()
        cls.scored = json.loads((RUN / "scored.json").read_text())
        cls.f = figures_mod.figures()

    def test_scored_json_is_the_scorer_on_the_committed_jobs(self):
        jobs = [str(RUN / "scored" / f"job-{i}") for i in range(1, 7)]
        out = subprocess.run(
            [sys.executable, "-I", str(RUN / "score.py"), "--commit", C, *jobs],
            capture_output=True,
            text=True,
            check=True,
        ).stdout
        self.assertEqual(json.loads(out), self.scored)

    def test_the_jobs_ran_the_pinned_builds(self):
        self.assertEqual(self.scored["c_sha"], C)
        self.assertEqual(self.scored["b_sha"], B)
        for j in self.scored["jobs"]:
            self.assertEqual(j["builds"], ["B", B, "C", C])
            self.assertTrue(j["builds_match"])
            self.assertEqual(j["job_rc"], "0")
            self.assertEqual(j["failed_runs"], [])
        self.assertIn(C, self.text)
        self.assertIn(B, self.text)

    def test_jobs_table(self):
        rows = table_rows(self.text, "| Job | Offload run")
        self.assertEqual(len(rows), 6)
        for row, j in zip(rows, self.f["jobs"]):
            cpu = re.sub(r"\(R\)| \d+-Core Processor", "", j["cpu"]).lower()
            self.assertEqual(row[0], j["job"][-1])
            self.assertEqual(row[1], j["run"])
            self.assertEqual(row[2].lower(), cpu)
            self.assertEqual(row[3], f"{j['floor_pct']}%")
            self.assertEqual(row[4:7], [n(j["b"]), n(j["c"]), n(j["c_lowest"])])
            self.assertEqual(row[7], "yes" if j["at_target"] else "no")
            self.assertEqual(row[7] == "yes", j["c"] >= 500_000)
            self.assertEqual(row[8], j["rc"])

    def test_cells_table(self):
        rows = table_rows(self.text, "| Job | Order")
        self.assertEqual(len(rows), 12)
        for row, c, ok in zip(rows, self.f["cells"], self.f["rules_per_order"]):
            self.assertEqual(row[0], c["job"][-1])
            self.assertEqual(row[1], c["order"])
            want = [c[p] for p in ("P1", "P6", "P2", "P3", "P4", "P5")]
            self.assertEqual([float(x) for x in row[2:8]], want)
            self.assertEqual(row[8:10], ["yes", "yes"])
            self.assertTrue(ok)

    def test_predictions_table(self):
        rows = {r[0]: r for r in table_rows(self.text, "| #   | Range")}
        for p, (inside, cells, held) in self.f["predictions"].items():
            self.assertEqual(rows[p][2], f"{inside} of {cells} cells")
            self.assertEqual(rows[p][3], "yes" if held else "no")
            self.assertEqual(held, inside == cells)
        self.assertEqual(rows["P7"][2], f"{self.f['P7'][0]} jobs")
        self.assertEqual(rows["P7"][3], "yes" if self.f["P7"][1] else "no")
        self.assertEqual(rows["P8"][2], n(self.f["P8"][0]))
        self.assertEqual(rows["P8"][3], "yes" if self.f["P8"][1] else "no")
        held = sum(r[3] == "yes" for r in rows.values())
        self.assertIn(f"{['Zero', 'One', 'Two', 'Three', 'Four', 'Five', 'Six', 'Seven', 'Eight'][held]} of the eight held.", self.text)

    def test_stalls_table(self):
        rows = table_rows(self.text, "| Job | B stalls")
        for row, s in zip(rows, self.f["stalls"]):
            self.assertEqual(row[0], s["job"][-1])
            self.assertEqual(row[1:], [n(s["b_stalls"]), f"{s['b_secs']:.2f} s", n(s["c_stalls"]), f"{s['c_secs']:.2f} s"])

    def test_verdicts(self):
        self.assertFalse(self.scored["row_met"])
        self.assertIn("**Result.** The row is not met. C passes both merge rules in every job.", self.text)
        self.assertTrue(self.scored["merge_rules_1_2"])
        self.assertTrue(all(j["merge_rule_1"] and j["merge_rule_2"] for j in self.scored["jobs"]))
        self.assertEqual(self.scored["jobs_at_target"], 2)
        self.assertIn("Two of the six jobs were at 500,000 or more", self.text)
        self.assertIn(self.scored["secondary"]["wording"], self.text.replace("\n  ", " "))

    def test_ranges_in_the_text(self):
        f = self.f
        flat = " ".join(self.text.split())
        for want in (
            f"C's fillrandom medians were {n(f['c_range'][0])} to {n(f['c_range'][1])} writes/s",
            f"Main's own medians in the same jobs were {n(f['b_range'][0])} to {n(f['b_range'][1])}",
            f"({f['P1_range'][0]} to {f['P1_range'][1]} against floors of {f['floor_range'][0]}% to {f['floor_range'][1]}%)",
            f"fillseq stayed inside it ({f['P6_range'][0]} to {f['P6_range'][1]})",
            f"All {f['runs']} runs exited 0",
            f"write amplification of {f['timed']['b']['wa'][0]} to {f['timed']['b']['wa'][1]} (B) and {f['timed']['c']['wa'][0]} to {f['timed']['c']['wa'][1]} (C)",
            f"C made {f['timed']['c']['group_commits_m'][0]}M to {f['timed']['c']['group_commits_m'][1]}M group commits per run against B's {f['timed']['b']['group_commits_m'][0]}M to {f['timed']['b']['group_commits_m'][1]}M",
            f"({f['timed']['c']['per_group'][0]} to {f['timed']['c']['per_group'][1]} records in the timed runs against {f['timed']['b']['per_group'][0]} to {f['timed']['b']['per_group'][1]})",
            f"held {f['timed']['b']['held_us'][0]} to {f['timed']['b']['held_us'][1]} µs per write on B and {f['timed']['c']['held_us'][0]} to {f['timed']['c']['held_us'][1]} on C",
            f"the memtable was {f['timed']['b']['mem_us'][0]} to {f['timed']['b']['mem_us'][1]} µs on B and {f['timed']['c']['mem_us'][0]:.2f} to {f['timed']['c']['mem_us'][1]} on C",
            f"The WAL write was {f['timed']['b']['wal_us'][0]} to {f['timed']['b']['wal_us'][1]} µs on B and {f['timed']['c']['wal_us'][0]} to {f['timed']['c']['wal_us'][1]} on C",
            f"fell to {f['P4_range'][0]:.2f} to {f['P4_range'][1]:.2f} of main's",
        ):
            self.assertIn(want, flat)
        self.assertEqual(f["runs_rc0"], f["runs"])
        self.assertEqual(f["timed"]["b"]["flushes"], [31])
        self.assertEqual(f["timed"]["c"]["flushes"], [31])
        self.assertEqual(f["timed"]["c"]["verified"], [8_000_000])
        self.assertTrue(f["wal_above_mem_on_c"])

    def test_the_two_lock_misses_are_the_slow_wal_cells(self):
        w = self.f["wal_c_over_b"]
        self.assertEqual(w["job-3 B first"], 1.356)
        self.assertEqual(w["job-4 C first"], 1.174)
        rest = [v for k, v in w.items() if k not in ("job-3 B first", "job-4 C first")]
        self.assertEqual([min(rest), max(rest)], [0.931, 1.14])
        misses = [c["job"] + " " + c["order"] for c in self.f["cells"] if not 0.35 <= c["P2"] <= 0.55]
        self.assertEqual(misses, ["job-3 B first", "job-4 C first"])

    def test_the_gate_ran_at_cs_engine_code_and_passed(self):
        gate = json.loads((RUN / "gate-miri/offload.json").read_text())
        self.assertEqual(gate["rc"], 0)
        self.assertEqual(gate["commit"], "00b3d8edd58981653a9d309d26ab756c54463ad4")
        steps = (RUN / "gate-miri/steps.tsv").read_text().splitlines()[1:]
        self.assertEqual([s.split("\t")[:2] for s in steps], [["toolchain", "0"], ["miri-setup", "0"], ["miri", "0"]])
        self.assertIn("test result: ok. 11 passed; 0 failed", (RUN / "gate-miri/offload.txt").read_text())


if __name__ == "__main__":
    unittest.main()
