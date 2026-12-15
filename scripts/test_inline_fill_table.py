import json
import tempfile
import unittest
from pathlib import Path

import inline_fill_table as ift


def fill_row(wps, mem=3e6, flushes=16, timed=False):
    r = {
        "records": 1000,
        "verified": {"rows": 1000},
        "load": {"secs": 1000 / wps, "writes_per_sec": wps},
        "engine_stats": {"flushes": flushes, "group_commits": 250, "stall_micros": 0},
    }
    if timed:
        r["engine_stats"].update(
            {
                "wp_groups": 250,
                "wp_group_ns": 5e6,
                "wp_wal_ns": 1e6,
                "wp_wal_encode_ns": 1e5,
                "wp_mem_ns": mem,
                "wp_wake_ns": 2e6,
                "wp_lock_wait_ns": 1e6,
            }
        )
    return r


def make_job(d, rounds):
    """rounds: list of (b_R, c_R, b_S, c_S, b_mem, c_mem); odd rounds B first."""
    d = Path(d)
    (d / "rows").mkdir()
    tsv = ["run\trc"]
    for rd, (bR, cR, bS, cS, bm, cm) in enumerate(rounds, start=1):
        first = "b" if rd % 2 == 1 else "c"
        for b, R, S, mem in (("b", bR, bS, bm), ("c", cR, cS, cm)):
            for cell, wps, timed in (("R", R, False), ("Rt", R, True), ("S", S, False)):
                name = f"r{rd}-{first}-{b}-{cell}"
                (d / "rows" / f"{name}.json").write_text(
                    json.dumps(fill_row(wps, mem, timed=timed))
                )
                tsv.append(f"{name}\t0")
    (d / "runs.tsv").write_text("\n".join(tsv) + "\n")
    return d


class InlineFill(unittest.TestCase):
    def test_paired_ratios_per_order_and_the_mem_part(self):
        with tempfile.TemporaryDirectory() as d:
            make_job(
                d,
                [
                    (200.0, 220.0, 400.0, 400.0, 3e6, 2.4e6),
                    (200.0, 230.0, 400.0, 440.0, 3e6, 2.7e6),
                    (210.0, 231.0, 400.0, 400.0, 3e6, 2.4e6),
                    (200.0, 230.0, 400.0, 440.0, 3e6, 2.7e6),
                ],
            )
            s = ift.summarise(ift.load(d))
            t = ift.text(s)
        R = s["cells"]["R"]
        self.assertAlmostEqual(R["b_first"]["c_over_b"], 1.1)
        self.assertAlmostEqual(R["c_first"]["c_over_b"], 1.15)
        self.assertAlmostEqual(
            s["cells"]["Rt"]["b_first"]["parts_c_over_b"]["mem"], 0.8
        )
        self.assertAlmostEqual(
            s["cells"]["Rt"]["c_first"]["parts_c_over_b"]["mem"], 0.9
        )
        self.assertEqual(R["all"]["flushes"], {"b": [16], "c": [16]})
        # B's R in b_first: 200 and 210 around 205; S never moves.
        self.assertAlmostEqual(s["noise_floor"], 10 / 205)
        self.assertIn("C/B 1.100", t)

    def test_the_timed_cell_does_not_set_the_floor(self):
        with tempfile.TemporaryDirectory() as d:
            make_job(d, [(200.0, 220.0, 400.0, 400.0, 3e6, 2.4e6)] * 4)
            rt = Path(d) / "rows" / "r1-b-b-Rt.json"
            r = json.loads(rt.read_text())
            r["load"]["writes_per_sec"] = 100.0
            rt.write_text(json.dumps(r))
            s = ift.summarise(ift.load(d))
        self.assertEqual(s["noise_floor"], 0.0)

    def test_a_failed_run_is_listed_and_an_unverified_row_refused(self):
        with tempfile.TemporaryDirectory() as d:
            make_job(d, [(200.0, 220.0, 400.0, 400.0, 3e6, 2.4e6)])
            tsv = Path(d) / "runs.tsv"
            tsv.write_text(tsv.read_text().replace("r1-b-c-S\t0", "r1-b-c-S\t1"))
            self.assertEqual(ift.load(d)["failed"], ["r1-b-c-S"])
            row = Path(d) / "rows" / "r1-b-b-R.json"
            r = json.loads(row.read_text())
            r["verified"]["rows"] = 999
            row.write_text(json.dumps(r))
            with self.assertRaises(ValueError):
                ift.load(d)


class Committed(unittest.TestCase):
    """The Dec 15 inline-key fill A/B's committed results."""

    ROOT = (
        Path(__file__).resolve().parent.parent
        / "results"
        / "fillbench"
        / "2026-12-15-inline-key-fill"
    )
    JOBS = ("49615513661", "49615537966", "49615567687")

    def score(self):
        import importlib.util

        spec = importlib.util.spec_from_file_location(
            "ikf_score", self.ROOT / "score.py"
        )
        m = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(m)
        return m

    def test_each_summary_regenerates_from_its_rows(self):
        for run_id in self.JOBS:
            d = self.ROOT / "runner" / run_id
            got = json.loads(json.dumps(ift.summarise(ift.load(d))))
            self.assertEqual(got, json.loads((d / "summary.json").read_text()), run_id)

    def test_scored_regenerates(self):
        got = json.loads(json.dumps(self.score().score(), sort_keys=True))
        self.assertEqual(got, json.loads((self.ROOT / "scored.json").read_text()))

    def test_the_outcomes_verdicts_and_decision_are_the_scored_ones(self):
        scored = json.loads((self.ROOT / "scored.json").read_text())
        lines = (self.ROOT / "outcome.md").read_text().splitlines()
        cells_of = lambda line: [c.strip() for c in line.strip().strip("|").split("|")]
        head = next(n for n, line in enumerate(lines) if line.startswith("| #"))
        rows = {}
        for line in lines[head + 2 :]:
            if not line.startswith("|"):
                break
            c = cells_of(line)
            rows[c[0]] = dict(zip(self.JOBS, c[2:]))
        self.assertEqual(sorted(rows), [str(n) for n in range(1, 8)])
        word = {True: "held", False: "missed"}
        for n, by_job in rows.items():
            for run_id, cell in by_job.items():
                v = scored["jobs"][run_id]["verdicts"]
                b, c = v["b_first"][n], v["c_first"][n]
                want = word[b] if b == c else f"{word[b]} / {word[c]}"
                self.assertEqual(cell.split(":")[0].strip().lower(), want, (n, run_id))
        prose = " ".join((self.ROOT / "outcome.md").read_text().split())
        self.assertIn(
            "The change merges: " + ("yes" if scored["merges"] else "no") + ".", prose
        )
        self.assertEqual(prose.count("The change merges:"), 1)

    def test_the_job_exit_codes_are_the_summary_step_alone(self):
        scored = json.loads((self.ROOT / "scored.json").read_text())
        for run_id in self.JOBS:
            d = self.ROOT / "runner" / run_id
            self.assertEqual(scored["jobs"][run_id]["job_rc"], 1)
            self.assertIn("summary failed", (d / "offload-log.txt").read_text())
            self.assertEqual(ift.load(d)["failed"], [], run_id)

    def test_the_rule_and_prediction_seven_read_their_parts(self):
        score = self.score()
        ok = "test result: ok. 8 passed; 0 failed\n"
        self.assertTrue(score.job_passed([], ok))
        self.assertFalse(score.job_passed(["r1-b-c-S"], ok))
        self.assertFalse(
            score.job_passed([], "test result: FAILED. 7 passed; 1 failed\n")
        )
        self.assertFalse(score.job_passed([], ""))
        base = json.loads((self.ROOT / "scored.json").read_text())["jobs"]
        self.assertTrue(score.merges(base))
        jobs = json.loads(json.dumps(base))
        jobs["49615567687"]["noise_floor"] = 0.101
        self.assertFalse(score.merges(jobs), "job 3's smallest gain is 10.0%")
        jobs = json.loads(json.dumps(base))
        jobs["49615513661"]["orders"]["c_first"]["S"] = 0.95
        self.assertFalse(score.merges(jobs))
        jobs = json.loads(json.dumps(base))
        jobs["49615537966"]["verdicts"]["b_first"]["7"] = False
        self.assertFalse(score.merges(jobs))
        x = {"R": 1.1, "mem": 0.8, "wal": 1.0, "S": 1.1, "same_flushes": True}
        self.assertTrue(all(score.verdicts(x, 0.05, True).values()))
        for key, value, n in (
            ("R", 1.21, "1"),
            ("mem", 0.96, "2"),
            ("wal", 1.11, "3"),
            ("S", 0.99, "4"),
            ("same_flushes", False, "5"),
        ):
            self.assertFalse(score.verdicts({**x, key: value}, 0.05, True)[n], key)
        self.assertFalse(score.verdicts(x, 0.08, True)["6"])
        self.assertFalse(score.verdicts(x, 0.05, False)["7"])


if __name__ == "__main__":
    unittest.main()
