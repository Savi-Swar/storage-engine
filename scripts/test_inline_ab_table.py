import json
import tempfile
import unittest
from pathlib import Path

import inline_ab_table as ab


def fill_row(wps, flushes=16, wa=2.3):
    return {
        "records": 100,
        "verified": {"rows": 100},
        "load": {"writes_per_sec": wps},
        "engine_stats": {"flushes": flushes},
        "write_amplification": wa,
    }


def make_job(d, rounds):
    """rounds: list of (b_rand_ns, c_rand_ns, b_R, c_R); odd rounds b first."""
    d = Path(d)
    (d / "mem").mkdir()
    (d / "rows").mkdir()
    tsv = ["run\trc"]
    for rd, (bm, cm, bf, cf) in enumerate(rounds, start=1):
        first = "b" if rd % 2 == 1 else "c"
        for b, ns, wps in (("b", bm, bf), ("c", cm, cf)):
            lines = [
                {"arm": "seq", "insert_ns": 150.0, "seek_ns": 120.0},
                {"arm": "rand", "insert_ns": ns, "seek_ns": ns * 1.2},
                {"arm": "alloc", "insert_ns": 50.0, "seek_ns": None},
            ]
            (d / "mem" / f"r{rd}-{first}-{b}.jsonl").write_text(
                "\n".join(json.dumps(x) for x in lines) + "\n"
            )
            for c in ("R", "N", "S"):
                name = f"r{rd}-{first}-{b}-{c}"
                (d / "rows" / f"{name}.json").write_text(json.dumps(fill_row(wps)))
                tsv.append(f"{name}\t0")
    (d / "runs.tsv").write_text("\n".join(tsv) + "\n")
    return d


class InlineAB(unittest.TestCase):
    def test_paired_ratios_per_order(self):
        with tempfile.TemporaryDirectory() as d:
            make_job(d, [(1000, 700, 200e3, 220e3), (900, 720, 210e3, 210e3)])
            s = ab.summarise(ab.load(d))
        self.assertAlmostEqual(
            s["membench"]["b_first"]["rand"]["insert_ns"]["c_over_b"]["median"], 0.7
        )
        self.assertAlmostEqual(
            s["membench"]["c_first"]["rand"]["insert_ns"]["c_over_b"]["median"], 0.8
        )
        self.assertAlmostEqual(s["fill"]["b_first"]["R"]["c_over_b"]["median"], 1.1)
        self.assertAlmostEqual(s["fill"]["c_first"]["R"]["c_over_b"]["median"], 1.0)
        self.assertAlmostEqual(s["fill"]["all"]["R"]["c_over_b"]["median"], 1.05)
        self.assertEqual(s["fill"]["all"]["R"]["flushes"], {"b": [16], "c": [16]})
        self.assertIsNone(s["membench"]["all"]["alloc"].get("seek_ns"))

    def test_noise_floor_is_one_binary_in_one_order(self):
        with tempfile.TemporaryDirectory() as d:
            make_job(
                d,
                [
                    (1000, 700, 200e3, 220e3),
                    (900, 700, 200e3, 220e3),
                    (1100, 700, 200e3, 220e3),
                    (900, 700, 200e3, 220e3),
                ],
            )
            s = ab.summarise(ab.load(d))
        # B's rand in b_first: 1000 and 1100 around 1050.
        self.assertAlmostEqual(s["noise_floor"], 100 / 1050)

    def test_a_failed_run_is_listed_and_an_unverified_row_refused(self):
        with tempfile.TemporaryDirectory() as d:
            make_job(d, [(1000, 700, 200e3, 220e3)])
            tsv = Path(d) / "runs.tsv"
            tsv.write_text(tsv.read_text().replace("r1-b-c-S\t0", "r1-b-c-S\t1"))
            self.assertEqual(ab.load(d)["failed"], ["r1-b-c-S"])
            row = Path(d) / "rows" / "r1-b-b-N.json"
            r = json.loads(row.read_text())
            r["verified"]["rows"] = 99
            row.write_text(json.dumps(r))
            with self.assertRaises(ValueError):
                ab.load(d)

    def test_text(self):
        with tempfile.TemporaryDirectory() as d:
            make_job(d, [(1000, 700, 200e3, 220e3), (900, 720, 210e3, 210e3)])
            t = ab.text(ab.summarise(ab.load(d)))
        self.assertIn("b_first fill R: B 200.0k/s, C 220.0k/s, C/B 1.100", t)


class Committed(unittest.TestCase):
    """The inline-key A/B run's committed results."""

    ROOT = (
        Path(__file__).resolve().parent.parent
        / "results"
        / "fillbench"
        / "2026-12-14-inline-key"
    )
    JOBS = ("49338869689", "49338901733", "49338933402")

    def score(self):
        import importlib.util

        spec = importlib.util.spec_from_file_location(
            "inl_score", self.ROOT / "score.py"
        )
        m = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(m)
        return m

    def test_each_summary_regenerates_from_its_runs(self):
        for run_id in self.JOBS:
            d = self.ROOT / "runner" / run_id
            got = json.loads(json.dumps(ab.summarise(ab.load(d))))
            self.assertEqual(got, json.loads((d / "summary.json").read_text()), run_id)

    def test_scored_regenerates(self):
        got = json.loads(json.dumps(self.score().score(), sort_keys=True))
        self.assertEqual(got, json.loads((self.ROOT / "scored.json").read_text()))

    def test_the_outcomes_verdicts_are_the_scored_ones(self):
        scored = json.loads((self.ROOT / "scored.json").read_text())
        lines = (self.ROOT / "outcome.md").read_text().splitlines()

        def cells_of(line):
            return [c.strip() for c in line.strip().strip("|").split("|")]

        header = [
            "#",
            "Prediction",
            "Job 1, EPYC 9V74",
            "Job 2, 6975P-C",
            "Job 3, 6975P-C",
        ]
        head = next(
            n
            for n, line in enumerate(lines)
            if line.startswith("|") and cells_of(line) == header
        )
        rows = {}
        for line in lines[head + 2 :]:
            if not line.startswith("|"):
                break
            cells = cells_of(line)
            rows[cells[0]] = dict(zip(self.JOBS, cells[2:]))
        self.assertEqual(sorted(rows), [str(n) for n in range(1, 10)])
        word = {True: "held", False: "missed"}
        for n, by_job in rows.items():
            for run_id, cell in by_job.items():
                v = scored["jobs"][run_id]["verdicts"]
                b, c = v["b_first"][n], v["c_first"][n]
                head_words = cell.split(":")[0].strip().lower()
                want = word[b] if b == c else f"{word[b]} / {word[c]}"
                self.assertEqual(head_words, want, (n, run_id, cell))
        self.assertFalse(scored["merges"])
        # The outcome's decision sentence says what scored.json decided.
        prose = " ".join((self.ROOT / "outcome.md").read_text().split())
        self.assertIn(
            "The change merges: " + ("yes" if scored["merges"] else "no") + ".", prose
        )
        self.assertEqual(prose.count("The change merges:"), 1)

    def test_the_merge_rule_reads_its_lines(self):
        score = self.score()
        base = json.loads((self.ROOT / "scored.json").read_text())["jobs"]
        self.assertFalse(score.merges(base))

        def passing():
            jobs = json.loads(json.dumps(base))
            for j in jobs.values():
                j["noise_floor"] = 0.05
            return jobs

        self.assertTrue(score.merges(passing()))
        jobs = passing()
        jobs["49338869689"]["orders"]["b_first"]["fill_R"] = 1.04
        self.assertFalse(score.merges(jobs))
        jobs = passing()
        jobs["49338901733"]["orders"]["c_first"]["fill_S"] = 0.94
        self.assertFalse(score.merges(jobs))
        jobs = passing()
        jobs["49338901733"]["orders"]["c_first"]["fill_S"] = 0.96
        self.assertTrue(score.merges(jobs))
        jobs = passing()
        jobs["49338933402"]["verdicts"]["c_first"]["9"] = False
        self.assertFalse(score.merges(jobs))

    def test_each_prediction_reads_its_range(self):
        score = self.score()
        x = {
            "rand_insert": 0.8,
            "rand_seek": 0.8,
            "seq_insert": 1.0,
            "fill_R": 1.1,
            "fill_N": 1.1,
            "fill_S": 1.0,
            "same_flushes": True,
            "write_amp_gap": 0.01,
        }
        self.assertTrue(all(score.verdicts(x, True).values()))
        for key, value, n in (
            ("rand_insert", 0.91, "1"),
            ("rand_seek", 0.49, "2"),
            ("seq_insert", 1.06, "3"),
            ("fill_R", 1.16, "4"),
            ("fill_N", 1.01, "5"),
            ("fill_S", 1.11, "6"),
            ("same_flushes", False, "7"),
            ("write_amp_gap", 0.021, "8"),
        ):
            self.assertFalse(score.verdicts({**x, key: value}, True)[n], key)
        self.assertFalse(score.verdicts(x, False)["9"])
        self.assertFalse(
            score.log_says_passed("test result: FAILED. 5 passed; 1 failed\n")
        )
        self.assertFalse(score.log_says_passed(""))
        ok = "test result: ok. 6 passed; 0 failed\n"
        bad = "test result: FAILED. 5 passed; 1 failed\n"
        self.assertTrue(score.job_passed(0, [], ok, ok))
        self.assertFalse(score.job_passed(1, [], ok, ok))
        self.assertFalse(score.job_passed(0, ["r1-b-c-R"], ok, ok))
        self.assertFalse(score.job_passed(0, [], bad, ok))
        self.assertFalse(score.job_passed(0, [], ok, bad))


if __name__ == "__main__":
    unittest.main()
