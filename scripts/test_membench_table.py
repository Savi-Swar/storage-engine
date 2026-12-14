import json
import tempfile
import unittest
from pathlib import Path

import membench_table as mt


def row(rd, arm, insert, seek, first=None):
    first = first or ("seq" if rd % 2 == 1 else "alloc")
    return {
        "round": rd,
        "arm": arm,
        "first": first,
        "insert_ns": insert,
        "seek_ns": seek,
        "entries": 262144,
        "position": 1,
    }


def job(rounds):
    rows = []
    for rd, (seq, rand, alloc, sseq, srand) in enumerate(rounds, start=1):
        rows += [
            row(rd, "seq", seq, sseq),
            row(rd, "rand", rand, srand),
            row(rd, "alloc", alloc, None),
        ]
    return rows


class MembenchTable(unittest.TestCase):
    def test_e_share_and_alloc_per_round(self):
        s = mt.summarise(job([(150, 650, 50, 100, 600), (130, 730, 60, 110, 710)]))
        r1, r2 = s["per_round"]
        self.assertEqual((r1["order"], r1["E_ns"]), ("seq_first", 500))
        self.assertAlmostEqual(r1["search_share"], 1.0)
        self.assertAlmostEqual(r1["alloc_over_rand"], 50 / 650)
        self.assertEqual((r2["order"], r2["E_ns"]), ("alloc_first", 600))
        self.assertAlmostEqual(r2["search_share"], 1.0)

    def test_each_order_is_scored_on_its_own_rounds(self):
        s = mt.summarise(
            job(
                [
                    (100, 600, 50, 100, 600),
                    (200, 1200, 50, 200, 1200),
                    (100, 700, 50, 100, 700),
                    (200, 1000, 50, 200, 1000),
                ]
            )
        )
        self.assertEqual(s["ratios"]["seq_first"]["E_ns"], 550)
        self.assertEqual(s["ratios"]["alloc_first"]["E_ns"], 900)
        self.assertEqual(s["ratios"]["all"]["E_ns"], 850 - 150)
        self.assertEqual(s["arms"]["seq_first"]["rand"]["insert_ns"]["n"], 2)

    def test_noise_floor_is_the_widest_arm_in_one_order(self):
        s = mt.summarise(
            job(
                [
                    (100, 600, 50, 100, 600),
                    (100, 600, 50, 100, 600),
                    (110, 600, 50, 100, 600),
                    (100, 600, 50, 100, 600),
                ]
            )
        )
        # seq in seq_first: 100 and 110 around a median of 105.
        self.assertAlmostEqual(s["noise_floor"], 10 / 105)

    def test_no_gain_from_random_keys_gives_no_share(self):
        s = mt.summarise(job([(150, 150, 50, 100, 600)]))
        self.assertIsNone(s["per_round"][0]["search_share"])
        self.assertIsNone(s["ratios"]["all"]["search_share"])
        self.assertIsNone(s["arms"]["alloc_first"])

    def test_a_round_missing_an_arm_is_refused(self):
        rows = job([(150, 650, 50, 100, 600)])[:2]
        with self.assertRaises(ValueError):
            mt.summarise(rows)

    def test_reads_a_jobs_rows_and_prints_text(self):
        with tempfile.TemporaryDirectory() as d:
            (Path(d) / "rows.jsonl").write_text(
                "\n".join(json.dumps(r) for r in job([(150, 650, 50, 100, 600)])) + "\n"
            )
            s = mt.summarise(mt.load(d))
            self.assertEqual(s["rounds"], 1)
            self.assertIn("E 500 ns, search share 1.00", mt.text(s))


class Committed(unittest.TestCase):
    """The memtable insert run's committed results."""

    ROOT = (
        Path(__file__).resolve().parent.parent
        / "results"
        / "fillbench"
        / "2026-12-14-memtable-insert"
    )
    JOBS = ("49335524925", "49335556258", "49335589371")

    def score(self):
        import importlib.util

        spec = importlib.util.spec_from_file_location(
            "mem_score", self.ROOT / "score.py"
        )
        m = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(m)
        return m

    def test_each_summary_regenerates_from_its_rows(self):
        for run_id in self.JOBS:
            d = self.ROOT / "runner" / run_id
            got = json.loads(json.dumps(mt.summarise(mt.load(d))))
            self.assertEqual(got, json.loads((d / "summary.json").read_text()), run_id)

    def test_scored_regenerates(self):
        got = json.loads(json.dumps(self.score().score(), sort_keys=True))
        self.assertEqual(got, json.loads((self.ROOT / "scored.json").read_text()))

    def test_the_outcomes_verdicts_are_the_scored_ones(self):
        scored = json.loads((self.ROOT / "scored.json").read_text())
        lines = (self.ROOT / "outcome.md").read_text().splitlines()
        cells_of = lambda line: [c.strip() for c in line.strip().strip("|").split("|")]
        header = ["#", "Prediction", "Job 1, 8573C", "Job 2, 6975P-C", "Job 3, 8573C"]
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
        self.assertEqual(sorted(rows), [str(n) for n in range(1, 8)])
        for n, by_job in rows.items():
            for run_id, cell in by_job.items():
                v = scored["jobs"][run_id]["verdicts"]
                # The table has one cell per job: both orders must agree.
                self.assertEqual(v["seq_first"][n], v["alloc_first"][n], (n, run_id))
                want = {None: "not scored", True: "Held", False: "Missed"}[
                    v["seq_first"][n]
                ]
                self.assertTrue(cell.startswith(want), (n, run_id, cell))
        self.assertEqual(scored["decision"], "key bytes inside the node")
        # The outcome's decision sentence names what scored.json decided.
        prose = " ".join((self.ROOT / "outcome.md").read_text().split())
        self.assertIn(f"The change picked: {scored['decision']}.", prose)
        self.assertEqual(prose.count("The change picked:"), 1)

    def test_the_rule_reads_its_lines(self):
        score = self.score()
        base = json.loads((self.ROOT / "scored.json").read_text())["jobs"]

        def with_(run_id, order, key, value, f_us="keep"):
            jobs = json.loads(json.dumps(base))
            jobs[run_id]["orders"][order][key] = value
            if f_us != "keep":
                jobs[run_id]["F_us"] = f_us
            return score.decide(jobs)

        self.assertEqual(score.decide(base), "key bytes inside the node")
        self.assertEqual(
            with_("49335589371", "alloc_first", "search_share", 0.59), "no change"
        )
        self.assertEqual(
            with_("49335589371", "alloc_first", "search_share", 0.6),
            "key bytes inside the node",
        )
        self.assertEqual(with_("49335524925", "seq_first", "E_us", 0.29), "no change")
        self.assertEqual(
            with_("49335524925", "seq_first", "search_share", None), "no change"
        )
        # E / F under 0.2 on the measured CPU stops it; an unmeasured CPU is not read.
        self.assertEqual(with_("49335556258", "seq_first", "E_us", 0.48), "no change")
        self.assertEqual(
            with_("49335524925", "seq_first", "E_us", 0.4, f_us=None),
            "key bytes inside the node",
        )
        jobs = json.loads(json.dumps(base))
        for j in jobs.values():
            for o in j["orders"].values():
                o["search_share"] = 0.1
                o["alloc_over_rand"] = 0.3
        self.assertEqual(score.decide(jobs), "fewer allocations per insert")

    def test_each_prediction_reads_its_range(self):
        score = self.score()
        f = {
            "E_us": 0.76,
            "search_share": 1.27,
            "alloc_over_rand": 0.05,
            "seq_insert_ns": 133,
        }
        v = score.verdicts(f, 2.43, 0.10, True)
        self.assertEqual(
            v,
            {
                "1": True,
                "2": True,
                "3": True,
                "4": True,
                "5": True,
                "6": True,
                "7": True,
            },
        )
        self.assertFalse(score.verdicts({**f, "E_us": 2.51}, None, 0.1, True)["1"])
        self.assertFalse(
            score.verdicts({**f, "search_share": 1.61}, None, 0.1, True)["2"]
        )
        self.assertFalse(
            score.verdicts({**f, "alloc_over_rand": 0.15}, None, 0.1, True)["3"]
        )
        self.assertFalse(
            score.verdicts({**f, "seq_insert_ns": 300}, None, 0.1, True)["4"]
        )
        self.assertIsNone(score.verdicts(f, None, 0.1, True)["5"])
        self.assertFalse(score.verdicts(f, 0.9, 0.1, True)["5"])
        self.assertFalse(score.verdicts(f, None, 0.2, True)["6"])
        self.assertFalse(score.verdicts(f, None, 0.1, False)["7"])
        self.assertTrue(score.log_says_passed("test result: ok. 3 passed; 0 failed\n"))
        self.assertFalse(
            score.log_says_passed("test result: FAILED. 2 passed; 1 failed\n")
        )
        self.assertFalse(score.log_says_passed(""))
        ok = "test result: ok. 3 passed; 0 failed\n"
        self.assertTrue(score.job_passed(0, ok))
        self.assertFalse(score.job_passed(1, ok))
        self.assertFalse(
            score.job_passed(0, "test result: FAILED. 2 passed; 1 failed\n")
        )


if __name__ == "__main__":
    unittest.main()
