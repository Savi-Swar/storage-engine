"""Tests for pipelined_fill_table.py on small hand-made jobs."""

import json
import sys
import tempfile
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))
import pipelined_fill_table as pft

N = 1000


def row(wps, group_ns=500_000, mem_ns=300_000, groups=250, verified=N):
    secs = N / wps
    return {
        "records": N,
        "verified": {"rows": verified},
        "load": {
            "writes_per_sec": wps,
            "secs": secs,
            "cpu": {"process_secs": 2 * secs},
        },
        "engine_stats": {
            "flushes": 1,
            "group_commits": groups,
            "wp_groups": groups,
            "wp_group_ns": group_ns,
            "wp_wal_ns": 100_000,
            "wp_mem_ns": mem_ns,
        },
    }


def make_job(d, pairs):
    """pairs: per round, (B writes/s, C writes/s) for every cell."""
    d = Path(d)
    (d / "rows").mkdir()
    lines = ["run\tround\tfirst\tbin\tcell\trc"]
    for rd, (b, c) in enumerate(pairs, 1):
        first = "b" if rd % 2 else "c"
        for cell in ("R", "Rt", "S"):
            for binary, wps in (("b", b), ("c", c)):
                name = f"r{rd}-{first}-{binary}-{cell}"
                (d / "rows" / f"{name}.json").write_text(json.dumps(row(wps)))
                lines.append(f"{name}\t{rd}\t{first}\t{binary}\t{cell}\t0")
    (d / "runs.tsv").write_text("\n".join(lines) + "\n")


class Measures(unittest.TestCase):
    def test_per_write_measures_and_the_gap(self):
        m = pft.measures(row(250_000.0))
        self.assertAlmostEqual(m["wall"], 4000.0)
        self.assertAlmostEqual(m["serial"], 500.0)
        self.assertAlmostEqual(m["gap"], 3500.0)
        self.assertAlmostEqual(m["wal"], 100.0)
        self.assertAlmostEqual(m["mem"], 300.0)
        self.assertAlmostEqual(m["cpu"], 8000.0)
        self.assertAlmostEqual(m["group"], 4.0)

    def test_untimed_or_partly_timed_rows_are_refused(self):
        r = row(1.0)
        r["engine_stats"]["wp_groups"] = 0
        with self.assertRaises(ValueError):
            pft.measures(r)
        r["engine_stats"]["wp_groups"] = 3
        with self.assertRaises(ValueError):
            pft.measures(r)


class Summary(unittest.TestCase):
    def test_ratios_per_order_and_the_floor(self):
        with tempfile.TemporaryDirectory() as d:
            make_job(
                d, [(100.0, 150.0), (100.0, 120.0), (110.0, 132.0), (100.0, 130.0)]
            )
            s = pft.summarise(pft.load(d))
        r = s["cells"]["R"]
        self.assertAlmostEqual(r["b_first"]["c_over_b"], 1.35)
        self.assertAlmostEqual(r["c_first"]["c_over_b"], 1.25)
        self.assertAlmostEqual(r["all"]["c_over_b"], 1.25)
        self.assertAlmostEqual(
            s["cells"]["Rt"]["b_first"]["measures_c_over_b"]["wall"],
            (1 / 1.5 + 1 / 1.2) / 2,
        )
        # The widest: C's writes/s in the b_first rounds, 150 and 132.
        self.assertAlmostEqual(s["noise_floor"], 18 / 141)

    def test_an_unverified_row_is_refused_and_a_failed_run_listed(self):
        with tempfile.TemporaryDirectory() as d:
            make_job(d, [(100.0, 110.0)])
            tsv = Path(d) / "runs.tsv"
            tsv.write_text(
                tsv.read_text().replace(
                    "r1-b-c-S\t1\tb\tc\tS\t0", "r1-b-c-S\t1\tb\tc\tS\t1"
                )
            )
            self.assertEqual(pft.load(d)["failed"], ["r1-b-c-S"])
            p = Path(d) / "rows" / "r1-b-b-R.json"
            p.write_text(json.dumps(row(100.0, verified=N - 1)))
            with self.assertRaises(ValueError):
                pft.load(d)


if __name__ == "__main__":
    unittest.main()


class Rule(unittest.TestCase):
    """The scorer's gates, verdicts and merge rule on hand-made inputs."""

    ROOT = (
        Path(__file__).resolve().parents[1]
        / "results/fillbench/2026-12-16-pipelined-commit"
    )

    def score(self):
        import importlib.util

        spec = importlib.util.spec_from_file_location(
            "pc_score", self.ROOT / "score.py"
        )
        m = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(m)
        return m

    # Read only: every test copies it before changing a figure.
    X = {  # noqa: RUF012
        "R": 1.3,
        "S": 1.1,
        "serial": 0.45,
        "gap": 1.4,
        "wal": 1.0,
        "mem": 1.2,
        "cpu": 1.0,
        "group": 0.8,
    }

    def campaign(self, **kw):
        c = {
            "mode": "linear-skew",
            "run_id": "1",
            "commit": self.score().COMMIT,
            "chunks": 6,
            "load_hours": 1.0,
            "anomalous_chunks": [],
            "failed_chunks": [],
            "unknown_chunks": [],
            "invalid_chunks": [],
            "killed_jobs": [],
            "negative_control": {"caught": True},
        }
        c.update(kw)
        return c

    def test_each_prediction_reads_its_own_figure_and_range(self):
        s = self.score()
        self.assertTrue(all(s.verdicts(self.X, 0.05).values()))
        for n, (name, lo, hi) in s.RANGES.items():
            self.assertTrue(s.verdicts({**self.X, name: lo}, 0.05)[n])
            self.assertTrue(s.verdicts({**self.X, name: hi}, 0.05)[n])
            self.assertFalse(s.verdicts({**self.X, name: lo - 0.01}, 0.05)[n], name)
            self.assertFalse(s.verdicts({**self.X, name: hi + 0.01}, 0.05)[n], name)
        self.assertFalse(s.verdicts(self.X, 0.08)["9"])

    def test_the_campaign_gate(self):
        s = self.score()
        ok = s.campaign_result(self.campaign())
        self.assertTrue(ok["linearizable"] and ok["control_caught"])
        for key, bad in (
            ("anomalous_chunks", [3]),
            ("failed_chunks", [1]),
            ("unknown_chunks", [2]),
            ("invalid_chunks", [0]),
            ("killed_jobs", ["4"]),
            ("commit", "02380bf"),
            ("mode", "linear"),
            ("load_hours", 0.9),
        ):
            self.assertFalse(
                s.campaign_result(self.campaign(**{key: bad}))["linearizable"], key
            )
        c = s.campaign_result(self.campaign(negative_control={"caught": False}))
        self.assertFalse(c["control_caught"])

    def test_the_merge_rule(self):
        s = self.score()
        job = {
            "noise_floor": 0.05,
            "orders": {o: dict(self.X) for o in s.ORDERS},
            "tests_passed": True,
            "job_rc": 0,
            "failed_runs": [],
        }
        jobs = {"a": job, "b": json.loads(json.dumps(job))}
        checks = {
            "miri": {"toolchain": 0, "miri-setup": 0, "miri": 0},
            "loom-nc": {"loom": 0, "stress-negative-control": 0},
        }
        camp = s.campaign_result(self.campaign())
        g = s.gates(jobs, checks, camp)
        self.assertTrue(all(g.values()))
        self.assertTrue(s.merges(jobs, g))
        # A gain inside the floor in one order of one job blocks it.
        low = json.loads(json.dumps(jobs))
        low["b"]["orders"]["c_first"]["R"] = 1.04
        self.assertFalse(s.merges(low, g))
        # S below 1 by more than the floor blocks it; by less does not.
        slow = json.loads(json.dumps(jobs))
        slow["a"]["orders"]["b_first"]["S"] = 0.94
        self.assertFalse(s.merges(slow, g))
        slow["a"]["orders"]["b_first"]["S"] = 0.96
        self.assertTrue(s.merges(slow, g))
        # Each gate on its own blocks it.
        for name, bad_checks in (
            ("G2", {**checks, "miri": {"miri": 1}}),
            ("G3", {**checks, "loom-nc": {"loom": 1, "stress-negative-control": 0}}),
            (
                "G3_stress_negative_control",
                {**checks, "loom-nc": {"loom": 0, "stress-negative-control": 1}},
            ),
        ):
            bad = s.gates(jobs, bad_checks, camp)
            self.assertFalse(bad[name])
            self.assertFalse(s.merges(jobs, bad), name)
        self.assertFalse(
            s.gates({**jobs, "c": {**job, "tests_passed": False}}, checks, camp)["G1"]
        )
        self.assertFalse(
            s.gates({**jobs, "c": {**job, "job_rc": 1}}, checks, camp)["G5"]
        )
        self.assertFalse(s.gates(jobs, checks, {**camp, "control_caught": False})["G4"])

    def test_a_test_log_passes_only_with_every_result_ok(self):
        s = self.score()
        self.assertTrue(
            s.log_says_passed("test result: ok. 3 passed\ntest result: ok. 1 passed\n")
        )
        self.assertFalse(
            s.log_says_passed(
                "test result: ok. 3 passed\ntest result: FAILED. 1 failed\n"
            )
        )
        self.assertFalse(s.log_says_passed(""))


class Committed(unittest.TestCase):
    """The committed Dec 16 data, its scoring, and every figure the
    outcome and docs/fillbench.md type from it."""

    ROOT = Rule.ROOT
    REPO = Path(__file__).resolve().parents[1]

    def setUp(self):
        self.s = Rule.score(self)
        self.scored = json.loads((self.ROOT / "scored.json").read_text())
        self.outcome = (self.ROOT / "outcome.md").read_text()
        self.jobs = list(self.s.JOBS)

    def summary(self, job):
        return json.loads((self.ROOT / "runner" / job / "summary.json").read_text())

    def figs(self, k):
        return [
            self.scored["jobs"][j]["orders"][o][k]
            for j in self.jobs
            for o in self.s.ORDERS
        ]

    def span(self, k, fmt=".3f"):
        v = self.figs(k)
        return f"{min(v):{fmt}} to {max(v):{fmt}}"

    def group_sizes(self, b):
        return [
            self.summary(j)["cells"]["Rt"][o]["measures"][b]["group"]
            for j in self.jobs
            for o in self.s.ORDERS
        ]

    def test_each_summary_regenerates_from_its_rows(self):
        for j in self.jobs:
            got = pft.summarise(pft.load(self.ROOT / "runner" / j))
            self.assertEqual(json.loads(json.dumps(got)), self.summary(j), j)

    def test_scored_regenerates(self):
        got = self.s.score(json.loads((self.s.CAMPAIGN / "summary.json").read_text()))
        self.assertEqual(json.loads(json.dumps(got, sort_keys=True)), self.scored)

    def test_the_figures_tables(self):
        for n, j in enumerate(self.jobs, 1):
            o = self.scored["jobs"][j]["orders"]
            cells = lambda keys, o=o: " | ".join(
                f"{o['b_first'][k]:.3f} / {o['c_first'][k]:.3f}" for k in keys
            )
            first = f"| {n}   | {cells(('R', 'S', 'serial', 'gap', 'wal'))} |"
            self.assertIn(first, self.outcome)
            o2 = cells(("mem", "cpu", "group", "wall")).split(" | ")
            second = f"| {n}   | {o2[0]} | {o2[1]} | {o2[2]}     | {o2[3]} |"
            self.assertIn(second, self.outcome)

    def test_the_jobs_table(self):
        for n, j in enumerate(self.jobs, 1):
            job = self.scored["jobs"][j]
            cpu = job["cpu"].replace("(R)", "").replace(" CPU @ 2.80GHz", "")
            row = f"| {n}   | {j} | {cpu:<25} | {100 * job['noise_floor']:.1f}%             | {job['job_rc']}             |"
            self.assertIn(row, self.outcome)

    def test_the_verdicts_and_gates(self):
        jobs = self.scored["jobs"]
        for n in (str(i) for i in range(1, 9)):
            held = {v[o][n] for j in jobs.values() for v in [j["verdicts"]] for o in v}
            self.assertEqual(len(held), 1, n)
            word = "yes" if held.pop() else "no"
            self.assertRegex(
                self.outcome, rf"\n\| {n}   \| [^\n]*\| {word}, on every job and order"
            )
        floor = [jobs[j]["verdicts"]["b_first"]["9"] for j in self.jobs]
        self.assertEqual(floor, [True, False, True])
        self.assertIn("jobs 1 and 3; not job 2 (8.7%)", self.outcome)
        g = self.scored["gates"]
        for name, word in (
            ("G1", "holds"),
            ("G2", "fails"),
            ("G3", "holds"),
            ("G4", "holds"),
            ("G5", "holds"),
        ):
            self.assertEqual(g[name], word == "holds", name)
            self.assertRegex(self.outcome, rf"\| {name}   \| [^\n]*\| {word}  ")
        self.assertFalse(g["G3_stress_negative_control"])
        self.assertFalse(self.scored["merges"])
        self.assertIn("The change does not merge.", self.outcome)

    def test_the_result_and_diagnosis_figures(self):
        flat = " ".join(self.outcome.split())
        self.assertIn(f"fillrandom ran at {self.span('R')} of B's", flat)
        self.assertIn(f"fillseq ran at {self.span('S')} of B's", flat)
        self.assertIn(f"serial section fell to {self.span('serial')} of B's", flat)
        self.assertIn(
            f"gap between groups grew {self.span('gap', '.1f')} times per write", flat
        )
        self.assertIn(f"CPU per write {self.span('cpu')} times B's", flat)
        self.assertIn(f"memtable inserts were {self.span('mem')} of B's", flat)
        self.assertIn(f"{self.span('wal', '.1f')} times the WAL time per write", flat)
        b, c = self.group_sizes("b"), self.group_sizes("c")
        self.assertIn(
            f"from {min(b):.2f} to {max(b):.2f} records to {min(c):.2f} to {max(c):.2f}",
            flat,
        )
        self.assertTrue(all(not self.summary(j)["failed_runs"] for j in self.jobs))

    def test_the_campaign_figures(self):
        c = json.loads((self.s.CAMPAIGN / "summary.json").read_text())
        f = c["faults_by_type"]
        text = (
            f"{c['load_hours']:.1f} h of\nclient load in {c['chunks']} chunks of 600 s, with "
            f"{c['nemesis_events']:,} nemesis events: {f['kill']} kills,\n{f['partition']} partitions, "
            f"{f['pause']} pauses, {f['skew']} clock steps and {f['stall']} disk stalls"
        )
        self.assertIn(text, self.outcome)
        self.assertEqual(c["run_id"], "49692353832")
        self.assertIn("run 49692353832", self.outcome)
        self.assertEqual(c["negative_control"]["linearizable"], [False])

    def test_the_docs_section(self):
        docs = (self.REPO / "docs/fillbench.md").read_text()
        sec = docs[docs.index("### Pipelined commit") : docs.index("## Results (Dec 7")]
        flat = " ".join(sec.split())
        self.assertIn(
            f"fillrandom ran at {self.span('R', '.2f')} of the build before it", flat
        )
        self.assertIn(f"fillseq at {self.span('S', '.2f')}.", flat)
        self.assertIn(
            f"The lock was held {self.span('serial', '.2f')} as long per write", flat
        )
        b, c = self.group_sizes("b"), self.group_sizes("c")
        self.assertIn(
            f"groups shrank from {min(b):.2f} to {max(b):.2f} records to {min(c):.2f} to {max(c):.2f}",
            flat,
        )
        self.assertIn(f"grew {self.span('gap', '.1f')} times per write", flat)
