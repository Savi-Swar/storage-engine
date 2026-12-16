#!/usr/bin/env python3
"""Tests for spin_reads_table.py on hand-made rows."""

import json
import re
import sys
import tempfile
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))
import spin_reads_table as srt


def ycsb_row(wl, ops, read_p99, update_p99, n=1000):
    return {
        "workload": wl,
        "sync": False,
        "settle_l0_empty": True,
        "ops": n,
        "run": {
            "ops_per_sec": ops,
            "per_op": {
                "read": {"count": n // 2, "p99_us": read_p99},
                "update": {"count": n - n // 2, "p99_us": update_p99},
            },
        },
    }


def fill_row(wps, cpu_secs, spin=None, n=1000, groups=250):
    s = {
        "wp_groups": groups,
        "group_commits": groups,
        "wp_group_ns": 1000 * n,
        "wp_wal_ns": 0,
        "wp_mem_ns": 0,
        "wp_wake_ns": 0,
        "wp_lock_wait_ns": 0,
    }
    if spin is not None:
        s.update(spin)
    return {
        "workload": "fillrandom",
        "sync": True,
        "records": n,
        "verified": {"rows": n},
        "load": {
            "writes_per_sec": wps,
            "secs": n / wps,
            "cpu": {"process_secs": cpu_secs},
        },
        "engine_stats": s,
    }


# C's counters for 1000 writes in 250 groups: every leader spun, and
# 150 of the 750 followers.
SPUN = {
    "hs_leader_spun": 250,
    "hs_leader_parked": 0,
    "hs_follower_spun": 150,
    "hs_follower_parked": 600,
}


def write_job(d, rows, failed=()):
    d = Path(d)
    (d / "rows").mkdir()
    lines = ["run\tround\tfirst\tbin\tcell\trc"]
    for name, r in rows.items():
        (d / "rows" / f"{name}.json").write_text(json.dumps(r))
        lines.append(f"{name}\t0\tb\tb\tA\t{1 if name in failed else 0}")
    (d / "runs.tsv").write_text("\n".join(lines) + "\n")


def full_job():
    """Two rounds per order. C is 10% faster on A's ops and 20% slower on
    A's read p99; B and Y are identical; one B-first A ops differs."""
    rows = {}
    for rd in (1, 2, 3, 4):
        first = "b" if rd % 2 else "c"
        for b in "bc":
            a_ops = (
                100.0
                * (1.1 if b == "c" else 1.0)
                * (1.05 if (rd, b) == (3, "b") else 1.0)
            )
            rows[f"r{rd}-{first}-{b}-A"] = ycsb_row(
                "a", a_ops, 20.0 * (1.2 if b == "c" else 1.0), 50.0
            )
            rows[f"r{rd}-{first}-{b}-B"] = ycsb_row("b", 200.0, 10.0, 40.0)
            rows[f"r{rd}-{first}-{b}-Y"] = fill_row(
                1000.0, 0.002, SPUN if b == "c" else None
            )
    return rows


class Summary(unittest.TestCase):
    def summary(self, rows, failed=()):
        with tempfile.TemporaryDirectory() as d:
            write_job(d, rows, failed)
            return srt.summarise(srt.load(d))

    def test_ratios_floors_and_spin_shares(self):
        s = self.summary(full_job())
        a = s["cells"]["A"]["b_first"]
        self.assertAlmostEqual(a["c_over_b"]["read_p99"], 1.2)
        self.assertAlmostEqual(a["c_over_b"]["update_p99"], 1.0)
        # Round 1: 110 / 100; round 3: 110 / 105.
        self.assertAlmostEqual(a["c_over_b"]["ops"], (1.1 + 110 / 105) / 2)
        self.assertAlmostEqual(s["cells"]["A"]["c_first"]["c_over_b"]["ops"], 1.1)
        self.assertAlmostEqual(s["cells"]["B"]["c_first"]["c_over_b"]["read_p99"], 1.0)
        # B's A ops in B-first rounds: 100 and 105, spread 5 / 102.5.
        self.assertAlmostEqual(s["ops_floor"], 5 / 102.5)
        self.assertEqual(s["p99_floor"], 0.0)
        y = s["cells"]["Y"]["c_first"]
        self.assertAlmostEqual(y["c_over_b"]["ops"], 1.0)
        self.assertAlmostEqual(y["spin_c"]["follower"], 0.2)
        self.assertAlmostEqual(y["spin_c"]["leader"], 1.0)
        self.assertEqual(s["failed_runs"], [])

    def test_a_failed_run_is_listed(self):
        s = self.summary(full_job(), failed={"r2-c-b-B"})
        self.assertEqual(s["failed_runs"], ["r2-c-b-B"])

    def test_the_p99_floor_reads_only_a_and_b(self):
        rows = full_job()
        rows["r1-b-c-B"]["run"]["per_op"]["read"]["p99_us"] = 13.0
        s = self.summary(rows)
        self.assertAlmostEqual(s["p99_floor"], 3 / 11.5)

    def test_rows_that_ran_something_else_are_refused(self):
        bad = {
            "unsynced Y": lambda r: r["r1-b-b-Y"].update(sync=False),
            "synced A": lambda r: r["r1-b-b-A"].update(sync=True),
            "wrong workload": lambda r: r["r1-b-b-B"].update(workload="a"),
            "L0 not emptied": lambda r: r["r1-b-b-A"].update(settle_l0_empty=False),
            "ops short": lambda r: r["r1-b-b-A"]["run"]["per_op"]["read"].update(
                count=1
            ),
            "unverified": lambda r: r["r1-b-c-Y"]["verified"].update(rows=999),
            "C without counters": lambda r: r.update(
                {"r1-b-c-Y": fill_row(1000.0, 0.002)}
            ),
            "B-arm counters wrong": lambda r: r.update(
                {"r1-b-c-Y": fill_row(1000.0, 0.002, {**SPUN, "hs_follower_spun": 1})}
            ),
        }
        for name, change in bad.items():
            rows = full_job()
            change(rows)
            with self.assertRaises(ValueError, msg=name):
                self.summary(rows)

    def test_an_unexpected_file_name_is_refused(self):
        rows = full_job()
        rows["r1-b-b-Z"] = rows.pop("r1-b-b-A")
        with self.assertRaises(ValueError):
            self.summary(rows)


def load_score_reads():
    import importlib.util

    root = (
        Path(__file__).resolve().parents[1]
        / "results/fillbench/2026-12-16-spin-handoff"
    )
    spec = importlib.util.spec_from_file_location(
        "sp_score_reads", root / "score_reads.py"
    )
    m = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(m)
    return m


class Gate(unittest.TestCase):
    """score_reads.gate on hand-made jobs."""

    def job(self, **x):
        fig = {
            "A_ops": 1.0,
            "B_ops": 1.0,
            "Y_ops": 1.0,
            "A_read_p99": 1.0,
            "B_read_p99": 1.0,
        }
        fig.update(x)
        return {
            "tests_passed": True,
            "job_rc": 0,
            "failed_runs": [],
            "ops_floor": 0.1,
            "p99_floor": 0.2,
            "orders": {"b_first": dict(fig), "c_first": dict(fig)},
        }

    def test_the_gate(self):
        g = load_score_reads().gate
        self.assertEqual(g(self.job()), [])
        self.assertEqual(g(self.job(A_ops=0.91, Y_ops=0.91, B_read_p99=1.19)), [])
        self.assertEqual(g(self.job(A_ops=0.89)), ["b_first A ops", "c_first A ops"])
        self.assertIn("b_first Y ops", g(self.job(Y_ops=0.89)))
        self.assertIn("b_first B read p99", g(self.job(B_read_p99=1.21)))
        self.assertIn("b_first A read p99", g(self.job(A_read_p99=1.21)))
        self.assertEqual(g({**self.job(), "tests_passed": False}), ["tests"])
        self.assertEqual(g({**self.job(), "job_rc": 2}), ["runs"])
        self.assertEqual(g({**self.job(), "failed_runs": ["r1-b-b-A"]}), ["runs"])

    def test_each_prediction_reads_its_own_figure(self):
        m = load_score_reads()
        x = {name: (lo + hi) / 2 for name, lo, hi in m.RANGES.values()}
        self.assertTrue(all(m.verdicts(x, 0.05, 0.1).values()))
        for n, (name, lo, hi) in m.RANGES.items():
            self.assertFalse(m.verdicts({**x, name: hi + 0.01}, 0.05, 0.1)[n], n)
            self.assertFalse(m.verdicts({**x, name: lo - 0.01}, 0.05, 0.1)[n], n)
        self.assertFalse(m.verdicts(x, 0.10, 0.1)["R9"])
        self.assertFalse(m.verdicts(x, 0.05, 0.25)["R10"])


class Committed(unittest.TestCase):
    """The committed read-side data, its scoring, and every figure
    outcome-reads.md types from it."""

    ROOT = (
        Path(__file__).resolve().parents[1]
        / "results/fillbench/2026-12-16-spin-handoff"
    )

    def setUp(self):
        self.m = load_score_reads()
        self.scored = json.loads((self.ROOT / "scored-reads.json").read_text())
        self.outcome = (self.ROOT / "outcome-reads.md").read_text()
        self.flat = " ".join(self.outcome.split())
        self.jobs = list(self.m.JOBS)

    def figs(self, k):
        return [
            self.scored["jobs"][j]["orders"][o][k]
            for j in self.jobs
            for o in self.m.ORDERS
        ]

    def span(self, k):
        v = self.figs(k)
        return f"{min(v):.3f} to {max(v):.3f}"

    def summary(self, j):
        return json.loads((self.ROOT / "runner-reads" / j / "summary.json").read_text())

    def rounds(self, cell, k):
        """Every single round's C/B ratio of one figure, over all jobs and
        orders (the figures above are medians of these per order)."""
        out = []
        for j in self.jobs:
            rows = srt.load(self.ROOT / "runner-reads" / j)["rows"]
            for o in self.m.ORDERS:
                rs = [r for r in rows if r["cell"] == cell and r["order"] == o]
                out += srt.sft.paired(rs, lambda r: r["figures"][k])
        return out

    def top_run_follower(self):
        """The highest follower spin share of any single synced C run."""
        return max(
            r["spin"]["follower"]
            for j in self.jobs
            for r in srt.load(self.ROOT / "runner-reads" / j)["rows"]
            if r["cell"] == "Y" and r["bin"] == "c"
        )

    def test_summaries_and_scoring_regenerate(self):
        for j in self.jobs:
            got = srt.summarise(srt.load(self.ROOT / "runner-reads" / j))
            self.assertEqual(json.loads(json.dumps(got)), self.summary(j), j)
        self.assertEqual(
            json.loads(json.dumps(self.m.score(), sort_keys=True)), self.scored
        )
        self.assertTrue(self.scored["gate_holds"])

    def test_the_runner_checks(self):
        for j in self.jobs:
            d = self.ROOT / "runner-reads" / j
            self.assertEqual(
                (d / "src-diff.txt").read_text().split(),
                ["src/bin/ycsb.rs", "src/db.rs", "src/rt.rs"],
            )
            self.assertIn(
                "test result: ok. 4 passed", (d / "logs" / "tests-c.txt").read_text()
            )
            self.assertIn(
                "test result: ok. 1 passed",
                (d / "logs" / "tests-c-sync.txt").read_text(),
            )
            runs = (d / "runs.tsv").read_text().splitlines()[1:]
            self.assertEqual(len(runs), 36)
            self.assertTrue(all(r.split("\t")[5] == "0" for r in runs))
            self.assertEqual(len(list((d / "rows").glob("*.json"))), 36)
        self.assertIn("all 36 runs exited 0", self.flat)
        self.assertIn(
            "C's `handoff` tests passed (4) and so did the `--sync` harness test (1)",
            self.flat,
        )

    def test_the_tables(self):
        for n, j in enumerate(self.jobs, 1):
            job = self.scored["jobs"][j]
            o = job["orders"]

            def cell(k, o=o):
                return f"{o['b_first'][k]:.3f} / {o['c_first'][k]:.3f}"

            ks = (
                "A_ops",
                "A_read_p99",
                "A_update_p99",
                "B_ops",
                "B_read_p99",
                "B_update_p99",
            )
            self.assertIn(
                f"| {n}   | " + " | ".join(cell(k) for k in ks) + " |", self.outcome
            )
            self.assertRegex(
                self.outcome,
                rf"\| {n}   \| {cell('Y_ops')} \| {cell('Y_cpu')} +\| {cell('Y_follower_spun')} +\| "
                rf"{cell('Y_leader_spun')} +\|",
            )
            self.assertRegex(
                self.outcome,
                rf"\| {n}   \| {j} \| [^|]+\| {100 * job['ops_floor']:.1f}% +\| "
                rf"{100 * job['p99_floor']:.1f}% +\| {job['job_rc']} +\|",
            )

    def test_the_verdict_rows(self):
        for n, (name, lo, hi) in self.m.RANGES.items():
            self.assertRegex(
                self.outcome,
                rf"\n\| {n} +\|[^\n]*\| {lo:.2f} to {hi:.2f} \| {self.span(name)} +\|",
            )
        held = {
            n: [
                self.scored["jobs"][j]["verdicts"][o][n]
                for j in self.jobs
                for o in self.m.ORDERS
            ]
            for n in [*self.m.RANGES, "R9", "R10"]
        }
        expect = {
            "R1": (
                [False, False, False, True, False, False],
                "job 2, C first only; above it in the other 5",
            ),
            "R2": ([False] * 6, "no, below it on every job and order"),
            "R3": ([True] * 6, "yes, on every job and order"),
            "R4": (
                [True, True, False, True, True, True],
                "in 5 of 6; job 2, B first, above it",
            ),
            "R5": (
                [True, False, False, False, False, False],
                "job 1, B first only; below it in the other 5",
            ),
            "R6": (
                [False, False, True, True, False, False],
                "job 2 only; above it on both Xeon jobs",
            ),
            "R7": ([True] * 6, "yes, on every job and order"),
            "R8": ([False] * 6, "no, above it on every job and order"),
            "R9": ([False] * 6, "no, on every job"),
            "R10": ([False] * 6, "no, on every job"),
        }
        for n, (v, words) in expect.items():
            self.assertEqual(held[n], v, n)
            self.assertRegex(
                self.outcome, rf"\n\| {n} +\|[^\n]*\| {re.escape(words)} +\|"
            )
        for name, words in (("R2", "below"), ("R8", "above")):
            lo, hi = self.m.RANGES[name][1:]
            v = self.figs(self.m.RANGES[name][0])
            self.assertTrue(
                all(x < lo for x in v) if words == "below" else all(x > hi for x in v)
            )

    def test_the_prose(self):
        f = self.flat
        ops = [x for k in ("A_ops", "B_ops", "Y_ops") for x in self.figs(k)]
        p99 = [x for k in ("A_read_p99", "B_read_p99") for x in self.figs(k)]
        self.assertIn(f"every C/B ops/s ratio is {min(ops):.3f} or more", f)
        self.assertIn(f"every C/B read p99 ratio is {max(p99):.3f} or less", f)
        self.assertIn(
            f"no median ops/s ratio fell below {min(ops):.3f} and no median read p99 ratio rose above {max(p99):.3f}",
            f,
        )
        self.assertIn("The gate is judged on the median of each order's 3 rounds", f)
        b_ops, b_p99, y_ops = (
            self.rounds("B", "ops"),
            self.rounds("B", "read_p99"),
            self.rounds("Y", "ops"),
        )
        self.assertEqual({len(b_ops), len(b_p99), len(y_ops)}, {18})
        below = sum(x < 1 for x in b_ops)
        self.assertEqual(below, sum(x < 1 for x in y_ops))
        self.assertIn(
            f"YCSB B's ops/s ratio went as low as {min(b_ops):.3f} and its read p99 "
            f"ratio as high as {max(b_p99):.3f}, and the synced fill's writes/s as low "
            f"as {min(y_ops):.3f}; {below} of {len(b_ops)} rounds were below 1 on each "
            "of those two ops/s figures",
            f,
        )
        all_ops = b_ops + y_ops + self.rounds("A", "ops")
        all_p99 = b_p99 + self.rounds("A", "read_p99")
        self.assertIn(
            f"(ops/s down to {min(all_ops):.3f}, read p99 up to {max(all_p99):.3f})", f
        )
        cpu = self.rounds("Y", "cpu")
        self.assertIn(
            f"(medians per order; single rounds {min(cpu):.3f} to {max(cpu):.3f})", f
        )
        run_top = f"{100 * self.top_run_follower():.3f}% in the highest single run"
        self.assertEqual(f.count(run_top), 3)
        self.assertIn(f"CPU per write is {self.span('Y_cpu')} times B's", f)
        self.assertIn(
            f"YCSB A ran at {self.span('A_ops')} times B, and its read p99 fell to {self.span('A_read_p99')}",
            f,
        )
        self.assertIn(
            f"the read p99 fell to {self.span('B_read_p99')} of B's, and ops/s rose to {self.span('B_ops')}",
            f,
        )
        top = f"{100 * max(self.figs('Y_follower_spun')):.3f}%"
        low = min(ops)
        low_at = [
            (n, k)
            for n, j in enumerate(self.jobs, 1)
            for k in ("A_ops", "B_ops", "Y_ops")
            for o in self.m.ORDERS
            if self.scored["jobs"][j]["orders"][o][k] == low
        ]
        self.assertEqual(low_at, [(2, "Y_ops")])
        floor2 = 100 * self.scored["jobs"][self.jobs[1]]["ops_floor"]
        self.assertIn(
            f"the lowest ratio is {low:.3f}, job 2's synced fill, against its {floor2:.1f}% floor",
            f,
        )
        self.assertIn(f"none is above 1: the highest is {max(p99):.3f}", f)
        self.assertEqual(self.span("Y_follower_spun"), "0.000 to 0.000")
        self.assertIn(
            f"at most {top} of followers saw their result while spinning (0.000 rounded",
            f,
        )
        self.assertIn(
            f"At most {top} of followers got their result inside the 50 µs spin", f
        )
        self.assertIn(
            f"All but at most {top} of synced followers spun the full 50 µs", f
        )
        self.assertIn(f"Writes/s did not fall: {self.span('Y_ops')} of B", f)
        xeon = [j for j in self.jobs if "Xeon" in self.scored["jobs"][j]["cpu"]]
        epyc = [j for j in self.jobs if "EPYC" in self.scored["jobs"][j]["cpu"]]
        self.assertEqual((len(xeon), len(epyc)), (2, 1))

        def over(js, k):
            v = [
                self.scored["jobs"][j]["orders"][o][k]
                for j in js
                for o in self.m.ORDERS
            ]
            return f"{min(v):.3f} to {max(v):.3f}"

        self.assertIn(f"On both Xeon jobs they rose to {over(xeon, 'Y_ops')}", f)
        self.assertIn(f"There, {over(xeon, 'Y_leader_spun')} of the next leaders", f)
        e = self.scored["jobs"][epyc[0]]["orders"]
        self.assertIn(
            f"unchanged ({e['b_first']['Y_ops']:.3f} and {e['c_first']['Y_ops']:.3f})",
            f,
        )

        def cpu_med(b):
            v = [
                self.summary(j)["cells"]["Y"][o]["per_bin"]["cpu"][b]["median"] / 1e3
                for j in self.jobs
                for o in self.m.ORDERS
            ]
            return f"{min(v):.1f} to {max(v):.1f}"

        self.assertIn(f"from {cpu_med('b')} µs in B to {cpu_med('c')} µs in C", f)
        floors = [self.scored["jobs"][j] for j in self.jobs]
        ofl = sorted(100 * j["ops_floor"] for j in floors)
        pfl = sorted(100 * j["p99_floor"] for j in floors)
        self.assertIn(
            f"({ofl[0]:.1f} to {ofl[-1]:.1f}% on ops/s, {pfl[0]:.1f} to {pfl[-1]:.1f}% on read p99)",
            f,
        )
        self.assertIn(", ".join(f"{100 * j['ops_floor']:.1f}" for j in floors) + "%", f)
        self.assertIn(", ".join(f"{100 * j['p99_floor']:.1f}" for j in floors) + "%", f)
        j2 = self.summary(self.jobs[1])["cells"]["B"]["c_first"]["per_bin"]["read_p99"]
        self.assertAlmostEqual(j2["b"]["spread"], floors[1]["p99_floor"])
        self.assertIn(
            f"C-first YCSB B runs: {j2['b']['min']:.2f} to {j2['b']['max']:.2f} µs. C's runs in the same "
            f"rounds were {j2['c']['min']:.2f} to {j2['c']['max']:.2f}",
            f,
        )

    def test_the_docs_section(self):
        docs = (Path(__file__).resolve().parents[1] / "docs/fillbench.md").read_text()
        sec = docs[docs.index("### Spin, then park") : docs.index("## Results (Dec 7")]
        f = " ".join(sec.split())

        def two(k):
            v = self.figs(k)
            return f"{min(v):.2f} to {max(v):.2f}"

        self.assertIn(
            f"YCSB A ran at {two('A_ops')} times the build before it with read p99 at {two('A_read_p99')}",
            f,
        )
        self.assertIn(
            f"YCSB B at {two('B_ops')} with read p99 at {two('B_read_p99')}", f
        )
        self.assertIn(f"Synced writes kept their writes/s ({two('Y_ops')})", f)
        top = 100 * max(self.figs("Y_follower_spun"))
        self.assertIn(
            f"All but at most {top:.3f}% of synced followers spun the whole 50 µs", f
        )
        self.assertIn(
            f"(medians per order; {100 * self.top_run_follower():.3f}% in the highest single run)",
            f,
        )
        self.assertIn("(medians of 3 rounds per run order): YCSB A ran", f)
        self.assertIn(f"CPU per write rose to {two('Y_cpu')} times", f)


if __name__ == "__main__":
    unittest.main()
