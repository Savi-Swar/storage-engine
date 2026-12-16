"""Tests for spin_fill_table.py on small hand-made jobs."""

import json
import sys
import tempfile
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))
import spin_fill_table as sft

N = 1000


def row(wps, binary="b", groups=250, verified=N, spun=(200, 600)):
    """A fill row; C rows carry the spin counters. spun: (leaders that
    took the lock while spinning, followers whose result came while they
    spun)."""
    secs = N / wps
    stats = {
        "flushes": 1,
        "group_commits": groups,
        "wp_groups": groups,
        "wp_group_ns": 500_000,
        "wp_wal_ns": 100_000,
        "wp_mem_ns": 300_000,
        "wp_wake_ns": 200_000,
        "wp_lock_wait_ns": 400_000,
    }
    if binary == "c":
        stats["hs_leader_spun"] = spun[0]
        stats["hs_leader_parked"] = groups - spun[0]
        stats["hs_follower_spun"] = spun[1]
        stats["hs_follower_parked"] = N - groups - spun[1]
    return {
        "records": N,
        "verified": {"rows": verified},
        "load": {
            "writes_per_sec": wps,
            "secs": secs,
            "cpu": {"process_secs": 2 * secs},
        },
        "engine_stats": stats,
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
                (d / "rows" / f"{name}.json").write_text(json.dumps(row(wps, binary)))
                lines.append(f"{name}\t{rd}\t{first}\t{binary}\t{cell}\t0")
    (d / "runs.tsv").write_text("\n".join(lines) + "\n")


class Measures(unittest.TestCase):
    def test_per_write_measures_the_gap_and_its_share(self):
        m = sft.measures(row(250_000.0))
        self.assertAlmostEqual(m["wall"], 4000.0)
        self.assertAlmostEqual(m["serial"], 500.0)
        self.assertAlmostEqual(m["gap"], 3500.0)
        self.assertAlmostEqual(m["gap_share"], 0.875)
        self.assertAlmostEqual(m["wal"], 100.0)
        self.assertAlmostEqual(m["mem"], 300.0)
        self.assertAlmostEqual(m["cpu"], 8000.0)
        self.assertAlmostEqual(m["group"], 4.0)
        self.assertAlmostEqual(m["wake"], 200.0)
        self.assertAlmostEqual(m["lock_wait"], 400.0)

    def test_untimed_or_partly_timed_rows_are_refused(self):
        r = row(1.0)
        r["engine_stats"]["wp_groups"] = 0
        with self.assertRaises(ValueError):
            sft.measures(r)
        r["engine_stats"]["wp_groups"] = 3
        with self.assertRaises(ValueError):
            sft.measures(r)

    def test_spin_shares_and_their_counts(self):
        self.assertIsNone(sft.spin(row(1.0)))
        s = sft.spin(row(1.0, "c", spun=(200, 600)))
        self.assertAlmostEqual(s["leader"], 200 / 250)
        self.assertAlmostEqual(s["follower"], 600 / 750)
        # Counters that do not cover every group and every write are refused.
        r = row(1.0, "c")
        r["engine_stats"]["hs_leader_parked"] += 1
        with self.assertRaises(ValueError):
            sft.spin(r)
        r = row(1.0, "c")
        r["engine_stats"]["hs_follower_parked"] -= 1
        with self.assertRaises(ValueError):
            sft.spin(r)


class Summary(unittest.TestCase):
    def test_ratios_per_order_the_floor_and_the_spin_shares(self):
        with tempfile.TemporaryDirectory() as d:
            make_job(
                d, [(100.0, 150.0), (100.0, 120.0), (110.0, 132.0), (100.0, 130.0)]
            )
            s = sft.summarise(sft.load(d))
        r = s["cells"]["R"]
        self.assertAlmostEqual(r["b_first"]["c_over_b"], 1.35)
        self.assertAlmostEqual(r["c_first"]["c_over_b"], 1.25)
        self.assertAlmostEqual(r["all"]["c_over_b"], 1.25)
        rt = s["cells"]["Rt"]["b_first"]
        self.assertAlmostEqual(rt["measures_c_over_b"]["wall"], (1 / 1.5 + 1 / 1.2) / 2)
        self.assertAlmostEqual(rt["spin_c"]["leader"], 0.8)
        self.assertAlmostEqual(rt["spin_c"]["follower"], 0.8)
        # The widest: C's writes/s in the b_first rounds, 150 and 132.
        self.assertAlmostEqual(s["noise_floor"], 18 / 141)

    def test_a_timed_c_row_without_spin_counters_is_refused(self):
        with tempfile.TemporaryDirectory() as d:
            make_job(d, [(100.0, 110.0)])
            p = Path(d) / "rows" / "r1-b-c-Rt.json"
            p.write_text(json.dumps(row(110.0, "b")))
            with self.assertRaises(ValueError):
                sft.summarise(sft.load(d))

    def test_an_unverified_row_is_refused_and_a_failed_run_listed(self):
        with tempfile.TemporaryDirectory() as d:
            make_job(d, [(100.0, 110.0)])
            tsv = Path(d) / "runs.tsv"
            tsv.write_text(
                tsv.read_text().replace(
                    "r1-b-c-S\t1\tb\tc\tS\t0", "r1-b-c-S\t1\tb\tc\tS\t1"
                )
            )
            self.assertEqual(sft.load(d)["failed"], ["r1-b-c-S"])
            p = Path(d) / "rows" / "r1-b-b-R.json"
            p.write_text(json.dumps(row(100.0, verified=N - 1)))
            with self.assertRaises(ValueError):
                sft.load(d)


class Baseline(unittest.TestCase):
    """The prediction's table of B, rebuilt from the Dec 16 B arm."""

    REPO = Path(__file__).resolve().parents[1]
    JOBS = ("49692223704", "49692243281", "49692262984")

    def test_the_b_table(self):
        import statistics

        pred = (
            self.REPO / "results/fillbench/2026-12-16-spin-handoff/prediction.md"
        ).read_text()
        runner = self.REPO / "results/fillbench/2026-12-16-pipelined-commit/runner"
        med = []
        for j in self.JOBS:
            rt = [
                r
                for r in sft.load(runner / j)["rows"]
                if r["cell"] == "Rt" and r["bin"] == "b"
            ]
            med.append(
                {
                    k: statistics.median(r["measures"][k] for r in rt)
                    for k in sft.MEASURES
                }
            )
        rows = {
            "wall, ns": ("wall", "{:.0f}"),
            "serial (lock held), ns": ("serial", "{:.0f}"),
            "gap (wall - serial), ns": ("gap", "{:.0f}"),
            "gap share of wall": ("gap_share", "{:.3f}"),
            "wake (after release), ns": ("wake", "{:.0f}"),
            "leader's lock wait, ns": ("lock_wait", "{:.0f}"),
            "process CPU, ns": ("cpu", "{:.0f}"),
            "records per group": ("group", "{:.2f}"),
        }
        for label, (k, fmt) in rows.items():
            cells = [fmt.format(m[k]) for m in med]
            line = next(x for x in pred.splitlines() if x.startswith(f"| {label} "))
            self.assertEqual([c.strip() for c in line.split("|")[2:5]], cells, label)
        flat = " ".join(pred.split())
        share = [m["gap_share"] for m in med]
        self.assertIn(f"from B's {min(share):.2f} to {max(share):.2f}", flat)
        per_group = [m["serial"] * m["group"] / 1000 for m in med]
        self.assertIn(
            f"{min(per_group):.1f} to {max(per_group):.0f} µs per group", flat
        )


def load_score():
    import importlib.util

    root = (
        Path(__file__).resolve().parents[1]
        / "results/fillbench/2026-12-16-spin-handoff"
    )
    spec = importlib.util.spec_from_file_location("sp_score", root / "score.py")
    m = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(m)
    return m


class Rule(unittest.TestCase):
    """The scorer's ranges, gates and merge rule on hand-made inputs."""

    X = {  # noqa: RUF012 (read only; tests copy it)
        "R": 1.2,
        "S": 1.2,
        "gap": 0.5,
        "gap_share_c": 0.15,
        "wake": 0.3,
        "serial": 1.0,
        "cpu": 1.4,
        "group": 1.0,
        "follower_spun": 0.8,
        "leader_spun": 0.9,
    }
    LOCAL = {  # noqa: RUF012
        "sim_scenarios_clean": True,
        "sim_controls_caught": True,
        "spin_control_caught": 8,
    }

    def test_each_prediction_reads_its_own_figure_and_range(self):
        s = load_score()
        self.assertTrue(all(s.verdicts(self.X, 0.05).values()))
        for n, (name, lo, hi) in s.RANGES.items():
            self.assertTrue(s.verdicts({**self.X, name: lo}, 0.05)[n])
            self.assertTrue(s.verdicts({**self.X, name: hi}, 0.05)[n])
            self.assertFalse(s.verdicts({**self.X, name: lo - 0.01}, 0.05)[n], name)
            self.assertFalse(s.verdicts({**self.X, name: hi + 0.01}, 0.05)[n], name)
        self.assertFalse(s.verdicts(self.X, 0.09)["11"])
        self.assertTrue(s.verdicts(self.X, 0.0899)["11"])

    def test_the_gates_and_the_merge_rule(self):
        s = load_score()
        job = {
            "noise_floor": 0.05,
            "orders": {o: dict(self.X) for o in s.ORDERS},
            "tests_passed": True,
            "job_rc": 0,
            "failed_runs": [],
        }
        jobs = {"a": job, "b": json.loads(json.dumps(job))}
        g = s.gates(jobs, self.LOCAL)
        self.assertTrue(all(g.values()))
        self.assertTrue(s.merges(jobs, g))
        low = json.loads(json.dumps(jobs))
        low["b"]["orders"]["c_first"]["R"] = 1.04
        self.assertFalse(s.merges(low, g))
        slow = json.loads(json.dumps(jobs))
        slow["a"]["orders"]["b_first"]["S"] = 0.94
        self.assertFalse(s.merges(slow, g))
        slow["a"]["orders"]["b_first"]["S"] = 0.96
        self.assertTrue(s.merges(slow, g))
        for name, local in (
            ("G2", {**self.LOCAL, "sim_scenarios_clean": False}),
            ("G2", {**self.LOCAL, "sim_controls_caught": False}),
            ("G3", {**self.LOCAL, "spin_control_caught": 0}),
        ):
            bad = s.gates(jobs, local)
            self.assertFalse(bad[name])
            self.assertFalse(s.merges(jobs, bad), name)
        for name, change in (
            ("G1", {"tests_passed": False}),
            ("G4", {"job_rc": 1}),
            ("G4", {"failed_runs": ["r1-b-c-S"]}),
        ):
            bad = s.gates({**jobs, "c": {**job, **change}}, self.LOCAL)
            self.assertFalse(bad[name], change)

    def test_a_test_log_passes_only_with_every_result_ok(self):
        s = load_score()
        self.assertTrue(
            s.log_says_passed("test result: ok. 3 passed\ntest result: ok. 1 passed\n")
        )
        self.assertFalse(
            s.log_says_passed("test result: ok. 3 passed\ntest result: FAILED.\n")
        )
        self.assertFalse(s.log_says_passed(""))


class Committed(unittest.TestCase):
    """The committed Dec 16 data, its scoring, and every figure the
    outcome and docs/fillbench.md type from it."""

    REPO = Path(__file__).resolve().parents[1]
    ROOT = REPO / "results/fillbench/2026-12-16-spin-handoff"

    def setUp(self):
        self.s = load_score()
        self.scored = json.loads((self.ROOT / "scored.json").read_text())
        self.outcome = (self.ROOT / "outcome.md").read_text()
        self.flat = " ".join(self.outcome.split())
        self.jobs = list(self.s.JOBS)

    def rows(self, job, cell, b=None):
        rs = sft.load(self.ROOT / "runner" / job)["rows"]
        return [r for r in rs if r["cell"] == cell and b in (None, r["bin"])]

    def figs(self, k):
        return [
            self.scored["jobs"][j]["orders"][o][k]
            for j in self.jobs
            for o in self.s.ORDERS
        ]

    def span(self, k, fmt=".3f"):
        v = self.figs(k)
        return f"{min(v):{fmt}} to {max(v):{fmt}}"

    def run_spins(self):
        """The spin shares of every single timed C run."""
        out = [r["spin"] for j in self.jobs for r in self.rows(j, "Rt", "c")]
        self.assertEqual(len(out), 4 * len(self.jobs))
        return out

    def round_span(self, cell):
        v = [
            x
            for j in self.jobs
            for x in sft.paired(self.rows(j, cell), lambda r: r["writes_per_sec"])
        ]
        return f"{min(v):.3f} to {max(v):.3f}"

    def timed_medians(self, b, f):
        import statistics

        return [
            statistics.median(f(r["measures"]) for r in self.rows(j, "Rt", b))
            for j in self.jobs
        ]

    def test_each_summary_regenerates_from_its_rows(self):
        for j in self.jobs:
            got = sft.summarise(sft.load(self.ROOT / "runner" / j))
            want = json.loads((self.ROOT / "runner" / j / "summary.json").read_text())
            self.assertEqual(json.loads(json.dumps(got)), want, j)

    def test_scored_regenerates(self):
        local = json.loads((self.ROOT / "local-checks.json").read_text())
        got = self.s.score(local)
        self.assertEqual(json.loads(json.dumps(got, sort_keys=True)), self.scored)
        self.assertTrue(self.scored["merges"])
        self.assertIn("The change merges by its rule.", self.outcome)

    def test_the_local_checks_come_from_their_logs(self):
        mac = self.ROOT / "mac"
        local = json.loads((self.ROOT / "local-checks.json").read_text())
        for t, n in local["spin_control_caught_by_test"].items():
            caught = 0
            for i in range(1, 11):
                log = (mac / f"{t}-{i}.txt").read_text()
                if "test result: FAILED" in log:
                    self.assertIn("a follower saw ready with no result", log)
                    caught += 1
                else:
                    self.assertIn("test result: ok.", log)
            self.assertEqual(caught, n, t)
        self.assertEqual(local["spin_control_caught"], 8)
        for i in (1, 2, 3):
            self.assertIn("test result: ok.", (mac / f"clean-{i}.txt").read_text())
        self.assertEqual(local["clean_passes"], 3)
        for sc in ("engine", "group-commit"):
            last = (mac / f"sim-{sc}.txt").read_text().strip().splitlines()[-1]
            self.assertEqual(last, "400 seeds, 0 failed: []")
            self.assertEqual(local["sim_scenarios"][sc], last)
        nc = (mac / "sim-negative-controls.txt").read_text()
        for name, n in local["sim_controls"].items():
            self.assertRegex(
                nc, rf"{name} \(\w[\w-]* scenario\): {n} failing seeds in 1..201"
            )
        self.assertEqual(sorted(local["sim_controls"].values()), [10, 10, 14, 31])
        self.assertIn("failing in 14, 31, 10 and 10 of 200 seeds", self.flat)
        self.assertIn(
            "failed in 8 of 10 runs at a 30 s budget and 8 of 10 at the default 50 µs",
            self.flat,
        )

    def test_the_jobs_table(self):
        for n, j in enumerate(self.jobs, 1):
            job = self.scored["jobs"][j]
            cpu = (
                job["cpu"]
                .replace("(R)", "")
                .replace(" 96-Core Processor", "")
                .replace(" 64-Core Processor", "")
            )
            row = f"| {n}   | {j} | {cpu:<18} | {100 * job['noise_floor']:.1f}%"
            self.assertIn(row, self.outcome)
            self.assertIn(f"| {job['job_rc']}             |", self.outcome)
        for j in self.jobs:
            log = (self.ROOT / "runner" / j / "logs" / "tests-c.txt").read_text()
            self.assertIn("test result: ok. 8 passed", log)
            crash = (
                self.ROOT / "runner" / j / "logs" / "tests-c-crash.txt"
            ).read_text()
            self.assertIn("test result: ok. 5 passed", crash)
            self.assertIn("test result: ok. 6 passed", crash)
            self.assertFalse(self.scored["jobs"][j]["failed_runs"])

    def test_the_figures_tables(self):
        for n, j in enumerate(self.jobs, 1):
            o = self.scored["jobs"][j]["orders"]

            def cell(k, o=o):
                return f"{o['b_first'][k]:.3f} / {o['c_first'][k]:.3f}"

            first = " | ".join(cell(k) for k in ("R", "S", "wall", "serial", "gap"))
            self.assertIn(f"| {n}   | {first} |", self.outcome)
            second = " | ".join(cell(k) for k in ("wake", "wal", "mem", "cpu"))
            self.assertIn(f"| {n}   | {second} | {cell('group')}     |", self.outcome)
            third = f"| {n}   | {cell('gap_share_c')}     | {cell('follower_spun')}"
            self.assertIn(third, self.outcome)
            self.assertIn(
                f"{cell('leader_spun')}                       |", self.outcome
            )

    def test_the_verdicts(self):
        jobs = self.scored["jobs"]
        held = {
            n: [jobs[j]["verdicts"][o][n] for j in self.jobs for o in self.s.ORDERS]
            for n in map(str, range(1, 12))
        }
        for n in ("2", "9", "10"):
            self.assertTrue(all(held[n]), n)
            self.assertRegex(
                self.outcome, rf"\n\| {n} +\|[^\n]*\| yes, on every job and order"
            )
        for n, word in (
            ("1", "above"),
            ("4", "below"),
            ("5", "below"),
            ("6", "below"),
            ("7", "above"),
            ("8", "above"),
        ):
            self.assertFalse(any(held[n]), n)
            name, lo, hi = self.s.RANGES[n]
            v = self.figs(name)
            self.assertTrue(
                all(x > hi for x in v) if word == "above" else all(x < lo for x in v), n
            )
            self.assertRegex(
                self.outcome,
                rf"\n\| {n} +\|[^\n]*\| no, {word} it on every job and order",
            )
        self.assertEqual(held["3"], [False, False, True, True, False, False])
        self.assertRegex(self.outcome, r"\n\| 3 +\|[^\n]*\| job 2 only")
        self.assertEqual(held["11"], [False, False, False, False, True, True])
        self.assertRegex(self.outcome, r"\n\| 11 +\|[^\n]*\| job 3 only")
        for n, (name, lo, hi) in self.s.RANGES.items():
            self.assertRegex(
                self.outcome,
                rf"\n\| {n} +\|[^\n]*\| {lo:.2f} to {hi:.2f} \| {self.span(name)} +\|",
            )
        floors = ", ".join(f"{100 * jobs[j]['noise_floor']:.1f}" for j in self.jobs)
        self.assertIn(f"| {floors}% |", self.outcome)

    def test_the_gates(self):
        for name in ("G1", "G2", "G3", "G4"):
            self.assertTrue(self.scored["gates"][name], name)
            self.assertRegex(self.outcome, rf"\| {name}   \| [^\n]*\| holds  ")

    def test_the_prose_figures(self):
        f = self.flat
        self.assertIn(
            f"fillrandom: {self.span('R')} times B's writes/s (medians per order; "
            f"single rounds {self.round_span('R')})",
            f,
        )
        self.assertIn(
            f"fillseq: {self.span('S')} times B's writes/s (medians per order; single "
            f"rounds {self.round_span('S')})",
            f,
        )
        floors = [self.scored["jobs"][j]["noise_floor"] for j in self.jobs]
        self.assertIn(
            f"fill noise floor ({100 * floors[0]:.1f}, {100 * floors[1]:.1f} and {100 * floors[2]:.1f}%)",
            f,
        )
        follower = self.figs("follower_spun")
        self.assertIn(f"in each order's median run, {100 * min(follower):.1f}% or", f)
        self.assertIn(f"{100 * min(follower):.1f}% or more of followers", f)
        self.assertIn(f"{100 * min(self.figs('leader_spun')):.1f}% of leaders", f)
        runs = self.run_spins()
        self.assertIn(
            f"(in every single run, {100 * min(x['follower'] for x in runs):.2f}% or more "
            f"of followers and {100 * min(x['leader'] for x in runs):.2f}% or more of leaders)",
            f,
        )
        self.assertEqual(f"{max(self.figs('leader_spun')):.3f}", "0.999")
        self.assertIn(f"almost disappears: {self.span('wake')} of B's", f)
        self.assertIn(f"gap between groups halves ({self.span('gap')} of B's)", f)
        self.assertIn(f"It fell to {self.span('serial')} of B's per write", f)
        self.assertIn(f"WAL time per write {self.span('wal')} of B's", f)
        self.assertIn(f"less time per write ({self.span('mem')})", f)
        self.assertIn(f"Process CPU per write was {self.span('cpu')} of B's", f)
        g = {
            b: [
                r["measures"]["group"] for j in self.jobs for r in self.rows(j, "Rt", b)
            ]
            for b in "bc"
        }
        self.assertIn(
            f"B's timed fillrandom groups held {min(g['b']):.2f} to {max(g['b']):.2f} records "
            f"and C's {min(g['c']):.2f} to {max(g['c']):.2f}",
            f,
        )

        def listed(values, fmt=".2f"):
            v = [f"{x:{fmt}}" for x in values]
            return f"{v[0]}, {v[1]} and {v[2]}"

        util = {
            b: self.timed_medians(b, lambda m: m["cpu"] / m["wall"] / 4) for b in "bc"
        }
        self.assertIn(
            f"on 4 vCPUs was {listed(util['c'])} for C against {listed(util['b'])} for B",
            f,
        )
        self.assertIn(
            f"about {min(util['c']):.2f} to {max(util['c']):.2f} of 4 vCPUs against "
            f"{min(util['b']):.2f} to {max(util['b']):.2f}",
            f,
        )
        for k in ("wall", "wake"):
            b, c = (
                self.timed_medians("b", lambda m, k=k: m[k]),
                self.timed_medians("c", lambda m, k=k: m[k]),
            )
            pairs = [f"{x:.0f} to {y:.0f}" for x, y in zip(b, c)]
            self.assertIn(f"{k} {pairs[0]}, {pairs[1]} and {pairs[2]}", f)
        j1 = self.jobs[0]
        b1 = [
            r["writes_per_sec"] for r in self.rows(j1, "R", "b") if r["round"] % 2 == 0
        ]
        c1 = [r["writes_per_sec"] for r in self.rows(j1, "R", "c")]
        self.assertIn(
            f"C-first rounds, {min(b1) / 1e3:.1f}k to {max(b1) / 1e3:.1f}k writes/s", f
        )
        self.assertIn(
            f"C's runs on that runner were {min(c1) / 1e3:.1f}k to {max(c1) / 1e3:.1f}k",
            f,
        )
        s1 = json.loads((self.ROOT / "runner" / j1 / "summary.json").read_text())
        w = s1["cells"]["R"]["c_first"]["writes_per_sec"]["b"]
        self.assertAlmostEqual(w["spread"], floors[0])
        o = self.scored["jobs"][j1]["orders"]["b_first"]["R"]
        self.assertEqual(min(self.figs("R")), o)
        self.assertIn(f"job 1, B first: {o:.3f} against {100 * floors[0]:.1f}%", f)

    def test_the_docs_section(self):
        docs = (self.REPO / "docs/fillbench.md").read_text()
        sec = docs[docs.index("### Spin, then park") : docs.index("## Results (Dec 7")]
        f = " ".join(sec.split())
        floors = sorted(100 * self.scored["jobs"][j]["noise_floor"] for j in self.jobs)
        self.assertIn(
            f"fillrandom ran at {self.span('R', '.2f')} times the build before it and fillseq at "
            f"{self.span('S', '.2f')} (medians per order); every gain is above its job's fill "
            f"noise floor ({floors[0]:.1f} to {floors[-1]:.1f}%)",
            f,
        )
        self.assertIn(
            f"{100 * min(self.figs('follower_spun')):.1f}% or more of followers", f
        )
        self.assertIn(
            f"({100 * min(x['follower'] for x in self.run_spins()):.2f}% or more in every run)",
            f,
        )
        self.assertIn(
            f"wake step fell to {self.span('wake', '.2f')} of its time per write", f
        )
        self.assertIn(f"gap between groups to {self.span('gap', '.2f')}", f)
        g = {
            b: [
                r["measures"]["group"] for j in self.jobs for r in self.rows(j, "Rt", b)
            ]
            for b in "bc"
        }
        self.assertIn(
            f"Groups grew from {min(g['b']):.2f} to {max(g['b']):.2f} records per run to "
            f"{min(g['c']):.2f} to {max(g['c']):.2f}",
            f,
        )
        self.assertIn(
            f"the lock was held {self.span('serial', '.2f')} as long per write", f
        )
        self.assertIn(f"CPU per write stayed at {self.span('cpu', '.2f')} of before", f)
        util = {
            b: self.timed_medians(b, lambda m: m["cpu"] / m["wall"] / 4) for b in "bc"
        }
        self.assertIn(
            f"kept {min(util['c']):.2f} to {max(util['c']):.2f} of the 4 vCPUs busy, against "
            f"{min(util['b']):.2f} to {max(util['b']):.2f}",
            f,
        )


if __name__ == "__main__":
    unittest.main()
