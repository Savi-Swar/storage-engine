"""docs/wal-out-of-lock.md states only what the committed exploration files
give: figures.py recomputes every number from explore/, figures.json is
its output, and each figure appears in the note where it is claimed."""

import importlib.util
import json
import re
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
RES = ROOT / "results/fillbench/2026-12-29-wal-out-of-lock"
NOTE = (ROOT / "docs/wal-out-of-lock.md").read_text()

spec = importlib.util.spec_from_file_location("wal_figures", RES / "figures.py")
fig = importlib.util.module_from_spec(spec)
spec.loader.exec_module(fig)
F = fig.figures()
JOBS = [F["jobs"][j] for j in fig.JOBS]


def flat(text: str) -> str:
    return " ".join(text.split())


N = flat(NOTE)


def three(values, fmt="{:.3f}") -> str:
    a, b, c = (fmt.format(v) for v in values)
    return f"{a}, {b} and {c}"


class Note(unittest.TestCase):
    def test_figures_json_is_figures_py_output(self):
        self.assertEqual(json.loads((RES / "figures.json").read_text()), F)

    def test_every_job_ran_the_committed_script_at_c_and_exited_0(self):
        for j in JOBS:
            self.assertEqual(
                (j["rc"], j["commit"], j["script_is_explore_job_sh"]), (0, F["c"], True)
            )
            self.assertEqual(j["filesystem"], "ext4")
        self.assertIn(F["c"], N)
        self.assertIn(F["b"], N)
        self.assertIn("UNSCORED exploration", N)
        self.assertIn("profile/try-walout", N)

    def test_result_table_rows(self):
        cpus = ["Intel Xeon 6975P-C", "Intel Xeon Platinum 8573C", "AMD EPYC 9V74"]
        for i, (j, cpu) in enumerate(zip(JOBS, cpus), 1):
            fr = ", ".join(f"{x:.3f}" for x in j["fillrandom_c_over_b"])
            row = f"| job-{i}, offload {j['run']} | {cpu} | {fr} | {j['fillseq_c_over_b']:.3f} |"
            self.assertIn(row, NOTE)
            self.assertIn(cpu.split()[-1].upper(), j["cpu"].upper())

    def test_rounds_and_range(self):
        self.assertEqual((F["rounds"], F["rounds_below_1"]), (9, 9))
        self.assertIn(
            f"All {F['rounds_below_1']} fillrandom rounds were below 1**, from "
            f"{F['fillrandom_min']:.3f} to {F['fillrandom_max']:.3f}",
            N,
        )

    def test_mechanism_checks(self):
        self.assertTrue(F["mechanism_held_every_job"])
        held_c = three([j["timed_c"]["lock_held_us"] for j in JOBS])
        held_b = ", ".join(f"{j['timed_b']['lock_held_us']:.3f}" for j in JOBS)
        self.assertIn(
            f"held {held_c} µs (main: {held_b}), which is {three([j['lock_held_ratio'] for j in JOBS])} of main",
            N,
        )
        wait_c = three([j["timed_c"]["lock_wait_us"] for j in JOBS])
        wait_b = ", ".join(f"{j['timed_b']['lock_wait_us']:.3f}" for j in JOBS)
        self.assertIn(
            f"waited on {wait_c} µs (main: {wait_b}), which is {three([j['lock_wait_ratio'] for j in JOBS])} of main",
            N,
        )

    def test_microbench_table(self):
        for i, j in enumerate(JOBS, 1):
            p = j["pwrite_us"]
            self.assertIn(
                f"| job-{i} | {p['1']:.3f} | {p['4']:.3f} | {p['8']:.3f} |", NOTE
            )
            self.assertGreater(p["4"], p["1"])

    def test_cost_sentences(self):
        self.assertIn(
            f"WAL time rose {three([j['wal_ratio'] for j in JOBS], '{:.2f}')} times", N
        )
        rb = three([j["timed_b"]["records_per_group"] for j in JOBS])
        rc = three([j["timed_c"]["records_per_group"] for j in JOBS])
        self.assertIn(f"Groups fell from {rb} records to {rc}.", N)
        self.assertIn(
            f"spent {three([j['timed_c']['turn_us'] for j in JOBS])} µs per write waiting",
            N,
        )
        cpu = three([j["cpu_rise_pct"] for j in JOBS], "{}%")
        self.assertIn(f"Process CPU rose {cpu}.", N)

    def test_setup_facts_come_from_the_script_and_runners(self):
        st = F["setup"]
        words = {1: "One", 2: "Two", 3: "Three", 4: "Four", 5: "Five"}
        nproc = {j["nproc"] for j in JOBS}
        self.assertEqual(len(nproc), 1)
        self.assertIn(
            f"{words[F['job_count']]} offload jobs, each on a {nproc.pop()}-vCPU "
            "GitHub runner with an ext4 disk.",
            N,
        )
        self.assertIn(
            f"({st['records']:,} records of {st['value_size']} B, "
            f"{st['threads']} threads, seed {st['seed']}) for {st['rounds']} rounds "
            "in alternating order",
            N,
        )
        t = st["pwrite_threads"]
        self.assertIn(
            f"{st['pwrite_writes']:,} writes of {st['pwrite_record_bytes']} B to one "
            f"file from {t[0]}, {t[1]} and {t[2]} threads",
            N,
        )
        self.assertIn(f"summed over all {st['threads']} writers", N)
        self.assertTrue(F["records_constant_is_the_scripts"])
        self.assertTrue(all(j["rows_match_setup"] for j in JOBS))
        self.assertEqual(F["rounds"], F["job_count"] * st["rounds"])

    def test_the_plans_bounds_and_kill_rule(self):
        b = F["bounds"]
        self.assertTrue(F["bounds_match_plan"])
        self.assertIn(
            f"C's lock held per write at most {b['lock_held_bound']} of main's, "
            f"and its leader lock wait per write at most {b['lock_wait_bound']} of "
            f"main's) and the merge rule M1 fails (paired fillrandom median at least "
            f"{b['m1_median']}, with at least {b['m1_above']} rounds above 1)",
            N,
        )
        self.assertIn(
            f"inside the plan's bounds of {b['lock_held_bound']} and "
            f"{b['lock_wait_bound']}",
            N,
        )
        self.assertIn(f"cannot reach M1's {b['m1_median']}", N)
        self.assertEqual(F["fillrandom_max"] < 1, True)
        self.assertIn("results/fillbench/2026-12-29-wal-out-of-lock/plan.md", N)
        plan = (RES / "plan.md").read_text()
        for t in ("2026-12-29T23:19:08Z", "2026-12-29T23:19:25Z", "Control: go."):
            self.assertIn(t, plan)

    def test_the_attempt_count_agrees_with_the_readme(self):
        self.assertIn(
            "The README counts only scored attempts at the 500k writes/s row (PR 170 "
            "and PR 194) and calls unscored work exploration, as it does the Dec 22 "
            "jobs; this is exploration in that count, not a third attempt",
            N,
        )
        readme = flat((ROOT / "README.md").read_text())
        self.assertIn("one scored attempt (PR 170)", readme)
        self.assertIn("second scored attempt on Dec 24 (PR 194)", readme)
        self.assertIn("not as an attempt at the row ([PR 201]", readme)
        self.assertIn("then exploration (6 unscored jobs)", readme)
        self.assertIn(
            "an unscored exploration on Dec 29, the WAL write outside the writer lock "
            "(no prediction, not counted as an attempt)",
            readme,
        )
        self.assertNotIn("third attempt", readme)

    def test_the_microbench_caveat_stands(self):
        """The Python microbench cannot separate the kernel's lock from the
        interpreter's; the note must keep saying so."""
        for phrase in (
            "A likely cause, not measured here: on Linux, ext4",
            "The microbenchmark is consistent with that but cannot show it.",
            (
                "it runs Python threads, which share one interpreter lock, and "
                "each write also takes a Python lock."
            ),
            (
                "would not have stayed flat even if the kernel wrote in parallel. "
                "The verdict does not rest on it."
            ),
            "The engine's own counters show where the time went.",
        ):
            self.assertIn(phrase, N)

    def test_direction_words_follow_the_figures(self):
        self.assertTrue(all(j["pwrite_rose_1_to_4"] for j in JOBS))
        self.assertIn("Its time per write rose from 1 thread to 4 on every runner", N)
        self.assertTrue(
            all(
                j["timed_c"]["records_per_group"] < j["timed_b"]["records_per_group"]
                for j in JOBS
            )
        )
        self.assertTrue(all(j["wal_ratio"] > 1 and j["cpu_rise_pct"] > 0 for j in JOBS))

    def test_no_number_in_the_note_is_unaccounted_for(self):
        """Every decimal in the note is one of the figures."""
        known = set()

        def add(v):
            if isinstance(v, dict):
                for x in v.values():
                    add(x)
            elif isinstance(v, list):
                for x in v:
                    add(x)
            elif isinstance(v, float):
                known.update({f"{v:.3f}", f"{v:.2f}"})

        # Measured figures at the precision the note gives them; the plan's
        # bounds exactly as stated, never a measured figure rounded to them.
        add(F["jobs"])
        add([F["fillrandom_min"], F["fillrandom_max"]])
        known.update(str(v) for k, v in F["bounds"].items() if isinstance(v, float))
        for d in re.findall(r"\b\d+\.\d+\b", NOTE):
            self.assertIn(d, known, d)


if __name__ == "__main__":
    unittest.main()
