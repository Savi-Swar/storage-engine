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
                known.update({f"{v:.3f}", f"{v:.2f}", f"{v:.1f}"})

        add(F)
        for d in re.findall(r"\b\d+\.\d+\b", NOTE):
            self.assertIn(d, known, d)


if __name__ == "__main__":
    unittest.main()
