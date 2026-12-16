"""The block-cache shard measurement, read from its committed rows:
summaries and scored.json regenerate, the scorer refuses job folders that
are not what it says, and the outcome's numbers are the rows' numbers."""

import importlib.util
import json
import shutil
import sys
import tempfile
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
RUN = ROOT / "results/2026-12-16-shard-e-measure"
sys.path.insert(0, str(ROOT / "scripts"))
import shard_measure_table as sm  # noqa: E402

spec = importlib.util.spec_from_file_location("shard_e_score", RUN / "score.py")
score = importlib.util.module_from_spec(spec)
spec.loader.exec_module(score)

SIX = "49812470106", "49812653828"  # E8, E4 on the Xeon 6975P-C
E8 = "49812470106", "49812563402"
E = E8 + ("49812653828", "49812748295")
C = "49812839610", "49815047292"


def flat(path):
    return " ".join(path.read_text().split())


class Committed(unittest.TestCase):
    def setUp(self):
        self.scored = json.loads((RUN / "scored.json").read_text())
        self.jobs = self.scored["jobs"]
        self.outcome = flat(RUN / "outcome.md")

    def ratio_range(self, jobs, k):
        v = [r for j in jobs for r in self.jobs[j][k]["s64_over_s16"]]
        return f"{min(v):.2f}x to {max(v):.2f}x"

    def arm_range(self, jobs, k, fmt, arms=("s16", "s64")):
        v = [m[a] for j in jobs for m in self.jobs[j][k]["medians"].values() for a in arms]
        return f"{min(v):{fmt}} to {max(v):{fmt}}"

    def test_each_summary_regenerates_from_its_rows(self):
        for job in score.JOBS:
            d = RUN / "runner" / job
            with self.subTest(job=job):
                self.assertEqual(json.loads(json.dumps(sm.summarise(sm.load(d)))), json.loads((d / "summary.json").read_text()))

    def test_scored_json_regenerates(self):
        self.assertEqual(json.loads(json.dumps(score.score())), self.scored)

    def test_every_job_ran_the_pushed_commit(self):
        self.assertEqual(sorted(score.JOBS), sorted(E + C))
        for job, (cell, _) in score.JOBS.items():
            with self.subTest(job=job):
                d = RUN / "runner" / job
                self.assertEqual(len(list((d / "rows").glob(f"*-{cell}.json"))), 12)
                self.assertEqual(json.loads((d / "offload.json").read_text()), {**json.loads((d / "offload.json").read_text()), "rc": 0, "commit": score.COMMIT})
        self.assertIn(f"commit `{score.COMMIT[:7]}`", self.outcome)

    def test_the_prediction_verdicts(self):
        p = self.scored["predictions"]
        self.assertEqual(p["P1"], {j: True for j in E8})
        self.assertEqual(p["P2"], {j: False for j in E8})
        self.assertEqual(p["P3"], {
            "Intel(R) Xeon(R) 6975P-C": True,
            "AMD EPYC 9V74 80-Core Processor": None,
            "AMD EPYC 7763 64-Core Processor": None,
        })
        for k, js in (("P4", E + C), ("P5", E), ("P6", E), ("P7", E + C), ("P8", E), ("P9", C)):
            self.assertEqual(p[k], {j: True for j in js}, k)
        self.assertIn("**no, 0 of 2** (0.96x to 0.98x)", self.outcome)
        self.assertEqual(self.ratio_range(E8, "runq_ns_per_op"), "0.96x to 0.98x")

    def test_no_compaction_ran_in_an_e_run_phase(self):
        for j in E:
            self.assertEqual(self.jobs[j]["run_phase_compactions"], [0], j)
        self.assertIn("2 flushes, 0 compactions, 0 trivial moves in every E run", self.outcome)
        for j in E:
            for p in (RUN / "runner" / j / "rows").glob("*.json"):
                r = json.loads(p.read_text())
                self.assertEqual(r["engine_stats"]["flushes"] - r["load"]["engine_stats_after_settle"]["flushes"], 2, p.name)

    def test_the_outcome_numbers(self):
        o = self.outcome
        rows = {
            "49812470106": ("Xeon 6975P-C", "E8"),
            "49812563402": ("AMD EPYC 9V74", "E8"),
            "49812653828": ("Xeon 6975P-C", "E4"),
            "49812748295": ("AMD EPYC 7763", "E4"),
        }
        for j, (cpu, cell) in rows.items():
            f = lambda k: ", ".join(f"{r:.2f}x" for r in sorted(self.jobs[j][k]["s64_over_s16"]))
            fl = lambda k: f"{100 * self.jobs[j][k]['floor']:.1f}%"
            self.assertIn(f"| {j} | {cpu} | {cell} | {f('p99_scan')} | {f('p99_insert')} | {fl('p99_scan')}, {fl('p99_insert')} |", o)
        self.assertIn(f"scan p99 {self.ratio_range(SIX[:1], 'p99_scan')} and its insert p99 {self.ratio_range(SIX[:1], 'p99_insert')}", o)
        self.assertIn(f"in any E job ({self.ratio_range(E, 'rate')})", o)
        self.assertIn(f"blocks looked up per scan: {self.arm_range(E, 'blocks_per_scan', '.2f')};", o)
        self.assertIn(f"scan hit rate: {self.arm_range(E, 'scan_hit_rate', '.3f')};", o)
        self.assertIn(f"evictions per operation: {self.arm_range(E, 'evictions_per_op', '.2f')}, ratio {self.ratio_range(E, 'evictions_per_op')}", o)
        self.assertIn(f"(0.99x to 1.02x)", o)
        self.assertEqual(self.ratio_range(E[2:], "p99_insert"), "0.99x to 1.02x")
        self.assertIn(f"{self.ratio_range(E + C, 'contended_per_1k')} of `s16`'s, in all 6 jobs", o)
        self.assertIn(f"(run-queue share {self.arm_range(E8, 'runq_share', '.3f')})", o)
        self.assertIn(f"cut C's read p99 to {self.ratio_range(C, 'p99_read')} of 16 shards' "
                      f"({self.arm_range(C, 'p99_read', '.1f', ('s16',))} us down to {self.arm_range(C, 'p99_read', '.1f', ('s64',))} us)", o)
        self.assertIn(f"stayed at {self.arm_range(C, 'point_hit_rate', '.3f')} and throughput did not change beyond its floor ({self.ratio_range(C, 'rate')})", o)
        for j in C:
            self.assertEqual(self.jobs[j]["cpu"], "AMD EPYC 7763 64-Core Processor")

    def test_e8_over_e4_on_the_6975p_c(self):
        e8, e4 = (self.jobs[j] for j in SIX)
        cells = {}
        for k in ("p99_scan", "p99_insert", "wait_ns_per_op"):
            for a in ("s16", "s64"):
                hi = [m[a] for m in e8[k]["medians"].values()]
                lo = [m[a] for m in e4[k]["medians"].values()]
                cells[k, a] = f"{min(hi) / max(lo):.2f}x to {max(hi) / min(lo):.2f}x"
        for k, name in (("p99_scan", "scan p99"), ("p99_insert", "insert p99"), ("wait_ns_per_op", "shard-lock wait per operation")):
            self.assertIn(f"| {name} | {cells[k, 's16']} | {cells[k, 's64']} |", self.outcome)
        lo = cells["p99_scan", "s16"].split(" to ")[0]
        hi = cells["p99_insert", "s64"].split(" to ")[1]
        self.assertIn(f"E's p99s at 4 threads are {lo} to {hi} lower than at 8", self.outcome)
        e8s = [m[a] for j in E8 for m in self.jobs[j]["p99_scan"]["medians"].values() for a in ("s16", "s64")]
        e4s = [m[a] for j in E[2:] for m in self.jobs[j]["p99_scan"]["medians"].values() for a in ("s16", "s64")]
        self.assertIn(f"scan p99 was {min(e8s):,.0f} to {max(e8s):,.0f} us at E8 and {min(e4s):,.0f} to {max(e4s):,.0f} us at E4", self.outcome)
        e8i = [m[a] for j in E8 for m in self.jobs[j]["p99_insert"]["medians"].values() for a in ("s16", "s64")]
        e4i = [m[a] for j in E[2:] for m in self.jobs[j]["p99_insert"]["medians"].values() for a in ("s16", "s64")]
        self.assertIn(f"insert p99 was {min(e8i):,.0f} to {max(e8i):,.0f} us at E8 and {min(e4i):,.0f} to {max(e4i):,.0f} us at E4", self.outcome)


def runs(jobs):
    for j in jobs:
        for p in sorted((RUN / "runner" / j / "rows").glob("*.json")):
            cell = p.stem.split("-")[-1]
            shards = int(p.stem.split("-")[2][1:])
            r = json.loads(p.read_text())
            yield j, p.stem, r, sm.figures(cell, shards, r)


class SingleRuns(unittest.TestCase):
    def setUp(self):
        self.outcome = flat(RUN / "outcome.md")

    def span(self, jobs, k, fmt, arm=None):
        v = [f[k] for j, n, r, f in runs(jobs) if arm is None or n.split("-")[2] == arm]
        return f"{min(v):{fmt}} to {max(v):{fmt}}"

    def test_the_medians_sentence_and_single_run_spreads(self):
        self.assertIn("every figure below is a median of one arm in one run order (3 runs)", self.outcome)
        self.assertIn(f"scan hit rate {self.span(E, 'scan_hit_rate', '.3f')} and evictions per operation "
                      f"{self.span(E, 'evictions_per_op', '.2f')} across all E runs, E8 scan p99 "
                      f"{self.span(E8, 'p99_scan', ',.0f')} us, and C read p99 {self.span(C, 'p99_read', '.1f', 's16')} us "
                      f"with 16 shards and {self.span(C, 'p99_read', '.1f', 's64')} us with 64", self.outcome)

    def test_the_three_odd_runs_followed_a_five_compaction_load(self):
        odd = {(j, n) for j, n, r, f in runs(E) if f["scan_hit_rate"] > 0.64}
        self.assertEqual(odd, {("49812470106", "r5-s16-s64-E8"), ("49812563402", "r5-s16-s64-E8"), ("49812653828", "r6-s64-s64-E4")})
        loads = {(j, n): r["load"]["engine_stats_after_settle"]["compactions"] for j, n, r, f in runs(E)}
        for k, v in loads.items():
            self.assertEqual(v == 5, k in odd, k)
        self.assertEqual({v for (j, n), v in loads.items() if j == "49812748295"}, {6, 8})
        hit = [f["scan_hit_rate"] for j, n, r, f in runs(E) if (j, n) in odd]
        ev = [f["evictions_per_op"] for j, n, r, f in runs(E) if (j, n) in odd]
        self.assertIn(f"Their scan hit rate is {min(hit):.3f} to {max(hit):.3f} and they evict {min(ev):.2f} to {max(ev):.2f} times per operation", self.outcome)
        self.assertIn("ran 5 compactions where every other load in those jobs ran 6", self.outcome)

    def test_the_7763_e4_job_has_three_eviction_levels_with_both_arms(self):
        rows = [(n.split("-")[2], r["load"]["engine_stats_after_settle"]["compactions"], f) for j, n, r, f in runs(["49812748295"])]
        levels = {}
        for arm, loads, f in rows:
            levels.setdefault(round(f["evictions_per_op"], 2), []).append((arm, loads, f["scan_hit_rate"]))
        self.assertEqual(sorted(levels), [5.23, 5.28, 5.34])
        for lv, xs in levels.items():
            self.assertEqual({a for a, _, _ in xs}, {"s16", "s64"}, lv)
        self.assertEqual({lo for _, lo, _ in levels[5.23]}, {8})
        self.assertEqual(len(levels[5.23]), 3)
        self.assertEqual({lo for lv in (5.28, 5.34) for _, lo, _ in levels[lv]}, {6})
        low = [h for lv in (5.23, 5.34) for _, _, h in levels[lv]]
        mid = [h for _, _, h in levels[5.28]]
        o = self.outcome
        self.assertIn("evictions per operation sat at three levels, 5.23 (the three runs after a load with 8 compactions), 5.28 and 5.34, and each level had runs of both arms", o)
        self.assertIn(f"Scan hit rate was {min(low):.3f} to {max(low):.3f} at the 5.23 and 5.34 levels and {min(mid):.3f} to {max(mid):.3f} at 5.28, again in both arms", o)
        self.assertNotIn("moved both arms' hit rate and evictions the same way", o)

    def test_the_wait_per_contended_acquisition_table(self):
        import statistics
        for j in E + C:
            per = {}
            for _, n, r, f in runs([j]):
                c = r["run"]["cache_stats"]["block"]
                per.setdefault(n.split("-")[2], []).append((sum(c["contended_wait_ns"]) / sum(c["contended"]) / 1000, sum(c["contended"]) / r["ops"]))
            w = [statistics.median(x[0] for x in per[a]) for a in ("s16", "s64")]
            q = [statistics.median(x[1] for x in per[a]) for a in ("s16", "s64")]
            with self.subTest(job=j):
                self.assertRegex(self.outcome, rf"\| {j} \| \w+ \| [^|]+ \| {w[0]:.1f}, {w[1]:.1f} \| {q[0]:.3f}, {q[1]:.3f} \|")
        self.assertIn("a quarter as many waits, each 2.6x to 3.2x as long", self.outcome)

    def test_the_table_cache_is_held_more_often_than_the_block_cache_in_c(self):
        for j, n, r, f in runs(C):
            if n.split("-")[2] != "s64":
                continue
            t = sum(r["run"]["cache_stats"]["table"]["contended"])
            b = sum(r["run"]["cache_stats"]["block"]["contended"])
            self.assertEqual(r["run"]["cache_stats"]["table"]["shards"], 16)
            self.assertGreater(t, b, n)

    def test_inference_is_marked_and_the_prediction_is_corrected(self):
        self.assertIn("That this extra tail is waiting for a CPU is an inference", self.outcome)
        self.assertIn("I infer, without a per-operation measurement, that E at 8 client threads", self.outcome)
        self.assertNotIn("Most of E's tail at 8 threads is waiting for a CPU", self.outcome)
        old = flat(ROOT / "results/2026-12-12-block-cache-shards/outcome.md")
        self.assertIn("rose to 1.66x (`s64`) and 2.29x (`s256`)", old)
        self.assertIn("1.66x and 3.80x are 64 shards; 2.29x and 7.22x are 256 shards", self.outcome)


class Refusals(unittest.TestCase):
    """The scorer's checks fail on a tampered copy of one job."""

    JOB = "49812470106"

    def tampered(self, change):
        d = Path(tempfile.mkdtemp())
        self.addCleanup(shutil.rmtree, d)
        shutil.copytree(RUN / "runner" / self.JOB, d / self.JOB)
        change(d / self.JOB)
        return d

    def refuses(self, change):
        d = self.tampered(change)
        with self.assertRaises(ValueError):
            score.score(d, {self.JOB: score.JOBS[self.JOB]})

    def test_untampered_copy_scores(self):
        d = self.tampered(lambda j: None)
        self.assertIn(self.JOB, score.score(d, {self.JOB: score.JOBS[self.JOB]})["jobs"])

    def test_another_cpu(self):
        def f(j):
            p = j / "machine.txt"
            p.write_text(p.read_text().replace("Xeon(R) 6975P-C", "Xeon(R) Platinum 8573C"))
        self.refuses(f)

    def test_a_failed_run(self):
        def f(j):
            p = j / "runs.tsv"
            lines = p.read_text().splitlines()
            cols = lines[1].split("\t")
            cols[4] = "1"
            lines[1] = "\t".join(cols)
            p.write_text("\n".join(lines) + "\n")
        self.refuses(f)

    def test_a_row_with_another_shard_count(self):
        def f(j):
            p = j / "rows" / "r1-s16-s64-E8.json"
            r = json.loads(p.read_text())
            r["block_cache_shards"] = 16
            p.write_text(json.dumps(r))
        self.refuses(f)

    def test_an_edited_summary(self):
        def f(j):
            p = j / "summary.json"
            s = json.loads(p.read_text())
            s["floors"]["p99_scan"] = 0.5
            p.write_text(json.dumps(s))
        self.refuses(f)

    def test_another_commit(self):
        def f(j):
            p = j / "offload.json"
            o = json.loads(p.read_text())
            o["commit"] = "0" * 40
            p.write_text(json.dumps(o))
        self.refuses(f)


if __name__ == "__main__":
    unittest.main()
