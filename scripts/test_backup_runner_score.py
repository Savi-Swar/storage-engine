"""Tests for results/backup-runner/2026-12-23-scored/score.py, the backup
runner measurement's scorer, on the committed exploratory cold records and
on copies of them with one field changed."""

import copy
import importlib.util
import json
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
RUN = ROOT / "results/backup-runner/2026-12-23-scored"
EXPLORE = ROOT / "results/backup-runner/2026-12-23-explore"
spec = importlib.util.spec_from_file_location("backup_runner_score", RUN / "score.py")
score = importlib.util.module_from_spec(spec)
spec.loader.exec_module(score)

COLD = [
    json.loads(next((EXPLORE / run / "bench-cold").glob("*.json")).read_text())
    for run in ("51441132457", "51441172551")
]


def write_runs(root, records, source_bytes=None):
    """records: {attempt: [record per round]}; writes job.sh's layout."""
    for att, recs in records.items():
        d = Path(root) / att
        (d / "bench").mkdir(parents=True)
        sb = recs[0]["backup"]["bytes"] if source_bytes is None else source_bytes
        if sb != "absent":
            (d / "job.txt").write_text(f"cleanup_secs 1\nsource_rows 1 source_bytes {sb} source_tables 1 source_secs 1\n")
        for i, rec in enumerate(recs, 1):
            (d / "bench" / f"round{i}").mkdir()
            (d / "bench" / f"round{i}" / "rec.json").write_text(json.dumps(rec))


def study(runners=4, rounds=3):
    return {f"5100000000{j}": [copy.deepcopy(COLD[j % 2]) for _ in range(rounds)] for j in range(runners)}


def scale_rate(rec, step, factor):
    """Scale one step's time so its rate changes by `factor`, keeping the
    progress series and the ceiling ratio consistent."""
    r = rec[step]
    r["secs"] /= factor
    r["trace"]["copy_secs"] /= factor
    r["trace"]["progress"] = [[t / factor, b] for t, b in r["trace"]["progress"]]
    rec[f"{step}_mib_s"] *= factor
    rec["ceiling"][f"{step}_over_ceiling"] *= factor


def scored(records, **kw):
    with tempfile.TemporaryDirectory() as t:
        write_runs(t, records, **kw)
        return score.score(score.rounds_of(t))


class Explore(unittest.TestCase):
    def test_copies_of_the_exploratory_rounds_meet_every_claim(self):
        out = scored(study())
        self.assertEqual(out["n_rounds"], 12)
        self.assertEqual(out["verdicts"], dict.fromkeys(["C1", "C2", "C3", "C4", "C5", "C6", "C7", "all"], "met"))
        self.assertTrue(out["drops_complete"])
        self.assertAlmostEqual(out["row_1tb"]["projected_minutes"]["backup"], 99.3, delta=0.5)
        self.assertAlmostEqual(out["row_1tb"]["projected_minutes"]["restore"], 101.1, delta=0.5)

    def test_last_quarter_rate(self):
        rep = {"bytes": 100 * score.MIB, "trace": {"progress": [[1, 25 * score.MIB], [2, 50 * score.MIB], [3, 74 * score.MIB], [4, 100 * score.MIB]]}}
        self.assertAlmostEqual(score.last_quarter_mib_s(rep), 26.0)
        rep["trace"]["progress"] = [[5, 100 * score.MIB]]
        self.assertAlmostEqual(score.last_quarter_mib_s(rep), 20.0)


class Calling(unittest.TestCase):
    def test_too_few_rounds_or_runners_is_not_called(self):
        recs = study(runners=4, rounds=2)
        recs.pop(next(iter(recs)))
        out = scored(recs)  # 3 runners x 2 rounds = 6 rounds
        self.assertFalse(out["called"])
        self.assertEqual(set(out["verdicts"].values()), {"not called"})
        self.assertEqual(out["row_1tb"]["status"], "not measured")
        recs = study(runners=2, rounds=5)  # 10 rounds on 2 runners
        self.assertFalse(scored(recs)["called"])

    def test_nine_rounds_on_three_runners_is_called(self):
        out = scored(study(runners=3))
        self.assertTrue(out["called"])
        self.assertEqual(out["verdicts"]["all"], "met")

    def test_c7_needs_three_full_runners(self):
        recs = study(runners=4)
        for att in list(recs)[:2]:
            recs[att].pop()
        out = scored(recs)  # 10 rounds, 2 full runners
        self.assertTrue(out["called"])
        self.assertEqual(out["verdicts"]["C7"], "not called")
        self.assertEqual(out["verdicts"]["all"], "missed")


class Claims(unittest.TestCase):
    def median_to(self, step, target):
        recs = study()
        for rs in recs.values():
            for r in rs:
                scale_rate(r, step, target / r[f"{step}_mib_s"])
        return scored(recs)

    def test_c1_c2_band_edges(self):
        for step, claim, band in (("backup", "C1", score.C1_BAND), ("restore", "C2", score.C2_BAND)):
            self.assertEqual(self.median_to(step, band[0])["verdicts"][claim], "met")
            self.assertEqual(self.median_to(step, band[1])["verdicts"][claim], "met")
            self.assertEqual(self.median_to(step, band[0] - 0.1)["verdicts"][claim], "missed")
            self.assertEqual(self.median_to(step, band[1] + 0.1)["verdicts"][claim], "missed")

    def one_round(self, edit, **kw):
        recs = study()
        edit(recs[next(iter(recs))][1])
        return scored(recs, **kw)["verdicts"]

    def test_c3_one_round_under_the_ceiling_bar(self):
        def at(x, key):
            def edit(r):
                r["ceiling"][key] = x
            return edit
        for key in ("backup_over_ceiling", "restore_over_ceiling"):
            self.assertEqual(self.one_round(at(score.C3_MIN, key))["C3"], "met")
            self.assertEqual(self.one_round(at(score.C3_MIN - 0.001, key))["C3"], "missed")

    def test_c4_crc_io_and_pause(self):
        def crc(r):
            ph = r["backup"]["trace"]["phases"]
            ph["crc_secs"] = 0.03 * sum(ph.values()) / 0.97
        def io(r):
            ph = r["backup"]["trace"]["phases"]
            ph["write_secs"] += 0.2 * sum(ph.values())
        def pause(r):
            r["backup"]["pause_secs"] = score.C4_PAUSE_MAX + 0.001
        def pause_edge(r):
            r["backup"]["pause_secs"] = score.C4_PAUSE_MAX
        for edit in (crc, io, pause):
            v = self.one_round(edit)
            self.assertEqual((v["C4"], v["all"]), ("missed", "missed"), edit.__name__)
            self.assertEqual(v["C3"], "met")
        self.assertEqual(self.one_round(pause_edge)["C4"], "met")

    def test_c5_sizes(self):
        def verify(r):
            r["verify"]["bytes"] += 1
        def files(r):
            r["restore"]["files"] += 1
        def ceiling(r):
            r["ceiling"]["after"]["bytes"] -= 1
        for edit in (verify, files, ceiling):
            self.assertEqual(self.one_round(edit)["C5"], "missed", edit.__name__)
        recs = study()
        self.assertEqual(scored(recs, source_bytes=COLD[0]["backup"]["bytes"] + 1)["verdicts"]["C5"], "missed")
        self.assertEqual(scored(study(), source_bytes="absent")["verdicts"]["C5"], "missed")

    def test_c6_slow_last_quarter(self):
        def slow(step, factor):
            def edit(r):
                rep = r[step]
                total, pts = rep["bytes"], rep["trace"]["progress"]
                k = max(i for i, (t, b) in enumerate(pts) if b < 0.75 * total)
                t0 = pts[k][0]
                rep["trace"]["progress"] = [p if i <= k else [t0 + (p[0] - t0) * factor, p[1]] for i, p in enumerate(pts)]
            return edit
        for step in ("backup", "restore"):
            v = self.one_round(slow(step, 3.0))
            self.assertEqual(v["C6"], "missed", step)
        self.assertEqual(self.one_round(slow("backup", 1.0))["C6"], "met")

    def test_c7_one_slow_round_on_one_runner(self):
        for step in ("backup", "restore"):
            for factor, want in ((0.79, "missed"), (0.81, "met")):
                recs = study()
                scale_rate(recs[next(iter(recs))][2], step, factor)
                v = scored(recs)["verdicts"]
                self.assertEqual(v["C7"], want, (step, factor))


class Row1TB(unittest.TestCase):
    def test_row_stays_not_measured_even_when_the_projection_is_under_30_minutes(self):
        recs = study()
        for rs in recs.values():
            for r in rs:
                scale_rate(r, "backup", 6.0)
                scale_rate(r, "restore", 6.0)
        out = scored(recs)
        row = out["row_1tb"]
        self.assertLess(row["projected_minutes"]["backup"], score.TARGET_MINUTES)
        self.assertEqual(row["status"], "not measured")
        self.assertIn("not a measurement", row["label"])
        self.assertTrue(any("under 30 minutes" in x for x in row["cannot_conclude"]))
        self.assertFalse(any("1tb" in k.lower() or "tb" in k.lower() for k in out["verdicts"]))

    def test_projection_uses_the_slower_rate(self):
        rec = copy.deepcopy(COLD[0])
        with tempfile.TemporaryDirectory() as t:
            write_runs(t, {"a": [rec]})
            rd = score.rounds_of(t)
        self.assertGreater(rd[0]["backup_last_quarter_mib_s"], rd[0]["backup_mib_s"])
        want = score.TIB / (rd[0]["backup_mib_s"] * score.MIB) / 60
        self.assertAlmostEqual(score.projection(rd)["backup"], want)
        rd[0]["backup_last_quarter_mib_s"] = rd[0]["backup_mib_s"] / 2
        self.assertAlmostEqual(score.projection(rd)["backup"], 2 * want)


class Files(unittest.TestCase):
    TEXT = (RUN / "prediction.md").read_text()

    def test_prediction_states_the_scorer_constants(self):
        rows = {line.split("|")[1].strip().split()[0]: line for line in self.TEXT.splitlines() if line.startswith("| C")}
        self.assertEqual(sorted(rows), ["C1", "C2", "C3", "C4", "C5", "C6", "C7"])
        self.assertIn(f"in [{score.C1_BAND[0]:.0f}, {score.C1_BAND[1]:.0f}] MiB/s", rows["C1"])
        self.assertIn(f"in [{score.C2_BAND[0]:.0f}, {score.C2_BAND[1]:.0f}] MiB/s", rows["C2"])
        self.assertIn(f"`backup_over_ceiling` >= {score.C3_MIN} and `restore_over_ceiling` >= {score.C3_MIN}", rows["C3"])
        self.assertIn(f"<= {score.C4_CRC_MAX}, read + sync share >= {score.C4_IO_MIN:.2f}, writers paused <= {score.C4_PAUSE_MAX} s", rows["C4"])
        self.assertIn(f">= {score.C6_MIN:.2f} x the step's rate", rows["C6"])
        self.assertIn(f"fastest round >= {score.C7_MIN:.2f}", rows["C7"])
        flat = " ".join(self.TEXT.split())
        self.assertIn(f"at least {score.MIN_ROUNDS} round records from at least {score.MIN_RUNNERS} runners", flat)
        self.assertIn(f"{score.RUNNERS} runners x {score.ROUNDS} rounds", flat)
        self.assertIn(f"`row_1tb.status` is \"{score.ROW_STATUS}\" whatever the figures", flat)
        self.assertIn(f"seed {json.loads((RUN / 'power.json').read_text())['seed']}", flat)

    def test_prediction_power_table_is_power_json(self):
        grid = json.loads((RUN / "power.json").read_text())["grid"]
        for g in grid:
            line = next(x for x in self.TEXT.splitlines() if x.startswith(f"| {g['name']} |"))
            cells = [c.strip() for c in line.split("|")[1:-1]]
            self.assertEqual(
                cells[6:11], [f"{g[k]:.2f}" for k in ("P_C1", "P_C3", "P_C6", "P_C7", "P_C1_C2_C3_C6_C7")], g["name"]
            )
            self.assertEqual(cells[11], " / ".join(f"{x:.1f}" for x in g["proj_backup_minutes_p05_p50_p95"]), g["name"])
            self.assertEqual(g["P_proj_backup_under_30"], 0.0)

    def test_job_pins_a_source_tree_and_writes_each_round(self):
        job = (RUN / "job.sh").read_text()
        self.assertRegex(job, r"(?m)^SRC_TREE=[0-9a-f]{40}$")
        self.assertIn("--ceiling --drop-caches", job)
        self.assertIn('--json "$OUT/bench/round$r"', job)

    def test_power_json_is_power_py_output(self):
        got = subprocess.run([sys.executable, "-I", "-B", str(RUN / "power.py")], capture_output=True, text=True, check=True)
        self.assertEqual(json.loads(got.stdout), json.loads((RUN / "power.json").read_text()))


if __name__ == "__main__":
    unittest.main()
