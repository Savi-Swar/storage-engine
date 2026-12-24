"""Tests for results/backup-runner/2026-12-23-scored/score.py, the backup
runner measurement's scorer, on the committed exploratory cold records and
on copies of them with one field changed."""

import copy
import hashlib
import importlib.util
import re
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


COMMIT = "d25be6eee5689d8ee97c239d097174002be92ae0"


ABSENT = "absent"


def write_runs(root, records, source_bytes=None, commit=COMMIT, idx=None, rows=None, rcs=None):
    """records: {attempt: [record per round]}; writes job.sh's layout. idx maps
    attempt to its IDX (default: 1, 2, ... in order); rows the source_rows;
    rcs attempt to offload's rc (default 0; ABSENT: no offload.json)."""
    for n, (att, recs) in enumerate(records.items(), 1):
        d = Path(root) / att
        (d / "bench").mkdir(parents=True)
        rc = (rcs or {}).get(att, 0)
        if rc != ABSENT:
            (d / "offload.json").write_text(json.dumps({"rc": rc, "seconds": 1, "commit": commit}))
        i = (idx or {}).get(att, n)
        (d / "commit.txt").write_text(f"{commit}\nIDX={i}\n")
        sb = recs[0]["backup"]["bytes"] if source_bytes is None else source_bytes
        r = score.SOURCE_ROWS if rows is None else rows
        src = f" source_bytes {sb}" if sb != "absent" else ""
        (d / "job.txt").write_text(f"cleanup_secs 1\nsource_rows {r}{src} source_tables 1 source_secs 1\n")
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
        return score.score(*score.rounds_of(t, COMMIT))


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
        # 12 rounds on 2 runners, built past rounds_of (whose gates allow at
        # most 3 rounds per IDX): MIN_ROUNDS holds, MIN_RUNNERS does not.
        with tempfile.TemporaryDirectory() as t:
            write_runs(t, study())
            rounds, _ = score.rounds_of(t, COMMIT)
        names = sorted({r["attempt"] for r in rounds})
        for r in rounds:
            r["attempt"] = names[names.index(r["attempt"]) % 2]
        out = score.score(rounds)
        self.assertEqual((out["n_rounds"], out["n_runners"], out["called"]), (12, 2, False))
        self.assertEqual(set(out["verdicts"].values()), {"not called"})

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
        recs = {"51000000000": [copy.deepcopy(COLD[0]) for _ in range(3)], "51000000001": [copy.deepcopy(COLD[0]) for _ in range(3)], "51000000002": [copy.deepcopy(COLD[0]) for _ in range(3)]}
        self.assertEqual(scored(recs)["verdicts"]["C5"], "met")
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

    def test_c6_misses_when_a_last_quarter_rate_cannot_be_read(self):
        # one progress point at t = 0: no last-quarter window, so C6 cannot be met
        for step in ("backup", "restore"):
            def edit(r, step=step):
                r[step]["trace"]["progress"] = [[0.0, r[step]["bytes"]]]
            v = self.one_round(edit)
            self.assertEqual((v["C6"], v["C3"]), ("missed", "met"), step)

    def test_c7_compares_each_runner_with_itself(self):
        # Runners at different levels: one runner's three rounds all at 0.7x is
        # not a slowdown across rounds; one round at 0.7x on one runner is.
        recs = study()
        for r in recs[next(iter(recs))]:
            scale_rate(r, "backup", 0.7)
            scale_rate(r, "restore", 0.7)
        out = scored(recs)
        self.assertEqual(out["verdicts"]["C7"], "met")
        self.assertTrue(all(x > 0.99 for d in out["c7_ratios"].values() for x in d.values()))
        recs = study()
        for att in list(recs)[1:]:
            for r in recs[att]:
                scale_rate(r, "backup", 0.7)
        scale_rate(recs[next(iter(recs))][0], "backup", 0.7)
        self.assertEqual(scored(recs)["verdicts"]["C7"], "missed")

    def test_c7_one_slow_round_on_one_runner(self):
        for step in ("backup", "restore"):
            for factor, want in ((0.79, "missed"), (0.81, "met")):
                recs = study()
                scale_rate(recs[next(iter(recs))][2], step, factor)
                v = scored(recs)["verdicts"]
                self.assertEqual(v["C7"], want, (step, factor))


class Gates(unittest.TestCase):
    def reasons(self, out):
        return sorted(e["reason"] for e in out["excluded"])

    def test_clean_study_excludes_nothing(self):
        self.assertEqual(scored(study())["excluded"], [])

    def test_a_dry_run_or_another_commit_is_not_a_runner(self):
        recs = study()
        recs["51447743910"] = [copy.deepcopy(COLD[0])]
        with tempfile.TemporaryDirectory() as t:
            write_runs(t, {k: v for k, v in recs.items() if k != "51447743910"})
            write_runs(t, {"51447743910": recs["51447743910"]}, idx={"51447743910": 0})
            out = score.score(*score.rounds_of(t, COMMIT))
        self.assertEqual((out["n_runners"], out["n_rounds"]), (4, 12))
        self.assertEqual(self.reasons(out), ["IDX is not 1 to 4"])
        out = scored(study(), commit="0" * 40)
        self.assertEqual(out["n_rounds"], 0)
        self.assertEqual(len(out["excluded"]), 4)
        self.assertTrue(all("commit.txt" in r for r in self.reasons(out)))

    def test_a_folder_not_named_by_run_id_is_excluded(self):
        recs = study(runners=3)
        recs["dry-run"] = [copy.deepcopy(COLD[0])]
        out = scored(recs, idx={"dry-run": 4})
        self.assertEqual((out["n_runners"], out["n_rounds"]), (3, 9))
        self.assertEqual(self.reasons(out), ["not an offload run id"])

    def test_idx_out_of_range_and_wrong_source_rows(self):
        recs = study()
        out = scored(recs, idx={next(iter(recs)): 5})
        self.assertEqual((out["n_runners"], self.reasons(out)), (3, ["IDX is not 1 to 4"]))
        out = scored(study(), rows=score.SOURCE_ROWS - 1)
        self.assertEqual(out["n_rounds"], 0)
        self.assertEqual(set(self.reasons(out)), {f"source_rows is not {score.SOURCE_ROWS}"})

    def redispatch(self, first_rc, first_rounds=3):
        recs = study()
        first = next(iter(recs))
        recs[first] = recs[first][:first_rounds]
        recs["51999999999"] = [copy.deepcopy(COLD[0])]  # later attempt at IDX 1
        with tempfile.TemporaryDirectory() as t:
            write_runs(t, recs, idx={"51999999999": 1}, rcs={first: first_rc})
            return first, score.score(*score.rounds_of(t, COMMIT))

    def test_a_re_dispatch_after_a_kill_host_failure_or_103_scores_the_second_attempt(self):
        for rc in (124, 137, 103, ABSENT):
            first, out = self.redispatch(rc, first_rounds=1)
            self.assertEqual((out["n_runners"], out["n_rounds"]), (4, 10), rc)
            self.assertEqual([e["attempt"] for e in out["excluded"]], [first], rc)
            self.assertIn("re-dispatched", out["excluded"][0]["reason"])
            self.assertNotIn(first, {r["attempt"] for r in out["rounds"]})

    def test_an_attempt_that_returned_is_scored_as_it_stands(self):
        # Verifier 1's input: IDX 1 returns rc 1 with two rounds at half rate,
        # then a clean IDX 1 runs. The first attempt is the scored one.
        recs = study()
        first = next(iter(recs))
        recs[first] = recs[first][:2]
        for r in recs[first]:
            scale_rate(r, "backup", 0.5)
        recs["51999999999"] = [copy.deepcopy(COLD[0]) for _ in range(3)]
        for rc in (1, 0, 2, 101):
            with tempfile.TemporaryDirectory() as t:
                write_runs(t, recs, idx={"51999999999": 1}, rcs={first: rc})
                out = score.score(*score.rounds_of(t, COMMIT))
            self.assertEqual((out["n_runners"], out["n_rounds"]), (4, 11), rc)
            self.assertEqual(out["excluded"], [{"attempt": "51999999999", "reason": "IDX 1: beyond the re-dispatch rule"}])
            self.assertIn(first, {r["attempt"] for r in out["rounds"]})
            self.assertEqual(out["verdicts"]["C3"], "missed")

    def test_only_one_re_dispatch(self):
        # Verifier 1's input: three attempts of one IDX, rc 124, 124, 0.
        recs = study()
        first = next(iter(recs))
        recs[first] = recs[first][:1]
        recs["51999999998"] = [copy.deepcopy(COLD[0])]
        recs["51999999999"] = [copy.deepcopy(COLD[0]) for _ in range(3)]
        with tempfile.TemporaryDirectory() as t:
            write_runs(t, recs, idx={"51999999998": 1, "51999999999": 1}, rcs={first: 124, "51999999998": 124})
            out = score.score(*score.rounds_of(t, COMMIT))
        reasons = {e["attempt"]: e["reason"] for e in out["excluded"]}
        self.assertEqual(reasons, {first: "IDX 1 re-dispatched after rc 124", "51999999999": "IDX 1: beyond the re-dispatch rule"})
        self.assertEqual((out["n_runners"], out["n_rounds"]), (4, 10))
        self.assertEqual(sum(r["attempt"] == "51999999998" for r in out["rounds"]), 1)

    def test_a_killed_attempt_never_re_dispatched_keeps_its_rounds(self):
        recs = study()
        first = next(iter(recs))
        recs[first] = recs[first][:2]
        out = scored(recs, rcs={first: 124})
        self.assertEqual((out["n_runners"], out["n_rounds"], out["excluded"]), (4, 11, []))

    def test_round_folders_job_sh_cannot_write_are_excluded(self):
        with tempfile.TemporaryDirectory() as t:
            write_runs(t, study())
            att = sorted(Path(t).iterdir())[0]
            (att / "bench/round4").mkdir()
            (att / "bench/round4/rec.json").write_text(json.dumps(COLD[0]))
            (att / "bench/round2/rec2.json").write_text(json.dumps(COLD[0]))
            out = score.score(*score.rounds_of(t, COMMIT))
        self.assertEqual(out["n_rounds"], 11)  # round2 dropped, round4 never counted
        self.assertEqual(
            sorted((e["record"], e["reason"]) for e in out["excluded"]),
            [("round2", "more than one record in a round"), ("round4", "not a round 1 to 3")],
        )

    def test_a_record_without_every_drop_is_excluded(self):
        for drops in (None, [{"before": "backup", "secs": 0.1}]):
            recs = study()
            recs[next(iter(recs))][1]["drop_caches"] = drops
            out = scored(recs)
            self.assertEqual(out["n_rounds"], 11, drops)
            self.assertEqual(self.reasons(out), ["page cache not dropped before each step"])
            self.assertEqual(out["excluded"][0]["record"], "round2")

    def test_the_cli_takes_the_commit(self):
        with tempfile.TemporaryDirectory() as t:
            write_runs(t, study())
            got = subprocess.run([sys.executable, "-I", "-B", str(RUN / "score.py"), t, COMMIT], capture_output=True, text=True, check=True)
        self.assertEqual(json.loads(got.stdout)["verdicts"]["all"], "met")


class Reported(unittest.TestCase):
    def test_adjusted_tail_lowest_ratio_and_spreads(self):
        out = scored(study())
        r = out["rounds"][0]
        b = COLD[0]["backup"]
        inflight = (b["threads"] - 1) / 2 * b["bytes"] / b["files"]
        lq = r["backup_last_quarter_mib_s"]
        pts = b["trace"]["progress"]
        k = max(i for i, (t, x) in enumerate(pts) if x < 0.75 * b["bytes"])
        self.assertAlmostEqual(r["backup_tail_adjusted_mib_s"], lq - inflight / (pts[-1][0] - pts[k][0]) / score.MIB)
        self.assertLess(r["backup_tail_adjusted_mib_s"], lq)
        self.assertEqual(out["lowest_over_ceiling"]["restore"], min(c["ceiling"]["restore_over_ceiling"] for c in COLD))
        self.assertEqual(len(out["ceiling_spreads"]), 12)
        adj = out["row_1tb"]["projected_minutes_adjusted_tail"]
        self.assertGreater(adj["backup"], out["row_1tb"]["projected_minutes"]["backup"])
        want = sorted(
            score.TIB / (min(x["backup_mib_s"], x["backup_tail_adjusted_mib_s"]) * score.MIB) / 60 for x in out["rounds"]
        )
        self.assertAlmostEqual(adj["backup"], (want[5] + want[6]) / 2)
        # the adjusted tail gates nothing
        recs = study()
        for rs in recs.values():
            for x in rs:
                x["backup"]["files"] = 1  # makes the in-flight estimate huge
        self.assertEqual(scored(recs)["verdicts"]["C6"], "met")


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
            write_runs(t, {"51000000000": [rec]})
            rd, _ = score.rounds_of(t, COMMIT)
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

    def test_pushed_prediction_is_a_byte_prefix(self):
        # d25be6e's prediction.md: 9,563 bytes, git blob add1d5e2...
        data = (RUN / "prediction.md").read_bytes()[:9563]
        self.assertEqual(hashlib.sha1(b"blob 9563\0" + data).hexdigest(), "add1d5e29cb244e97490595f404b9ff17d28aaae")

    def test_addendum_at_1b07925_is_a_byte_prefix(self):
        data = (RUN / "prediction.md").read_bytes()[:13773]
        self.assertEqual(hashlib.sha1(b"blob 13773\0" + data).hexdigest(), "573758203b591e243ec7deecf5166f1ee67d4714")

    def test_addendum_at_c601b3d_is_a_byte_prefix(self):
        data = (RUN / "prediction.md").read_bytes()[:14650]
        self.assertEqual(hashlib.sha1(b"blob 14650\0" + data).hexdigest(), "bb2fc837937752ab32e7b3ac3c13381fe9637f04")

    def test_addendum_item_6_states_the_scorer_rule(self):
        add = " ".join(self.TEXT.split("6. **Which attempt of an IDX is scored**")[1].split())
        self.assertIn(
            "rc " + ", ".join(str(x) for x in sorted(score.REPLACEABLE_RC)[:-1]) + f" or {max(score.REPLACEABLE_RC)}", add
        )
        self.assertIn("beyond the re-dispatch rule", add)
        self.assertIn("rc 128", add)
        self.assertIn(f"`round1` to `round{score.ROUNDS}`", add)

    def test_addendum_figures(self):
        add = " ".join(self.TEXT.split("## Addendum, 2026-12-23")[1].split())
        with tempfile.TemporaryDirectory() as t:
            write_runs(t, {"51441132457": [COLD[0]], "51441172551": [COLD[1]]})
            rd, _ = score.rounds_of(t, COMMIT)
        raw = [r[f"{s}_last_quarter_mib_s"] / r[f"{s}_mib_s"] for r in rd for s in ("backup", "restore")]
        adj = [r[f"{s}_tail_adjusted_mib_s"] / r[f"{s}_mib_s"] for r in rd for s in ("backup", "restore")]
        self.assertIn(f"{raw[0]:.3f} and {raw[1]:.3f} (8573C backup, restore) and {raw[2]:.3f} and {raw[3]:.3f} (9V45)", add)
        self.assertIn(f"gives {adj[0]:.3f}, {adj[1]:.3f}, {adj[2]:.3f} and {adj[3]:.3f} of the step's rate", add)
        b = COLD[0]["backup"]
        self.assertIn(f"= {round((b['threads'] - 1) / 2 * b['bytes'] / b['files'] / score.MIB)} MiB here", add)
        p, pa = score.projection(rd), score.projection_adjusted_tail(rd)
        self.assertIn(f"{pa['backup']:.1f} minutes for backup and {pa['restore']:.1f} for restore", add)
        self.assertIn(f"against {p['backup']:.1f} and {p['restore']:.1f}", add)
        self.assertIn(f"`source_rows` is not {score.SOURCE_ROWS:,}", add)
        self.assertEqual(score.SOURCE_ROWS, 8 * 2**30 * 20_000_000 // 1_062_568_411)
        job = (RUN / "job.sh").read_text()
        self.assertIn("rows=$(( D_GIB * 1073741824 * 20000000 / 1062568411 ))", job)
        self.assertIn('D_GIB=${D_GIB:-8}', job)
        self.assertIn(f"IDX=<i> bash results/backup-runner/2026-12-23-scored/job.sh`, IDX 1 to {score.RUNNERS})", add)
        dry = ROOT / "results/backup-runner/2026-12-23-explore/51447743910"
        with tempfile.TemporaryDirectory() as t:
            import shutil
            shutil.copytree(dry, Path(t) / dry.name)
            other = "1" * 40
            rd, ex = score.rounds_of(t, other)
            self.assertEqual((rd, [e["reason"] for e in ex]), ([], ["commit.txt is not " + other]))
            d25 = (dry / "commit.txt").read_text().splitlines()[0]
            rd, ex = score.rounds_of(t, d25)
            self.assertEqual((rd, [e["reason"] for e in ex]), ([], ["IDX is not 1 to 4"]))
        r = score.round_of(next((dry / "bench/round1").glob("*.json")), dry.name, None)
        self.assertIn(f"read + sync share of backup thread-seconds was {r['io_share']:.4f}", add)
        ph = json.loads(next((dry / "bench/round1").glob("*.json")).read_text())["backup"]["trace"]["phases"]
        self.assertIn(f"write {ph['write_secs']:.1f} of {sum(ph.values()):.1f} thread-seconds", add)
        self.assertIn(
            f"last-quarter rates read {r['backup_last_quarter_mib_s'] / r['backup_mib_s']:.2f} and "
            f"{r['restore_last_quarter_mib_s'] / r['restore_mib_s']:.2f} times",
            add,
        )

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
