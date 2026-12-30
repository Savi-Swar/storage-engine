"""The scorer, scripts and frozen text of the 1000 B fills against RocksDB on
main 306ff06 (results/fillbench/2026-12-30-rocksdb-h2h-1000b/), before any
job exists. Jobs are built from committed rows: a Dec 30 job's 100 B rows
and a Dec 16 job's 1000 B rows, dressed as one job of this run."""

import base64
import contextlib
import csv
import gzip
import hashlib
import importlib.util
import io
import json
import os
import re
import shutil
import statistics
import subprocess
import tempfile
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
DIR = ROOT / "results" / "fillbench" / "2026-12-30-rocksdb-h2h-1000b"
DEC30 = ROOT / "results" / "fillbench" / "2026-12-30-rocksdb-h2h-main"
DEC16 = ROOT / "results" / "fillbench" / "2026-12-16-rocksdb-h2h-hwcrc"
YCSB30 = ROOT / "results" / "2026-12-30-ycsb-h2h-main"
XEON = "Intel(R) Xeon(R) 6975P-C"
X8573 = "INTEL(R) XEON(R) PLATINUM 8573C"
X8370 = "Intel(R) Xeon(R) Platinum 8370C CPU @ 2.80GHz"
EPYC_7763 = "AMD EPYC 7763 64-Core Processor"
# (the Dec 30 job whose 100 B rows and machine are used, the Dec 16 job whose
# 1000 B rows are used): the same CPU model in both.
PAIRS = {
    XEON: ("52665360127", "49752005139"),
    X8573: ("52665200141", "49751843601"),
}
ENV = {k: v for k, v in os.environ.items() if not k.startswith("GIT_")}


def load():
    spec = importlib.util.spec_from_file_location("h2h_1000b_score", DIR / "score.py")
    m = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(m)
    return m


def carry(script):
    """The offload command dispatch.sh builds for a script's bytes."""
    b64 = base64.b64encode(gzip.compress(script, mtime=0)).decode()
    return f"echo {b64} | base64 -d | gunzip > /tmp/h2h-ext.sh && bash /tmp/h2h-ext.sh"


def offload_log(s, script="job.sh", lines=()):
    return (
        f"repo Savi-Swar/storage-engine commit {s.PIN}\n"
        "runner x86_64 nproc 4 mem 15G\n"
        f"cmd: {carry((DIR / script).read_bytes())}\n---\n"
        f"h2h-1000b pin {s.PIN} prediction {s.digest()}\n"
        + "".join(x + "\n" for x in lines)
        + "--- rc=0 seconds=1000\n"
    )


def build_job(s, dest, small, big, records_over=1, rounds=4):
    """One job folder: `small`'s folder (a Dec 30 job) with `big`'s 1000 B
    rows (a Dec 16 job) added, every row at the pinned commit."""
    src, src_big = DEC30 / "runner" / small, DEC16 / "runner" / big
    dest.mkdir(parents=True)
    for n in ("machine.txt", "build.txt"):
        shutil.copy(src / n, dest / n)
    shutil.copytree(src / "rocksdb", dest / "rocksdb")
    (dest / "rows").mkdir()
    (dest / "cells.txt").write_text("S2 R2 S1 R1\n")
    runs = []
    for folder, cells in ((src_big, ("S2", "R2")), (src, ("S1", "R1"))):
        with open(folder / "runs.tsv") as f:
            for r in csv.DictReader(f, delimiter="\t"):
                if r["cell"] in cells and int(r["round"]) <= rounds:
                    runs.append(r)
                    row = json.loads((folder / "rows" / f"{r['run']}.json").read_text())
                    row["commit"] = s.PIN
                    row["engine_stats"] = None
                    if records_over != 1:
                        row["records"] //= records_over
                        row["verified"]["rows"] //= records_over
                    (dest / "rows" / f"{r['run']}.json").write_text(json.dumps(row))
    with open(dest / "runs.tsv", "w") as f:
        w = csv.DictWriter(f, fieldnames=list(runs[0]), delimiter="\t")
        w.writeheader()
        w.writerows(runs)
    (dest / "offload.json").write_text(
        json.dumps({"rc": 0, "seconds": 1000, "commit": s.PIN}) + "\n"
    )
    (dest / "offload.log").write_text(offload_log(s))
    return dest


class Fixture(unittest.TestCase):
    """A run in a temporary directory; the frozen files stay the real ones."""

    @classmethod
    def setUpClass(cls):
        cls.s = load()
        cls.templates = Path(tempfile.mkdtemp())
        cls.addClassCleanup(shutil.rmtree, cls.templates)
        for model, (small, big) in PAIRS.items():
            build_job(cls.s, cls.templates / small, small, big)

    def setUp(self):
        self.s = load()
        self.tmp = Path(tempfile.mkdtemp())
        self.addCleanup(shutil.rmtree, self.tmp)
        self.s.HERE = self.tmp
        (self.tmp / "runner").mkdir()
        (self.tmp / "dispatched.txt").write_text("# <slot> <offload run id>\n")
        real_main = self.s.main

        def quiet(argv):
            with contextlib.redirect_stdout(io.StringIO()):
                return real_main(argv)

        self.s.main = quiet

    def job(self, j, slot, model=XEON):
        d = self.tmp / "runner" / j
        shutil.copytree(self.templates / PAIRS[model][0], d)
        with open(self.tmp / "dispatched.txt", "a") as f:
            f.write(f"{slot} {j}\n")
        return d

    def six(self):
        """Slots 1 to 6: three Xeon 6975P-C jobs and three 8573C jobs."""
        return [
            self.job(str(100 + n), n, XEON if n % 2 else X8573) for n in range(1, 7)
        ]

    def scaled(self, job, cell, key, factor):
        """One job's figures changed after the summary: key "ratio" or "wa"
        scales both orders, "verdict" and "floor" set a value, "o" and "l"
        scale an engine's rates."""
        real = self.s.summary

        def fake(d):
            out = real(d)
            if d.name == job:
                if key == "floor":
                    out["noise_floor"] = factor
                    return out
                c = out["cells"][cell]
                if key == "verdict":
                    c["verdict"] = factor
                elif key in ("ratio", "wa"):
                    v = c["l_over_o"]["rate" if key == "ratio" else "write_amp"]
                    for o in v:
                        v[o] *= factor
                else:
                    for o in c["rates"][key]:
                        c["rates"][key][o] *= factor
            return out

        self.s.summary = fake


class Pass(Fixture):
    def test_six_valid_jobs_are_a_complete_run_and_every_drawn_prediction_holds(self):
        self.six()
        r = self.s.score()
        self.assertEqual(r["void_jobs"], [])
        self.assertEqual(r["missing_slots"], [])
        self.assertEqual(r["stopping_rule_problems"], [])
        self.assertTrue(r["complete"])
        p = r["predictions"]
        for n in ("F1", "F2", "F7", "F8", "F9", "F10", "F11"):
            self.assertEqual((n, p[n]["status"]), (n, "held"))
            self.assertIs(p[n]["held"], True)
        for n in ("F3", "F4", "F5", "F6"):
            self.assertEqual((n, p[n]["status"]), (n, "not measured"))
            self.assertIsNone(p[n]["held"])

    def test_the_figures_are_the_committed_rows(self):
        self.six()
        r = self.s.score()
        d16 = json.loads((DEC16 / "scored.json").read_text())["jobs"]["49752005139"]
        got = r["jobs"]["101"]["cells"]
        for c in ("S2", "R2"):
            for o in self.s.ORDERS:
                self.assertAlmostEqual(
                    got[c]["l_over_o"]["rate"][o],
                    d16["cells"][c]["l_over_o"]["rate"][o],
                )
        d30 = json.loads((DEC30 / "scored.json").read_text())["jobs"]["52665360127"]
        self.assertAlmostEqual(r["jobs"]["101"]["floor_100b"], d30["noise_floor"])
        self.assertAlmostEqual(r["jobs"]["101"]["noise_floor"], d16["noise_floor"])
        self.assertAlmostEqual(
            r["jobs"]["101"]["noise_floor"],
            max(r["jobs"]["101"]["floor_100b"], r["jobs"]["101"]["floor_1000b"]),
        )
        self.assertEqual(r["jobs"]["101"]["anchor"], "held")
        self.assertEqual(r["by_cpu"][XEON]["jobs"], 3)

    def test_ranges_round_outward_as_a_spread_and_down_as_a_gain(self):
        self.six()
        v = self.s.score()["by_cpu"][XEON]["S2"]
        self.assertAlmostEqual(v["min"], 0.9582501366418799)
        self.assertAlmostEqual(v["max"], 1.1219133789656734)
        self.assertEqual(v["spread"], ["0.95", "1.13"])
        self.assertEqual(v["gain"], ["0.95", "1.12"])

    def test_main_writes_scored_json_beside_the_run(self):
        self.six()
        self.assertEqual(self.s.main([]), 0)
        out = json.loads((self.tmp / "scored.json").read_text())
        self.assertTrue(out["complete"])
        self.assertEqual(out["pin"], self.s.PIN)
        self.assertFalse((DIR / "scored.json").exists())


class Miss(Fixture):
    def test_a_ratio_outside_its_band_misses(self):
        self.six()
        self.scaled("101", "R2", "ratio", 1.5)  # 1.18 to 1.40, above 1.12
        p = self.s.score()["predictions"]["F1"]
        self.assertIs(p["held"], False)
        self.assertEqual(p["status"], "missed")
        self.assertIs(p["R2"]["inside"], False)
        self.assertIs(p["S2"]["inside"], True)

    def test_one_order_outside_is_enough(self):
        self.six()
        real = self.s.summary

        def fake(d):
            out = real(d)
            if d.name == "102":
                out["cells"]["S2"]["l_over_o"]["rate"][self.s.ORDERS[0]] = 0.73
            return out

        self.s.summary = fake
        self.assertIs(self.s.score()["predictions"]["F2"]["held"], False)

    def test_a_faster_verdict_misses_a_never_faster_prediction(self):
        self.six()
        self.scaled("103", "S2", "verdict", self.s.FASTER)
        p = self.s.score()["predictions"]
        self.assertIs(p["F1"]["held"], False)
        self.assertIs(p["F2"]["held"], True)

    def test_rocksdb_faster_fits_a_never_faster_prediction(self):
        self.six()
        self.scaled("103", "R2", "verdict", self.s.SLOWER)
        self.assertIs(self.s.score()["predictions"]["F1"]["held"], True)

    def test_the_verdict_uses_the_jobs_one_floor(self):
        self.assertEqual(
            self.s.verdict({"o_first": 1.3, "l_first": 1.29}, 0.283), self.s.FASTER
        )
        self.assertEqual(
            self.s.verdict({"o_first": 1.3, "l_first": 1.28}, 0.283),
            "no difference beyond the noise",
        )
        self.assertEqual(
            self.s.verdict({"o_first": 0.7, "l_first": 0.71}, 0.283), self.s.SLOWER
        )
        spec = importlib.util.spec_from_file_location(
            "first", DEC16.parent / "2026-12-16-rocksdb-h2h" / "score.py"
        )
        first = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(first)
        for a, b, f in (
            (1.3, 1.29, 0.283),
            (1.3, 1.28, 0.283),
            (0.7, 0.71, 0.283),
            (1.0, 1.0, 0.0),
        ):
            by = {"o_first": a, "l_first": b}
            self.assertEqual(self.s.verdict(by, f), first.verdict(by, f))

    def test_f7_and_f8_miss_when_an_engine_moves_beyond_the_margin(self):
        self.six()
        for j in ("101", "103", "105"):
            self.scaled(j, "R2", "o", 1.4)
        p = self.s.score()["predictions"]
        self.assertIs(p["F7"]["held"], False)
        self.assertIs(p["F8"]["held"], True)
        (x,) = [c for c in p["F7"]["cells"] if c["cpu"] == XEON and c["cell"] == "R2"]
        self.assertAlmostEqual(x["change"], 0.4)
        self.assertAlmostEqual(x["margin"], 0.2833632458709033)

    def test_f8_misses_when_this_engine_moves(self):
        self.six()
        for j in ("102", "104", "106"):
            self.scaled(j, "S2", "l", 0.75)
        p = self.s.score()["predictions"]
        self.assertIs(p["F8"]["held"], False)
        self.assertIs(p["F7"]["held"], True)

    def test_an_anchor_off_dec30_is_marked_and_the_job_stays(self):
        self.six()
        self.scaled("101", "R1", "ratio", 1.5)
        r = self.s.score()
        self.assertIs(r["predictions"]["F9"]["held"], False)
        self.assertEqual(r["jobs"]["101"]["anchor"], "off")
        self.assertEqual(r["jobs"]["103"]["anchor"], "held")
        self.assertEqual(r["void_jobs"], [])
        self.assertIs(r["predictions"]["F1"]["held"], True)

    def test_the_anchor_margin_is_the_larger_floor(self):
        self.six()
        (x,) = [
            j for j in self.s.score()["predictions"]["F9"]["jobs"] if j["job"] == "101"
        ]
        a = self.s.ANCHOR[XEON]
        self.assertAlmostEqual(x["margin"], a["floor"])
        self.assertAlmostEqual(
            x["cells"]["S1"]["allowed"][0], a["S1"][0] * (1 - a["floor"])
        )
        self.assertAlmostEqual(
            x["cells"]["S1"]["allowed"][1], a["S1"][1] * (1 + a["floor"])
        )

    def test_the_anchor_margin_is_the_jobs_floor_when_that_is_larger(self):
        self.six()
        self.s.ANCHOR[XEON] = dict(self.s.ANCHOR[XEON], floor=0.001)
        r = self.s.score()
        (x,) = [j for j in r["predictions"]["F9"]["jobs"] if j["job"] == "101"]
        self.assertAlmostEqual(x["margin"], r["jobs"]["101"]["floor_100b"])
        self.assertGreater(x["margin"], 0.001)

    def test_write_amplification_has_both_bounds(self):
        self.six()
        self.scaled("101", "S2", "wa", 1.3)
        self.assertIs(self.s.score()["predictions"]["F10"]["held"], False)
        self.scaled("101", "S2", "wa", 0.6)  # on top: 0.78 of Dec 16's
        self.assertIs(self.s.score()["predictions"]["F10"]["held"], False)


class Void(Fixture):
    def one_void(self, change):
        ds = self.six()
        change(ds[0])
        r = self.s.score()
        self.assertEqual(r["void_jobs"], ["101"])
        self.assertNotIn("cells", r["jobs"]["101"])
        self.assertNotIn("101", {j["job"] for j in r["predictions"]["F9"]["jobs"]})
        self.assertEqual(r["by_cpu"][XEON]["jobs"], 2)
        self.assertEqual(r["missing_slots"], [1])
        self.assertFalse(r["complete"])
        return r["jobs"]["101"]["void"], r

    def edit(self, path, old, new):
        def change(d):
            t = (d / path).read_text()
            self.assertIn(old, t)
            (d / path).write_text(t.replace(old, new))

        return change

    def test_a_nonzero_exit_code(self):
        void, _ = self.one_void(self.edit("offload.json", '"rc": 0', '"rc": 97'))
        self.assertIn("exit code 97", void)

    def test_another_commit_in_the_offload_record(self):
        void, r = self.one_void(
            self.edit(
                "offload.json", self.s.PIN, "e833031f4516b54e116d5c7488e973f6c227d092"
            )
        )
        self.assertEqual(void, ["commit"])
        self.assertIs(r["predictions"]["F11"]["held"], False)

    def test_another_commit_in_a_row(self):
        def change(d):
            p = d / "rows" / "r3-o-l-S2.json"
            row = json.loads(p.read_text())
            row["commit"] = "0" * 40
            p.write_text(json.dumps(row))

        void, _ = self.one_void(change)
        self.assertEqual(void, ["rows_commit"])

    def test_a_command_that_is_not_job_sh(self):
        other = carry((DIR / "job.sh").read_bytes() + b"echo more\n")

        def change(d):
            t = (d / "offload.log").read_text()
            (d / "offload.log").write_text(re.sub(r"cmd: .*", f"cmd: {other}", t))

        void, _ = self.one_void(change)
        self.assertEqual(void, ["command"])

    def test_a_command_with_anything_after_the_script(self):
        void, _ = self.one_void(
            self.edit(
                "offload.log", "bash /tmp/h2h-ext.sh\n", "bash /tmp/h2h-ext.sh; true\n"
            )
        )
        self.assertEqual(void, ["command"])

    def test_dec30s_command_is_not_this_runs(self):
        cmd = (
            "rustup toolchain install 1.100.1 --profile minimal > /dev/null 2>&1 && "
            "RUSTUP_TOOLCHAIN=1.100.1 CELLS='S2 R2 S1 R1' bash "
            "results/fillbench/2026-12-16-rocksdb-h2h-hwcrc/job.sh"
        )

        def change(d):
            t = (d / "offload.log").read_text()
            (d / "offload.log").write_text(re.sub(r"cmd: .*", f"cmd: {cmd}", t))

        void, _ = self.one_void(change)
        self.assertEqual(void, ["command"])

    def test_a_log_naming_another_frozen_text(self):
        void, _ = self.one_void(
            self.edit(
                "offload.log", f"prediction {self.s.digest()}", "prediction " + "0" * 64
            )
        )
        self.assertEqual(void, ["prediction"])

    def test_each_build_check(self):
        for path, old, new, reason in (
            ("build.txt", "hwcrc ", "default ", "build"),
            ("rocksdb/compile.txt", "rustc 1.100.1", "rustc 1.101.0", "rustc"),
            ("rocksdb/compile.txt", "13.3.0\n", "14.2.0\n", "gcc"),
            (
                "rocksdb/log-lines.txt",
                "Supported on x86",
                "Not supported on x86",
                "crc32c",
            ),
            (
                "rocksdb/log-lines.txt",
                "max_background_jobs: 2",
                "max_background_jobs: 4",
                "log_options",
            ),
            (
                "machine.txt",
                "CPU(s):                                  4",
                "CPU(s):                                  2",
                "vcpus",
            ),
            ("cells.txt", "S2 R2 S1 R1", "S1 R1 S2 R2", "cells"),
        ):
            with self.subTest(reason):
                self.setUp()
                void, r = self.one_void(self.edit(path, old, new))
                self.assertEqual(void, [reason])
                self.assertIs(r["predictions"]["F11"]["held"], False)
                self.doCleanups()

    def test_a_changed_options_file(self):
        def change(d):
            (f,) = (d / "rocksdb").glob("OPTIONS-*.txt")
            f.write_text(
                f.read_text().replace("max_background_jobs=2", "max_background_jobs=4")
            )

        void, _ = self.one_void(change)
        self.assertEqual(void, ["options_file"])

    def test_a_missing_round(self):
        def change(d):
            for p in (d / "rows").glob("r4-*.json"):
                p.unlink()

        void, _ = self.one_void(change)
        self.assertIn("rows", void)

    def test_one_missing_row(self):
        void, _ = self.one_void(lambda d: (d / "rows" / "r2-l-o-R2.json").unlink())
        self.assertEqual(void, ["rows"])

    def test_a_failed_run(self):
        def change(d):
            t = (d / "runs.tsv").read_text().splitlines()
            cols = t[5].split("\t")
            cols[5] = "124"
            t[5] = "\t".join(cols)
            (d / "runs.tsv").write_text("\n".join(t) + "\n")

        void, _ = self.one_void(change)
        self.assertEqual(void, ["runs"])

    def test_a_job_that_failed_before_the_harness_wrote_anything(self):
        def change(d):
            for p in d.iterdir():
                if p.name not in ("offload.json", "offload.log"):
                    shutil.rmtree(p) if p.is_dir() else p.unlink()
            (d / "offload.json").write_text(
                '{"rc": 98, "seconds": 3, "commit": "%s"}\n' % self.s.PIN
            )

        void, r = self.one_void(change)
        self.assertEqual(void[0], "exit code 98")
        self.assertIsNone(r["jobs"]["101"]["cpu"])
        self.assertNotIn("101", r["predictions"]["F11"]["jobs"])

    def test_a_folder_with_no_offload_record(self):
        void, _ = self.one_void(lambda d: (d / "offload.json").unlink())
        self.assertTrue(void[0].startswith("no offload record"), void)

    def test_a_void_job_is_never_void_for_its_figures(self):
        self.six()
        self.scaled("101", "R2", "ratio", 0.2)
        self.scaled("102", "S2", "ratio", 5.0)
        r = self.s.score()
        self.assertEqual(r["void_jobs"], [])


class DryShaped(Fixture):
    """A dry run's rows (the record counts over 100, 2 rounds) never score."""

    def dry_job(self, dest):
        build_job(self.s, dest, *PAIRS[XEON], records_over=100, rounds=2)
        (dest / "offload.log").write_text(
            offload_log(
                self.s,
                "dry.sh",
                ["RESULT rc=1 rows=16 runs_failed=0 summary=refused"],
            ).replace("h2h-1000b pin", "h2h-1000b dry pin")
        )
        return dest

    def test_dry_rows_in_runner_are_void(self):
        self.six()
        shutil.rmtree(self.tmp / "runner" / "101")
        self.dry_job(self.tmp / "runner" / "101")
        r = self.s.score()
        self.assertEqual(r["void_jobs"], ["101"])
        void = r["jobs"]["101"]["void"]
        for reason in ("command", "prediction", "rows", "runs"):
            self.assertIn(reason, void)
        self.assertTrue(
            any(
                "summary refused: ValueError: a R1 row ran fillrandom 80000 x 100" in v
                for v in void
            ),
            void,
        )
        self.assertNotIn("cells", r["jobs"]["101"])
        self.assertFalse(r["complete"])

    def test_dry_rows_dressed_as_a_scored_job_are_still_void(self):
        """Four rounds of dry-sized rows under the scored command: every
        other check passes and the summary script refuses the counts."""
        self.six()
        shutil.rmtree(self.tmp / "runner" / "101")
        build_job(self.s, self.tmp / "runner" / "101", *PAIRS[XEON], records_over=100)
        r = self.s.score()
        self.assertEqual(r["void_jobs"], ["101"])
        (reason,) = r["jobs"]["101"]["void"]
        self.assertIn(
            "summary refused: ValueError: a R1 row ran fillrandom 80000 x 100", reason
        )
        self.assertTrue(all(r["jobs"]["101"]["checks"].values()))

    def test_the_dry_download_as_it_arrives_is_void(self):
        """offload.json beside a dry/ folder, copied into runner/ by mistake."""
        self.six()
        d = self.tmp / "runner" / "101"
        shutil.rmtree(d)
        self.dry_job(d / "dry")
        for n in ("offload.json", "offload.log"):
            shutil.move(d / "dry" / n, d / n)
        r = self.s.score()
        self.assertEqual(r["void_jobs"], ["101"])
        self.assertTrue(
            any(v.startswith("unreadable") for v in r["jobs"]["101"]["void"])
        )

    def test_the_dry_reader_parses_a_dry_folder_with_the_scorers_parser(self):
        d = self.tmp / "dry-run" / "7"
        self.dry_job(d / "dry")
        for n in ("offload.json", "offload.log"):
            shutil.move(d / "dry" / n, d / n)
        r = self.s.dry(d / "dry")
        self.assertEqual([k for k, ok in r.items() if not ok], [])
        self.assertEqual(self.s.main(["--dry", str(d / "dry")]), 0)
        self.assertFalse((self.tmp / "scored.json").exists())

    def test_the_dry_reader_fails_a_scored_shaped_folder_and_a_bad_result_line(self):
        d = self.tmp / "dry-run" / "8"
        build_job(self.s, d / "dry", *PAIRS[XEON])
        for n in ("offload.json", "offload.log"):
            shutil.move(d / "dry" / n, d / n)
        with self.assertRaisesRegex(ValueError, "8000000"):
            self.s.dry(d / "dry")
        d = self.tmp / "dry-run" / "9"
        self.dry_job(d / "dry")
        for n in ("offload.json", "offload.log"):
            shutil.move(d / "dry" / n, d / n)
        log = d / "offload.log"
        log.write_text(
            log.read_text().replace("RESULT rc=1 rows=16", "RESULT rc=0 rows=16")
        )
        r = self.s.dry(d / "dry")
        self.assertEqual([k for k, ok in r.items() if not ok], ["result_line"])
        self.assertEqual(self.s.main(["--dry", str(d / "dry")]), 1)

    def test_the_scored_parser_is_restored_after_a_dry_read(self):
        before = dict(self.s.h.FILLS)
        with self.s.fills(self.s.DRY_FILLS):
            self.assertEqual(self.s.h.FILLS["S1"], ("fillseq", 80_000, 100))
            self.assertEqual(self.s.h.FILLS["R2"], ("fillrandom", 10_000, 1000))
        self.assertEqual(self.s.h.FILLS, before)


class MissingAndDuplicate(Fixture):
    def test_a_slot_with_no_job_is_a_broken_run_and_nothing_is_written(self):
        for n in range(1, 6):
            self.job(str(100 + n), n)
        r = self.s.score()
        self.assertEqual(r["missing_slots"], [6])
        self.assertEqual(r["stopping_rule_problems"], ["the first 6 jobs are slots [1, 2, 3, 4, 5], not 1 to 6 once each"])
        self.assertFalse(r["complete"])
        for p in r["predictions"].values():
            self.assertIsNot(p["held"], True)
        self.assertEqual(r["predictions"]["F1"]["status"], "incomplete")
        with self.assertRaisesRegex(ValueError, "not 1 to 6 once each"):
            self.s.main([])
        self.assertFalse((self.tmp / "scored.json").exists())

    def test_no_job_at_all_holds_nothing(self):
        r = self.s.score()
        self.assertEqual(r["missing_slots"], [1, 2, 3, 4, 5, 6])
        for p in r["predictions"].values():
            self.assertIsNone(p["held"])
        with self.assertRaises(ValueError):
            self.s.main([])

    def test_a_slot_whose_replacement_is_void_too_is_missing_not_passed(self):
        ds = self.six()
        (ds[0] / "build.txt").write_text("default\n")
        d = self.job("201", 1)
        (d / "build.txt").write_text("default\n")
        r = self.s.score()
        self.assertEqual(r["void_jobs"], ["101", "201"])
        self.assertEqual(r["stopping_rule_problems"], [])
        self.assertEqual(r["missing_slots"], [1])
        self.assertFalse(r["complete"])
        p = r["predictions"]
        self.assertEqual(p["F1"]["status"], "incomplete")
        self.assertIsNone(p["F1"]["held"])
        self.assertIs(p["F11"]["held"], False)
        self.assertEqual(self.s.main([]), 0)
        self.assertFalse(json.loads((self.tmp / "scored.json").read_text())["complete"])

    def test_a_miss_is_a_miss_on_an_incomplete_run(self):
        for n in range(1, 6):
            self.job(str(100 + n), n)
        self.scaled("101", "R2", "ratio", 1.5)
        self.assertEqual(self.s.score()["predictions"]["F1"]["status"], "missed")

    def test_a_dispatched_job_with_no_folder_is_refused(self):
        self.six()
        shutil.rmtree(self.tmp / "runner" / "104")
        with self.assertRaisesRegex(ValueError, "no results.*104"):
            self.s.score()

    def test_a_folder_that_was_not_dispatched_is_refused(self):
        self.six()
        shutil.copytree(self.tmp / "runner" / "101", self.tmp / "runner" / "999")
        with self.assertRaisesRegex(ValueError, "not in dispatched.txt.*999"):
            self.s.score()

    def test_a_run_id_listed_twice_is_refused(self):
        self.six()
        with open(self.tmp / "dispatched.txt", "a") as f:
            f.write("2 101\n")
        with self.assertRaisesRegex(ValueError, "listed twice.*101"):
            self.s.score()

    def test_a_second_job_in_a_slot_whose_first_is_valid_breaks_the_rule(self):
        self.six()
        self.job("201", 3)
        r = self.s.score()
        self.assertEqual(
            r["stopping_rule_problems"],
            ["replacements in slots [3]; the void first jobs call for []"],
        )
        with self.assertRaises(ValueError):
            self.s.main([])

    def test_a_replaced_void_job_completes_its_slot(self):
        ds = self.six()
        (ds[1] / "build.txt").write_text("default\n")
        self.job("202", 2, X8573)
        r = self.s.score()
        self.assertEqual(r["void_jobs"], ["102"])
        self.assertEqual(r["stopping_rule_problems"], [])
        self.assertTrue(r["complete"])
        self.assertEqual(r["by_cpu"][X8573]["jobs"], 3)
        self.assertIs(r["predictions"]["F2"]["held"], True)
        # F11 counts every job that ran, the replaced one too.
        self.assertIs(r["predictions"]["F11"]["held"], False)


class StoppingRule(unittest.TestCase):
    def setUp(self):
        self.s = load()
        self.first = [(n, str(n)) for n in range(1, 7)]

    def check(self, order, void=()):
        return self.s.check_stopping(order, set(void))

    def test_six_slots_once_each(self):
        self.assertEqual(self.check(self.first), [])
        self.assertEqual(self.check(list(reversed(self.first))), [])

    def test_the_first_six_are_the_six_slots(self):
        for order in (
            self.first[:5],
            self.first[:5] + [(5, "50")],
            self.first[:5] + [(7, "7")],
            [],
        ):
            (problem,) = self.check(order)
            self.assertIn("not 1 to 6 once each", problem)

    def test_a_void_first_job_is_replaced_once_in_its_slot(self):
        self.assertEqual(
            self.check(self.first, ["3"]),
            ["replacements in slots []; the void first jobs call for [3]"],
        )
        self.assertEqual(self.check(self.first + [(3, "30")], ["3"]), [])
        # A void replacement is not replaced.
        self.assertEqual(self.check(self.first + [(3, "30")], ["3", "30"]), [])
        self.assertNotEqual(
            self.check(self.first + [(3, "30"), (3, "31")], ["3", "30"]), []
        )
        self.assertNotEqual(self.check(self.first + [(4, "40")], ["3"]), [])

    def test_a_valid_job_is_never_rerun(self):
        self.assertEqual(
            self.check(self.first + [(2, "20")]),
            ["replacements in slots [2]; the void first jobs call for []"],
        )

    def test_two_replacements_go_to_the_first_void_jobs_in_dispatch_order(self):
        void = ["2", "4", "5"]
        self.assertEqual(self.check(self.first + [(2, "20"), (4, "40")], void), [])
        self.assertEqual(self.check(self.first + [(4, "40"), (2, "20")], void), [])
        self.assertNotEqual(self.check(self.first + [(2, "20"), (5, "50")], void), [])
        self.assertNotEqual(
            self.check(self.first + [(2, "20"), (4, "40"), (5, "50")], void), []
        )
        self.assertNotEqual(self.check(self.first + [(2, "20")], void), [])


class FrozenText(unittest.TestCase):
    """The scorer's constants, the scripts and protocol.json are the ones
    prediction.md states, and its comparisons are the committed sources."""

    @classmethod
    def setUpClass(cls):
        cls.s = load()
        cls.raw = (DIR / "prediction.md").read_text()
        cls.text = " ".join(cls.raw.split())

    def rows(self, first_cell):
        """The cells of every table row whose first cell matches."""
        out = []
        for line in self.raw.splitlines():
            cells = [c.strip() for c in line.strip().strip("|").split("|")]
            if line.strip().startswith("|") and re.fullmatch(first_cell, cells[0]):
                out.append(cells)
        return out

    def test_there_is_one_outcome_boundary_and_nothing_scored_below_it(self):
        self.assertEqual(self.raw.count("\n## Outcome\n"), 1)
        below = self.raw.split("\n## Outcome\n")[1]
        self.assertNotRegex(below, r"\d\.\d\d")

    def test_the_scripts_carry_the_frozen_hash(self):
        head = self.raw.split("\n## Outcome\n")[0]
        want = hashlib.sha256(head.encode()).hexdigest()
        self.assertEqual(self.s.digest(), want)
        for n in ("job.sh", "dry.sh"):
            self.assertIn(f"\nPREDICTION={want}\n", (DIR / n).read_text(), n)

    def test_text_below_the_boundary_does_not_change_the_hash(self):
        tmp = Path(tempfile.mkdtemp())
        self.addCleanup(shutil.rmtree, tmp)
        (tmp / "prediction.md").write_text(self.raw + "\nP1 held: 1.02 to 1.10.\n")
        s = load()
        s.FROZEN = tmp
        self.assertEqual(s.digest(), self.s.digest())
        (tmp / "prediction.md").write_text(
            self.raw.replace("0.62 to 1.12", "0.62 to 1.22")
        )
        self.assertNotEqual(s.digest(), self.s.digest())

    def test_the_band_table_is_the_scorers(self):
        rows = {r[0]: r for r in self.rows(r"F\d")}
        self.assertEqual(sorted(rows), [b["id"] for b in self.s.BANDS])
        for b in self.s.BANDS:
            r = rows[b["id"]]
            self.assertEqual(r[1], f"`{b['cpu']}`")
            for cell, col in (("S2", 2), ("R2", 3)):
                want = (
                    f"{b[cell][0]:.2f} to {b[cell][1]:.2f}" if cell in b else "no band"
                )
                self.assertEqual((b["id"], cell, r[col]), (b["id"], cell, want))
            if b.get("never_faster"):
                word = "never this engine faster"
            elif b.get("always_faster"):
                word = "always this engine faster"
            else:
                word = "no prediction"
            self.assertEqual(r[4], word)

    def test_the_constants_table_is_the_scorers_and_the_dispatchers(self):
        c = {r[0]: r[1] for r in self.rows(r"[a-z].*") if len(r) == 2}
        s = self.s
        self.assertEqual(c["pinned commit"], f"`{s.PIN}`")
        self.assertEqual(c["cells, in each round's order"], f"`{' '.join(s.CELLS)}`")
        self.assertEqual(c["rounds per job"], str(s.ROUNDS))
        self.assertEqual(c["scored jobs (slots)"], str(s.JOBS))
        self.assertEqual(c["replacements in all"], str(s.REPLACEMENTS))
        wa = lambda b: f"{b[0]:.2f} to {b[1]:.2f}"
        self.assertEqual(c["write amplification band, 1000 B cells"], wa(s.WA["1000b"]))
        self.assertEqual(c["write amplification band, 100 B cells"], wa(s.WA["100b"]))
        sh = (DIR / "dispatch.sh").read_text()
        self.assertIn(
            f"SLOTS={c['scored jobs (slots)']} REPLACEMENTS={c['replacements in all']} "
            f"IN_FLIGHT={c['jobs in flight at most']} "
            f"T_JOB={c['offload timeout, scored job (minutes)']} "
            f"T_DRY={c['offload timeout, dry run (minutes)']}\n",
            sh,
        )
        self.assertIn(f"\nPIN={s.PIN}\n", sh)
        for n in ("job.sh", "dry.sh"):
            self.assertIn(f"\nPIN={s.PIN}\n", (DIR / n).read_text())
        self.assertEqual(len(s.expected_rows()), 32)
        self.assertIn(
            "the rows are not exactly the 32 of 4 rounds, 4 cells and 2 engines",
            self.text,
        )
        self.assertIn(f"{wa(s.WA['1000b'])} in the 1000 B cells", self.text)
        self.assertIn(f"{wa(s.WA['100b'])} in the 100 B cells", self.text)
        self.assertIn("There are 2 replacements in all", self.text)
        self.assertIn("So at most 8 jobs run", self.text)

    def test_job_sh_runs_the_pinned_harness_with_dec30s_command_and_these_cells(self):
        job = (DIR / "job.sh").read_text()
        p = self.s.P
        self.assertIn(
            "rustup toolchain install 1.100.1 --profile minimal > /dev/null 2>&1", job
        )
        self.assertIn("export RUSTUP_TOOLCHAIN=1.100.1\n", job)
        self.assertTrue(
            job.endswith(
                f"CELLS='{' '.join(self.s.CELLS)}' bash {p['harness']['path']}\n"
            )
        )
        dec30 = importlib.util.spec_from_file_location("d30", DEC30 / "score.py")
        m = importlib.util.module_from_spec(dec30)
        dec30.loader.exec_module(m)
        self.assertIn(f"`{m.COMMAND}`", self.text)
        self.assertEqual(p["harness"]["path"], m.CODE_PATHS[4])
        for f in ("harness", "summary_script"):
            got = hashlib.sha256((ROOT / p[f]["path"]).read_bytes()).hexdigest()
            self.assertEqual(got, p[f]["sha256"], f)
        self.assertEqual(p["build"], m.HWCRC)
        self.assertEqual((p["rustc"], p["gcc"]), (m.RUSTC, m.GCC))

    def test_the_harness_at_the_pin_is_the_committed_one(self):
        p = self.s.P
        for f in ("harness", "summary_script"):
            r = subprocess.run(
                ["git", "show", f"{self.s.PIN}:{p[f]['path']}"],
                cwd=ROOT,
                capture_output=True,
                check=False,
                env=ENV,
            )
            if r.returncode:
                self.skipTest("the pinned commit is not in this clone")
            self.assertEqual(hashlib.sha256(r.stdout).hexdigest(), p[f]["sha256"], f)

    def test_dec16s_figures_are_the_committed_ones(self):
        d16 = json.loads((DEC16 / "scored.json").read_text())["jobs"]
        got = self.s.DEC16
        self.assertEqual(sorted(got), sorted([XEON, X8573, X8370]))
        from check_readme_numbers import down, up

        names = {
            XEON: "Xeon 6975P-C",
            X8573: "Xeon Platinum 8573C",
            X8370: "Xeon Platinum 8370C",
        }
        table = {r[0]: r for r in self.rows(r"Xeon .*") if len(r) == 6}
        for model, v in got.items():
            j = d16[v["job"]]
            self.assertEqual(j["cpu"], model)
            self.assertEqual(v["floor"], j["noise_floor"])
            words = []
            for c in ("S2", "R2"):
                r = j["cells"][c]
                self.assertEqual(
                    v[c]["ratios"], [r["l_over_o"]["rate"][o] for o in self.s.ORDERS]
                )
                for e, k in (("o", "rocksdb"), ("l", "this")):
                    self.assertAlmostEqual(
                        v[c][k], statistics.median(r["rates"][e].values())
                    )
                words.append(
                    f"{down(min(v[c]['ratios']), '.2f')} to {down(max(v[c]['ratios']), '.2f')}"
                )
            row = table[names[model]]
            self.assertEqual(row[1:5], [v["job"], *words, up(v["floor"], ".1%")])
            self.assertEqual(row[5], j["cells"]["S2"]["verdict"])
            self.assertEqual(row[5], j["cells"]["R2"]["verdict"])

    def test_dec30s_anchor_is_the_committed_one(self):
        d30 = json.loads((DEC30 / "scored.json").read_text())
        from check_readme_numbers import down, up

        table = {r[0]: r for r in self.rows(r"`.*`") if len(r) == 4}
        self.assertEqual(sorted(self.s.ANCHOR), sorted(d30["by_cpu"]))
        self.assertEqual(len(table), len(self.s.ANCHOR))
        for model, a in self.s.ANCHOR.items():
            for c in ("S1", "R1"):
                self.assertEqual(
                    a[c],
                    [d30["by_cpu"][model][c]["min"], d30["by_cpu"][model][c]["max"]],
                )
            floors = [
                j["noise_floor"] for j in d30["jobs"].values() if j["cpu"] == model
            ]
            self.assertEqual(a["floor"], max(floors))
            span = lambda v: f"{down(v[0], '.2f')} to {down(v[1], '.2f')}"
            self.assertEqual(
                table[f"`{model}`"][1:],
                [span(a["S1"]), span(a["R1"]), up(a["floor"], ".1%")],
            )

    def test_the_reference_options_are_dec16s_xeon_jobs(self):
        ref = ROOT / self.s.P["reference"]["source"]
        self.assertEqual(ref.name, "49752082702")
        self.assertEqual(self.s.log_options(ref), self.s.P["reference"]["log_options"])
        self.assertEqual(
            self.s.options_file(ref), self.s.P["reference"]["options_file"]
        )
        self.assertIn("Dec 16's Xeon 6975P-C job's (49752082702)", self.text)

    def test_no_band_is_finer_than_dec16s_noise_floor(self):
        for b in self.s.BANDS:
            if b["cpu"] not in self.s.DEC16:
                continue
            f = self.s.DEC16[b["cpu"]]["floor"]
            for c in ("S2", "R2"):
                lo, hi = b[c]
                self.assertGreaterEqual(hi / lo, (1 + f) / (1 - f), (b["id"], c))
                for x in self.s.DEC16[b["cpu"]][c]["ratios"]:
                    self.assertTrue(lo < x < hi, (b["id"], c, x))

    def test_the_dec30_load_estimates_are_read_from_the_rows(self):
        from check_readme_numbers import down

        table = {r[1]: r[2] for r in self.rows(r"(Xeon|EPYC) .*") if len(r) == 3}
        self.assertEqual(len(table), 6)
        xeon = []
        for key, cell in table.items():
            job, c = key.split()
            by = {}
            for p in sorted((YCSB30 / "runner" / job / "rows").glob(f"*-{c}.json")):
                m = re.fullmatch(r"r(\d+)-([ol])-([ol])-\w\d\.json", p.name)
                row = json.loads(p.read_text())
                self.assertEqual(
                    (row["threads"], row["records"], row["value_size"]),
                    (8, 1_000_000, 1000),
                )
                by.setdefault((m[2], m[1]), {})[m[3]] = row["load"]["ops_per_sec"]
            med = {
                first: statistics.median(
                    v["l"] / v["o"] for (f, _), v in by.items() if f == first
                )
                for first in "ol"
            }
            self.assertEqual(sum(1 for f, _ in by if f == "o"), 3)
            self.assertEqual(cell, f"{down(med['o'], '.2f')} / {down(med['l'], '.2f')}")
            if (
                "Xeon(R) 6975P-C"
                in (YCSB30 / "runner" / job / "machine.txt").read_text()
            ):
                xeon += list(med.values())
        self.assertEqual(len(xeon), 6)
        self.assertIn(
            f"at {down(min(xeon), '.2f')} to {down(max(xeon), '.2f')} times RocksDB's rate on Dec 30",
            self.text,
        )

    def test_other_quoted_figures(self):
        from check_readme_numbers import down, up

        d16 = json.loads((DEC16 / "scored.json").read_text())["jobs"]
        wa = [
            x
            for j in d16.values()
            for c in ("S2", "R2")
            if c in j["cells"]
            for x in j["cells"][c]["l_over_o"]["write_amp"].values()
        ]
        self.assertIn(
            f"(Dec 16: {down(min(wa), '.2f')} to {up(max(wa), '.2f')})", self.text
        )
        d30 = json.loads((DEC30 / "scored.json").read_text())
        p7 = d30["predictions"]["P7"]
        self.assertIn(f"{down(p7['min'], '.2f')} to {up(p7['max'], '.2f')})", self.text)
        (rise,) = [
            x["rise"] for x in d30["predictions"]["P6"]["cpus"] if x["cpu"] == XEON
        ]
        self.assertIn(
            f"({down(rise, '.2f')} times at 100 B fillrandom on the Xeon 6975P-C)",
            self.text,
        )
        secs = [
            json.loads(p.read_text())["seconds"]
            for p in (DEC30 / "runner").glob("*/offload.json")
        ]
        self.assertIn(f"took {min(secs):,} to {max(secs):,} s each", self.text)
        big, s2 = [], []
        for j in self.s.DEC16.values():
            with open(DEC16 / "runner" / j["job"] / "runs.tsv") as f:
                rows = list(csv.DictReader(f, delimiter="\t"))
            big.append(sum(int(r["secs"]) for r in rows if r["cell"] in ("S2", "R2")))
            if j["floor"] > 0.15:  # the two jobs with wide floors
                s2 += [int(r["secs"]) for r in rows if r["cell"] == "S2"]
        self.assertIn(f"took {min(big)} to {max(big)} s of run time", self.text)
        lo, hi = (min(secs) + min(big)) // 60, -(-(max(secs) + max(big)) // 60)
        self.assertIn(f"about {lo} to {hi} minutes a job", self.text)
        hours = 6 * (statistics.mean(secs) + statistics.mean(big)) / 3600
        self.assertIn(f"{round(hours)} runner-hours for six", self.text)
        self.assertEqual(len(s2), 16)
        self.assertIn(f"its runs lasted {min(s2)} to {max(s2)} s in those two jobs", self.text)
        first = json.loads(
            (DEC16.parent / "2026-12-16-rocksdb-h2h" / "scored.json").read_text()
        )
        v = {
            c: [
                x
                for j in first["jobs"].values()
                if "9V74" in j["cpu"] and c in j["cells"]
                for x in j["cells"][c]["l_over_o"]["rate"].values()
            ]
            for c in ("S2", "R2")
        }
        self.assertIn(
            f"fillseq {down(min(v['S2']), '.2f')} to {down(max(v['S2']), '.2f')}, "
            f"fillrandom {down(min(v['R2']), '.2f')} to {down(max(v['R2']), '.2f')}",
            self.text,
        )

    def test_the_code_since_dec30_is_what_the_text_says(self):
        r = subprocess.run(
            [
                "git",
                "diff",
                "--name-only",
                "c19989029f72379abc1d6c8e3787c72a88c223b8",
                self.s.PIN,
                "--",
                "src",
                "Cargo.toml",
                "Cargo.lock",
                "scripts/h2h_table.py",
                self.s.P["harness"]["path"],
            ],
            cwd=ROOT,
            capture_output=True,
            text=True,
            check=False,
            env=ENV,
        )
        if r.returncode:
            self.skipTest("c199890 or the pinned commit is not in this clone")
        files = r.stdout.split()
        self.assertEqual(
            files,
            [
                "src/bin/tpcc.rs",
                "src/bin/ycsb.rs",
                "src/replicated/server.rs",
                "src/replicated/transport.rs",
            ],
        )
        for f in files:
            self.assertIn(f"`{f}`", self.text)


class Scripts(unittest.TestCase):
    """job.sh and dry.sh as real child processes, with git, rustup and cargo
    replaced by stubs on PATH: nothing is built and nothing is measured."""

    def setUp(self):
        self.s = load()
        self.tmp = Path(tempfile.mkdtemp())
        self.addCleanup(shutil.rmtree, self.tmp)
        self.bin = self.tmp / "bin"
        self.bin.mkdir()
        self.work = self.tmp / "work"
        harness = self.work / self.s.P["harness"]["path"]
        harness.parent.mkdir(parents=True)
        harness.write_text(
            'echo "harness CELLS=$CELLS RUSTUP_TOOLCHAIN=$RUSTUP_TOOLCHAIN ROUNDS=${ROUNDS:-unset}"\nexit 7\n'
        )
        self.stub("rustup", 'echo "rustup $*" >> "$STUB_LOG"\nexit ${RUSTUP_RC:-0}\n')
        self.stub("cargo", 'echo "cargo $*" >> "$STUB_LOG"\nexit 1\n')
        self.git(self.s.PIN)

    def stub(self, name, body):
        p = self.bin / name
        p.write_text("#!/bin/bash\n" + body)
        p.chmod(0o755)

    def git(self, head, dirty=0):
        self.stub(
            "git",
            f"case $1 in rev-parse) echo {head} ;; diff) exit {dirty} ;; *) exit 9 ;; esac\n",
        )

    def run_script(self, name, **env):
        e = {
            **ENV,
            "PATH": f"{self.bin}:{ENV['PATH']}",
            "STUB_LOG": str(self.tmp / "stub.log"),
            "OUT": str(self.tmp / "out"),
            **env,
        }
        e.pop("ROUNDS", None)
        e.pop("CELLS", None)
        r = subprocess.run(
            ["bash", str(DIR / name)],
            cwd=self.work,
            capture_output=True,
            text=True,
            env=e,
            check=False,
            timeout=60,
        )
        log = self.tmp / "stub.log"
        return r, (log.read_text() if log.exists() else "")

    def test_job_sh_runs_the_harness_at_the_pin_and_returns_its_exit_code(self):
        r, calls = self.run_script("job.sh")
        self.assertEqual(r.returncode, 7)
        lines = r.stdout.splitlines()
        self.assertEqual(
            lines[0], f"h2h-1000b pin {self.s.PIN} prediction {self.s.digest()}"
        )
        self.assertEqual(
            lines[1], "harness CELLS=S2 R2 S1 R1 RUSTUP_TOOLCHAIN=1.100.1 ROUNDS=unset"
        )
        self.assertEqual(calls, "rustup toolchain install 1.100.1 --profile minimal\n")

    def test_both_scripts_refuse_another_commit_before_anything_runs(self):
        self.git("e833031f4516b54e116d5c7488e973f6c227d092")
        for name in ("job.sh", "dry.sh"):
            r, calls = self.run_script(name)
            self.assertEqual((name, r.returncode), (name, 97))
            self.assertIn(
                "refused: HEAD is e833031f4516b54e116d5c7488e973f6c227d092", r.stdout
            )
            self.assertNotIn("harness", r.stdout)
            self.assertEqual(calls, "")

    def test_both_scripts_refuse_changed_tracked_files(self):
        self.git(self.s.PIN, dirty=1)
        for name in ("job.sh", "dry.sh"):
            r, calls = self.run_script(name)
            self.assertEqual((name, r.returncode), (name, 97))
            self.assertIn("refused: tracked files differ", r.stdout)
            self.assertEqual(calls, "")

    def test_both_scripts_refuse_in_a_real_checkout_that_is_not_the_pin(self):
        (self.bin / "git").unlink()
        repo = self.tmp / "repo"
        repo.mkdir()
        for args in (
            ["init", "-q"],
            [
                "-c",
                "user.name=t",
                "-c",
                "user.email=t@example.invalid",
                "commit",
                "-q",
                "--allow-empty",
                "-m",
                "x",
            ],
        ):
            subprocess.run(
                ["git", *args], cwd=repo, check=True, env=ENV, capture_output=True
            )
        self.work = repo
        for name in ("job.sh", "dry.sh"):
            r, calls = self.run_script(name)
            self.assertEqual((name, r.returncode), (name, 97))
            self.assertIn("refused: HEAD is", r.stdout)
            self.assertEqual(calls, "")

    def test_a_failed_toolchain_install_stops_the_job(self):
        for name in ("job.sh", "dry.sh"):
            r, _ = self.run_script(name, RUSTUP_RC="1")
            self.assertEqual((name, r.returncode), (name, 98))
            self.assertNotIn("harness", r.stdout)

    def real_harness(self):
        shutil.copy(
            ROOT / self.s.P["harness"]["path"], self.work / self.s.P["harness"]["path"]
        )

    def test_dry_sh_changes_four_lines_and_reports_what_the_copy_did(self):
        """With the real harness and a cargo that fails: the copy stops at
        its build (exit 100), and dry.sh reports that and fails."""
        self.real_harness()
        r, calls = self.run_script("dry.sh")
        self.assertIn("build failed", r.stdout)
        self.assertIn("commit ", r.stdout)
        self.assertIn(", cells S2 R2 S1 R1, rounds 2\n", r.stdout)
        self.assertEqual(
            r.stdout.splitlines()[-1],
            "RESULT rc=100 rows=0 runs_failed=0 summary=missing",
        )
        self.assertEqual(r.returncode, 1)
        self.assertIn(
            "cargo build --release --features rocksdb-bench --bin ycsb", calls
        )
        self.assertEqual(
            (self.tmp / "out" / "dry" / "cells.txt").read_text(), "S2 R2 S1 R1\n"
        )
        self.assertFalse((self.tmp / "out" / "rows").exists())

    def test_dry_sh_stops_if_the_harness_is_not_the_one_it_edits(self):
        self.real_harness()
        h = self.work / self.s.P["harness"]["path"]
        h.write_text(
            h.read_text().replace(
                "--records 1000000 --value-size 1000",
                "--records 2000000 --value-size 1000",
            )
        )
        r, calls = self.run_script("dry.sh")
        self.assertEqual(r.returncode, 103)
        self.assertIn("has 2 changed lines, not 4", r.stdout)
        self.assertNotIn("cargo", calls)

    def test_the_dry_copys_counts_are_the_scorers_dry_counts(self):
        text = (ROOT / self.s.P["harness"]["path"]).read_text()
        dry = (DIR / "dry.sh").read_text()
        for old, new in re.findall(r"-e 's/([^/]+)/([^/]+)/'", dry):
            self.assertIn(old, text)
            text = text.replace(old, new)
        for cell, (wl, n, vs) in self.s.DRY_FILLS.items():
            self.assertIn(
                f'{cell}) echo "--workload {wl} --records {n} --value-size {vs}" ;;',
                text,
            )
        self.assertIn("RESULT rc=1 rows=16 runs_failed=0 summary=refused", dry)


class Dispatch(unittest.TestCase):
    """dispatch.sh prints by default; with --go it calls offload (a stub
    here) and keeps dispatched.txt."""

    def setUp(self):
        self.s = load()
        self.tmp = Path(tempfile.mkdtemp())
        self.addCleanup(shutil.rmtree, self.tmp)
        self.offload = self.tmp / "offload"
        self.offload.write_text(
            "#!/bin/bash\n"
            'printf \'%s\\n\' "$*" >> "$STUB_LOG"\n'
            'if [ "$1" = wait ]; then exit "${WAIT_RC:-0}"; fi\n'
            'n=$(($(cat "$STUB_N" 2>/dev/null || echo 500) + 1)); echo "$n" > "$STUB_N"\n'
            'echo "https://github.com/Savi-Swar/offload/actions/runs/$n"\n'
        )
        self.offload.chmod(0o755)
        self.here = self.tmp / "here"
        self.here.mkdir()
        for n in ("dispatch.sh", "job.sh", "dry.sh"):
            shutil.copy(DIR / n, self.here / n)
        (self.here / "dispatched.txt").write_text("# <slot> <offload run id>\n")
        self.env = {
            **ENV,
            "OFFLOAD": str(self.offload),
            "OFFLOAD_DIR": str(self.tmp / "downloads"),
            "STUB_LOG": str(self.tmp / "calls"),
            "STUB_N": str(self.tmp / "n"),
            "TMPDIR": str(self.tmp),
        }

    def run_d(self, *args, **env):
        return subprocess.run(
            ["bash", str(self.here / "dispatch.sh"), *args],
            capture_output=True,
            text=True,
            env={**self.env, **env},
            check=False,
            timeout=60,
        )

    def calls(self):
        p = self.tmp / "calls"
        return p.read_text().splitlines() if p.exists() else []

    def listed(self):
        return (self.here / "dispatched.txt").read_text().splitlines()[1:]

    def decoded(self, line):
        m = re.search(
            r"echo ([A-Za-z0-9+/=]+) \| base64 -d \| gunzip > /tmp/h2h-ext\.sh && bash /tmp/h2h-ext\.sh",
            line,
        )
        return gzip.decompress(base64.b64decode(m.group(1)))

    def test_without_go_it_only_prints_the_command(self):
        r = self.run_d("job", "1")
        self.assertEqual(r.returncode, 0)
        self.assertEqual(self.calls(), [])
        self.assertEqual(self.listed(), [])
        want = f"{self.offload} -n -t 60 Savi-Swar/storage-engine {self.s.PIN} '"
        self.assertTrue(r.stdout.startswith(want), r.stdout[:200])
        self.assertTrue(r.stdout.rstrip().endswith("bash /tmp/h2h-ext.sh'"))
        self.assertEqual(self.decoded(r.stdout), (DIR / "job.sh").read_bytes())
        d = self.run_d("dry")
        self.assertIn(" -n -t 25 Savi-Swar/storage-engine ", d.stdout)
        self.assertEqual(self.decoded(d.stdout), (DIR / "dry.sh").read_bytes())
        self.assertEqual(self.calls(), [])

    def test_the_printed_command_is_one_the_scorer_accepts(self):
        cmd = self.run_d("job", "1").stdout.split("'")[1]
        self.assertTrue(self.s.carried(f"x\ncmd: {cmd}\n---\n"))
        self.assertFalse(self.s.carried(f"x\ncmd: {cmd}\n---\n", "dry.sh"))
        dry = self.run_d("dry").stdout.split("'")[1]
        self.assertTrue(self.s.carried(f"cmd: {dry}\n", "dry.sh"))
        self.assertFalse(self.s.carried(f"cmd: {dry}\n"))

    def test_go_dispatches_at_the_pin_and_appends_the_run(self):
        r = self.run_d("job", "1", "--go")
        self.assertEqual(r.returncode, 0, r.stderr)
        self.assertEqual(self.listed(), ["1 501"])
        (call,) = self.calls()
        self.assertTrue(
            call.startswith(f"-n -t 60 Savi-Swar/storage-engine {self.s.PIN} echo ")
        )
        self.assertEqual(self.decoded(call), (DIR / "job.sh").read_bytes())

    def test_at_most_two_jobs_in_flight(self):
        self.assertEqual(self.run_d("job", "1", "--go").returncode, 0)
        self.assertEqual(self.run_d("job", "2", "--go").returncode, 0)
        r = self.run_d("job", "3", "--go")
        self.assertEqual(r.returncode, 2)
        self.assertIn("at most 2 in flight", r.stderr)
        self.assertEqual(len(self.calls()), 2)
        d = self.here / "runner" / "501"
        d.mkdir(parents=True)
        (d / "offload.json").write_text("{}")
        self.assertEqual(self.run_d("job", "3", "--go").returncode, 0)
        self.assertEqual(self.listed(), ["1 501", "2 502", "3 503"])

    def collected(self, *ids):
        for j in ids:
            d = self.here / "runner" / j
            d.mkdir(parents=True, exist_ok=True)
            (d / "offload.json").write_text("{}")

    def first_six(self, collected=True):
        with open(self.here / "dispatched.txt", "a") as f:
            f.write("".join(f"{n} {10 + n}\n" for n in range(1, 7)))
        if collected:
            self.collected(*(str(10 + n) for n in range(1, 7)))

    def test_a_slot_takes_one_job(self):
        self.assertEqual(self.run_d("job", "1", "--go").returncode, 0)
        self.collected("501")
        r = self.run_d("job", "1", "--go")
        self.assertEqual(r.returncode, 2)
        self.assertIn("already has a job", r.stderr)
        for bad in ("0", "7", "x"):
            self.assertEqual(self.run_d("job", bad, "--go").returncode, 2)
        self.assertEqual(self.listed(), ["1 501"])

    def test_a_replacement_waits_for_all_six_first_jobs(self):
        self.assertEqual(self.run_d("job", "1", "--go").returncode, 0)
        self.collected("501")
        r = self.run_d("job", "1", "--replace", "--go")
        self.assertEqual(r.returncode, 2)
        self.assertIn("after all 6 first jobs", r.stderr)
        self.assertEqual(len(self.calls()), 1)

    def test_a_replacement_waits_until_the_first_jobs_are_collected(self):
        self.first_six(collected=False)
        self.collected("11", "12", "13", "14", "15")
        r = self.run_d("job", "1", "--replace", "--go")
        self.assertEqual(r.returncode, 2)
        self.assertIn("have finished and are collected", r.stderr)
        self.assertEqual(self.calls(), [])

    def test_a_slot_takes_one_replacement_and_two_in_all(self):
        self.first_six()
        self.assertEqual(self.run_d("job", "1", "--replace", "--go").returncode, 0)
        self.assertEqual(self.listed()[-1], "1 501")
        self.collected("501")
        r = self.run_d("job", "1", "--replace", "--go")
        self.assertEqual(r.returncode, 2)
        self.assertIn("needs exactly one", r.stderr)
        self.assertEqual(self.run_d("job", "2", "--replace", "--go").returncode, 0)
        self.collected("502")
        r = self.run_d("job", "3", "--replace", "--go")
        self.assertEqual(r.returncode, 2)
        self.assertIn("both replacements are used", r.stderr)
        self.assertEqual(len(self.calls()), 2)
        self.assertEqual(len(self.listed()), 8)

    def test_a_failed_dispatch_appends_nothing(self):
        self.offload.write_text("#!/bin/bash\nexit 75\n")
        r = self.run_d("job", "1", "--go")
        self.assertEqual(r.returncode, 2)
        self.assertEqual(self.listed(), [])

    def test_collect_copies_a_job_to_runner_and_a_dry_run_to_dry_run(self):
        self.assertEqual(self.run_d("job", "1", "--go").returncode, 0)
        for j in ("501", "777"):
            src = self.tmp / "downloads" / j / f"offload-{j}-o1"
            (src / "rows").mkdir(parents=True)
            (src / "rows" / "a.json").write_text("{}")
            (src / "offload.json").write_text(
                '{"rc": 3, "seconds": 9, "commit": "x"}\n'
            )
            (src / "offload.log").write_text("cmd: x\n---\n--- rc=3 seconds=9\n")
        r = self.run_d("collect", "501", "--go", WAIT_RC="3")
        self.assertEqual(r.returncode, 0, r.stderr)
        self.assertIn("offload wait exit: 3", r.stdout)
        self.assertIn("--- rc=3 seconds=9", r.stdout)
        self.assertTrue((self.here / "runner" / "501" / "rows" / "a.json").exists())
        self.assertTrue((self.here / "runner" / "501" / "offload.json").exists())
        r = self.run_d("collect", "777", "--go")
        self.assertTrue((self.here / "dry-run" / "777" / "offload.log").exists())
        self.assertFalse((self.here / "runner" / "777").exists())
        self.assertEqual(self.run_d("collect", "777", "--go").returncode, 2)
        self.assertIn("wait 501", self.calls())

    def test_collect_says_so_when_the_command_never_finished(self):
        src = self.tmp / "downloads" / "888" / "offload-888-o1"
        src.mkdir(parents=True)
        (src / "offload.json").write_text("{}")
        (src / "offload.log").write_text("cmd: x\n---\n")
        r = self.run_d("collect", "888", "--go")
        self.assertIn("NO '--- rc=' LINE", r.stdout)

    def test_collect_fails_without_a_download(self):
        r = self.run_d("collect", "999", "--go")
        self.assertEqual(r.returncode, 2)
        self.assertFalse((self.here / "dry-run").exists())

    def test_dispatch_md_gives_the_commands_dispatch_sh_prints(self):
        md = (DIR / "dispatch.md").read_text()
        cmds = [x for x in md.splitlines() if x.startswith("~/Projects/bin/offload ")]
        self.assertEqual(len(cmds), 2)
        for line, script, minutes in zip(cmds, ("dry.sh", "job.sh"), (25, 60)):
            head = f"~/Projects/bin/offload -n -t {minutes} Savi-Swar/storage-engine {self.s.PIN} '"
            self.assertTrue(line.startswith(head), line[:120])
            self.assertTrue(line.endswith("'"))
            self.assertEqual(self.decoded(line), (DIR / script).read_bytes(), script)
            self.assertTrue(self.s.carried(f"cmd: {line[len(head):-1]}\n", script))
        for words in (
            "## A green offload run is not a passed command",
            "`--- rc=<n> seconds=<s>`",
            "at most 2 in flight",
            "2 replacements in all",
            "only after all six first jobs are collected",
            "`runner/<run id>/`",
            "`dry-run/<run id>/`",
            "RESULT rc=1 rows=16 runs_failed=0",
        ):
            self.assertIn(words, md)

    def test_plan_prints_six_commands_and_dispatches_nothing(self):
        r = self.run_d("plan")
        self.assertEqual(r.stdout.count(" -n -t 60 "), 6)
        self.assertEqual(self.calls(), [])


if __name__ == "__main__":
    unittest.main()
