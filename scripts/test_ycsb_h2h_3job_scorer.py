"""The scorer, scripts and frozen text of YCSB A to F against RocksDB, three
jobs per workload, on main 306ff06 (results/2026-12-30-ycsb-h2h-3job/),
before any job exists. Jobs are built from committed job folders (the Dec 30
job of each workload, and Dec 16-17 jobs for other CPU models), dressed as
jobs of this run: the pinned commit, the carried command, the frozen hash."""

import base64
import contextlib
import datetime
import gzip
import hashlib
import importlib.util
import io
import json
import math
import os
import re
import shutil
import statistics
import subprocess
import tempfile
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
DIR = ROOT / "results" / "2026-12-30-ycsb-h2h-3job"
DEC30 = ROOT / "results" / "2026-12-30-ycsb-h2h-main"
XEON = "Intel(R) Xeon(R) 6975P-C"
EPYC_7763 = "AMD EPYC 7763 64-Core Processor"
EPYC_9V74 = "AMD EPYC 9V74 80-Core Processor"
X8370 = "Intel(R) Xeon(R) Platinum 8370C CPU @ 2.80GHz"
# Dec 16-17 jobs used where a test needs a second CPU model.
OLD = {
    "C-xeon": ("2026-12-16-c-at-vcpus", "49840530263"),
    "D-xeon": ("2026-12-16-bd-at-vcpus", "49898126161"),
    "D-9v74": ("2026-12-16-bd-at-vcpus", "49904370061"),
    "E-xeon": ("2026-12-17-aef-at-vcpus", "49963597547"),
    "E-8370": ("2026-12-17-aef-at-vcpus", "49968688245"),
}
SAME = "no difference beyond the noise"
ENV = {k: v for k, v in os.environ.items() if not k.startswith("GIT_")}


def committed_score():
    """The real folder's scored.json, which a fixture run must not touch."""
    p = DIR / "scored.json"
    return p.read_bytes() if p.exists() else None


COMMITTED_SCORE = committed_score()


def load():
    spec = importlib.util.spec_from_file_location("ycsb_3job_score", DIR / "score.py")
    m = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(m)
    return m


def carry(script, w=None):
    """The offload command dispatch.sh builds for a script's bytes."""
    b64 = base64.b64encode(gzip.compress(script, mtime=0)).decode()
    run = f"W={w} bash" if w else "bash"
    return f"echo {b64} | base64 -d | gunzip > /tmp/h2h-ext.sh && {run} /tmp/h2h-ext.sh"


def offload_log(s, w):
    return (
        f"repo Savi-Swar/storage-engine commit {s.PIN}\n"
        "runner x86_64 nproc 4 mem 15G\n"
        f"cmd: {carry((DIR / 'job.sh').read_bytes(), w)}\n---\n"
        f"h2h-ycsb-3job pin {s.PIN} prediction {s.digest()} W={w}\n"
        "--- rc=0 seconds=1800\n"
    )


def dress(s, src, dest, w):
    """A committed job folder as a job of this run."""
    shutil.copytree(src, dest, ignore=shutil.ignore_patterns("logs", "offload-log.txt"))
    old = json.loads((dest / "offload.json").read_text())["commit"]
    (dest / "offload.json").write_text(
        json.dumps({"rc": 0, "seconds": 1800, "commit": s.PIN}) + "\n"
    )
    for r in (dest / "rows").glob("*.json"):
        r.write_text(r.read_text().replace(old, s.PIN))
    (dest / "offload.log").write_text(offload_log(s, w))
    return dest


def tree_digest(d):
    h = hashlib.sha256()
    for p in sorted(d.rglob("*")):
        h.update(p.relative_to(d).as_posix().encode())
        if p.is_file():
            h.update(p.read_bytes())
    return h.hexdigest()


def note(d, conclusion="failure", created="2026-12-30T18:00:00Z", ended="2026-12-30T18:12:30Z", **over):
    """A job folder as `dispatch.sh collect` leaves it for a run that ended
    with no artifact: nothing but the note (addendum A1)."""
    if d.is_symlink():
        d.unlink()
        d.mkdir()
    for p in list(d.iterdir()):
        shutil.rmtree(p) if p.is_dir() else p.unlink()
    rec = {"run": d.name, "status": "completed", "conclusion": conclusion,
           "created_at": created, "ended_at": ended, "noted_at": ended,
           "offload_wait_rc": 70, **over}
    (d / "no-artifact.json").write_text(json.dumps(rec) + "\n")
    return d


class Jobs(dict):
    """Job folders by name. A folder is a link to its template until a test
    asks for it by name; then it becomes that test's own copy, which the
    test may change."""

    def __getitem__(self, name):
        d = super().__getitem__(name)
        if d.is_symlink():
            target = d.resolve()
            d.unlink()
            shutil.copytree(target, d)
        return d

    def items(self):
        return [(k, self[k]) for k in self]


class Fixture(unittest.TestCase):
    """A run in a temporary directory; the frozen files stay the real ones."""

    @classmethod
    def setUpClass(cls):
        cls.templates = Path(tempfile.mkdtemp())
        cls.digests = {}
        cls.addClassCleanup(shutil.rmtree, cls.templates)
        cls.addClassCleanup(cls.templates_unchanged)

    @classmethod
    def templates_unchanged(cls):
        """No test wrote through a link into a shared template."""
        for d, digest in cls.digests.items():
            if tree_digest(d) != digest:
                raise AssertionError(f"a test changed the shared template {d.name}")

    def setUp(self):
        self.s = load()
        self.tmp = Path(tempfile.mkdtemp())
        self.addCleanup(shutil.rmtree, self.tmp)
        self.s.HERE = self.tmp
        (self.tmp / "runner").mkdir()
        (self.tmp / "dispatched.txt").write_text("# <workload> <offload run id>\n")
        self.n = 0
        real_main = self.s.main

        def quiet(argv):
            out = io.StringIO()
            with contextlib.redirect_stdout(out), contextlib.redirect_stderr(out):
                return real_main(argv)

        self.s.main = quiet

    def template(self, w, source=None):
        """`source` None: the Dec 30 job of the workload; else a key of OLD."""
        key = source or f"{w}-dec30"
        d = self.templates / key
        if not d.exists():
            if source:
                folder, j = OLD[source]
                src = ROOT / "results" / folder / "runner" / j
            else:
                src = DEC30 / "runner" / self.s.DEC30[w]["job"]
            dress(self.s, src, d, w)
            type(self).digests[d] = tree_digest(d)
        return d

    def job(self, w, source=None, name=None, link=False):
        """A job folder of this run: the test's own copy, or with `link` a
        link to the shared template (never written through)."""
        self.n += 1
        name = name or str(1000 + self.n)
        d = self.tmp / "runner" / name
        if link:
            d.symlink_to(self.template(w, source), target_is_directory=True)
        else:
            shutil.copytree(self.template(w, source), d)
        with open(self.tmp / "dispatched.txt", "a") as f:
            f.write(f"{w} {name}\n")
        return d

    def eighteen(self, sources=None):
        """Three rounds of A to F. `sources` maps a workload to the three
        sources of its jobs; by default each is the workload's Dec 30 job.
        Job names are <round><workload>, as "2C"."""
        sources = sources or {}
        out = Jobs()
        for rd in (1, 2, 3):
            for w in "ABCDEF":
                src = sources.get(w, (None, None, None))[rd - 1]
                out[f"{rd}{w}"] = self.job(w, src, f"{rd}{w}", link=True)
        return out

    def scaled(self, job, key="rate", factor=1.0, order=None, cell="4"):
        """One job's ratios of one figure changed after the summary."""
        real = self.s.summary

        def fake(d, w):
            out = real(d, w)
            if d.name == job:
                v = out["cells"][f"{w}{cell}"]["ratios"][key]
                for o in v:
                    if order is None or o == order:
                        v[o] *= factor
            return out

        self.s.summary = fake

    def model(self, d, name):
        t = (d / "machine.txt").read_text()
        (d / "machine.txt").write_text(
            re.sub(r"(?m)^(Model name: +).*$", lambda m: m.group(1) + name, t)
        )


class Pass(Fixture):
    def test_eighteen_valid_jobs_are_a_complete_run_and_everything_holds(self):
        self.eighteen()
        r = self.s.score()
        self.assertEqual(r["void_jobs"], [])
        self.assertEqual(r["unscored_w4"], [])
        self.assertEqual(r["incomplete_workloads"], [])
        self.assertEqual(r["stopping_rule_problems"], [])
        self.assertTrue(r["complete"])
        for n in ("Z1", "Z2", "Z3", "Z4", "Z5", "Z6", "Z7"):
            self.assertEqual((n, r["predictions"][n]["status"]), (n, "held"))
            self.assertIs(r["predictions"][n]["held"], True)
        self.assertEqual(len(r["predictions"]["Z4"]["jobs"]), 18)
        self.assertEqual(len(r["predictions"]["Z5"]["pairs"]), 18)
        self.assertEqual(len(r["predictions"]["Z6"]["jobs"]), 9)
        self.assertEqual(len(r["predictions"]["Z7"]["jobs"]), 18)

    def test_the_figures_are_the_committed_rows(self):
        self.eighteen()
        r = self.s.score()
        d30 = json.loads((DEC30 / "scored.json").read_text())["jobs"]
        for w in "ABCDEF":
            want = d30[self.s.DEC30[w]["job"]]["cells"][f"{w}4"]
            got = r["workloads"][w]
            self.assertEqual(len(got["jobs"]), 3)
            for x in got["jobs"]:
                for a, o in zip(x["ratios"], self.s.ORDERS):
                    self.assertAlmostEqual(a, want["ratios"]["rate"][o])
                self.assertAlmostEqual(x["floor"], want["floors"]["rate"])
            self.assertAlmostEqual(
                got["range"]["min"], min(want["ratios"]["rate"].values())
            )
            self.assertEqual(got["model_effect"], "one model drawn")
        low = r["predictions"]["Z2"]["lowest"]
        self.assertEqual((low["workload"], low["cpu"]), ("A", self.s.DEC30["A"]["cpu"]))
        self.assertAlmostEqual(low["ratio"], min(self.s.DEC30["A"]["ratios"]))
        self.assertEqual(low["job"], "1A")

    def test_a_range_rounds_outward_as_a_spread_and_down_as_a_gain(self):
        self.eighteen()
        a = self.s.score()["workloads"]["A"]
        self.assertAlmostEqual(a["range"]["max"], 0.8498410, places=6)
        self.assertEqual(a["spread"], ["0.83", "0.85"])
        self.assertEqual(a["gain"], ["0.83", "0.84"])

    def test_the_range_is_over_all_three_jobs_and_both_orders(self):
        self.eighteen()
        self.scaled("2D", factor=1.2, order="l_first")
        self.scaled("3D", factor=0.9, order="o_first")
        d = self.s.score()["workloads"]["D"]
        ref = self.s.DEC30["D"]["ratios"]
        self.assertAlmostEqual(d["range"]["min"], 0.9 * ref[0])
        self.assertAlmostEqual(d["range"]["max"], 1.2 * ref[1])

    def test_dec30s_job_is_beside_the_range_and_not_in_it(self):
        self.eighteen()
        for j in ("1C", "2C", "3C"):
            self.scaled(j, factor=0.8)
        c = self.s.score()["workloads"]["C"]
        self.assertEqual(c["dec30"], self.s.DEC30["C"])
        self.assertLess(c["range"]["max"], min(self.s.DEC30["C"]["ratios"]))

    def test_main_writes_scored_json_beside_the_run(self):
        self.eighteen()
        self.assertEqual(self.s.main([]), 0)
        out = json.loads((self.tmp / "scored.json").read_text())
        self.assertTrue(out["complete"])
        self.assertEqual(out["pin"], self.s.PIN)
        self.assertEqual(committed_score(), COMMITTED_SCORE)
        self.assertEqual(self.s.main(["x"]), 2)


class Miss(Fixture):
    def status(self):
        return {n: p["status"] for n, p in self.s.score()["predictions"].items()}

    def test_z1_a_ratio_under_two_thirds(self):
        self.eighteen()
        self.scaled("1A", factor=0.78, order="o_first")  # 0.653
        st = self.status()
        self.assertEqual((st["Z1"], st["Z2"], st["Z3"]), ("missed",) * 3)

    def test_z2_a_ratio_under_the_lowest(self):
        self.eighteen()
        self.scaled("3A", factor=0.86, order="o_first")  # 0.720
        st = self.status()
        self.assertEqual((st["Z1"], st["Z2"], st["Z3"]), ("held", "missed", "missed"))

    def test_z3_one_order_of_one_job_outside_its_band(self):
        self.eighteen()
        self.scaled("2F", factor=1.25, order="l_first")  # 1.27, above 1.25
        r = self.s.score()
        self.assertEqual(r["predictions"]["Z3"]["status"], "missed")
        inside = {
            w: v["inside"] for w, v in r["predictions"]["Z3"]["workloads"].items()
        }
        self.assertEqual(inside, {**dict.fromkeys("ABCDE", True), "F": False})
        self.assertEqual(r["predictions"]["Z1"]["status"], "held")

    def test_z4_fresh_jobs_off_dec30_on_its_model(self):
        self.eighteen()
        for j in ("1D", "2D", "3D"):
            self.scaled(j, factor=1.12)  # D's floor is 8.2%
        r = self.s.score()
        p = r["predictions"]
        self.assertEqual(p["Z4"]["status"], "missed")
        bad = [x["job"] for x in p["Z4"]["jobs"] if not x["held"]]
        self.assertEqual(bad, ["1D", "2D", "3D"])
        self.assertAlmostEqual(p["Z4"]["jobs"][3]["margin"], self.s.DEC30["D"]["floor"])
        # The three still agree with each other, and stay in D's band.
        self.assertEqual((p["Z5"]["status"], p["Z3"]["status"]), ("held", "held"))

    def test_z4_margin_is_the_larger_of_the_two_floors(self):
        # D: Dec 16's Xeon job has a 5.0% floor, Dec 30's job 8.2%.
        self.eighteen({"D": (None, "D-xeon", "D-xeon")})
        ref = self.s.DEC30["D"]["floor"]
        z4 = {x["job"]: x for x in self.s.score()["predictions"]["Z4"]["jobs"]}
        self.assertAlmostEqual(z4["2D"]["margin"], ref)
        self.assertLess(self.s.score()["workloads"]["D"]["jobs"][1]["floor"], ref)
        # With a reference floor under the job's own, the job's is used.
        self.s.DEC30["D"] = dict(self.s.DEC30["D"], floor=0.01)
        z4 = {x["job"]: x for x in self.s.score()["predictions"]["Z4"]["jobs"]}
        self.assertAlmostEqual(z4["2D"]["margin"], 0.0498, places=4)
        self.assertAlmostEqual(z4["1D"]["margin"], ref)

    def test_z4_is_not_measured_for_a_job_on_another_model(self):
        ds = self.eighteen()
        self.model(ds["1D"], EPYC_9V74)
        r = self.s.score()
        self.assertEqual(
            [x["job"] for x in r["predictions"]["Z4"]["jobs"] if x["workload"] == "D"],
            ["2D", "3D"],
        )

    def test_z5_two_jobs_of_one_model_differ(self):
        self.eighteen()
        self.scaled("2D", factor=1.25)
        r = self.s.score()
        self.assertEqual(r["predictions"]["Z5"]["status"], "missed")
        bad = [
            (x["first"], x["second"])
            for x in r["predictions"]["Z5"]["pairs"]
            if not x["held"]
        ]
        self.assertEqual(bad, [("1D", "2D"), ("2D", "3D")])
        self.assertEqual(r["workloads"]["D"]["model_effect"], "one model drawn")

    def test_z6_a_read_tail_on_a_read_workload(self):
        self.eighteen()
        self.scaled("3B", key="read_p99", factor=1.6, order="o_first")
        r = self.s.score()
        self.assertEqual(r["predictions"]["Z6"]["status"], "missed")
        self.assertEqual(
            sorted({x["workload"] for x in r["predictions"]["Z6"]["jobs"]}),
            ["B", "C", "D"],
        )
        self.assertEqual(r["predictions"]["Z1"]["status"], "held")

    def test_the_eight_thread_cell_is_not_predicted(self):
        self.eighteen()
        self.scaled("1A", factor=0.3, cell="8")
        self.assertEqual(set(self.status().values()), {"held"})

    def test_z7_counts_a_replaced_job(self):
        ds = self.eighteen()
        (ds["2E"] / "build.txt").write_text("default\n")
        self.job("E", name="4E")
        r = self.s.score()
        self.assertEqual(r["void_jobs"], ["2E"])
        self.assertTrue(r["complete"])
        st = {n: p["status"] for n, p in r["predictions"].items()}
        self.assertEqual(st.pop("Z7"), "missed")
        self.assertEqual(set(st.values()), {"held"})


class Models(Fixture):
    def test_beyond_needs_every_ratio_above_every_other_by_the_margin(self):
        b = self.s.beyond
        self.assertTrue(b([1.20, 1.25], [1.00, 1.05], 0.10))  # 1.20 > 1.155
        self.assertFalse(b([1.20, 1.25], [1.00, 1.05], 0.15))  # 1.20 < 1.2075
        self.assertFalse(b([1.00, 1.05], [1.20, 1.25], 0.10))
        self.assertFalse(b([1.5], [1.0], 0.5))  # equal is not beyond
        self.assertTrue(b([1.5000001], [1.0], 0.5))

    def test_compare_uses_the_largest_floor_of_both_groups(self):
        a = [{"ratios": [1.20, 1.25], "floor": 0.02}]
        b = [
            {"ratios": [1.00, 1.05], "floor": 0.05},
            {"ratios": [1.02, 1.03], "floor": 0.15},
        ]
        self.assertEqual(self.s.compare(a, b), {"margin": 0.15, "result": SAME})
        self.assertEqual(
            self.s.compare(a, b[:1]), {"margin": 0.05, "result": "first higher"}
        )
        self.assertEqual(self.s.compare(b[:1], a)["result"], "second higher")

    def test_real_jobs_two_models_differ_and_the_repeated_model_agrees(self):
        """D: Dec 30's and Dec 16's Xeon 6975P-C jobs and Dec 16's EPYC 9V74
        job. The EPYC is higher beyond the largest floor of the three."""
        self.eighteen({"D": (None, "D-xeon", "D-9v74")})
        r = self.s.score()
        d = r["workloads"]["D"]
        self.assertEqual(d["models"], {EPYC_9V74: ["3D"], XEON: ["1D", "2D"]})
        (b,) = d["between_models"]
        self.assertEqual(
            (b["first"], b["second"], b["result"]), (EPYC_9V74, XEON, "first higher")
        )
        self.assertAlmostEqual(b["margin"], 0.1118, places=4)
        (w,) = d["same_model"]
        self.assertEqual((w["first"], w["second"], w["result"]), ("1D", "2D", SAME))
        self.assertEqual(d["model_effect"], "models differ beyond the noise")
        self.assertEqual(d["spread"], ["0.90", "1.14"])
        st = {n: p["status"] for n, p in r["predictions"].items()}
        self.assertEqual(set(st.values()), {"held"})
        self.assertEqual(
            [x["job"] for x in r["predictions"]["Z4"]["jobs"] if x["workload"] == "D"],
            ["1D", "2D"],
        )

    def test_real_jobs_two_models_inside_the_noise(self):
        """E: the Xeon 8370C's 1.25 to 1.27 is not beyond the Xeon 6975P-C
        jobs' 1.04 to 1.13 by Dec 30's 18.0% floor."""
        self.eighteen({"E": (None, "E-xeon", "E-8370")})
        e = self.s.score()["workloads"]["E"]
        self.assertEqual([x["result"] for x in e["between_models"]], [SAME])
        self.assertEqual(
            e["model_effect"], "no difference between models beyond the noise"
        )

    def test_two_models_differ_but_no_model_repeats_cleanly(self):
        self.eighteen({"C": (None, "C-xeon", "C-xeon")})
        # C: the EPYC 7763 once, the Xeon twice: models differ.
        self.assertEqual(
            self.s.score()["workloads"]["C"]["model_effect"],
            "models differ beyond the noise",
        )
        # The two Xeon jobs also differ from each other: not separated.
        self.scaled("3C", factor=0.8)
        c = self.s.score()["workloads"]["C"]
        self.assertEqual(
            c["model_effect"],
            "jobs differ beyond the noise; the model is not separated from the runner",
        )

    def test_three_different_models_never_show_a_model_effect(self):
        ds = self.eighteen({"C": (None, "C-xeon", "C-xeon")})
        self.model(ds["3C"], "Some Other CPU")
        c = self.s.score()["workloads"]["C"]
        self.assertEqual(len(c["models"]), 3)
        self.assertEqual(c["same_model"], [])
        self.assertEqual(len(c["between_models"]), 3)
        self.assertEqual(
            c["model_effect"],
            "jobs differ beyond the noise; the model is not separated from the runner",
        )
        self.assertEqual(self.s.score()["predictions"]["Z5"]["status"], "held")

    def test_z5_is_not_measured_when_no_model_repeats_anywhere(self):
        ds = self.eighteen()
        for name, d in ds.items():
            self.model(d, f"CPU {name[0]}")
        r = self.s.score()
        self.assertEqual(r["predictions"]["Z5"]["status"], "not measured")
        self.assertEqual(r["predictions"]["Z4"]["status"], "not measured")
        self.assertEqual(
            r["workloads"]["A"]["model_effect"],
            "no difference between models beyond the noise",
        )


class Void(Fixture):
    def one_void(self, change, job="1D"):
        ds = self.eighteen()
        change(ds[job])
        r = self.s.score()
        self.assertEqual(r["void_jobs"], [job])
        self.assertNotIn("cells", r["jobs"][job])
        w = job[1]
        self.assertEqual(len(r["workloads"][w]["jobs"]), 2)
        self.assertEqual(r["incomplete_workloads"], [w])
        self.assertFalse(r["complete"])
        # One void first job and no replacement yet: the run is not over.
        self.assertEqual(len(r["stopping_rule_problems"]), 1)
        return r["jobs"][job]["void"], r

    def edit(self, path, old, new):
        def change(d):
            t = (d / path).read_text()
            self.assertIn(old, t)
            (d / path).write_text(t.replace(old, new))

        return change

    def test_a_nonzero_exit_code(self):
        void, _ = self.one_void(self.edit("offload.json", '"rc": 0', '"rc": 124'))
        self.assertEqual(void, ["exit code 124"])

    def test_another_commit_in_the_offload_record(self):
        void, r = self.one_void(
            self.edit(
                "offload.json", self.s.PIN, "e833031f4516b54e116d5c7488e973f6c227d092"
            )
        )
        self.assertEqual(void, ["commit"])
        self.assertEqual(r["predictions"]["Z7"]["status"], "missed")

    def test_another_commit_in_a_row(self):
        void, _ = self.one_void(self.edit("rows/r3-o-l-D4.json", self.s.PIN, "0" * 40))
        self.assertEqual(void, ["rows_commit"])

    def set_cmd(self, cmd):
        def change(d):
            t = (d / "offload.log").read_text()
            (d / "offload.log").write_text(
                re.sub(r"(?m)^cmd: .*$", lambda m: f"cmd: {cmd}", t)
            )

        return change

    def test_a_command_that_is_not_job_sh(self):
        other = carry((DIR / "job.sh").read_bytes() + b"echo more\n", "D")
        void, _ = self.one_void(self.set_cmd(other))
        self.assertEqual(void, ["command"])

    def test_a_command_for_another_workload(self):
        void, _ = self.one_void(self.set_cmd(carry((DIR / "job.sh").read_bytes(), "B")))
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
            "RUSTUP_TOOLCHAIN=1.100.1 W=D bash results/2026-12-16-bd-at-vcpus/job.sh"
        )
        void, _ = self.one_void(self.set_cmd(cmd))
        self.assertEqual(void, ["command"])

    def test_dec30s_job_folder_as_committed_is_void(self):
        def change(d):
            shutil.rmtree(d)
            shutil.copytree(DEC30 / "runner" / self.s.DEC30["D"]["job"], d)

        void, _ = self.one_void(change)
        self.assertEqual(void, ["commit", "command", "prediction", "rows_commit"])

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
            ("cells.txt", "D4 D8", "D4", "cells"),
            ("ops.txt", "40000000", "4000000", "ops"),
        ):
            with self.subTest(reason):
                self.setUp()
                void, r = self.one_void(self.edit(path, old, new))
                self.assertEqual(void[0], reason)
                self.assertEqual(r["predictions"]["Z7"]["status"], "missed")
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
            for p in (d / "rows").glob("r6-*.json"):
                p.unlink()

        void, _ = self.one_void(change)
        self.assertEqual(void[0], "rows")
        self.assertIn("20 rows, not 24", void)
        self.assertIn("the job's summary.json is not what its rows give", void)

    def test_a_failed_run(self):
        def change(d):
            t = (d / "runs.tsv").read_text()
            self.assertIn("\tD4\t0\t", t)
            (d / "runs.tsv").write_text(t.replace("\tD4\t0\t", "\tD4\t1\t", 1))

        void, _ = self.one_void(change)
        self.assertIn("1 failed runs", void)

    def test_an_edited_summary(self):
        def change(d):
            s = json.loads((d / "summary.json").read_text())
            s["cells"]["D4"]["floors"]["rate"] /= 2
            (d / "summary.json").write_text(json.dumps(s))

        void, _ = self.one_void(change)
        self.assertEqual(void, ["the job's summary.json is not what its rows give"])

    def test_a_job_that_failed_before_the_script_wrote_anything(self):
        def change(d):
            for p in d.iterdir():
                if p.name not in ("offload.json", "offload.log"):
                    shutil.rmtree(p) if p.is_dir() else p.unlink()
            (d / "offload.json").write_text(
                '{"rc": 97, "seconds": 3, "commit": "%s"}\n' % self.s.PIN
            )

        void, r = self.one_void(change)
        self.assertEqual(void[0], "exit code 97")
        self.assertTrue(any(v.startswith("unreadable") for v in void), void)
        self.assertIsNone(r["jobs"]["1D"]["cpu"])
        self.assertNotIn("1D", r["predictions"]["Z7"]["jobs"])

    def test_a_folder_with_no_offload_record(self):
        void, _ = self.one_void(lambda d: (d / "offload.json").unlink())
        self.assertTrue(void[0].startswith("no offload record"), void)

    def test_a_job_is_never_void_for_its_figures_or_its_model(self):
        ds = self.eighteen()
        self.scaled("1A", factor=0.2)
        self.model(ds["2B"], "A CPU Nobody Has Seen")
        r = self.s.score()
        self.assertEqual(r["void_jobs"], [])
        self.assertEqual(len(r["workloads"]["B"]["models"]), 2)


def dry_rows(d, w, ops, rounds=2):
    """A job folder cut to a dry run's shape: `rounds` rounds, `ops`
    operations per run phase, and the summary those rows give."""
    s = load()
    t = s.table(w)
    for p in (d / "rows").glob("*.json"):
        if int(re.match(r"r(\d+)-", p.name).group(1)) > rounds:
            p.unlink()
            continue
        row = json.loads(p.read_text())
        row["ops"] = ops
        counts = list(row["run"]["per_op"].values())
        for v in counts:
            v["count"] = 0
        counts[0]["count"] = ops
        p.write_text(json.dumps(row))
    lines = (d / "runs.tsv").read_text().splitlines()
    keep = [lines[0]] + [x for x in lines[1:] if int(x.split("\t")[1]) <= rounds]
    (d / "runs.tsv").write_text("\n".join(keep) + "\n")
    (d / "ops.txt").write_text(f"{ops}\n")
    (d / "summary.json").write_text(json.dumps(t.summarise(t.load(d))))


class DryShaped(Fixture):
    """A dry run's files never score: 2 rounds, 8 rows, other operation
    counts, another command."""

    def dry_download(self, name="77"):
        """dry-run/<id>/ as dispatch.sh collect leaves it."""
        d = self.tmp / "dry-run" / name
        d.mkdir(parents=True)
        for w, ops in self.s.DRY_OPS.items():
            shutil.copytree(self.template(w), d / f"dry-{w}")
            for n in ("offload.json", "offload.log"):
                (d / f"dry-{w}" / n).unlink()
            dry_rows(d / f"dry-{w}", w, ops)
        (d / "offload.json").write_text(
            json.dumps({"rc": 0, "seconds": 900, "commit": self.s.PIN}) + "\n"
        )
        (d / "offload.log").write_text(
            f"repo Savi-Swar/storage-engine commit {self.s.PIN}\n"
            "runner x86_64 nproc 4 mem 15G\n"
            f"cmd: {carry((DIR / 'dry.sh').read_bytes())}\n---\n"
            f"h2h-ycsb-3job dry pin {self.s.PIN} prediction {self.s.digest()}\n"
            + "".join(
                f"RESULT W={w} rc=0 rows=8 runs_failed=0 summary=ok\n" for w in "ABC"
            )
            + "--- rc=0 seconds=900\n"
        )
        return d

    def test_one_dry_folder_in_runner_is_void(self):
        ds = self.eighteen()
        dry_rows(ds["1A"], "A", self.s.DRY_OPS["A"])
        log = ds["1A"] / "offload.log"
        log.write_text(
            re.sub(
                r"(?m)^cmd: .*$",
                lambda m: f"cmd: {carry((DIR / 'dry.sh').read_bytes())}",
                log.read_text(),
            ).replace("h2h-ycsb-3job pin", "h2h-ycsb-3job dry pin")
        )
        r = self.s.score()
        self.assertEqual(r["void_jobs"], ["1A"])
        void = r["jobs"]["1A"]["void"]
        self.assertEqual(
            void, ["command", "prediction", "ops", "rows", "8 rows, not 24"]
        )
        self.assertNotIn("cells", r["jobs"]["1A"])
        self.assertEqual(r["incomplete_workloads"], ["A"])
        self.assertFalse(r["complete"])
        self.assertNotEqual(r["predictions"]["Z1"]["status"], "held")

    def test_dry_sized_rows_under_the_scored_command_are_still_void(self):
        """All 24 rows, the scored command, a consistent summary: only the
        operation count is a dry run's, and that alone voids the job."""
        ds = self.eighteen()
        dry_rows(ds["2B"], "B", self.s.DRY_OPS["B"], rounds=6)
        r = self.s.score()
        self.assertEqual(r["void_jobs"], ["2B"])
        self.assertEqual(r["jobs"]["2B"]["void"], ["ops"])

    def test_the_whole_dry_download_in_runner_is_void(self):
        self.eighteen()
        (self.tmp / "runner" / "3C").unlink()
        shutil.move(self.dry_download(), self.tmp / "runner" / "3C")
        r = self.s.score()
        self.assertEqual(r["void_jobs"], ["3C"])
        self.assertTrue(
            any(v.startswith("unreadable") for v in r["jobs"]["3C"]["void"])
        )
        self.assertTrue(
            any(v.startswith("summary refused") for v in r["jobs"]["3C"]["void"])
        )

    def test_the_dry_reader_passes_a_dry_download(self):
        d = self.dry_download()
        r = self.s.dry(d)
        self.assertEqual([k for k, ok in r.items() if not ok], [])
        self.assertEqual(len(r), 4 + 3 * 14)
        self.assertEqual(self.s.main(["--dry", str(d)]), 0)
        self.assertFalse((self.tmp / "scored.json").exists())

    def test_the_dry_reader_fails_what_a_dry_run_must_prove(self):
        d = self.dry_download()
        log = d / "offload.log"
        log.write_text(log.read_text().replace("RESULT W=B rc=0", "RESULT W=B rc=1"))
        (d / "dry-C" / "build.txt").write_text("default\n")
        (d / "dry-A" / "rows" / "r2-l-o-A8.json").unlink()
        r = self.s.dry(d)
        self.assertEqual(
            [k for k, ok in r.items() if not ok],
            ["A_rows", "A_runs", "A_summary", "B_result_line", "C_build"],
        )
        self.assertEqual(self.s.main(["--dry", str(d)]), 1)

    def test_the_dry_reader_fails_a_scored_job_and_another_script(self):
        d = self.dry_download()
        log = d / "offload.log"
        log.write_text(
            re.sub(
                r"(?m)^cmd: .*$",
                lambda m: f"cmd: {carry((DIR / 'job.sh').read_bytes())}",
                log.read_text(),
            )
        )
        shutil.rmtree(d / "dry-A")
        shutil.copytree(self.template("A"), d / "dry-A")
        r = self.s.dry(d)
        self.assertEqual(
            [k for k, ok in r.items() if not ok], ["carried", "A_ops", "A_rows"]
        )

    def test_the_dry_counts_are_what_dec30s_dry_script_writes(self):
        dry = (DEC30 / "dry.sh").read_text()
        sed = re.search(r"sed (-e '.*') \"\$src\"", dry).group(1)
        edits = re.findall(r"-e 's/([^/]+)/([^/]+)/'", sed)
        self.assertEqual(len(edits), 3)
        for w, ops in self.s.DRY_OPS.items():
            text = (ROOT / self.s.P["script"][w]).read_text()
            changed = 0
            for old, new in edits:
                pattern = re.compile(old.replace(")", r"\)"), re.MULTILINE)
                text, n = pattern.subn(new, text)
                changed += n
            self.assertEqual((w, changed), (w, 2))
            self.assertIn(f"ROUNDS={self.s.DRY_ROUNDS}\n", text)
            self.assertRegex(text, rf"(?m)^(  {w}\) )?OPS={ops}( ;;)?$")
        self.assertIn("for w in A B C; do", dry)
        self.assertIn('d="$OUT/dry-$w"', dry)


class Unscored(Fixture):
    def test_a_short_w4_cell_is_reported_and_leaves_its_workload_incomplete(self):
        self.eighteen()
        self.s.UNSCORED_BELOW = 26.0  # B4's shortest run phase on Dec 30 is 25.2 s
        r = self.s.score()
        self.assertEqual(r["unscored_w4"], ["1B", "2B", "3B"])
        self.assertEqual(r["void_jobs"], [])
        self.assertEqual(r["incomplete_workloads"], ["B"])
        self.assertEqual(r["workloads"]["B"]["jobs"], [])
        self.assertIsNone(r["workloads"]["B"]["range"])
        self.assertFalse(r["complete"])
        self.assertEqual(r["stopping_rule_problems"], [])
        st = {n: p["status"] for n, p in r["predictions"].items()}
        self.assertEqual(set(st.values()), {"incomplete"})
        self.assertFalse(r["jobs"]["1B"]["cells"]["B4"]["scored"])

    def test_an_unscored_cell_is_reported_against_every_bound(self):
        jobs = self.eighteen()
        self.s.UNSCORED_BELOW = 26.0  # B4 is 25.2 s on Dec 30: B is unscored
        self.scaled("1B", factor=0.5)  # 1B's W4 ratios under 0.667 and 0.75
        r = self.s.score()
        un = {x["job"]: x for x in r["workloads"]["B"]["unscored"]}
        self.assertEqual(sorted(un), ["1B", "2B", "3B"])
        self.assertEqual(un["1B"]["outside"], {"Z1": True, "Z2": True, "Z3": True, "Z6": False})
        self.assertEqual(un["2B"]["outside"], {"Z1": False, "Z2": False, "Z3": False, "Z6": False})
        self.assertAlmostEqual(min(un["1B"]["ratios"]) * 2, min(un["2B"]["ratios"]))
        self.assertAlmostEqual(un["1B"]["run_secs_min"], 25.152951551)
        for z in ("Z1", "Z2", "Z3"):
            self.assertEqual(r["predictions"][z]["unscored_outside"], ["1B"], z)
            self.assertEqual(r["predictions"][z]["status"], "incomplete", z)
        self.assertEqual(r["predictions"]["Z6"]["unscored_outside"], [])
        # Z6 for a read workload's tail, and an unscored A cell has no Z6.
        self.scaled("2B", key="read_p99", factor=2.0)
        r = self.s.score()
        self.assertEqual(r["predictions"]["Z6"]["unscored_outside"], ["2B"])
        self.s.UNSCORED_BELOW = 1e9
        r = self.s.score()
        self.assertIsNone({x["job"]: x for x in r["workloads"]["A"]["unscored"]}["1A"]["outside"]["Z6"])
        # The outcome prints them beside the workload's range.
        text = "\n".join(self.s.outcome(r))
        self.assertIn("1B (", text)
        self.assertIn("outside Z1, Z2, Z3", text)

    def test_each_bound_is_its_own(self):
        self.eighteen()
        self.s.UNSCORED_BELOW = 26.0
        base = min(self.s.score()["workloads"]["B"]["unscored"][0]["ratios"])
        real = self.s.summary
        # 2B between Z1's 0.667 and Z2's 0.75; 3B above B's band only.
        hi = self.s.BANDS["B"][1]
        factors = {"2B": 0.72 / base, "3B": 1.01 * hi / base}

        def fake(d, w):
            out = real(d, w)
            f = factors.get(d.name)
            if f:
                v = out["cells"][f"{w}4"]["ratios"]["rate"]
                for o in v:
                    v[o] = v[o] * f if d.name == "2B" else max(v[o] * f, hi * 1.01)
            return out

        self.s.summary = fake
        un = {x["job"]: x["outside"] for x in self.s.score()["workloads"]["B"]["unscored"]}
        self.assertEqual(un["2B"], {"Z1": False, "Z2": True, "Z3": True, "Z6": False})
        self.assertEqual(un["3B"], {"Z1": False, "Z2": False, "Z3": True, "Z6": False})

    def test_the_cut_off_is_the_documents(self):
        self.assertEqual(self.s.UNSCORED_BELOW, 20.0)
        self.eighteen()
        secs = [
            v["cells"][f"{v['workload']}4"]["run_secs"]["min"]
            for v in self.s.score()["jobs"].values()
        ]
        self.assertAlmostEqual(min(secs), 25.152951551)


class Exact(Fixture):
    """Figures set to exact values after the summary: the rules at their
    bounds, and the addendum's reporting lines (verifier read of 42d1caa)."""

    def set(self, values):
        """values: {(job, key): [o_first value, l_first value]} on W4."""
        real = self.s.summary

        def fake(d, w):
            out = real(d, w)
            for (job, key), vals in values.items():
                if d.name == job:
                    r = out["cells"][f"{w}4"]["ratios"][key]
                    for o, x in zip(self.s.ORDERS, vals):
                        r[o] = x
            return out

        self.s.summary = fake

    def preds(self):
        return self.s.score()["predictions"]

    # Addendum A2: unscored cells.
    def test_unscored_cells_at_the_z1_and_z2_bounds_are_not_outside(self):
        self.eighteen()
        self.s.UNSCORED_BELOW = 26.0  # B is unscored
        lo = self.s.WITHIN_MIN
        self.set({("2B", "rate"): [lo, 1.0], ("3B", "rate"): [self.s.LOWEST_MIN, 1.0]})
        r = self.s.score()
        un = {x["job"]: x["outside"] for x in r["workloads"]["B"]["unscored"]}
        self.assertEqual((un["2B"]["Z1"], un["2B"]["Z2"]), (False, True))
        self.assertEqual((un["3B"]["Z1"], un["3B"]["Z2"]), (False, False))
        # Each prediction carries its own bound's list.
        p = r["predictions"]
        self.assertEqual(p["Z1"]["unscored_outside"], [])
        self.assertEqual(p["Z2"]["unscored_outside"], ["2B"])

    def test_an_unscored_read_tail_is_outside_z6_if_either_order_is(self):
        self.eighteen()
        self.s.UNSCORED_BELOW = 26.0
        top = self.s.READ_P99_MAX
        self.set({("2B", "read_p99"): [top * 0.5, top * 1.1], ("3B", "read_p99"): [top, top * 0.5]})
        un = {x["job"]: x["outside"] for x in self.s.score()["workloads"]["B"]["unscored"]}
        self.assertEqual((un["2B"]["Z6"], un["3B"]["Z6"]), (True, False))

    def test_a_scored_cell_is_never_listed_as_unscored(self):
        self.eighteen()
        r = self.s.score()
        self.assertEqual({w: v["unscored"] for w, v in r["workloads"].items()},
                         {w: [] for w in "ABCDEF"})
        self.s.UNSCORED_BELOW = 26.0
        r = self.s.score()
        self.assertEqual([w for w, v in r["workloads"].items() if v["unscored"]], ["B"])
        self.assertEqual(sorted(x["job"] for x in r["workloads"]["B"]["unscored"]), ["1B", "2B", "3B"])

    def test_the_outcome_rounds_against_this_engine(self):
        self.eighteen()
        self.s.UNSCORED_BELOW = 26.0
        rows = {line.split(" | ")[0][2:]: line for line in self.s.outcome(self.s.score())[2:]}
        # A's margin is its W4 floor, 17.63%: up to 17.7%, never 17.6%.
        self.assertIn("| up to 17.7% |", rows["A"])
        # B's shortest run phase is 25.153 s: 25.1 s; its ratios 1.0251 and
        # 1.0444: 1.02 (down) to 1.05 (up).
        self.assertIn("shortest run phase 25.1 s", rows["B"])
        self.assertIn("): 1.02 to 1.05, inside every bound", rows["B"])

    def test_a_replacement_needs_three_of_each_in_the_first_eighteen(self):
        for rd in (1, 2, 3):
            for w in "ABCDEF":
                self.job("A" if (rd, w) == (3, "F") else w, name=f"{rd}{w}", link=True)
        self.assertEqual(self.s.replacement("A"),
                         "the first jobs in dispatched.txt are not 3 of each of A to F")

    # Rules of the text as first pushed.
    def test_z4_needs_every_ratio_within_the_margin(self):
        self.eighteen()
        self.s.DEC30["A"] = dict(self.s.DEC30["A"], median=1.0, floor=0.5)
        self.set({("1A", "rate"): [1.0, 1.6]})
        z4 = {x["job"]: x for x in self.preds()["Z4"]["jobs"]}
        self.assertIs(z4["1A"]["held"], False)

    def test_z4_compares_with_dec30s_median(self):
        self.eighteen()
        self.s.DEC30["A"] = dict(self.s.DEC30["A"], ratios=[0.1, 5.0], median=1.0, floor=0.5)
        self.set({("1A", "rate"): [1.0, 1.0]})
        z4 = {x["job"]: x for x in self.preds()["Z4"]["jobs"]}
        self.assertEqual(z4["1A"]["over_dec30"], [1.0, 1.0])
        self.assertIs(z4["1A"]["held"], True)

    # Each rule at its bound holds.
    def test_z1_and_z2_at_their_bounds(self):
        self.eighteen()
        self.set({("1A", "rate"): [self.s.WITHIN_MIN, 0.85]})
        self.assertIs(self.preds()["Z1"]["held"], True)
        self.set({("1A", "rate"): [self.s.LOWEST_MIN, 0.85]})
        self.assertIs(self.preds()["Z2"]["held"], True)

    def test_z3_at_both_ends_of_the_band(self):
        self.eighteen()
        lo, hi = self.s.BANDS["E"]
        self.set({("1E", "rate"): [lo, hi]})
        z3 = self.preds()["Z3"]["workloads"]["E"]
        self.assertEqual((z3["range"]["min"], z3["range"]["max"], z3["inside"]), (lo, hi, True))

    def test_z4_at_the_margin(self):
        self.eighteen()
        self.s.DEC30["A"] = dict(self.s.DEC30["A"], median=1.0, floor=0.5)
        self.set({("1A", "rate"): [1.5, 0.5]})
        z4 = {x["job"]: x for x in self.preds()["Z4"]["jobs"]}
        self.assertEqual((z4["1A"]["margin"], z4["1A"]["held"]), (0.5, True))

    def test_z6_at_its_bound(self):
        self.eighteen()
        self.set({("1B", "read_p99"): [self.s.READ_P99_MAX, 1.0]})
        self.assertIs(self.preds()["Z6"]["held"], True)


class MissingAndDuplicate(Fixture):
    def test_fewer_than_eighteen_jobs_is_a_broken_run_and_nothing_is_written(self):
        for rd in (1, 2, 3):
            for w in "ABCDEF":
                if (rd, w) != (3, "F"):
                    self.job(w, name=f"{rd}{w}")
        r = self.s.score()
        self.assertEqual(r["incomplete_workloads"], ["F"])
        self.assertEqual(len(r["stopping_rule_problems"]), 1)
        self.assertIn("not 3 of each of A to F", r["stopping_rule_problems"][0])
        self.assertFalse(r["complete"])
        for p in r["predictions"].values():
            self.assertIsNot(p["held"], True)
        self.assertEqual(r["predictions"]["Z1"]["status"], "incomplete")
        self.assertEqual(len(r["workloads"]["F"]["jobs"]), 2)
        with self.assertRaisesRegex(ValueError, "stopping rule broken"):
            self.s.main([])
        self.assertFalse((self.tmp / "scored.json").exists())

    def test_no_job_at_all_holds_nothing(self):
        r = self.s.score()
        self.assertEqual(r["incomplete_workloads"], list("ABCDEF"))
        for p in r["predictions"].values():
            self.assertIsNone(p["held"])
            self.assertEqual(p["status"], "not measured")
        with self.assertRaises(ValueError):
            self.s.main([])

    def test_a_workload_whose_replacement_is_void_too_is_incomplete_not_passed(self):
        ds = self.eighteen()
        (ds["1F"] / "build.txt").write_text("default\n")
        d = self.job("F", name="4F")
        (d / "build.txt").write_text("default\n")
        r = self.s.score()
        self.assertEqual(r["void_jobs"], ["1F", "4F"])
        self.assertEqual(r["stopping_rule_problems"], [])
        self.assertEqual(r["incomplete_workloads"], ["F"])
        self.assertFalse(r["complete"])
        p = r["predictions"]
        self.assertEqual(p["Z1"]["status"], "incomplete")
        self.assertIsNone(p["Z3"]["held"])
        self.assertEqual(p["Z7"]["status"], "missed")
        self.assertEqual(self.s.main([]), 0)
        self.assertFalse(json.loads((self.tmp / "scored.json").read_text())["complete"])

    def test_a_miss_is_a_miss_on_an_incomplete_run(self):
        ds = self.eighteen()
        (ds["1F"] / "build.txt").write_text("default\n")
        self.scaled("2A", factor=0.7)
        r = self.s.score()
        self.assertEqual(r["predictions"]["Z1"]["status"], "missed")
        self.assertEqual(r["predictions"]["Z6"]["status"], "incomplete")

    def test_a_replaced_void_job_completes_its_workload(self):
        ds = self.eighteen()
        (ds["2C"] / "ops.txt").write_text("1\n")
        self.job("C", name="4C")
        r = self.s.score()
        self.assertEqual(r["void_jobs"], ["2C"])
        self.assertEqual(r["stopping_rule_problems"], [])
        self.assertEqual(
            [x["job"] for x in r["workloads"]["C"]["jobs"]], ["1C", "3C", "4C"]
        )
        self.assertTrue(r["workloads"]["C"]["complete"])

    def test_a_dispatched_job_with_no_folder_is_refused(self):
        self.eighteen()
        (self.tmp / "runner" / "2E").unlink()
        with self.assertRaisesRegex(ValueError, "no results.*2E"):
            self.s.score()

    def test_a_folder_that_was_not_dispatched_is_refused(self):
        self.eighteen()
        shutil.copytree(self.tmp / "runner" / "1A", self.tmp / "runner" / "999")
        with self.assertRaisesRegex(ValueError, "not in dispatched.txt.*999"):
            self.s.score()

    def test_a_run_id_listed_twice_is_refused(self):
        self.eighteen()
        with open(self.tmp / "dispatched.txt", "a") as f:
            f.write("B 1A\n")
        with self.assertRaisesRegex(ValueError, "listed twice.*1A"):
            self.s.score()

    def test_a_fourth_job_of_a_workload_whose_three_are_valid_breaks_the_rule(self):
        self.eighteen()
        self.job("D", name="4D")
        r = self.s.score()
        self.assertEqual(
            r["stopping_rule_problems"],
            ["replacements for workloads ['D']; the void first jobs call for []"],
        )
        # The fourth job is in no range until the rule is satisfied: main refuses.
        with self.assertRaises(ValueError):
            self.s.main([])


class NoArtifact(Fixture):
    """Addendum A1: a run that ended with no artifact is void by the note
    `dispatch.sh collect` writes; one cancelled before its stop bound is
    void and is not replaced."""

    def test_a_noted_run_is_void_with_how_it_ended(self):
        jobs = self.eighteen()
        note(jobs["2C"])
        r = self.s.score()
        self.assertEqual(r["void_jobs"], ["2C"])
        self.assertEqual(r["jobs"]["2C"]["void"], ["no artifact: the run ended failure 12 minutes after it was created"])
        self.assertEqual(r["stopping_rule_problems"], ["replacements for workloads []; the void first jobs call for ['C']"])

    def test_a_note_that_does_not_say_the_run_ended_is_no_record(self):
        jobs = self.eighteen()
        for bad in ({"status": "in_progress"}, {"conclusion": ""}, {"run": "x"}, {"ended_at": "2026-12-30T17:00:00Z"}):
            note(jobs["2C"], **bad)
            self.assertIn("no offload record", self.s.score()["jobs"]["2C"]["void"][0], bad)

    def test_the_stop_bound_is_twice_the_scored_timeout(self):
        self.assertEqual(self.s.STOP_BOUND, 180)
        self.assertEqual(self.s.P["addendum"]["stop_bound_min"], {"job": 180, "dry": 80})
        sh = (DIR / "dispatch.sh").read_text()
        t = dict(re.findall(r"\b(T_JOB|T_DRY|STOP_JOB|STOP_DRY)=(\d+)", sh))
        self.assertEqual({k: int(v) for k, v in t.items()}, {"T_JOB": 90, "T_DRY": 40, "STOP_JOB": 180, "STOP_DRY": 80})

    def test_cancelled_before_and_at_the_bound(self):
        jobs = self.eighteen()
        note(jobs["2C"], "cancelled", ended="2026-12-30T20:59:00Z")  # 179 minutes
        r = self.s.score()
        self.assertEqual(r["cancelled_before_stop_bound"], ["2C"])
        self.assertEqual(r["stopping_rule_problems"], [])
        note(jobs["2C"], "cancelled", ended="2026-12-30T21:00:00Z")  # 180 minutes
        r = self.s.score()
        self.assertEqual(r["cancelled_before_stop_bound"], [])
        self.assertNotEqual(r["stopping_rule_problems"], [])


class Replacement(Fixture):
    """`score.py --replace <workload>`: what dispatch.sh asks before it
    sends a replacement. "" means the stopping rule calls for one."""

    def test_only_a_workload_with_a_void_first_job_waiting(self):
        jobs = self.eighteen()
        self.assertEqual(self.s.replacement("C"), "workload C has no void first job waiting for a replacement")
        note(jobs["2C"])
        self.assertEqual(self.s.replacement("C"), "")
        self.assertIn("no void first job", self.s.replacement("D"))
        self.assertIn("workload must be A to F", self.s.replacement("G"))

    def test_the_four_go_to_the_first_void_jobs_in_dispatch_order(self):
        jobs = self.eighteen()
        for j in ("1A", "1B", "1C", "1D", "1E"):
            note(jobs[j])
        for w in "ABCD":
            self.assertEqual(self.s.replacement(w), "", w)
        self.assertIn("the 4 replacements go to the first void jobs in dispatch order: ['A', 'B', 'C', 'D']",
                      self.s.replacement("E"))

    def test_a_workload_takes_as_many_as_it_has_void_first_jobs(self):
        jobs = self.eighteen()
        note(jobs["1C"]); note(jobs["2C"])
        self.assertEqual(self.s.replacement("C"), "")
        with open(self.tmp / "dispatched.txt", "a") as f:
            f.write("C 4C\n")
        self.assertEqual(self.s.replacement("C"), "")
        with open(self.tmp / "dispatched.txt", "a") as f:
            f.write("C 5C\n")
        self.assertIn("already has its 2 replacements", self.s.replacement("C"))

    def test_an_early_cancel_is_not_replaced(self):
        jobs = self.eighteen()
        note(jobs["2C"], "cancelled", ended="2026-12-30T18:30:00Z")
        self.assertIn("before the stop bound of 180", self.s.replacement("C"))

    def test_the_first_jobs_must_be_collected(self):
        self.eighteen()
        shutil.rmtree(self.tmp / "runner" / "3F") if not (self.tmp / "runner" / "3F").is_symlink() else (self.tmp / "runner" / "3F").unlink()
        self.assertEqual(self.s.replacement("A"), "job 3F of workload F is not collected")

    def test_main_answers_for_dispatch_sh(self):
        jobs = self.eighteen()
        note(jobs["2C"])
        self.assertEqual(self.s.main(["--replace", "C", str(self.tmp), str(self.tmp / "dispatched.txt")]), 0)
        self.assertEqual(self.s.main(["--replace", "D", str(self.tmp), str(self.tmp / "dispatched.txt")]), 1)


class StoppingRule(unittest.TestCase):
    def setUp(self):
        self.s = load()
        self.first = [(w, f"{rd}{w}") for rd in (1, 2, 3) for w in "ABCDEF"]

    def check(self, order, void=(), early=()):
        return self.s.check_stopping(order, set(void), set(early))

    def test_three_rounds_of_a_to_f_and_no_other_order(self):
        self.assertEqual(self.check(self.first), [])
        for order in (sorted(self.first), self.first[1:6] + self.first[:1] + self.first[6:]):
            (problem,) = self.check(order)
            self.assertIn("not three rounds of A to F", problem)

    def test_a_run_cancelled_before_its_stop_bound_takes_no_replacement(self):
        (problem,) = self.check(self.first + [("C", "4C")], ["2C"], early=["2C"])
        self.assertEqual(problem, "replacements for workloads ['C']; the void first jobs call for []")
        self.assertEqual(self.check(self.first, ["2C"], early=["2C"]), [])
        # The early cancel does not pass its replacement to a later void job.
        self.assertEqual(self.check(self.first + [("D", "4D")], ["1A", "1B", "1C", "1D", "2E"], early=["1A"]),
                         ["replacements for workloads ['D']; the void first jobs call for ['B', 'C', 'D', 'E']"])

    def test_the_first_eighteen_are_three_of_each(self):
        for order in (
            self.first[:17],
            self.first[:17] + [("A", "4A")],
            self.first[:17] + [("G", "1G")],
            [],
        ):
            (problem,) = self.check(order)
            self.assertIn("not 3 of each of A to F", problem)

    def test_a_void_first_job_is_replaced_once_in_its_workload(self):
        (problem,) = self.check(self.first, ["2C"])
        self.assertEqual(
            problem, "replacements for workloads []; the void first jobs call for ['C']"
        )
        self.assertEqual(self.check(self.first + [("C", "4C")], ["2C"]), [])
        # A void replacement is not replaced.
        self.assertEqual(self.check(self.first + [("C", "4C")], ["2C", "4C"]), [])
        self.assertNotEqual(
            self.check(self.first + [("C", "4C"), ("C", "5C")], ["2C", "4C"]), []
        )
        self.assertNotEqual(self.check(self.first + [("D", "4D")], ["2C"]), [])

    def test_two_void_jobs_of_one_workload_take_two_replacements(self):
        order = self.first + [("C", "4C"), ("C", "5C")]
        self.assertEqual(self.check(order, ["1C", "2C"]), [])
        self.assertNotEqual(self.check(order, ["1C"]), [])

    def test_four_replacements_go_to_the_first_void_jobs_in_dispatch_order(self):
        void = ["1A", "1B", "1C", "1D", "1E"]
        four = [("A", "4A"), ("B", "4B"), ("C", "4C"), ("D", "4D")]
        self.assertEqual(self.check(self.first + four, void), [])
        self.assertEqual(self.check(self.first + four[::-1], void), [])
        self.assertNotEqual(self.check(self.first + four[:3] + [("E", "4E")], void), [])
        self.assertNotEqual(self.check(self.first + four + [("E", "4E")], void), [])
        self.assertNotEqual(self.check(self.first + four[:3], void), [])


class FrozenText(unittest.TestCase):
    """The scorer's constants, the scripts and protocol.json are the ones
    prediction.md states, and its comparisons are the committed sources."""

    @classmethod
    def setUpClass(cls):
        cls.s = load()
        cls.raw = (DIR / "prediction.md").read_text()
        cls.text = " ".join(cls.raw.split())

    def rows(self, first_cell):
        out = []
        for line in self.raw.splitlines():
            cells = [c.strip() for c in line.strip().strip("|").split("|")]
            if line.strip().startswith("|") and re.fullmatch(first_cell, cells[0]):
                out.append(cells)
        return out

    def test_two_outcome_boundaries_and_nothing_scored_below_the_last(self):
        # One under the text as first pushed, one under the addendum.
        self.assertEqual(self.raw.count("\n## Outcome\n"), 2)
        below = self.raw.rpartition("\n## Outcome\n")[2]
        self.assertNotRegex(below, r"\d\.\d\d")
        first_outcome = self.raw.split("\n## Outcome\n")[1].partition("\n## ")[0]
        self.assertEqual(first_outcome, "\nNot run yet. Nothing has been dispatched.\n")

    def test_the_text_as_first_pushed_is_a_prefix(self):
        # sha256 of the text above the first "## Outcome" line, as pushed in
        # 00edb67 (the hash job.sh and dry.sh carried there).
        head = self.raw.split("\n## Outcome\n")[0]
        self.assertEqual(
            hashlib.sha256(head.encode()).hexdigest(),
            "9eb5bb2bca352374903c4a6b01b8ed8525b3ae4cd22d7a8e349e2aaa77e1efae",
        )
        self.assertIn("\n## Addendum, 2026-12-31 (before any run)", self.raw.rpartition("\n## Outcome\n")[0])

    def test_the_addendum_states_the_stop_bounds(self):
        add = " ".join(self.raw.rpartition("\n## Addendum, 2026-12-31")[2].split())
        b = self.s.P["addendum"]["stop_bound_min"]
        self.assertIn(f"queued or running {b['job']} minutes after GitHub created it "
                      f"(a dry run: {b['dry']} minutes)", add)
        # A3: the Dec 30 W4 rate floors as a spread, rounded outward.
        f = [v["floor"] for v in self.s.DEC30.values()]
        lo, hi = math.floor(min(f) * 100), math.ceil(max(f) * 100)
        self.assertIn(f"a margin of {lo}% to {hi}% (the W4 rate floors on Dec 30)", add)
        self.assertEqual((lo, hi), (8, 18))

    def test_the_scripts_carry_the_frozen_hash(self):
        head = self.raw.rpartition("\n## Outcome\n")[0]
        want = hashlib.sha256(head.encode()).hexdigest()
        self.assertEqual(self.s.digest(), want)
        for n in ("job.sh", "dry.sh"):
            self.assertIn(f"\nPREDICTION={want}\n", (DIR / n).read_text(), n)

    def test_text_below_the_boundary_does_not_change_the_hash(self):
        tmp = Path(tempfile.mkdtemp())
        self.addCleanup(shutil.rmtree, tmp)
        (tmp / "prediction.md").write_text(self.raw + "\nZ1 held: 0.84 to 1.30.\n")
        s = load()
        s.FROZEN = tmp
        self.assertEqual(s.digest(), self.s.digest())
        (tmp / "prediction.md").write_text(
            self.raw.replace("0.78 to 1.25", "0.78 to 1.35")
        )
        self.assertNotEqual(s.digest(), self.s.digest())

    def test_the_constants_table_is_the_scorers_and_the_dispatchers(self):
        c = {r[0]: r[1] for r in self.rows(r"[a-zA-Z].*") if len(r) == 2}
        s = self.s
        self.assertEqual(c["pinned commit"], f"`{s.PIN}`")
        self.assertEqual(c["jobs per workload"], str(s.PER_WORKLOAD))
        self.assertEqual(c["replacements in all"], str(s.REPLACEMENTS))
        self.assertEqual(c["rounds per job"], str(s.ROUNDS))
        self.assertEqual(c["rows per job"], str(s.ROWS))
        self.assertEqual(len(s.expected_rows("A")), s.ROWS)
        self.assertEqual(float(c["Z1: RocksDB within"]), 1 / s.WITHIN_MIN)
        self.assertEqual(c["Z2: lowest W4 ratio at least"], f"{s.LOWEST_MIN:.2f}")
        self.assertEqual(c["Z6: W4 read p99 ratio at most"], f"{s.READ_P99_MAX:.2f}")
        self.assertEqual(
            float(c["a W4 cell is scored from a shortest run phase of (seconds)"]),
            s.UNSCORED_BELOW,
        )
        sh = (DIR / "dispatch.sh").read_text()
        self.assertIn(
            f"PER_WORKLOAD={c['jobs per workload']} REPLACEMENTS={c['replacements in all']} "
            f"IN_FLIGHT={c['jobs in flight at most']} "
            f"T_JOB={c['offload timeout, scored job (minutes)']} "
            f"T_DRY={c['offload timeout, dry run (minutes)']} "
            # The addendum's stop bounds: twice each timeout.
            f"STOP_JOB={2 * int(c['offload timeout, scored job (minutes)'])} "
            f"STOP_DRY={2 * int(c['offload timeout, dry run (minutes)'])}\n",
            sh,
        )
        self.assertIn(f"\nPIN={s.PIN}\n", sh)
        for n in ("job.sh", "dry.sh"):
            self.assertIn(f"\nPIN={s.PIN}\n", (DIR / n).read_text())

    def test_the_model_statements_are_the_scorers(self):
        src = (DIR / "score.py").read_text()
        for words in (
            "one model drawn",
            "no difference between models beyond the noise",
            "models differ beyond the noise",
            "jobs differ beyond the noise; the model is not separated from the runner",
        ):
            self.assertIn(f'"{words}"', src)
        for words in (
            "one model drawn: nothing about models",
            '"no difference between models beyond the noise"',
            '"models differ beyond the noise"',
            '"jobs differ beyond the noise; the model is not separated from the runner"',
            "is more than (1 + m) times the second group's highest",
            "m the largest W4 rate floor among the jobs of both groups",
            "3 jobs, 2 run orders, 6 figures, lowest to highest",
        ):
            self.assertIn(words, self.text)

    def test_the_sentences_state_the_same_constants(self):
        s = self.s
        n = s.PER_WORKLOAD * 6
        for words in (
            "every W4 ratio is at least 1/1.5 (0.667)",
            f"of the run is at least {s.LOWEST_MIN:.2f}",
            f"is at most {s.READ_P99_MAX:.2f}",
            "Eighteen scored jobs, three per workload",
            f"There are {s.REPLACEMENTS} replacements in all",
            f"So at most {n + s.REPLACEMENTS} jobs run",
            "shortest run phase is under 20 s is reported, not scored",
            "the rows are not exactly the 24 of 6 rounds, 2 cells and 2 engines",
            "offload's `-t 90`",
            "with `-t 40`",
            "At most 2 are in flight at a time",
            "(36 figures when the run is complete)",
        ):
            self.assertIn(words, self.text)
        self.assertEqual(n, 18)
        self.assertAlmostEqual(s.WITHIN_MIN, 0.667, places=3)

    def test_the_table_is_dec30s_and_dec16s_committed_figures_and_the_bands(self):
        from check_readme_numbers import down, up

        d = json.loads((DEC30 / "scored.json").read_text())
        short = {
            XEON: "Xeon 6975P-C",
            "INTEL(R) XEON(R) PLATINUM 8573C": "Xeon Platinum 8573C",
            X8370: "Xeon Platinum 8370C",
            EPYC_7763: "EPYC 7763",
            "AMD EPYC 9V45 96-Core Processor": "EPYC 9V45",
            EPYC_9V74: "EPYC 9V74",
        }

        def span(v):
            a, b = down(min(v), ".2f"), down(max(v), ".2f")
            return a if a == b else f"{a} to {b}"

        table = {r[0]: r for r in self.rows(r"[A-F]") if len(r) == 7}
        self.assertEqual(sorted(table), list("ABCDEF"))
        self.assertEqual(sorted(self.s.DEC30), list("ABCDEF"))
        self.assertEqual(len(d["jobs"]), 6)
        for j, v in d["jobs"].items():
            w = v["workload"]
            cell = v["cells"][f"{w}4"]
            x = self.s.DEC30[w]
            ratios = [cell["ratios"]["rate"][o] for o in self.s.ORDERS]
            self.assertEqual(
                (x["job"], x["cpu"], x["ratios"], x["floor"]),
                (j, v["cpu"], ratios, cell["floors"]["rate"]),
            )
            self.assertEqual(x["median"], statistics.median(ratios))
            by = {}
            for b in d["baseline"].values():
                if b["workload"] == w:
                    by.setdefault(short[b["cpu"]], []).extend(
                        b["cells"][f"{w}4"]["ratios"]["rate"].values()
                    )
            old = "; ".join(
                f"{m} {span(r)}"
                for m, r in sorted(by.items(), key=lambda kv: min(kv[1]))
            )
            lo, hi = self.s.BANDS[w]
            self.assertEqual(
                table[w][1:],
                [
                    j,
                    short[v["cpu"]],
                    span(ratios),
                    up(x["floor"], ".1%"),
                    old,
                    f"{lo:.2f} to {hi:.2f}",
                ],
            )
            # Z3: the band holds every figure seen, and is no finer than
            # the Dec 30 job's noise floor.
            seen = ratios + [r for v in by.values() for r in v]
            self.assertTrue(all(lo < r < hi for r in seen), w)
            f = x["floor"]
            self.assertGreaterEqual(hi / lo, (1 + f) / (1 - f), w)
            self.assertGreaterEqual(lo, self.s.LOWEST_MIN)

    def test_other_quoted_figures(self):
        from check_readme_numbers import up

        d = json.loads((DEC30 / "scored.json").read_text())
        p99 = {}
        for src in (d["jobs"], d["baseline"]):
            for j, v in src.items():
                w = v["workload"]
                if w in "BCD":
                    p99[j] = (w, v["cpu"], v["cells"][f"{w}4"])
        top = sorted(
            (
                (max(c["ratios"]["read_p99"].values()), w, cpu, j)
                for j, (w, cpu, c) in p99.items()
            ),
            reverse=True,
        )
        self.assertEqual(
            [(w, cpu) for _, w, cpu, _ in top[:2]], [("B", XEON), ("D", XEON)]
        )
        self.assertIn(top[0][3], d["baseline"])
        self.assertIn(top[1][3], d["jobs"])
        floor = p99[top[1][3]][2]["floors"]["read_p99"]
        self.assertIn(
            f"The highest so far are {up(top[0][0], '.2f')} (B on the Xeon 6975P-C, Dec 16) "
            f"and {up(top[1][0], '.2f')} (D on the Xeon 6975P-C, Dec 30, where that "
            f"figure's floor was {up(floor, '.1%')})",
            self.text,
        )
        self.assertLess(top[0][0], self.s.READ_P99_MAX)
        secs = [
            json.loads(p.read_text())["seconds"]
            for p in (DEC30 / "runner").glob("*/offload.json")
        ]
        self.assertIn(f"took {min(secs):,} to {max(secs):,} s each", self.text)
        self.assertIn(
            f"about {min(secs) // 60} to {-(-max(secs) // 60)} minutes a job", self.text
        )
        hours = 18 * statistics.mean(secs) / 3600
        self.assertIn(f"{round(hours)} runner-hours for eighteen", self.text)
        shortest = min(
            (v["cells"][f"{v['workload']}4"]["run_secs"]["min"], v["workload"])
            for v in d["jobs"].values()
        )
        self.assertIn(
            f"On Dec 30 the shortest W4 run phase was {int(shortest[0])} s ({shortest[1]})",
            self.text,
        )
        self.assertIn("0.83x to 1.34x", self.text)
        allr = [r for x in self.s.DEC30.values() for r in x["ratios"]]
        from check_readme_numbers import down

        self.assertEqual(
            (down(min(allr), ".2f"), down(max(allr), ".2f")), ("0.83", "1.34")
        )

    def test_the_scripts_and_the_protocol_are_dec30s(self):
        spec = importlib.util.spec_from_file_location("d30", DEC30 / "score.py")
        m = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(m)
        p = self.s.P
        self.assertEqual(p["ops"], m.OPS)
        self.assertEqual((p["build"], p["rustc"], p["gcc"]), (m.HWCRC, m.RUSTC, m.GCC))
        self.assertEqual(self.s.UNSCORED_BELOW, m.UNSCORED_BELOW)
        job = (DIR / "job.sh").read_text()
        for w in "ABCDEF":
            # Dec 30's command for the workload, less the toolchain prefix
            # that job.sh runs itself.
            prefix = (
                "rustup toolchain install 1.100.1 --profile minimal > /dev/null 2>&1 && "
                "RUSTUP_TOOLCHAIN=1.100.1 "
            )
            self.assertTrue(m.COMMAND[w].startswith(prefix))
            tail = m.COMMAND[w][len(prefix) :]
            self.assertEqual(tail.split("bash ")[1], p["script"][w])
            self.assertIn(f"bash {p['script'][w]} ;;", job)
        self.assertIn(
            "rustup toolchain install 1.100.1 --profile minimal > /dev/null 2>&1", job
        )
        self.assertIn("export RUSTUP_TOOLCHAIN=1.100.1\n", job)
        self.assertIn(
            "  A|E|F) W=$W bash results/2026-12-17-aef-at-vcpus/job.sh ;;", job
        )
        self.assertIn("  B|D) W=$W bash results/2026-12-16-bd-at-vcpus/job.sh ;;", job)
        self.assertIn("  C) env -u W bash results/2026-12-16-c-at-vcpus/job.sh ;;", job)
        self.assertTrue(
            (DIR / "dry.sh")
            .read_text()
            .endswith("env -u W bash results/2026-12-30-ycsb-h2h-main/dry.sh\n")
        )
        for path, digest in p["scripts"].items():
            self.assertEqual(
                hashlib.sha256((ROOT / path).read_bytes()).hexdigest(), digest, path
            )
        self.assertEqual(
            sorted(p["scripts"]),
            sorted(
                {
                    *p["script"].values(),
                    "results/2026-12-30-ycsb-h2h-main/dry.sh",
                    "scripts/h2h_aef_table.py",
                    "scripts/h2h_reads_table.py",
                    "scripts/h2h_table.py",
                }
            ),
        )

    def test_the_scripts_at_the_pin_are_the_committed_ones(self):
        for path, digest in self.s.P["scripts"].items():
            r = subprocess.run(
                ["git", "show", f"{self.s.PIN}:{path}"],
                cwd=ROOT,
                capture_output=True,
                check=False,
                env=ENV,
            )
            if r.returncode:
                self.skipTest("the pinned commit is not in this clone")
            self.assertEqual(hashlib.sha256(r.stdout).hexdigest(), digest, path)

    def test_the_reference_options_are_dec16s_b_job(self):
        ref = ROOT / self.s.P["reference"]["source"]
        self.assertEqual(ref.name, "49898032217")
        self.assertEqual(self.s.log_options(ref), self.s.P["reference"]["log_options"])
        self.assertEqual(
            self.s.options_file(ref), self.s.P["reference"]["options_file"]
        )
        self.assertIn("job's on the Xeon 6975P-C (49898032217)", self.text)

    def test_the_code_since_dec30_is_what_the_text_says(self):
        r = subprocess.run(
            [
                "git",
                "diff",
                "--name-only",
                "e833031f4516b54e116d5c7488e973f6c227d092",
                self.s.PIN,
                "--",
                "src",
                "Cargo.toml",
                "Cargo.lock",
                *self.s.P["scripts"],
            ],
            cwd=ROOT,
            capture_output=True,
            text=True,
            check=False,
            env=ENV,
        )
        if r.returncode:
            self.skipTest("e833031 or the pinned commit is not in this clone")
        files = r.stdout.split()
        self.assertEqual(
            files,
            [
                "results/2026-12-30-ycsb-h2h-main/dry.sh",
                "src/bin/tpcc.rs",
                "src/bin/ycsb.rs",
                "src/replicated/server.rs",
                "src/replicated/transport.rs",
            ],
        )
        for f in files[1:]:
            self.assertIn(f"`{f}`", self.text)


class Scripts(unittest.TestCase):
    """job.sh and dry.sh as real child processes, with git and rustup
    replaced by stubs on PATH and stub job scripts: nothing is built."""

    def setUp(self):
        self.s = load()
        self.tmp = Path(tempfile.mkdtemp())
        self.addCleanup(shutil.rmtree, self.tmp)
        self.bin = self.tmp / "bin"
        self.bin.mkdir()
        self.work = self.tmp / "work"
        for path in {
            *self.s.P["script"].values(),
            "results/2026-12-30-ycsb-h2h-main/dry.sh",
        }:
            f = self.work / path
            f.parent.mkdir(parents=True, exist_ok=True)
            f.write_text(
                f'echo "ran {path} W=${{W:-unset}} RUSTUP_TOOLCHAIN=$RUSTUP_TOOLCHAIN"\nexit 7\n'
            )
        self.stub("rustup", 'echo "rustup $*" >> "$STUB_LOG"\nexit ${RUSTUP_RC:-0}\n')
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
        if "W" not in env:
            e.pop("W", None)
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

    def test_job_sh_runs_the_workloads_script_and_returns_its_exit_code(self):
        for w in "ABCDEF":
            r, calls = self.run_script("job.sh", W=w)
            self.assertEqual((w, r.returncode), (w, 7))
            lines = r.stdout.splitlines()
            self.assertEqual(
                lines[0],
                f"h2h-ycsb-3job pin {self.s.PIN} prediction {self.s.digest()} W={w}",
            )
            passed = "unset" if w == "C" else w
            self.assertEqual(
                lines[1],
                f"ran {self.s.P['script'][w]} W={passed} RUSTUP_TOOLCHAIN=1.100.1",
            )
            self.assertTrue(
                calls.endswith("rustup toolchain install 1.100.1 --profile minimal\n")
            )

    def test_job_sh_needs_a_known_workload(self):
        r, calls = self.run_script("job.sh", W="G")
        self.assertEqual(r.returncode, 102)
        self.assertNotIn("ran ", r.stdout)
        self.assertEqual(calls, "")
        r, _ = self.run_script("job.sh")
        self.assertNotEqual(r.returncode, 0)
        self.assertNotIn("ran ", r.stdout)

    def test_dry_sh_runs_dec30s_dry_script_without_a_workload(self):
        r, _ = self.run_script("dry.sh", W="B")
        self.assertEqual(r.returncode, 7)
        lines = r.stdout.splitlines()
        self.assertEqual(
            lines[0], f"h2h-ycsb-3job dry pin {self.s.PIN} prediction {self.s.digest()}"
        )
        self.assertEqual(
            lines[1],
            "ran results/2026-12-30-ycsb-h2h-main/dry.sh W=unset RUSTUP_TOOLCHAIN=1.100.1",
        )

    def test_both_scripts_refuse_another_commit_before_anything_runs(self):
        self.git("e833031f4516b54e116d5c7488e973f6c227d092")
        for name in ("job.sh", "dry.sh"):
            r, calls = self.run_script(name, W="A")
            self.assertEqual((name, r.returncode), (name, 97))
            self.assertIn(
                "refused: HEAD is e833031f4516b54e116d5c7488e973f6c227d092", r.stdout
            )
            self.assertNotIn("ran ", r.stdout)
            self.assertEqual(calls, "")

    def test_both_scripts_refuse_changed_tracked_files(self):
        self.git(self.s.PIN, dirty=1)
        for name in ("job.sh", "dry.sh"):
            r, calls = self.run_script(name, W="A")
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
            r, calls = self.run_script(name, W="A")
            self.assertEqual((name, r.returncode), (name, 97))
            self.assertIn("refused: HEAD is", r.stdout)
            self.assertEqual(calls, "")

    def test_a_failed_toolchain_install_stops_the_job(self):
        for name in ("job.sh", "dry.sh"):
            r, _ = self.run_script(name, W="A", RUSTUP_RC="1")
            self.assertEqual((name, r.returncode), (name, 98))
            self.assertNotIn("ran ", r.stdout)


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
        self.gh = self.tmp / "gh"
        self.gh.write_text(
            "#!/bin/bash\n"
            'printf \'gh %s\\n\' "$*" >> "$STUB_LOG"\n'
            'if [ "$1 $2" = "run view" ]; then cat "$STUB_RUN"; fi\n'
        )
        self.gh.chmod(0o755)
        self.here = self.tmp / "here"
        self.here.mkdir()
        for n in ("dispatch.sh", "job.sh", "dry.sh"):
            shutil.copy(DIR / n, self.here / n)
        (self.here / "dispatched.txt").write_text("# <workload> <offload run id>\n")
        self.env = {
            **ENV,
            "OFFLOAD": str(self.offload),
            "OFFLOAD_DIR": str(self.tmp / "downloads"),
            "STUB_LOG": str(self.tmp / "calls"),
            "STUB_N": str(self.tmp / "n"),
            "STUB_RUN": str(self.tmp / "run.json"),
            "GH": str(self.gh),
            "SCORER": str(DIR / "score.py"),
            "TMPDIR": str(self.tmp),
        }

    def run_is(self, status, conclusion, minutes_ago, minutes_long=12):
        """What `gh run view` says of the run (the stub's answer)."""
        now = datetime.datetime.now(datetime.timezone.utc).replace(microsecond=0)
        made = now - datetime.timedelta(minutes=minutes_ago)
        z = lambda t: t.strftime("%Y-%m-%dT%H:%M:%SZ")
        (self.tmp / "run.json").write_text(json.dumps({
            "status": status, "conclusion": conclusion, "createdAt": z(made),
            "updatedAt": z(made + datetime.timedelta(minutes=minutes_long)),
        }))
        return z(made)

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

    def collected(self, *ids):
        for j in ids:
            d = self.here / "runner" / j
            d.mkdir(parents=True, exist_ok=True)
            (d / "offload.json").write_text("{}")

    def decoded(self, line):
        m = re.search(
            r"echo ([A-Za-z0-9+/=]+) \| base64 -d \| gunzip > /tmp/h2h-ext\.sh && (W=[A-F] )?bash /tmp/h2h-ext\.sh",
            line,
        )
        return gzip.decompress(base64.b64decode(m.group(1))), m.group(2)

    def test_without_go_it_only_prints_the_command(self):
        r = self.run_d("job", "E")
        self.assertEqual(r.returncode, 0)
        self.assertEqual(self.calls(), [])
        self.assertEqual(self.listed(), [])
        want = f"{self.offload} -n -t 90 Savi-Swar/storage-engine {self.s.PIN} '"
        self.assertTrue(r.stdout.startswith(want), r.stdout[:200])
        self.assertTrue(r.stdout.rstrip().endswith("W=E bash /tmp/h2h-ext.sh'"))
        self.assertEqual(
            self.decoded(r.stdout), ((DIR / "job.sh").read_bytes(), "W=E ")
        )
        d = self.run_d("dry")
        self.assertIn(" -n -t 40 Savi-Swar/storage-engine ", d.stdout)
        self.assertEqual(self.decoded(d.stdout), ((DIR / "dry.sh").read_bytes(), None))
        self.assertEqual(self.calls(), [])

    def test_the_printed_command_is_one_the_scorer_accepts(self):
        cmd = self.run_d("job", "C").stdout.split("'")[1]
        self.assertTrue(self.s.carried(f"x\ncmd: {cmd}\n---\n", "C"))
        self.assertFalse(self.s.carried(f"x\ncmd: {cmd}\n---\n", "D"))
        self.assertFalse(self.s.carried(f"x\ncmd: {cmd}\n---\n", None, "dry.sh"))
        dry = self.run_d("dry").stdout.split("'")[1]
        self.assertTrue(self.s.carried(f"cmd: {dry}\n", None, "dry.sh"))
        self.assertFalse(self.s.carried(f"cmd: {dry}\n", "A"))

    def test_go_dispatches_at_the_pin_and_appends_the_run(self):
        r = self.run_d("job", "B", "--go")
        self.assertEqual(r.returncode, 2)
        self.assertIn("three rounds of A to F: job 1 is A, not B", r.stderr)
        self.assertEqual(self.listed(), [])
        self.assertEqual(self.calls(), [])
        self.assertEqual(self.run_d("job", "A", "--go").returncode, 0)
        self.collected("501")
        r = self.run_d("job", "B", "--go")
        self.assertEqual(r.returncode, 0, r.stderr)
        self.assertEqual(self.listed(), ["A 501", "B 502"])
        call = self.calls()[-1]
        self.assertTrue(
            call.startswith(f"-n -t 90 Savi-Swar/storage-engine {self.s.PIN} echo ")
        )
        self.assertEqual(self.decoded(call), ((DIR / "job.sh").read_bytes(), "W=B "))

    def test_at_most_two_jobs_in_flight(self):
        self.assertEqual(self.run_d("job", "A", "--go").returncode, 0)
        self.assertEqual(self.run_d("job", "B", "--go").returncode, 0)
        r = self.run_d("job", "C", "--go")
        self.assertEqual(r.returncode, 2)
        self.assertIn("at most 2 in flight", r.stderr)
        self.assertEqual(len(self.calls()), 2)
        self.collected("501")
        self.assertEqual(self.run_d("job", "C", "--go").returncode, 0)
        self.assertEqual(self.listed(), ["A 501", "B 502", "C 503"])

    def test_a_workload_takes_three_first_jobs(self):
        with open(self.here / "dispatched.txt", "a") as f:
            f.write("A 11\nA 12\nA 13\n")
        self.collected("11", "12", "13")
        r = self.run_d("job", "A", "--go")
        self.assertEqual(r.returncode, 2)
        self.assertIn("already has its 3 first jobs", r.stderr)
        for bad in ("G", "a", "1", ""):
            self.assertEqual(self.run_d("job", bad, "--go").returncode, 2)
        self.assertEqual(self.calls(), [])

    def first(self, collected=True):
        ids = []
        with open(self.here / "dispatched.txt", "a") as f:
            for rd in (1, 2, 3):
                for i, w in enumerate("ABCDEF"):
                    ids.append(str(rd * 10 + i))
                    f.write(f"{w} {ids[-1]}\n")
        if collected:
            self.collected(*ids)
        return ids

    def test_a_replacement_waits_for_all_eighteen_first_jobs(self):
        with open(self.here / "dispatched.txt", "a") as f:
            f.write("A 11\n")
        self.collected("11")
        r = self.run_d("job", "A", "--replace", "--go")
        self.assertEqual(r.returncode, 2)
        self.assertIn("after all 18 first jobs", r.stderr)
        self.assertEqual(self.calls(), [])

    def test_a_replacement_waits_until_the_first_jobs_are_collected(self):
        ids = self.first(collected=False)
        self.collected(*ids[:-1])
        r = self.run_d("job", "A", "--replace", "--go")
        self.assertEqual(r.returncode, 2)
        self.assertIn("have finished and are collected", r.stderr)
        self.assertEqual(self.calls(), [])

    def test_four_replacements_in_all(self):
        self.first()
        for n, w in enumerate("ABCD"):
            self.assertEqual(self.run_d("job", w, "--replace", "--go").returncode, 0)
            self.collected(str(501 + n))
        r = self.run_d("job", "E", "--replace", "--go")
        self.assertEqual(r.returncode, 2)
        self.assertIn("all 4 replacements are used", r.stderr)
        self.assertEqual(len(self.calls()), 4)
        self.assertEqual(len(self.listed()), 22)

    def test_a_failed_dispatch_appends_nothing(self):
        self.offload.write_text("#!/bin/bash\nexit 75\n")
        r = self.run_d("job", "A", "--go")
        self.assertEqual(r.returncode, 2)
        self.assertEqual(self.listed(), [])

    def test_collect_copies_a_job_to_runner_and_a_dry_run_to_dry_run(self):
        self.assertEqual(self.run_d("job", "A", "--go").returncode, 0)
        for j in ("501", "777"):
            src = self.tmp / "downloads" / j / f"offload-{j}-o1"
            (src / "dry-A" / "rows").mkdir(parents=True)
            (src / "dry-A" / "rows" / "a.json").write_text("{}")
            (src / "offload.json").write_text(
                '{"rc": 3, "seconds": 9, "commit": "x"}\n'
            )
            (src / "offload.log").write_text("cmd: x\n---\n--- rc=3 seconds=9\n")
        r = self.run_d("collect", "501", "--go", WAIT_RC="3")
        self.assertEqual(r.returncode, 0, r.stderr)
        self.assertIn("offload wait exit: 3", r.stdout)
        self.assertIn("--- rc=3 seconds=9", r.stdout)
        self.assertTrue((self.here / "runner" / "501" / "offload.json").exists())
        r = self.run_d("collect", "777", "--go")
        self.assertTrue(
            (self.here / "dry-run" / "777" / "dry-A" / "rows" / "a.json").exists()
        )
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

    def test_the_first_jobs_go_out_in_three_rounds_of_a_to_f(self):
        with open(self.here / "dispatched.txt", "a") as f:
            f.write("".join(f"{w} {10 + i}\n" for i, w in enumerate("ABCDEF")))
        self.collected(*(str(10 + i) for i in range(6)))
        r = self.run_d("job", "C", "--go")
        self.assertEqual(r.returncode, 2)
        self.assertIn("three rounds of A to F: job 7 is A, not C", r.stderr)
        self.assertEqual(self.run_d("job", "A", "--go").returncode, 0)
        self.assertEqual(self.listed()[-1], "A 501")

    def test_collect_notes_a_run_that_ended_with_no_artifact(self):
        self.assertEqual(self.run_d("job", "A", "--go").returncode, 0)
        made = self.run_is("completed", "failure", 30)
        r = self.run_d("collect", "501", "--go", WAIT_RC="70")
        self.assertEqual(r.returncode, 0, r.stderr)
        self.assertIn("no artifact: the run ended failure", r.stdout)
        self.assertIn("gh run view 501 --repo Savi-Swar/offload --json status,conclusion,createdAt,updatedAt", self.calls())
        d = self.here / "runner" / "501"
        n = json.loads((d / "no-artifact.json").read_text())
        self.assertEqual(
            {k: n[k] for k in ("run", "status", "conclusion", "created_at", "offload_wait_rc")},
            {"run": "501", "status": "completed", "conclusion": "failure", "created_at": made, "offload_wait_rc": 70},
        )
        self.assertEqual(self.s.read_job(d, "A")["void"], ["no artifact: the run ended failure 12 minutes after it was created"])

    def test_collect_refuses_a_run_that_has_not_ended(self):
        self.assertEqual(self.run_d("job", "A", "--go").returncode, 0)
        self.run_is("in_progress", "", 30)
        r = self.run_d("collect", "501", "--go")
        self.assertEqual(r.returncode, 2)
        self.assertIn("has not ended (in_progress)", r.stderr)
        self.assertFalse((self.here / "runner" / "501").exists())

    def test_cancel_waits_for_the_stop_bound(self):
        self.assertEqual(self.run_d("job", "A", "--go").returncode, 0)
        self.run_is("queued", "", 179)
        r = self.run_d("cancel", "501", "--go")
        self.assertEqual(r.returncode, 2)
        self.assertIn("the stop bound is 180", r.stderr)
        self.run_is("queued", "", 181)
        self.assertIn("run cancel 501 --repo Savi-Swar/offload", self.run_d("cancel", "501").stdout)
        self.assertNotIn("gh run cancel 501 --repo Savi-Swar/offload", self.calls())
        self.assertEqual(self.run_d("cancel", "501", "--go").returncode, 0)
        self.assertIn("gh run cancel 501 --repo Savi-Swar/offload", self.calls())
        self.run_is("in_progress", "", 79)
        self.assertIn("the stop bound is 80", self.run_d("cancel", "777", "--go").stderr)
        self.run_is("completed", "success", 300)
        self.assertIn("has ended", self.run_d("cancel", "501", "--go").stderr)

    def test_a_replacement_asks_the_scorer(self):
        self.first()  # 18 collected folders, each void: no offload log
        r = self.run_d("job", "E", "--replace", "--go")
        self.assertEqual(r.returncode, 2)
        self.assertIn("the 4 replacements go to the first void jobs in dispatch order: ['A', 'B', 'C', 'D']", r.stderr)
        r = self.run_d("job", "A", "--replace", "--go", SCORER=str(self.tmp / "missing.py"))
        self.assertEqual(r.returncode, 2)
        self.assertEqual(self.calls(), [])

    def test_dispatch_md_gives_the_commands_dispatch_sh_prints(self):
        md = (DIR / "dispatch.md").read_text()
        cmds = [x for x in md.splitlines() if x.startswith("~/Projects/bin/offload ")]
        self.assertEqual(len(cmds), 2)
        for line, script, minutes, w in zip(
            cmds, ("dry.sh", "job.sh"), (40, 90), (None, "A")
        ):
            head = f"~/Projects/bin/offload -n -t {minutes} Savi-Swar/storage-engine {self.s.PIN} '"
            self.assertTrue(line.startswith(head), line[:120])
            self.assertTrue(line.endswith("'"))
            self.assertEqual(
                self.decoded(line), ((DIR / script).read_bytes(), w and f"W={w} ")
            )
            self.assertTrue(self.s.carried(f"cmd: {line[len(head):-1]}\n", w, script))
        for words in (
            "## A green offload run is not a passed command",
            "`--- rc=<n> seconds=<s>`",
            "at most 2 in flight",
            "4 replacements in all",
            "only after all eighteen first jobs are collected",
            "`runner/<run id>/`",
            "`dry-run/<run id>/`",
            "`RESULT W=<A|B|C> rc=0 rows=8 runs_failed=0 summary=ok`",
        ):
            self.assertIn(words, md)

    def test_plan_prints_eighteen_commands_in_three_rounds_and_dispatches_nothing(self):
        r = self.run_d("plan")
        ws = re.findall(r"&& W=([A-F]) bash /tmp/h2h-ext\.sh'", r.stdout)
        self.assertEqual("".join(ws), "ABCDEF" * 3)
        self.assertEqual(r.stdout.count(" -n -t 90 "), 18)
        self.assertEqual(self.calls(), [])


if __name__ == "__main__":
    unittest.main()
