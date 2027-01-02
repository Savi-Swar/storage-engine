"""The scripts of results/2027-01-01-ltm-tuned-h2h: the constants against the
frozen text and the bench, job.sh end to end with a stub bench, and every rule
of prediction.md the scorer applies."""

import copy
import importlib.util
import json
import os
import re
import shutil
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path

REPO = Path(__file__).resolve().parent.parent
DIR = REPO / "results/2027-01-01-ltm-tuned-h2h"
OLD = REPO / "results/2027-01-01-ltm-fsync-h2h-1536m"
CPU = "AMD EPYC Stub"

BENCH = '''#!/usr/bin/env python3
import json, os, sys
a, env = sys.argv[1:], os.environ
opt = lambda n, d=None: a[a.index(n) + 1] if n in a else d
engine, out, d = opt("--engine"), opt("--json"), opt("--dir")
path = os.path.join(d, engine + "-fillrandom")
tuning = opt("--rocksdb-tuning", "off")
arm = "l" + opt("--compaction-threads", "1") if engine == "lsm" else {"off": "m"}.get(tuning, tuning)
lifted = "--lift-stall-limits" in a
arm += "n" * lifted
if arm == env.get("STUB_LATE") and "--keep" not in a:
    sys.exit(124)
if "--keep" in a:
    p = os.path.join(d, "rocksdb-fillseq")
    os.makedirs(p)
    open(p + "/LOG", "w").write("x RocksDB version: 8.10.0\\nx Fast CRC32 supported: Supported on x86\\n")
    want = json.loads(env["STUB_OPTIONS"])[arm]
    open(p + "/OPTIONS-000007", "w").write("".join(f"  {k}={v}\\n" for k, v in want.items()))
    sys.exit()
name = os.path.basename(out)[:-5]
os.makedirs(path, exist_ok=True)
open(path + "/left-behind", "w").close()
with open(env["STUB_DIR"] + "/ran", "a") as f:
    f.write(name + " " + " ".join(a) + "\\n")
n, v = int(opt("--records")), int(opt("--value-size"))
rates = json.loads(env.get("STUB_RATES", "{}"))
secs = n / rates.get(name, rates.get(arm, 1000.0))
cg = open(env["LTM_PROC_CG"]).read().strip()[3:]
lim = lambda f: int(open(env["LTM_CGFS"] + cg + "/" + f).read())
json.dump({
    "engine": engine, "workload": "fillrandom", "records": n, "value_size": v,
    "threads": int(opt("--threads")), "seed": int(opt("--seed")), "sync": False,
    "commit": env["BENCH_COMMIT"], "machine": {"cpu": env["STUB_CPU"]},
    "rocksdb_stats": opt("--rocksdb-stats"),
    "settings": {
        "memtable_mib": int(opt("--memtable-mib")), "cache_mib": int(opt("--cache-mib")),
        "rocksdb_tuning": tuning if engine == "rocksdb" else None,
        "compaction_threads": int(opt("--compaction-threads")) if engine == "lsm" else None,
        "compression": "none", "compaction": "on", "stall_limits": "lifted" if lifted else "default"},
    "engine_stats": {"stalls": 2, "stall_micros": 1500000} if engine == "lsm" else {
        "dbstats": "\\n** DB Stats **\\nCumulative stall: 00:02:54.927 H:M:S, 26.1 percent\\nInterval stall: 00:00:0.000 H:M:S, 0.0 percent\\n",
        "cfstats": "x\\nWrite Stall (count): cf-l0-file-count-limit-delays-with-ongoing-compaction: 25, l0-file-count-limit-delays: 35, memtable-limit-stops: 1, pending-compaction-bytes-stops: 0, total-delays: 35, total-stops: 1\\ninterval: 0 total count\\n"},
    "load": {"secs": secs, "writes_per_sec": n / secs, "latency": {"p50_us": 1, "p99_us": 2}},
    "settle_secs": secs / 4, "disk_bytes": n * (20 + v), "verified": {"rows": n},
    "os": {"ru_maxrss_kib": int(json.loads(env.get("STUB_RSS", "{}")).get(arm, 600)) * 1024,
           "cgroup": {"path": cg, "memory_max": lim("memory.max"), "memory_swap_max": lim("memory.swap.max")}},
}, open(out, "w"))
'''


def load(name):
    spec = importlib.util.spec_from_file_location(name, DIR / f"{name}.py")
    m = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(m)
    return m


score = load("score")
P = score.P


class Runner:
    """job.sh on stub tools, and the download an offload run would leave."""

    def __init__(self, tmp, probes=False):
        self.tmp = Path(tmp)
        out = subprocess.run(
            ["bash", str(OLD / "dry.sh"), "stubs", str(self.tmp / "stub")],
            capture_output=True, text=True, check=True,
        ).stdout
        self.env = {**os.environ, **dict(x.split("=", 1) for x in out.splitlines())}
        for k in [k for k in self.env if k.startswith("GIT_")]:
            del self.env[k]
        bench = self.tmp / "stub/bin/ycsb-stub"
        bench.write_text(BENCH)
        bench.chmod(0o755)
        self.env.update(
            PATH=f"{self.tmp}/stub/bin:{os.environ['PATH']}",
            # 0 s makes the disk probes fail at once; no check reads them.
            LTM_PROBE_SECS="1" if probes else "0",
            STUB_HEAD=P["pin"], STUB_CPU=CPU, STUB_OPTIONS=json.dumps(P["options"]),
        )

    def part(self, out, job, idx=1, **env):
        work = self.tmp / "work"
        work.mkdir(exist_ok=True)
        r = subprocess.run(
            ["bash", str(DIR / "job.sh")], cwd=work, capture_output=True, text=True,
            env={**self.env, "PIN": P["pin"], "JOB": job, "IDX": str(idx), "OUT": str(out), **env},
        )
        return r.returncode, r.stdout + r.stderr

    def download(self, dest, cmd, parts):
        log, rc = [f"cmd: {cmd}"], 0
        for p in parts:
            rc, text = self.part(**p)
            log.append(text)
            # The stubs' kernel files stand where a runner's real ones are.
            j = Path(p["out"]) / "job.json"
            if j.exists():
                x = json.loads(j.read_text())
                assert all(str(self.tmp) in x[k] for k in P["paths"]), x
                j.write_text(json.dumps({**x, **P["paths"]}))
            if rc:
                break
        dest.mkdir(parents=True, exist_ok=True)
        (dest / "offload.log").write_text("\n".join(log) + f"\n--- rc={rc} seconds=6000\n")
        (dest / "offload.json").write_text(
            json.dumps({"rc": rc, "seconds": 6000, "commit": P["pin"]})
        )
        return rc


RATES = {"t1": 1000, "t2": 1100, "t3": 1050, "t1n": 1020, "l1": 1500, "l2": 1700, "l4": 1600,
         "l1n": 1550, "m": 800}


@unittest.skipUnless(shutil.which("bash") and sys.platform != "win32", "needs bash")
class EndToEnd(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.tmp = tempfile.TemporaryDirectory()
        t = Path(cls.tmp.name)
        cls.r = Runner(t, probes=True)
        cls.root = t / "study"
        env = {"STUB_RATES": json.dumps(RATES)}
        d = cls.root / "dry-run/1"
        cls.dry_rc = cls.r.download(d, score.command("dry"), [
            {"out": d / "toy", "job": "toy", **env}, {"out": d / "choice", "job": "choice", **env},
        ])
        cls.ran = (t / "stub/ran").read_text().splitlines()
        for job, run in (("F100", "2"), ("F1000", "3")):
            d = cls.root / "runner" / run
            cls.r.download(d, score.command(job, 1, "l2", "t2"), [
                {"out": d, "job": job, "OURS": "l2", "TUNED": "t2", **env}])
        (cls.root / "dispatched.txt").write_text("F100 1 2\nF1000 1 3\n")

    @classmethod
    def tearDownClass(cls):
        cls.tmp.cleanup()

    def setUp(self):
        score.HERE = self.root
        self.addCleanup(setattr, score, "HERE", DIR)
        (self.root / "choice.json").unlink(missing_ok=True)

    def copy(self, run):
        t = tempfile.TemporaryDirectory()
        self.addCleanup(t.cleanup)
        d = Path(t.name) / "x"
        shutil.copytree(self.root / run, d)
        return d

    def test_the_dry_run_runs_every_arm_in_the_stated_order_and_picks_the_fastest(self):
        self.assertEqual(self.dry_rc, 0)
        want = [f"r{rd}-{a}" for j in ("toy", "choice") for rd, a in score.schedule(j)]
        self.assertEqual([x.split()[0] for x in self.ran], want)
        c = score.choose(self.root / "dry-run/1")
        self.assertEqual((c["void"], c["stop"], c["out"]), ([], [], {}))
        self.assertEqual((c["ours"], c["tuned"], c["cpu"]), ("l2", "t2", CPU))
        self.assertAlmostEqual(c["mean_rate"]["t2"], 1100)

    def test_the_arms_carry_the_settings_of_the_plan(self):
        full = {x.split()[0]: x for x in self.ran[9:]}
        self.assertIn("--rocksdb-stats off --rocksdb-tuning t3 --cache-mib 512", full["r1-t3"])
        self.assertIn("--compaction-threads 4 --cache-mib 256", full["r2-l4"])
        self.assertIn("--rocksdb-tuning t1 --cache-mib 512 --lift-stall-limits", full["r1-t1n"])
        self.assertIn("--compaction-threads 1 --cache-mib 256 --lift-stall-limits", full["r2-l1n"])
        self.assertEqual(sum("--lift-stall-limits" in x for x in full.values()), 4)
        for x in full.values():
            self.assertIn("--records 72000000 --value-size 100 --threads 8 --seed 1 --memtable-mib 64", x)

    def test_the_disk_is_probed(self):
        t = (self.root / "runner/2/storage.txt").read_text()
        self.assertEqual(len(re.findall(r"(?m)^(?:fsync|read) threads \d+: .* p99 ", t)), 4, t)

    def test_a_scored_job_reads_back(self):
        rec = score.read_job(self.root / "runner/2", "F100", 1, {"ours": "l2", "tuned": "t2"})
        self.assertEqual(rec["void"], [])
        for x in rec["load"]["ratio"].values():
            self.assertAlmostEqual(x, 1700 / 1100)
        self.assertAlmostEqual(rec["over_matched"], 1700 / 800)
        self.assertEqual(rec["own_memory_mib"], 600)
        self.assertEqual([r["run"] for r in rec["runs"]], [
            "r1-l2", "r1-t2", "r2-t2", "r2-l2", "r3-m", "r4-t2", "r4-l2", "r5-l2", "r5-t2"])
        rec = score.read_job(self.root / "runner/3", "F1000", 1, {"ours": "l2", "tuned": "t2"})
        self.assertEqual((rec["void"], rec.get("over_matched")), ([], None))

    def test_a_scored_job_with_a_kill_reads_back(self):
        for arm, void_ratio in (("l2", True), ("t2", True), ("m", False)):
            with self.subTest(arm), tempfile.TemporaryDirectory() as t:
                d, name = Path(t) / "dl", {"m": "/r3-m.json"}.get(arm, f"/r2-{arm}.json")
                Runner(t).download(d, score.command("F100", 1, "l2", "t2"), [
                    {"out": d, "job": "F100", "OURS": "l2", "TUNED": "t2",
                     "STUB_RATES": json.dumps(RATES), "STUB_OOM": name}])
                rec = score.read_job(d, "F100", 1, {"ours": "l2", "tuned": "t2"})
                self.assertEqual((rec["void"], rec["killed"]), ([], [arm]))
                self.assertEqual("load" not in rec, void_ratio)
                self.assertEqual("over_matched" in rec, arm == "t2")

    def test_a_job_under_other_conditions_is_void(self):
        c = {"ours": "l2", "tuned": "t2"}

        def edit(path, f):
            d = self.copy("runner/2")
            x = json.loads((d / path).read_text())
            f(x)
            (d / path).write_text(json.dumps(x))
            return score.read_job(d, "F100", 1, c)["void"]

        def text(path, a, b):
            d = self.copy("runner/2")
            s = (d / path).read_text()
            self.assertIn(a, s)
            (d / path).write_text(s.replace(a, b))
            return score.read_job(d, "F100", 1, c)["void"]

        row, cg = "rows/r2-t2.json", "cg/r2-t2.json"
        for void in (
            edit(row, lambda r: r["settings"].update(rocksdb_tuning="off")),
            edit(row, lambda r: r["settings"].update(cache_mib=256)),
            edit(row, lambda r: r["settings"].update(stall_limits="lifted")),
            edit(row, lambda r: r.update(rocksdb_stats="on")),
            edit(row, lambda r: r.update(records=5)),
            edit(row, lambda r: r.update(disk_bytes=P["limit_bytes"])),
            edit(row, lambda r: r["verified"].update(rows=1)),
            edit("rows/r2-l2.json", lambda r: r["settings"].update(compaction_threads=1)),
            edit(cg, lambda r: r.update(memory_max=1 << 40)),
            edit(cg, lambda r: r.update(memory_swap_max=1)),
            edit(cg, lambda r: r.update(memory_peak=1 << 20)),
            edit(cg, lambda r: r.update(boot_id="other")),
            edit("offload.json", lambda r: r.update(commit="0" * 40)),
            edit("job.json", lambda r: r.update(prediction="0")),
            edit("job.json", lambda r: r.update(cgfs="/elsewhere")),
            text("offload.log", "TUNED=t2 bash", "TUNED=t1 bash"),
            text("rocksdb/OPTIONS-t2.txt", "enable_pipelined_write=true", "enable_pipelined_write=false"),
            text("build.txt", "x86-64-v3", "native"),
            text("machine.txt", "CPU(s):                                  4", "CPU(s): 2"),
            text("runs.tsv", "r2-l2", "r9-l2"),
        ):
            self.assertNotEqual(void, [])

    def test_a_run_past_its_time_limit_is_a_kill_and_any_other_failure_is_void(self):
        with tempfile.TemporaryDirectory() as t:
            d = Path(t) / "dl"
            Runner(t).download(d, score.command("F100", 1, "l2", "t2"), [
                {"out": d, "job": "F100", "OURS": "l2", "TUNED": "t2", "STUB_LATE": "t2"}])
            c, tsv = {"ours": "l2", "tuned": "t2"}, d / "runs.tsv"
            # Exit 124 after a second is no time limit.
            self.assertNotEqual(score.read_job(d, "F100", 1, c)["void"], [])
            for secs, rc, killed in ((3000, 124, True), (3030, 137, True), (2999, 124, False), (3000, 1, False)):
                lines = [x.split("\t") for x in tsv.read_text().splitlines()]
                for x in lines:
                    if x[0].endswith("-t2"):
                        x[3], x[5] = str(rc), str(secs)
                tsv.write_text("\n".join("\t".join(x) for x in lines) + "\n")
                rec = score.read_job(d, "F100", 1, c)
                self.assertEqual((rec["killed"] == ["t2"], rec["void"] == []), (killed, killed), (secs, rc))

    def test_the_choice_must_be_the_dry_runs(self):
        f = self.root / "choice.json"
        self.assertIsNone(score.chosen())
        f.write_text('{"ours": "l2", "tuned": "t2"}')
        self.assertEqual(score.chosen()["tuned"], "t2")
        for x in ('{"ours": "l2", "tuned": "t3"}', '{"ours": "l4", "tuned": "t2"}'):
            f.write_text(x)
            self.assertRaises(SystemExit, score.chosen)
        f.write_text('{"ours": "l2", "tuned": "t2"}')
        shutil.copytree(self.root / "dry-run/1", self.root / "dry-run/9")
        self.addCleanup(shutil.rmtree, self.root / "dry-run/9")
        self.assertRaises(SystemExit, score.chosen)

    def test_an_exact_tie_goes_to_the_one_named_first(self):
        d = self.copy("dry-run/1")
        for rd in (1, 2):
            for a, b in (("t1", "t2"), ("l1", "l2")):
                rows = [d / f"choice/rows/r{rd}-{x}.json" for x in (a, b)]
                x, y = (json.loads(f.read_text()) for f in rows)
                x["load"] = y["load"]
                rows[0].write_text(json.dumps(x))
        c = score.choose(d)
        self.assertEqual((c["void"], c["ours"], c["tuned"]), ([], "l1", "t1"))

    def test_the_report_names_the_coverage_and_every_runs_stalls(self):
        (self.root / "choice.json").write_text('{"ours": "l2", "tuned": "t2"}')
        text = score.table(score.score())
        self.assertIn("**The F100 jobs drew fewer than 3 CPU models.**", text)
        self.assertIn("**No F100 job ran on a Xeon.**", text)
        self.assertIn("S4 compares with one matched run a job, which has no noise floor.", text)
        self.assertIn("| F100 1 | r1-l2 | 1.5 s, stops 2 |", text)
        self.assertIn(
            "| F100 1 | r3-m | 175.0 s, l0-file-count-limit-delays 35, memtable-limit-stops 1 |", text)
        self.assertEqual(len(re.findall(r" \| r\d-", text)), 9 + 8)

    def test_only_a_void_job_is_replaced_and_only_once(self):
        (self.root / "choice.json").write_text('{"ours": "l2", "tuned": "t2"}')
        listing = self.root / "dispatched.txt"
        keep = listing.read_text()
        self.addCleanup(listing.write_text, keep)
        for run in ("20", "21", "22"):
            shutil.copytree(self.root / "runner/2", self.root / "runner" / run)
            self.addCleanup(shutil.rmtree, self.root / "runner" / run)
        for run in ("20", "21"):
            (self.root / "runner" / run / "void").write_text("x")
        listing.write_text("F100 1 20\nF100 1 22\n")
        s = score.score()
        self.assertEqual(([j["run"] for j in s["jobs"]], [v["run"] for v in s["void"]]), (["22"], ["20"]))
        for text in ("F100 1 2\nF100 1 22\n", "F100 1 20\nF100 1 21\nF100 1 22\n"):
            listing.write_text(text)
            self.assertRaises(SystemExit, score.score)

    def test_a_killed_candidate_is_out_and_the_default_stops_the_study(self):
        for arm, rocks in (("t2", True), ("l2", False), ("l1", False)):
            with self.subTest(arm), tempfile.TemporaryDirectory() as t:
                r = Runner(t)
                name = f"/r2-{arm}.json"
                d = Path(t) / "dl"
                env = {"STUB_RATES": json.dumps(RATES), "STUB_OOM": name}
                r.download(d, score.command("dry"), [
                    {"out": d / "toy", "job": "toy", **env},
                    {"out": d / "choice", "job": "choice", **env}])
                # A kill makes job.sh exit 1; the study reads the files.
                c = score.choose(d)
                self.assertEqual(c["void"], [])
                self.assertEqual(c["out"], {arm: "killed at a limit"})
                self.assertEqual(bool(c["stop"]), arm == "l1")
                want = {"t2": ("l2", "t3"), "l2": ("l4", "t2"), "l1": (None, None)}[arm]
                self.assertEqual((c["ours"], c["tuned"]), want)

    def test_the_memory_bound_is_for_this_engine_only(self):
        for arm, mib, out, stop in (
            ("l2", 1200, False, False), ("l2", 1201, True, False),
            ("l1", 1201, True, True), ("t2", 1400, False, False),
        ):
            with self.subTest(arm=arm, mib=mib):
                d = self.copy("dry-run/1")
                f = d / f"choice/rows/r2-{arm}.json"
                row = json.loads(f.read_text())
                row["os"]["ru_maxrss_kib"] = mib * 1024
                f.write_text(json.dumps(row))
                c = score.choose(d)
                self.assertEqual((arm in c["out"], bool(c["stop"])), (out, stop))

    def test_a_dry_run_with_a_failed_run_or_check_is_void_and_picks_nothing(self):
        d = self.copy("dry-run/1")
        (d / "toy/rows/r1-t3.json").unlink()
        c = score.choose(d)
        self.assertTrue(c["void"])
        self.assertIsNone(c["ours"])

    def test_next_keeps_the_order_the_ceiling_and_one_replacement(self):
        self.assertEqual(score.next_job(), "no candidates are chosen")
        (self.root / "choice.json").write_text('{"ours": "l2", "tuned": "t2"}')
        listing = self.root / "dispatched.txt"
        keep = listing.read_text()
        self.addCleanup(listing.write_text, keep)
        listing.write_text("")
        self.assertEqual(score.next_job(), ("F100", 1, 180))
        listing.write_text("F100 1 2\n")
        self.assertEqual(score.next_job(), ("F100", 2, 180))
        listing.write_text("F100 1 2\nF100 2 99\n")
        self.assertEqual(score.next_job(), "run 99 is not collected")
        listing.write_text("F100 1 2\n")
        used = score.used_minutes()
        self.assertEqual(used, 300)  # the dry run and two jobs, 100 minutes each
        shutil.copytree(self.root / "dry-run/1", self.root / "dry-run-void/8")
        self.assertEqual(score.used_minutes(), 400)  # a void dry run's hours count
        shutil.rmtree(self.root / "dry-run-void")
        for minutes, want in (
            (840, ("F100", 2, 180)),
            (841, ("F1000", 1, 120)),
            (900, ("F1000", 1, 120)),
            (901, "the ceiling leaves no room"),
        ):
            score.used_minutes = lambda m=minutes: m
            self.assertEqual(score.next_job(), want)
        score.used_minutes = lambda: 0
        runs = []
        for i, (job, idx) in enumerate(P["order"]):
            d = self.root / "runner" / f"10{i}"
            shutil.copytree(self.root / "runner" / ("2" if job == "F100" else "3"), d)
            self.addCleanup(shutil.rmtree, d)
            runs.append(f"{job} {idx} 10{i}")
        listing.write_text("\n".join(runs) + "\n")
        # Copies of job 1 under other indexes are void, and job 1 is not.
        self.assertEqual(score.next_job(), ("F100", 2, 180))
        listing.write_text("\n".join([*runs, "F100 2 2"]) + "\n")
        self.assertEqual(score.next_job(), "every job is done")

    def tearDown(self):
        score.used_minutes = USED


USED = score.used_minutes


def job(j, i, ours, tuned, cpu="AMD EPYC X", noise=0.0, settled=1.0, matched=2.0, **extra):
    """A measured job whose load ratios are ours/tuned."""
    runs = []
    for n, (rd, arm) in enumerate(score.schedule(j, "l2", "t2")):
        base = {"l2": ours, "t2": tuned, "m": ours / matched}[arm]
        r = base * (1 + noise * (rd % 2))
        runs.append({"run": f"r{rd}-{arm}", "round": rd, "arm": arm, "state": "ok", "rate": r,
                     "settled": r * (settled if arm == "l2" else 1), "own_memory": 600 * score.MIB})
    rec = {"job": j, "idx": i, "run": "1", "void": [], "killed": [], "cpu": cpu, "runs": runs,
           "own_memory_mib": 600, "load": score.compare(runs, "l2", "t2", "rate"),
           "settled": score.compare(runs, "l2", "t2", "settled")}
    if j == "F100":
        rec["over_matched"] = matched
    return {**rec, **extra}


class Medians(unittest.TestCase):
    def test_the_matched_ratio_uses_the_median_of_four(self):
        runs = job("F100", 1, 1.0, 1.0)["runs"]
        for r, x in zip([r for r in runs if r["arm"] == "l2"], (1.0, 1.0, 1.2, 4.0)):
            r["rate"] = x
        self.assertAlmostEqual(score.over_matched(runs, "l2"), 1.1 / 0.5)


class Claims(unittest.TestCase):
    def recs(self, **over):
        r = {(j, i): job(j, i, 1.6, 1.0) for j, i in map(tuple, P["order"])}
        r.update({("F100", int(k[1:])): v for k, v in over.items()})
        return r

    def test_every_claim_holds_when_every_job_passes(self):
        self.assertEqual(set(score.claims(self.recs(), "l2").values()), {"held"})

    def test_one_job_decides(self):
        xeon = job("F100", 3, 1.2, 1.0, cpu="INTEL(R) XEON(R) X")
        c = score.claims(self.recs(j3=xeon), "l2")
        self.assertEqual((c["P"], c["S1"], c["S2"]), ("held", "held", "missed"))
        slow = job("F100", 3, 0.9, 1.0)
        c = score.claims(self.recs(j3=slow), "l2")
        self.assertEqual((c["P"], c["S1"], c["S2"], c["S5"]), ("missed", "missed", "missed", "held"))

    def test_a_lead_inside_the_noise_misses_the_primary(self):
        c = score.claims(self.recs(j2=job("F100", 2, 1.10, 1.0, noise=0.2)), "l2")
        self.assertEqual(c["P"], "missed")

    def test_the_bounds_themselves_pass(self):
        at = {(j, i): job(j, i, 1.5, 1.0, matched=1.5, own_memory_mib=1200) for j, i in map(tuple, P["order"])}
        self.assertEqual(set(score.claims(at, "l2").values()), {"held"})

    def test_one_order_alone_is_not_enough(self):
        x = job("F100", 2, 1.6, 1.0)
        x["load"]["ratio"]["tuned_first"] = 1.49
        self.assertEqual(score.claims(self.recs(j2=x), "l2")["S2"], "missed")
        runs = job("F100", 2, 1.0, 1.0)["runs"]
        for r in runs:
            if r["arm"] == "l2" and r["round"] in (1, 5):
                r["rate"] = 1.3
        got = score.compare(runs, "l2", "t2", "rate")
        self.assertEqual(got["ratio"], {"ours_first": 1.3, "tuned_first": 1.0})
        self.assertFalse(got["faster"])
        self.assertFalse(got["slower"])

    def test_the_floor_is_the_wider_engines_spread(self):
        runs = job("F100", 1, 1.0, 1.0)["runs"]
        next(r for r in runs if r["arm"] == "t2")["rate"] = 1.3
        self.assertAlmostEqual(score.compare(runs, "l2", "t2", "rate")["floor"], 0.3)

    def test_settled_matched_and_memory_have_their_own_rules(self):
        c = score.claims(self.recs(j1=job("F100", 1, 1.6, 1.0, settled=0.5)), "l2")
        self.assertEqual((c["P"], c["S3"]), ("held", "missed"))
        c = score.claims(self.recs(j1=job("F100", 1, 1.6, 1.0, matched=1.49)), "l2")
        self.assertEqual((c["P"], c["S4"]), ("held", "missed"))
        c = score.claims(self.recs(j1=job("F100", 1, 1.6, 1.0, own_memory_mib=1200.1)), "l2")
        self.assertEqual((c["P"], c["M"]), ("held", "missed"))

    def test_void_and_killed_jobs(self):
        void = job("F100", 4, 1.6, 1.0, void=["x"])
        c = score.claims(self.recs(j4=void), "l2")
        self.assertEqual((c["P"], c["S1"], c["M"], c["S5"]), ("incomplete",) * 3 + ("held",))
        r = self.recs(j4=void, j5=job("F100", 5, 0.9, 1.0))
        self.assertEqual(score.claims(r, "l2")["P"], "missed")
        r = self.recs()
        del r["F100", 5]
        self.assertEqual(score.claims(r, "l2")["P"], "incomplete")
        ours = job("F100", 4, 1.6, 1.0, killed=["l2"])
        del ours["load"], ours["settled"]
        self.assertEqual(score.claims(self.recs(j4=ours), "l2")["P"], "missed")
        theirs = copy.deepcopy(ours)
        theirs["killed"] = ["t2"]
        c = score.claims(self.recs(j4=theirs), "l2")
        self.assertEqual((c["P"], c["S4"], c["M"]), ("incomplete", "held", "held"))

    def test_no_epyc_job_leaves_s1_untested(self):
        r = {k: {**v, "cpu": "Intel(R) Xeon(R) X"} for k, v in self.recs().items()}
        c = score.claims(r, "l2")
        self.assertEqual((c["S1"], c["S2"]), ("not tested", "held"))

    def test_figures_round_against_this_engine(self):
        self.assertEqual((score.down(1.4999), score.up(0.1201, 1)), ("1.49", "0.2"))


FAKE_OFFLOAD = """#!/bin/bash
echo "$*" >> "$FAKE/calls"
if [ "$1" = wait ]; then
  d=$OFFLOAD_DIR/$2/offload-$2-1
  [ "$2" = "${FAKE_LOST:-}" ] && exit 1
  mkdir -p "$d"; echo '{"rc": 0, "seconds": 60, "commit": "x"}' > "$d/offload.json"; : > "$d/offload.log"
else
  echo "https://github.com/x/actions/runs/$((500 + $(wc -l < "$FAKE/calls")))"
fi
"""


class Dispatch(unittest.TestCase):
    def test_the_scored_jobs_go_out_one_at_a_time_and_a_lost_run_is_noted(self):
        with tempfile.TemporaryDirectory() as t:
            root = Path(t)
            study = root / "study"
            shutil.copytree(DIR, study, ignore=shutil.ignore_patterns("runner", "dry-run", "scored*"))
            d = study / "dry-run/1"
            slow = {"STUB_RATES": json.dumps({**RATES, "t3": 1200})}
            Runner(root / "r").download(d, score.command("dry"), [
                {"out": d / "toy", "job": "toy", **slow}, {"out": d / "choice", "job": "choice", **slow}])
            (study / "choice.json").write_text('{"ours": "l2", "tuned": "t3"}')
            (study / ".gitignore").write_text("*.log\n")
            (study / "dispatched.txt").write_text("")
            for name, text in (("offload", FAKE_OFFLOAD), ("gh", """#!/bin/bash
echo '{"status": "completed", "conclusion": "failure", "createdAt": "2027-01-01T00:00:00Z", "updatedAt": "2027-01-01T01:00:00Z"}'
""")):
                (root / name).write_text(text)
                (root / name).chmod(0o755)
            env = {**os.environ, "OFFLOAD": str(root / "offload"), "GH": str(root / "gh"),
                   "OFFLOAD_DIR": str(root / "dl"), "FAKE": t, "FAKE_LOST": "503", "LTM_PAUSE": "0"}
            env = {k: v for k, v in env.items() if not k.startswith("GIT_")}
            go = lambda: subprocess.run([sys.executable, "-I", "-B", str(study / "dispatch.py"), "scored"],
                                        env=env, capture_output=True, text=True)
            git = lambda *a: subprocess.run(
                ["git", "-C", str(study), "-c", "user.name=t", "-c", "user.email=t@t", *a],
                env=env, check=True, capture_output=True)
            # Nothing goes out until the choice and the whole dry run are committed.
            git("init", "-q")
            for add in (["choice.json"], ["dry-run"], ["-f", "dry-run"]):
                self.assertIn("commit choice.json and dry-run/ first", go().stderr)
                git("add", *add)
                git("commit", "-qm", "x")
            (study / "choice.json").write_text('{"ours": "l2",  "tuned": "t3"}')
            self.assertIn("commit choice.json and dry-run/ first", go().stderr)
            git("checkout", "--", "choice.json")
            self.assertFalse((root / "calls").exists())
            r = go()
            self.assertEqual(r.returncode, 0, r.stdout + r.stderr)
            lines = [x.split() for x in (study / "dispatched.txt").read_text().splitlines()]
            # Every job is void here, so the first one is replaced, once.
            self.assertEqual([[j, int(i)] for j, i, _ in lines], [*P["order"], ["F100", 1]])
            calls = (root / "calls").read_text().splitlines()
            kinds = [c.split()[0] for c in calls]
            self.assertEqual(kinds, ["-n", "wait"] * 7)
            self.assertIn(f"-n -t 120 Savi-Swar/storage-engine {P['pin']} echo ", calls[10])
            self.assertIn("JOB=F1000 IDX=1 OURS=l2 TUNED=t3 bash", calls[10])
            note = json.loads((study / "runner/503/no-artifact.json").read_text())
            self.assertEqual((note["run"], note["seconds"]), ("503", 3600))


    def test_the_dry_run_is_repeated_once_at_most(self):
        with tempfile.TemporaryDirectory() as t:
            study = Path(t) / "study"
            shutil.copytree(DIR, study, ignore=shutil.ignore_patterns("runner", "dry-run*", "scored*", "choice.json"))
            (Path(t) / "offload").write_text("#!/bin/bash\necho no more; exit 7\n")
            (Path(t) / "offload").chmod(0o755)
            for folder, said in (
                (None, "offload did not dispatch"),
                ("dry-run-void/1", "offload did not dispatch"),
                ("dry-run-void/2", "the one repeat of the dry run is used up"),
                ("dry-run/3", "a dry run is here already: 3"),
            ):
                if folder:
                    (study / folder).mkdir(parents=True)
                r = subprocess.run([sys.executable, "-I", "-B", str(study / "dispatch.py"), "dry"],
                                   env={**os.environ, "OFFLOAD": f"{t}/offload"}, capture_output=True, text=True)
                self.assertNotEqual(r.returncode, 0)
                self.assertIn(said, r.stderr, folder)


class Constants(unittest.TestCase):
    text = (DIR / "prediction.md").read_text()
    plan = (DIR / "plan.md").read_text()
    sh = (DIR / "job.sh").read_text()

    def test_the_job_names_the_frozen_text(self):
        self.assertIn(f"\nPREDICTION={score.digest()}\n", self.sh)

    def test_the_schedules_are_the_scripts(self):
        for j in ("toy", "choice"):
            self.assertIn(f'SCHEDULE="{P["jobs"][j]["schedule"]}"', self.sh)
        for j in ("F100", "F1000"):
            s = P["jobs"][j]["schedule"].replace("OURS", "$OURS").replace("TUNED", "$TUNED")
            self.assertIn(f'SCHEDULE="{s}"', self.sh)
        self.assertIn("`t1 l1 t2 l2 t3 l4 t1n l1n`, then the reverse", self.text)
        self.assertIn(f'TMO={P["run_seconds"]}\n', self.sh)

    def test_the_numbers_are_the_texts(self):
        for c, p in P["probability"].items():
            self.assertRegex(self.text, rf"(?m)^\| \**{c}\** \|.*\| \**{p}%\**(, if it runs)? \|$")
        names = {"F100": "F100", "F1000": "F1000"}
        order = ", ".join(f"{names[j]} {i}" for j, i in P["order"])
        flat = " ".join(self.text.split())
        self.assertIn(f"in this order: {order}.", flat)
        self.assertIn("**The ceiling is 17 runner-hours,**", flat)
        self.assertEqual(P["ceiling_minutes"], 17 * 60)
        self.assertIn("(3 h for F100, 2 h for F1000)", flat)
        self.assertEqual([P["jobs"][j]["minutes"] for j in names], [180, 120])
        self.assertIn("One void job may be replaced, one in all", flat)
        self.assertEqual(P["replacements"], 1)
        self.assertIn("passed 1,200 MiB", flat)
        self.assertEqual((P["own_memory_stop_mib"], P["target"]), (1200, 1.5))
        self.assertIn("72,000,000 records of 100 B", self.plan)
        self.assertIn("8,400,000 records of 1000 B", self.plan)

    def test_the_options_are_the_ones_the_benchs_own_test_reads_back(self):
        rust = (REPO / "src/bin/ycsb.rs").read_text()
        body = rust[rust.index("fn rocksdb_reports_the_options_each_tuning_names"):]
        body = body[: body.index("compression_per_level")]
        shared, off = (dict(re.findall(r'\("(\w+)",\s*"([^"]+)"\)', body.split(f"let {n} = [")[1].split("];")[0]))
                       for n in ("common", "off"))
        self.assertEqual(len(shared), len(off))
        limits, lifted = (re.findall(r'"(\d+)"', body.split(f"let {n} = [")[1].split("];")[0])
                          for n in ("limits", "lifted"))
        four = ["level0_slowdown_writes_trigger", "level0_stop_writes_trigger",
                "soft_pending_compaction_bytes_limit", "hard_pending_compaction_bytes_limit"]
        for arm, want in P["options"].items():
            self.assertEqual([want[k] for k in four], lifted if arm.endswith("n") else limits)
            for k, v in (off if arm == "m" else shared).items():
                self.assertEqual(want[k], v, (arm, k))
        own = re.findall(r'\(\s*"(off|t\d)",\s*\[([^\]]+)\],\s*"(\w+)",?\s*\)', body)
        self.assertEqual(len(own), 4)
        names = re.findall(r'"(\w+)"', body.split("let names = [")[1].split("];")[0])
        for arm, values, style in own:
            want = P["options"]["m" if arm == "off" else arm]
            self.assertEqual([want[n] for n in names], re.findall(r'"([^"]+)"', values))
            self.assertEqual(want["compaction_style"], f"kCompactionStyle{style}")
        t1, t1n = P["options"]["t1"], P["options"]["t1n"]
        self.assertEqual({k for k in t1 if t1[k] != t1n[k]}, set(four))

    def test_the_limit_proof_and_launcher_are_the_closed_studys(self):
        old = (OLD / "job.sh").read_text()
        for a, b in (
            ('cat > "$WORK/inside.sh"', "{\n  echo \"== lscpu\""),
            ("def proof(a):", "def after(a):"),
            ("sampler() {", "n=0\nprintf"),
        ):
            part = old[old.index(a): old.index(b)]
            self.assertIn(part.strip(), self.sh)

    def test_the_command_fits_a_dispatch(self):
        for c in (score.command("dry"), score.command("F1000", 1, "l1n", "t1n")):
            self.assertLess(len(c), 60000)


class Committed(unittest.TestCase):
    """The committed result: the scorer gives it again from the rows, and the
    outcome's figures are the rows' own."""

    @classmethod
    def setUpClass(cls):
        cls.score = load("score")
        cls.s = json.loads((DIR / "scored.json").read_text())
        cls.out = " ".join((DIR / "prediction.md").read_text().split("\n## Outcome\n")[1].split())

    def says(self, phrase):
        self.assertIn(phrase, self.out)

    def rows(self, job, arm):
        for j in self.s["jobs"]:
            if j["job"] == job:
                yield [
                    (r, json.loads((DIR / "runner" / j["run"] / "rows" / f"{r['run']}.json").read_text()))
                    for r in j["runs"]
                    if r["arm"] == arm
                ]

    def test_the_scorer_gives_the_committed_files(self):
        again = json.loads(json.dumps(self.score.score()))
        self.assertEqual(again, self.s)
        self.assertEqual(self.score.table(again), (DIR / "scored.md").read_text())

    def test_the_outcome_has_the_scorers_table_and_verdicts(self):
        md = (DIR / "scored.md").read_text()
        rows = [x for x in md.splitlines() if x.startswith(("| F100 ", "| F1000 ")) and " MiB |" in x]
        self.assertEqual(len(rows), 6)
        for row in rows:
            self.says(" ".join(row.split()))
        missed = [c for c, v in self.s["claims"].items() if v != "held"]
        self.assertEqual((missed, self.s["claims"]["S3"]), (["S3"], "missed"))
        level = [j["idx"] for j in self.s["jobs"] if j["job"] == "F100" and not j["settled"]["faster"]]
        self.assertEqual(level, [2, 4])
        self.says("**missed** in jobs 2 and 4")

    def test_the_headline_and_the_claims_table(self):
        up, down = self.score.up, self.score.down
        f100 = [j for j in self.s["jobs"] if j["job"] == "F100"]
        big = [j for j in self.s["jobs"] if j["job"] == "F1000"][0]
        ratios = lambda k: [r for j in f100 for r in j[k]["ratio"].values()]
        span = lambda v: f"{down(min(v), 2)}x to {down(max(v), 2)}x"
        pct = lambda x: up(100 * x, 1) + "%"
        floors = [j["load"]["floor"] for j in f100]
        self.says(f"beyond the noise: {span(ratios('load'))}, floors {pct(min(floors))} to {pct(max(floors))}.")
        level = [pct(j["settled"]["floor"]) for j in f100 if not j["settled"]["faster"]]
        self.says(f"the lead is {span(ratios('settled'))}, and in 2 of the 5 jobs it is inside the noise (floors {' and '.join(level)})")
        low = down(min(ratios("load")), 2)
        self.says(f"1.50x on every EPYC | 30% | held, {low}x is the lowest")
        self.says(f"1.50x on every CPU | 10% | held, {low}x is the lowest")
        self.says(f"held, {span([j['over_matched'] for j in f100])}; one matched run")
        a, b = sorted(big["load"]["ratio"].values())
        self.says(f"held, {down(a, 2)}x and {down(b, 2)}x in one job, floor {pct(big['load']['floor'])}")
        self.says(f"held, {up(max(j['own_memory_mib'] for j in self.s['jobs']), 0)} MiB at most")
        self.assertEqual(len({j["cpu"] for j in f100}), 5)
        self.assertEqual(big["cpu"], f100[1]["cpu"])

    def test_the_outcomes_own_figures(self):
        up, down = self.score.up, self.score.down
        med = self.score.statistics.median
        settle = lambda a: [d["settle_secs"] for rs in self.rows("F100", a) for _, d in rs]
        self.says(
            f"it then compacted for {down(min(settle('l1n')), 0)} to {up(max(settle('l1n')), 0)} s, "
            f"and `t3` for at most {up(max(settle('t3')), 0)} s"
        )
        rows = [d for rs in self.rows("F100", "l1n") for _, d in rs]
        late = [100 * (1 - d["load"]["engine_bytes_written"] / d["engine_bytes_written"]) for d in rows]
        self.says(f"{up(min(late), 0)}% to {up(max(late), 0)}% of all the bytes it wrote")
        space = lambda a: [d["space_amplification"] for rs in self.rows("F100", a) for _, d in rs]
        self.says(f"took {up(max(space('l1n')), 2)}x the size of the data and RocksDB's {down(min(space('t3')), 2)}x")
        dev = lambda job, a: [med([d["device_bytes_written"] for _, d in rs]) for rs in self.rows(job, a)]
        ratio = lambda job: [a / b for a, b in zip(dev(job, "l1n"), dev(job, "t3"))]
        self.says(f"were {up(min(ratio('F100')), 2)}x to {up(max(ratio('F100')), 2)}x RocksDB's by job")
        self.says(f"In F1000 they were {up(ratio('F1000')[0], 2)}x")
        held = lambda job, a: [r["stalls"]["secs"] for rs in self.rows(job, a) for r, _ in rs]
        self.says(f"held writers up for at most {up(max(held('F100', 't3')), 1)} s of a load")
        big = held("F1000", "t3")
        load = [d["load"]["secs"] for rs in self.rows("F1000", "t3") for _, d in rs]
        self.says(f"for {down(min(big), 0)} to {up(max(big), 0)} s of loads of {down(min(load), 0)} to {up(max(load), 0)} s")
        m = held("F100", "m")
        self.assertEqual([i for i, x in enumerate(m, 1) if x == 0], [3])
        self.says(f"stalled for {up(min(x for x in m if x), 1)} to {up(max(m), 1)} s in four of the five")
        part = [x / rs[0][1]["load"]["secs"] for x, rs in zip(m, self.rows("F100", "m"))]
        pc = [up(100 * x, 0) + "%" for x in part]
        self.says(f"{', '.join(pc[:4])} and {pc[4]} of its load in jobs 1 to 5")
        s4 = [j["over_matched"] for j in self.s["jobs"] if j["job"] == "F100"]
        left = [down(r * (1 - x), 2) + "x" for r, x in zip(s4, part)]
        self.says(f"the ratios would be {', '.join(left[:4])} and {left[4]}.")
        spread = lambda a: [
            up(100 * (max(v) - min(v)) / med(v), 1)
            for v in ([r["settled"] for r, _ in rs] for rs in self.rows("F100", a))
        ]
        ours, tuned = spread("l1n"), spread("t3")
        self.says(f"varied by {ours[1]}% and {ours[3]}% over the four runs of jobs 2 and 4")
        self.says(f"RocksDB's varied by {tuned[1]}% and {tuned[3]}%")
        self.says(f"took {up(self.s['runner_minutes'], 0)} of the 1,020 minutes")
        self.says(f"`l1` peaked at {up(max(self.score.choose(DIR / 'dry-run/53231063276')['own_memory_mib']['l1']), 0)} MiB")


if __name__ == "__main__":
    unittest.main()
