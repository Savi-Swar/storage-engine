"""The larger-than-memory, fsync-on head-to-head's scorer, scripts and frozen
text (results/2027-01-01-ltm-fsync-h2h-1536m/), run on made-up jobs in job.sh's
output format, before any scored job exists."""

import base64
import datetime
import gzip
import importlib.util
import json
import math
import os
import re
import shutil
import subprocess
import tempfile
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
DIR = ROOT / "results" / "2027-01-01-ltm-fsync-h2h-1536m"
STOPPED = ROOT / "results" / "2026-12-31-ltm-fsync-h2h"
BOOT = "boot-1"
CPU = "Intel(R) Xeon(R) 6975P-C"
# This engine's rate over RocksDB's: inside every band, An1000 a loss.
RATIO = {
    "FS100s": 1.0,
    "FR100s": 1.0,
    "FS1000s": 0.95,
    "FR1000s": 0.95,
    "FR100L": 1.1,
    "FR1000L": 0.9,
    "C100": 0.85,
    "C1000": 0.9,
    "Bs100": 0.85,
    "Bs1000": 0.9,
    "As100": 1.0,
    "As1000": 1.0,
    "An100": 0.85,
    "An1000": 0.6,
}


def load():
    spec = importlib.util.spec_from_file_location("ltm_score", DIR / "score.py")
    m = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(m)
    return m


def packed(name):
    data = (DIR / name).read_bytes()
    return base64.b64encode(gzip.compress(data, 9, mtime=0)).decode()


JOB_B64, DRY_B64 = packed("job.sh"), packed("dry.sh")


def flat(text):
    return " ".join(text.split())


class Fixture(unittest.TestCase):
    def setUp(self):
        self.s = load()
        self.tmp = Path(tempfile.mkdtemp())
        self.addCleanup(shutil.rmtree, self.tmp)
        self.s.HERE = self.tmp
        (self.tmp / "runner").mkdir()
        self.order = []

    def command(self, job, idx):
        return (
            f"cmd: echo {JOB_B64} | base64 -d | gunzip > /tmp/ltm-job.sh"
            f" && PIN={self.s.PIN} JOB={job} IDX={idx} bash /tmp/ltm-job.sh"
        )

    def edit(self, path, fn):
        x = json.loads(path.read_text())
        fn(x)
        path.write_text(json.dumps(x) + "\n")

    def write_part(
        self, d, job, idx, prof, runs, records, ratio=None, cpu=CPU, dry="", name=None
    ):
        """One job folder as job.sh leaves it. `name` is the type job.json
        names, if not `job`."""
        s, P = self.s, self.s.P
        ratio = {**RATIO, **(ratio or {})}
        for x in ("rows", "cg", "rocksdb"):
            (d / x).mkdir(parents=True)
        ref = P["reference"]
        (d / "rocksdb" / "log-lines.txt").write_text(
            "\n".join(
                f"2026/12/16-00:00:00.0 12 {x}"
                for x in [*ref["log_options"], "Fast CRC32 supported: Supported on x86"]
            )
            + "\n"
        )
        (d / "rocksdb" / "OPTIONS-000007.txt").write_text(
            "\n".join(ref["options_file"]) + "\n"
        )
        (d / "rocksdb" / "compile.txt").write_text(
            f"== rustc\n{P['rustc']}(x)\n== c++\nc++ (Ubuntu){P['gcc']}\n"
        )
        (d / "build.txt").write_text(P["build"] + "\n")
        (d / "machine.txt").write_text(
            f"CPU(s):          {P['vcpus']}\nModel name:      {cpu}\n"
        )
        (d / "storage.txt").write_text(
            "TARGET SOURCE FSTYPE OPTIONS\n/      /dev/root ext4   rw,nobarrier\n"
            "fsync threads 1: fsyncs/s 3633 p50 0.26 ms p99 0.37 ms\n"
        )
        (d / "job.json").write_text(
            json.dumps(
                {
                    "job": name or job,
                    "idx": idx,
                    "pin": s.PIN,
                    "dry": dry,
                    "prediction": s.digest(),
                    "limit_bytes": prof["limit"],
                    "mechanism": "systemd-run",
                    "boot_id": BOOT,
                    **P["paths"],
                }
            )
            + "\n"
        )
        limit = prof["limit"]
        cgroup = {"memory_max": limit, "memory_swap_max": 0}

        def base(e, c, n):
            return {
                "engine": s.ENGINES[e],
                "workload": c["workload"],
                "records": n,
                "value_size": c["value_size"],
                "threads": c["threads"],
                "sync": c["sync"],
                "seed": prof["seed"],
                "commit": s.PIN,
                "machine": {"cpu": cpu},
                "rocksdb_stats": "off" if e == "o" else None,
            }

        if runs[0]["cell"][0] not in "F":
            c = s.CELLS[runs[0]["cell"]]
            lines = ["run\tengine\trc\tstart\tsecs\tdb_bytes"]
            for i, e in enumerate(s.load_order(idx)):
                lines.append(f"load-{e}\t{e}\t0\t{100 + i}\t30\t{6 * limit}")
                row = {
                    **base(e, c, records(runs[0]["cell"])),
                    "workload": "load",
                    "threads": P["load_threads"],
                    "sync": False,
                    "memtable_mib": prof["memtable_mib"],
                    "cache_mib": prof["cache_mib"],
                    "settle_l0_empty": True,
                    "load": {"order": "sorted"},
                }
                (d / "rows" / f"load-{e}.json").write_text(json.dumps(row) + "\n")
            (d / "loads.tsv").write_text("\n".join(lines) + "\n")
        lines = ["run\tround\tfirst\tengine\tcell\trc\tstart\tsecs\tn"]
        for n, run in enumerate(runs, 1):
            name_, e, c = run["name"], run["engine"], s.CELLS[run["cell"]]
            lines.append(
                f"{name_}\t{run['round']}\t{run['first']}\t{e}\t{run['cell']}\t0\t{1000 + n}\t40\t{n}"
            )
            path = f"/ltm.slice/{name_}.scope"
            # 1% between the two runs of an order: a floor above 0.
            rate = 1000.0 * (1 + 0.01 * (run["round"] > 2))
            if e == "l":
                rate *= ratio[run["cell"]]
            cg = {
                "cgroup_path": path,
                **cgroup,
                "memory_peak": int(0.97 * limit),
                "swap_peak": 0,
                "drop_caches_rc": 0,
                "boot_id": BOOT,
                "events": {"oom_kill": 0},
                "db_bytes": 6 * limit,
                "anon_peak_sampled": 400 * 2**20,
            }
            (d / "cg" / f"{name_}.json").write_text(json.dumps(cg) + "\n")
            row = base(e, c, records(run["cell"]))
            os_ = {
                "cgroup": {"path": path, **cgroup},
                "ru_maxrss_kib": 400000,
                "ru_majflt": 9,
            }
            if c["kind"] == "fill":
                row.update(
                    os=os_,
                    settings={
                        "memtable_mib": prof["memtable_mib"],
                        "cache_mib": prof["cache_mib"],
                    },
                    verified={"rows": row["records"]},
                    disk_bytes=6 * limit,
                    space_amplification=1.0,
                    process_write_amplification=2.0 if e == "o" else 2.202,
                    load={
                        "secs": 12.0,
                        "writes_per_sec": rate,
                        "latency": {"p50_us": 100.0, "p99_us": 900.0},
                    },
                )
            else:
                os_["window"] = {
                    "phase": "run",
                    "read_bytes": 4096 * 20000,
                    "ru_majflt": 7,
                }
                per = {"read": {"count": 20000, "p99_us": 900.0 if e == "o" else 990.0}}
                run_ = {
                    "secs": 40.0,
                    "ops_per_sec": rate,
                    "warmup_secs": prof["warmup_secs"],
                    "latency": {"p50_us": 100.0, "p99_us": 900.0},
                    "per_op": per,
                    "space_amplification": 1.1,
                }
                if c["workload"] != "c":
                    per["update"] = {"count": 9000, "p99_us": 900.0}
                    run_["after_settle"] = {
                        "process_write_amplification": 4.0,
                        "space_amplification": 1.05,
                    }
                row.update(
                    os=os_,
                    memtable_mib=prof["memtable_mib"],
                    cache_mib=prof["cache_mib"],
                    existing=True,
                    run_secs=prof["run_secs"],
                    run=run_,
                )
            (d / "rows" / f"{name_}.json").write_text(json.dumps(row) + "\n")
        (d / "runs.tsv").write_text("\n".join(lines) + "\n")

    def job(self, job, idx, ratio=None, cpu=CPU, listed=True):
        s = self.s
        j = f"5{len(self.order) + 1:04d}"
        d = self.tmp / "runner" / j
        self.write_part(
            d,
            job,
            idx,
            s.SCORED,
            s.expected_runs(job, idx),
            lambda c: s.CELLS[c]["records"],
            ratio,
            cpu,
        )
        (d / "offload.json").write_text(
            json.dumps({"commit": s.PIN, "rc": 0, "seconds": 1800})
        )
        (d / "offload.log").write_text(
            self.command(job, idx) + "\n" + s.header(job, idx) + "--- rc=0 seconds=1\n"
        )
        if listed:
            self.order.append(f"{job} {idx} {j}")
            self.save()
        return d

    def note(self, job, idx, conclusion="failure", ended="2027-01-01T05:00:00Z"):
        """A job that ended with no artifact, as dispatch.sh collect leaves it."""
        j = f"5{len(self.order) + 1:04d}"
        d = self.tmp / "runner" / j
        d.mkdir()
        (d / self.s.NOTE).write_text(
            json.dumps(
                {
                    "run": j,
                    "status": "completed",
                    "conclusion": conclusion,
                    "created_at": "2027-01-01T00:00:00Z",
                    "ended_at": ended,
                }
            )
        )
        self.order.append(f"{job} {idx} {j}")
        self.save()
        return d

    def save(self):
        (self.tmp / "dispatched.txt").write_text(
            "# comment\n" + "\n".join(self.order) + "\n"
        )

    def full(self, ratio=None, notes=(), **by_job):
        """The 14 first jobs; {(job, idx): folder}. `notes` are places that
        left no artifact."""
        out = {}
        for job, idx in self.s.FIRST:
            if (job, idx) in dict(notes):
                out[job, idx] = self.note(job, idx, **dict(notes)[job, idx])
            else:
                out[job, idx] = self.job(job, idx, ratio, **by_job)
        return out

    def rows(self, d, cell, engine=None, rounds=None):
        for f in sorted((d / "rows").glob(f"r*-{cell}.json")):
            rd, _, e, _ = f.stem.split("-")
            if engine in (None, e) and (rounds is None or int(rd[1:]) in rounds):
                yield f

    def kill(self, d, name):
        """The run was killed for memory: exit 137, no row, an oom_kill."""
        (d / "rows" / f"{name}.json").unlink()
        self.edit(d / "cg" / f"{name}.json", lambda x: x["events"].update(oom_kill=1))
        self.exit(d, name, 137)

    def exit(self, d, name, rc):
        lines = (d / "runs.tsv").read_text().splitlines()
        for i, x in enumerate(lines):
            f = x.split("\t")
            if f[0] == name:
                f[5] = str(rc)
                lines[i] = "\t".join(f)
        (d / "runs.tsv").write_text("\n".join(lines) + "\n")

    def status(self, s):
        return {k: v["status"] for k, v in s["predictions"].items()}


class Whole(Fixture):
    def test_a_clean_run_holds_everything_and_every_job_speaks(self):
        self.full()
        s = self.s.score()
        self.assertEqual(set(self.status(s).values()), {"held"}, self.status(s))
        self.assertTrue(s["complete"])
        self.assertEqual(s["failed_jobs"], [])
        self.assertEqual(s["void_runs"], {})
        self.assertEqual(
            list(self.status(s)),
            [f"B{i}" for i in range(1, 13)] + [f"H{i}" for i in range(1, 7)],
        )
        self.assertEqual(s["cells"]["An1000"]["claim"], self.s.SLOWER)
        for b, spec in self.s.BANDS.items():
            self.assertEqual(
                len(s["predictions"][b]["figures"]), 4 * len(spec["cells"]), b
            )

    def test_the_table_has_whole_rows_in_every_state(self):
        d = self.full()
        self.kill(d["YW1000", 1], "r1-o-l-An1000")
        self.exit(d["YR100", 1], "r1-o-o-C100", 124)
        self.exit(d["L100", 1], "r1-o-o-FR100L", 124)
        for f in self.rows(d["W", 1], "FS100s"):
            self.edit(f, lambda x: x["load"].update(secs=4.0))
        text = self.s.table(self.s.score())
        blocks = [b.splitlines() for b in text.strip().split("\n\n") if b[0] == "|"]
        self.assertEqual(len(blocks), 3)
        for b in blocks:
            self.assertEqual({x.count("|") for x in b}, {b[0].count("|")}, b[0])
        self.assertIn("lsm killed at the memory limit", text)
        self.assertIn("not measured: round 1 rocksdb: exit code 124", text)
        self.assertIn("not measured: no job of this place gave a result", text)
        self.assertIn("not scored: a run of 4.00 s is under 5 s", text)
        self.assertIn("(two-run floor)", text)

    def test_the_table_rounds_against_this_engine(self):
        self.full({"C1000": 0.8999})
        text = self.s.table(self.s.score())
        row = next(x for x in text.splitlines() if x.startswith("| C1000 | 50005 |"))
        self.assertIn("| 0.89 | 0.89 | 1.0% |", row)
        row = [x for x in text.splitlines() if x.startswith("| FR100L | 50002 |")][1]
        self.assertIn("| 1.11 / 1.11 |", row)  # 2.202 / 2.0, up
        self.assertEqual(self.s.down(1.0999), "1.09")
        self.assertEqual(self.s.up(1.0901), "1.10")

    def test_main_writes_the_outcome_and_refuses_a_broken_stop_rule(self):
        self.full()
        self.assertEqual(self.s.main([]), 0)
        self.assertTrue((self.tmp / "scored.json").exists())
        self.assertTrue((self.tmp / "scored.md").exists())
        (self.tmp / "scored.json").unlink()
        self.job("W", 1)
        with self.assertRaisesRegex(ValueError, "stop rule broken"):
            self.s.main([])
        self.assertFalse((self.tmp / "scored.json").exists())
        self.assertEqual(self.s.main(["--nonsense"]), 2)


class Order(Fixture):
    def test_rocksdb_runs_first_in_odd_rounds_and_cells_reverse(self):
        runs = self.s.expected_runs("YR100", 1)
        self.assertEqual(
            [r["name"] for r in runs[:4]],
            ["r1-o-o-C100", "r1-o-l-C100", "r1-o-o-Bs100", "r1-o-l-Bs100"],
        )
        self.assertEqual(runs[4]["name"], "r2-l-l-C100")
        self.assertEqual(runs[8]["name"], "r3-o-o-Bs100")
        self.assertEqual(len(runs), 16)

    def test_an_l_job_has_one_round_per_order_and_job_2_starts_with_this_engine(self):
        first = [
            [r["first"] for r in self.s.expected_runs("L100", i)[::2]] for i in (1, 2)
        ]
        self.assertEqual(first, [["o", "l"], ["l", "o"]])

    def test_the_loads_swap_order_in_job_2(self):
        self.assertEqual(self.s.load_order(1), ["o", "l"])
        self.assertEqual(self.s.load_order(2), ["l", "o"])

    def test_a_round_run_in_the_other_order_is_not_measured(self):
        d = self.full()["W", 1]
        text = (d / "runs.tsv").read_text()
        a, b = (
            next(x for x in text.splitlines() if x.startswith(f"r1-o-{e}-FS100s"))
            for e in "ol"
        )
        fa, fb = a.split("\t"), b.split("\t")
        fa[6], fb[6] = fb[6], fa[6]
        (d / "runs.tsv").write_text(
            text.replace(a, "\t".join(fa)).replace(b, "\t".join(fb))
        )
        s = self.s.score()
        c = s["cells"]["FS100s"]["jobs"][0]
        self.assertEqual(c["status"], "not measured")
        self.assertIn("did not run rocksdb first", c["why"][0])
        self.assertEqual(s["predictions"]["B1"]["status"], "incomplete")


class Ties(Fixture):
    def test_the_sequence_number_breaks_a_tie_of_whole_seconds(self):
        d = self.job("W", 1)
        f = d / "runs.tsv"
        lines = [x.split("\t") for x in f.read_text().splitlines()]
        for x in lines[1:]:
            x[6] = "1000"
        f.write_text("\n".join("\t".join(x) for x in lines) + "\n")
        cells = self.s.read_job(d, "W", 1)["cells"]
        self.assertEqual({c["status"] for c in cells.values()}, {"measured"})
        lines[1][8], lines[2][8] = lines[2][8], lines[1][8]
        f.write_text("\n".join("\t".join(x) for x in lines) + "\n")
        cells = self.s.read_job(d, "W", 1)["cells"]
        self.assertEqual(cells["FS100s"]["status"], "not measured")


class Verdicts(Fixture):
    def test_the_floor_is_the_widest_spread_within_one_order(self):
        d = self.full()["W", 1]
        for f in self.rows(d, "FR100s", "o", {4}):
            self.edit(f, lambda x: x["load"].update(writes_per_sec=1200.0))
        c = self.s.score()["cells"]["FR100s"]["jobs"][0]
        self.assertAlmostEqual(c["floors"]["rate"], 200 / 1100)

    def test_an_l_floor_is_an_engines_spread_over_its_two_runs(self):
        d = self.full()["L100", 1]
        for f in self.rows(d, "FR100L", "o", {2}):
            self.edit(f, lambda x: x["load"].update(writes_per_sec=1500.0))
        c = self.s.score()["cells"]["FR100L"]["jobs"][0]
        self.assertAlmostEqual(c["floors"]["rate"], 500 / 1250)
        self.assertTrue(c["weak_floor"])

    def test_a_verdict_needs_both_orders_beyond_the_floor(self):
        v = self.s.verdict
        self.assertEqual(v({"a": 1.3, "b": 1.3}, 0.2), self.s.FASTER)
        self.assertEqual(v({"a": 1.3, "b": 1.1}, 0.2), self.s.SAME)
        self.assertEqual(v({"a": 0.7, "b": 0.7}, 0.2), self.s.SLOWER)
        self.assertEqual(v({"a": 0.7, "b": 0.9}, 0.2), self.s.SAME)
        self.assertEqual(v({"a": 1.2, "b": 1.2}, 0.2), self.s.SAME)
        self.assertEqual(v({"a": 0.8, "b": 0.8}, 0.2), self.s.SAME)

    def test_a_claim_needs_the_same_verdict_in_both_jobs(self):
        for job, idx in self.s.FIRST:
            self.job(job, idx, {"C100": 0.85 if idx == 1 else 1.0})
        s = self.s.score()
        self.assertIsNone(s["cells"]["C100"]["claim"])
        self.assertTrue(s["cells"]["C100"]["complete"])

    def test_a_ratio_is_the_median_of_the_paired_ratios(self):
        d = self.full()["YR100", 1]
        for rd, o, lv in ((1, 1000.0, 800.0), (3, 2000.0, 2000.0)):
            for e, v in (("o", o), ("l", lv)):
                for f in self.rows(d, "C100", e, {rd}):
                    self.edit(f, lambda x, v=v: x["run"].update(ops_per_sec=v))
        c = self.s.score()["cells"]["C100"]["jobs"][0]
        self.assertAlmostEqual(c["ratios"]["rate"]["o_first"], 0.9)


class Bands(Fixture):
    def one(self, ratio):
        self.full(ratio)
        return self.s.score()["predictions"]

    def test_one_figure_outside_its_band_misses_it(self):
        p = self.one({"C1000": 0.74})
        self.assertEqual(p["B5"]["status"], "missed")
        self.assertEqual(p["B6"]["status"], "held")
        self.assertEqual(p["H2"]["status"], "held")

    def test_a_band_missed_high_is_missed_too(self):
        self.assertEqual(self.one({"FR1000L": 1.21})["B4"]["status"], "missed")

    def test_a_bands_ends_are_inside(self):
        self.assertTrue(self.s.inside(0.75, [0.75, 1.1]))
        self.assertTrue(self.s.inside(1.1, [0.75, 1.1]))

    def test_h1_is_missed_when_a_synced_fill_is_faster_in_both_jobs(self):
        p = self.one({"FR100s": 1.3})
        self.assertEqual(p["H1"]["status"], "missed")
        self.assertEqual(p["H1"]["faster_in_both_jobs"], ["FR100s"])
        self.assertEqual(p["B1"]["status"], "held")

    def test_h2_and_h3_read_their_own_bounds(self):
        p = self.one({"As100": 0.68})
        self.assertEqual((p["H2"]["status"], p["H3"]["status"]), ("held", "missed"))
        self.assertEqual(p["H3"]["lowest"]["cell"], "As100")
        self.assertEqual(p["H3"]["lowest"]["cpu"], CPU)

    def test_h2_misses_under_two_thirds(self):
        p = self.one({"Bs1000": 0.66})
        self.assertEqual({f[1] for f in p["H2"]["under"]}, {"Bs1000"})
        self.assertEqual((p["H2"]["status"], p["H3"]["status"]), ("missed", "missed"))

    def test_a_figure_on_a_bound_holds_it(self):
        self.full()
        lowest = self.s.score()["predictions"]["H3"]["lowest"]["ratio"]
        for name, key in (("H2_MIN", "H2"), ("H3_MIN", "H3")):
            setattr(self.s, name, lowest)
            self.assertEqual(self.status(self.s.score())[key], "held")
            setattr(self.s, name, math.nextafter(lowest, 2))
            self.assertEqual(self.status(self.s.score())[key], "missed")

    def test_h2_does_not_read_the_unsynced_a_cells(self):
        p = self.one({"An1000": 0.45})
        self.assertEqual((p["H2"]["status"], p["H4"]["status"]), ("held", "held"))

    def test_h4_is_missed_when_an1000_is_not_a_loss(self):
        self.assertEqual(self.one({"An1000": 0.995})["H4"]["status"], "missed")

    def test_h5_compares_with_the_same_cpu_models_in_memory_ratio(self):
        p = self.one({"FR100L": 1.94})
        self.assertEqual((p["B3"]["status"], p["H5"]["status"]), ("held", "missed"))
        self.assertEqual(len(p["H5"]["jobs"]), 2)

    def test_h5_is_void_on_a_cpu_with_no_in_memory_figure(self):
        self.full(cpu="Some other CPU")
        s = self.s.score()
        self.assertEqual(s["predictions"]["H5"]["status"], "void")
        self.assertEqual(s["predictions"]["B3"]["status"], "held")

    def test_the_latency_band_reads_reads_and_updates_but_not_an1000s_read(self):
        d = self.full()
        for i in (1, 2):
            for f in self.rows(d["YW1000", i], "An1000", "l"):
                self.edit(f, lambda x: x["run"]["per_op"]["read"].update(p99_us=9e4))
        self.assertEqual(self.s.score()["predictions"]["B12"]["status"], "held")
        for f in self.rows(d["YW1000", 1], "An1000", "l"):
            self.edit(f, lambda x: x["run"]["per_op"]["update"].update(p99_us=9e4))
        self.assertEqual(self.s.score()["predictions"]["B12"]["status"], "missed")

    def test_h6_reads_every_job_that_left_its_files(self):
        d = self.full()["YR1000", 2]
        f = next((d / "rocksdb").glob("OPTIONS-*"))
        f.write_text(f.read_text() + "  another=1\n")
        s = self.s.score()
        self.assertEqual(s["predictions"]["H6"]["status"], "missed")
        self.assertIn("options_file", s["jobs"][d.name]["void"])


class Killed(Fixture):
    def test_a_kill_of_this_engine_misses_the_band_and_counts_as_zero(self):
        d = self.full()["YR1000", 1]
        self.kill(d, "r2-l-l-C1000")
        s = self.s.score()
        c = s["cells"]["C1000"]["jobs"][0]
        self.assertEqual((c["status"], c["killed"]), ("failed", ["lsm"]))
        st = self.status(s)
        self.assertEqual((st["B5"], st["H2"], st["H3"]), ("missed",) * 3)
        self.assertEqual(s["predictions"]["H3"]["lowest"]["ratio"], 0.0)
        self.assertEqual(s["failed_jobs"], [])
        self.assertEqual(st["B7"], "held")

    def test_a_kill_of_rocksdb_misses_the_band_and_gives_no_figure(self):
        d = self.full()["YR1000", 1]
        self.kill(d, "r2-l-o-C1000")
        st = self.status(self.s.score())
        self.assertEqual((st["B5"], st["H2"]), ("missed", "incomplete"))

    def test_both_killed_in_a_round_is_not_measured(self):
        d = self.full()["YR1000", 1]
        for e in "ol":
            self.kill(d, f"r2-l-{e}-C1000")
        s = self.s.score()
        self.assertEqual(s["cells"]["C1000"]["jobs"][0]["status"], "not measured")
        self.assertEqual(s["predictions"]["B5"]["status"], "incomplete")

    def test_an1000_killed_is_a_loss_for_h4(self):
        d = self.full()["YW1000", 1]
        self.kill(d, "r1-o-l-An1000")
        p = self.s.score()["predictions"]
        self.assertEqual((p["H4"]["status"], p["B10"]["status"]), ("held", "missed"))

    def test_a_kill_of_rocksdb_in_an1000_misses_h4(self):
        d = self.full()["YW1000", 1]
        self.kill(d, "r1-o-o-An1000")
        self.assertEqual(self.status(self.s.score())["H4"], "missed")
        self.kill(d, "r2-l-l-An1000")  # this engine too, in another round
        s = self.s.score()
        self.assertEqual(s["cells"]["An1000"]["jobs"][0]["killed"], ["lsm", "rocksdb"])
        self.assertEqual(self.status(s)["H4"], "missed")

    def test_a_job_with_only_killed_cells_has_results_and_is_not_replaced(self):
        d = self.full()["L100", 1]
        self.kill(d, "r1-o-l-FR100L")
        s = self.s.score()
        self.assertEqual(s["failed_jobs"], [])
        self.assertEqual(s["cells"]["FR100L"]["jobs"][0]["status"], "failed")
        self.assertEqual(self.status(s)["B3"], "missed")
        self.assertIn("the replacements go to []", self.s.replacement("L100", "1"))

    def test_a_killed_fill_counts_whatever_its_size_and_a_y_run_does_not(self):
        d = self.job("L100", 1)
        self.kill(d, "r1-o-l-FR100L")
        cg = d / "cg" / "r1-o-l-FR100L.json"
        self.edit(cg, lambda x: x.update(db_bytes=None))
        rec = self.s.read_job(d, "L100", 1)
        self.assertEqual(rec["runs"]["r1-o-l-FR100L"]["state"], "killed")
        self.edit(cg, lambda x: x.update(memory_peak=2**29))
        rec = self.s.read_job(d, "L100", 1)
        self.assertEqual(rec["void_runs"], ["r1-o-l-FR100L"])
        d = self.job("YR100", 1)
        self.kill(d, "r1-o-l-C100")
        cg = d / "cg" / "r1-o-l-C100.json"
        self.edit(cg, lambda x: x.update(db_bytes=int(4.4 * self.s.LIMIT)))
        self.assertEqual(self.s.read_job(d, "YR100", 1)["void_runs"], ["r1-o-l-C100"])

    def test_a_kill_under_the_wrong_limit_is_void(self):
        d = self.full()["YR1000", 1]
        self.kill(d, "r2-l-l-C1000")
        self.edit(d / "cg" / "r2-l-l-C1000.json", lambda x: x.update(memory_max=1))
        s = self.s.score()
        self.assertEqual(s["void_runs"], {d.name: ["r2-l-l-C1000"]})
        self.assertEqual(s["predictions"]["B5"]["status"], "incomplete")

    def test_an_exit_code_without_a_kill_is_a_failed_run(self):
        d = self.full()["YR1000", 1]
        self.exit(d, "r2-l-l-C1000", 137)
        c = self.s.score()["cells"]["C1000"]["jobs"][0]
        self.assertEqual(c["status"], "not measured")
        self.assertIn("exit code 137", c["why"][0])


class VoidRuns(Fixture):
    def check(self, job, name, why, cg=None, row=None):
        """One changed file voids that run, for that reason and no other."""
        d = self.job(job, 1)
        if cg:
            self.edit(d / "cg" / f"{name}.json", cg)
        if row:
            self.edit(d / "rows" / f"{name}.json", row)
        rec = self.s.read_job(d, job, 1)
        self.assertEqual(rec["void"], [])
        self.assertEqual(rec["void_runs"], [name])
        self.assertEqual(len(rec["runs"][name]["why"]), 1, rec["runs"][name])
        self.assertIn(why, rec["runs"][name]["why"][0])
        shutil.rmtree(d)
        self.order.pop()

    def test_the_cgroup_record(self):
        for change, why in (
            ({"memory_max": 2**31}, "memory.max is"),
            ({"memory_max": None}, "memory.max is"),
            ({"memory_swap_max": None}, "swap is not capped"),
            ({"drop_caches_rc": 1}, "the cache drop failed"),
            ({"swap_peak": 4096}, "swap was used"),
            ({"boot_id": "another"}, "not on the job's runner"),
            ({"memory_peak": int(0.94 * self.s.LIMIT)}, "under 95% of the limit"),
            ({"db_bytes": int(4.499 * self.s.LIMIT)}, "4.49x the limit"),
            ({"db_bytes": None}, "unknownx the limit"),
        ):
            with self.subTest(change):
                self.check("YR100", "r1-o-l-C100", why, cg=lambda x: x.update(change))

    def test_the_root_cgroup(self):
        def root(x):
            x.update(cgroup_path="/")

        def row(x):
            x["os"]["cgroup"].update(path="/")

        self.check("W", "r1-o-l-FS100s", "in the root cgroup", root, row)

    def test_the_rows_own_reading(self):
        for change, why in (
            ({"memory_max": 5}, "the row's memory_max"),
            ({"memory_swap_max": 5}, "the row's swap limit"),
            ({"path": "/x"}, "the row's cgroup is not the run's"),
        ):
            with self.subTest(change):
                self.check(
                    "W",
                    "r1-o-o-FS100s",
                    why,
                    row=lambda x: x["os"]["cgroup"].update(change),
                )

    def test_the_rows_identity(self):
        for change, why in (
            ({"engine": "rocksdb"}, "row engine"),
            ({"workload": "b"}, "row workload"),
            ({"records": 5}, "row records"),
            ({"value_size": 5}, "row value_size"),
            ({"threads": 8}, "row threads"),
            ({"sync": True}, "row sync"),
            ({"seed": 2}, "row seed"),
            ({"commit": "0" * 40}, "row commit"),
            ({"rocksdb_stats": "off"}, "rocksdb_stats"),
            ({"memtable_mib": 32}, "row memtable_mib"),
            ({"cache_mib": 512}, "row cache_mib"),
            ({"existing": False}, "row existing"),
            ({"run_secs": 10}, "row run_secs"),
            ({"machine": {"cpu": "another"}}, "the row's CPU"),
        ):
            with self.subTest(change):
                self.check("YR100", "r1-o-l-C100", why, row=lambda x: x.update(change))
        self.check(
            "YR100",
            "r1-o-l-C100",
            "row warmup_secs",
            row=lambda x: x["run"].update(warmup_secs=0),
        )
        self.check(
            "YR100",
            "r1-o-o-C100",
            "RocksDB's statistics",
            row=lambda x: x.update(rocksdb_stats="all"),
        )

    def test_a_fills_settings_and_read_back(self):
        for key, value, why in (
            ("settings", {"memtable_mib": 8, "cache_mib": 256}, "row memtable_mib"),
            ("settings", {"memtable_mib": 64, "cache_mib": 8}, "row cache_mib"),
            ("verified", {"rows": 7}, "row verified rows"),
        ):
            with self.subTest(why):
                self.check(
                    "W",
                    "r1-o-l-FS100s",
                    why,
                    row=lambda x: x.update({key: value}),
                )

    def test_a_large_fill_reads_its_own_disk_bytes(self):
        self.check(
            "L100",
            "r1-o-l-FR100L",
            "4.49x the limit",
            row=lambda x: x.update(disk_bytes=int(4.495 * self.s.LIMIT)),
        )

    def test_exactly_the_least_size_and_peak_are_enough(self):
        self.s.MIN_PEAK_FRACTION = 0.5
        half = self.s.LIMIT // 2
        d = self.job("YR100", 1)
        for f in (d / "cg").iterdir():
            self.edit(f, lambda x: x.update(memory_peak=half, db_bytes=9 * half))
        self.assertEqual(self.s.read_job(d, "YR100", 1)["void_runs"], [])

    def test_a_small_fill_need_not_fill_the_limit(self):
        d = self.job("W", 1)
        for f in (d / "cg").iterdir():
            self.edit(f, lambda x: x.update(memory_peak=2**20, db_bytes=1))
        for f in self.rows(d, "*"):
            self.edit(f, lambda x: x.update(disk_bytes=1))
        self.assertEqual(self.s.read_job(d, "W", 1)["void_runs"], [])

    def test_reads_that_came_from_a_cache(self):
        def cached(n, phase="run"):
            return lambda x: x["os"]["window"].update(read_bytes=n, phase=phase)

        floor = 4096 * 1000  # 5% of 20,000 reads
        self.check("YR100", "r1-o-l-C100", "storage reads", row=cached(floor - 1))
        self.check(
            "YR100", "r1-o-l-C100", "storage reads", row=cached(10 * floor, "load")
        )
        d = self.job("YR100", 1)
        self.edit(d / "rows" / "r1-o-l-C100.json", cached(floor))
        self.assertEqual(self.s.read_job(d, "YR100", 1)["void_runs"], [])

    def test_a_wrong_load_voids_that_engines_runs_only(self):
        for change, why in (
            ({"load": {"order": "random"}}, "not key-ordered"),
            ({"settle_l0_empty": False}, "settle_l0_empty"),
            ({"records": 5}, "load records"),
            ({"sync": True}, "load sync"),
        ):
            with self.subTest(change):
                d = self.job("YR100", 1)
                self.edit(d / "rows" / "load-l.json", lambda x: x.update(change))
                rec = self.s.read_job(d, "YR100", 1)
                self.assertEqual(len(rec["void_runs"]), 8)
                self.assertTrue(all("-l-" in n[4:] for n in rec["void_runs"]))
                self.assertIn(why, rec["runs"]["r1-o-l-C100"]["why"][0])

    def test_a_load_that_exited_nonzero(self):
        d = self.job("YR100", 1)
        f = d / "loads.tsv"
        f.write_text(f.read_text().replace("load-o\to\t0", "load-o\to\t1"))
        self.assertEqual(len(self.s.read_job(d, "YR100", 1)["void_runs"]), 8)

    def test_a_missing_row_or_run(self):
        d = self.job("YR100", 1)
        (d / "rows" / "r1-o-l-C100.json").unlink()
        rec = self.s.read_job(d, "YR100", 1)
        self.assertEqual(rec["void_runs"], ["r1-o-l-C100"])
        lines = (d / "runs.tsv").read_text().splitlines()
        (d / "runs.tsv").write_text("\n".join(lines[:-1]) + "\n")
        rec = self.s.read_job(d, "YR100", 1)
        self.assertEqual(rec["cells"]["C100"]["status"], "not measured")
        self.assertEqual(rec["cells"]["Bs100"]["status"], "measured")
        self.assertEqual(rec["runs"]["r4-l-o-C100"]["state"], "missing")

    def test_a_short_synced_fill_is_reported_and_not_scored(self):
        d = self.full()["W", 1]
        for f in self.rows(d, "FS100s", "l", {2}):
            self.edit(f, lambda x: x["load"].update(secs=4.99))
        s = self.s.score()
        self.assertEqual(s["cells"]["FS100s"]["jobs"][0]["status"], "unscored")
        st = self.status(s)
        self.assertEqual((st["B1"], st["H1"]), ("incomplete", "incomplete"))
        self.assertEqual(s["failed_jobs"], [])


class VoidJobs(Fixture):
    def test_each_job_level_check_voids_the_job(self):
        def text(name, a, b):
            def f(d):
                p = d / name
                t = p.read_text()
                self.assertIn(a, t)
                p.write_text(t.replace(a, b))

            return f

        def js(name, **kw):
            return lambda d: self.edit(d / name, lambda x: x.update(kw))

        pin = self.s.PIN
        for check, change in {
            "commit": js("offload.json", commit="0" * 40),
            "command": text("offload.log", "IDX=1 bash", "IDX=1 FAST=1 bash"),
            "prediction": text("offload.log", " prediction ", " prediction 0"),
            "job_json": js("job.json", dry="toy"),
            "real_paths": js("job.json", drop="/tmp/drop"),
            "limit_proof": js("job.json", mechanism="none"),
            "build": text("build.txt", "hwcrc", "nohw"),
            "rustc": text("rocksdb/compile.txt", "1.100.1", "1.99.0"),
            "gcc": text("rocksdb/compile.txt", "13.3.0", "14.2.0"),
            "crc32c": text("rocksdb/log-lines.txt", "Supported on x86", "Not"),
            "log_options": text("rocksdb/log-lines.txt", "Options.", "Option."),
            "vcpus": text("machine.txt", "CPU(s):          4", "CPU(s):          2"),
        }.items():
            with self.subTest(check):
                d = self.job("W", 1)
                self.assertEqual(self.s.read_job(d, "W", 1)["void"], [])
                change(d)
                rec = self.s.read_job(d, "W", 1)
                self.assertEqual(rec["void"], [check])
                self.assertEqual(rec["cells"], {})
                self.assertTrue(self.s.failed(rec))
        self.assertEqual(len(pin), 40)

    def test_another_script_type_index_or_pin_in_the_command(self):
        good = self.command("W", 1)
        self.assertTrue(self.s.carried(good, "W", 1))
        other = base64.b64encode(gzip.compress(b"echo hi\n")).decode()
        for bad in (
            good.replace(JOB_B64, other),
            good.replace(JOB_B64, JOB_B64[:-8]),
            good.replace("JOB=W", "JOB=L100"),
            good.replace("IDX=1", "IDX=2"),
            good.replace(self.s.PIN, "0" * 40),
            good + " DRY=toy",
        ):
            self.assertFalse(self.s.carried(bad, "W", 1))

    def test_a_job_with_no_offload_record_is_void(self):
        d = self.job("W", 1)
        (d / "offload.json").unlink()
        rec = self.s.read_job(d, "W", 1)
        self.assertIn("no offload record", rec["void"][0])

    def test_a_job_with_one_measured_cell_is_not_failed(self):
        d = self.job("W", 1)
        for c in ("FS100s", "FR100s", "FS1000s"):
            (d / "rows" / f"r1-o-o-{c}.json").unlink()
        self.assertFalse(self.s.failed(self.s.read_job(d, "W", 1)))
        (d / "rows" / "r1-o-o-FR1000s.json").unlink()
        self.assertTrue(self.s.failed(self.s.read_job(d, "W", 1)))


class StopRule(Fixture):
    LATE = {"conclusion": "cancelled", "ended": "2027-01-01T05:00:00Z"}
    EARLY = {"conclusion": "cancelled", "ended": "2027-01-01T04:59:59Z"}

    def test_a_replacement_speaks_for_its_place(self):
        self.full(notes=[(("L100", 1), {})])
        s = self.s.score()
        self.assertTrue(s["stopping_rule_problems"])
        self.assertEqual(s["predictions"]["B3"]["status"], "incomplete")
        d = self.job("L100", 1)
        s = self.s.score()
        self.assertEqual(s["stopping_rule_problems"], [])
        self.assertTrue(s["complete"])
        self.assertEqual(s["cells"]["FR100L"]["jobs"][0]["job"], d.name)
        self.assertEqual(set(self.status(s).values()), {"held"})

    def test_a_job_added_for_no_failure_is_refused(self):
        self.full()
        self.job("L100", 1)
        s = self.s.score()
        self.assertTrue(s["stopping_rule_problems"])
        self.assertFalse(s["complete"])
        self.assertNotIn("held", self.status(s).values())

    def test_the_first_14_have_one_order(self):
        self.full()
        self.order[0], self.order[1] = self.order[1], self.order[0]
        self.save()
        self.assertIn("the first 14 jobs", self.s.score()["stopping_rule_problems"][0])

    def test_four_replacements_go_to_the_first_failures(self):
        places = self.s.FIRST[1:7]
        self.full(notes=[(p, {}) for p in places])
        for p in places[:4]:
            self.assertEqual(self.s.replacement(p[0], str(p[1])), "")
        for p in places[4:]:
            self.assertIn("the replacements go to", self.s.replacement(p[0], str(p[1])))
        for p in places[:4]:
            self.job(*p)
        self.assertEqual(self.s.score()["stopping_rule_problems"], [])
        self.assertIn("replaced already", self.s.replacement(*map(str, places[0])))

    def test_a_run_cancelled_before_its_bound_is_not_replaced(self):
        self.full(notes=[(("W", 1), self.EARLY), (("L100", 1), self.LATE)])
        self.assertIn("not replaced", self.s.replacement("W", "1"))
        self.assertEqual(self.s.replacement("L100", "1"), "")
        self.job("L100", 1)
        s = self.s.score()
        self.assertEqual(s["stopping_rule_problems"], [])
        self.assertFalse(s["complete"])
        self.assertEqual(s["predictions"]["B1"]["status"], "incomplete")

    def test_no_replacement_before_all_are_collected(self):
        d = self.full(notes=[(("W", 1), {})])
        shutil.rmtree(d["YW1000", 2])
        self.assertIn("is not collected", self.s.replacement("W", "1"))
        self.order.pop()
        self.save()
        self.assertIn("not all there", self.s.replacement("W", "1"))
        self.assertEqual(self.s.replacement("W", "3"), "no such job")

    def test_a_note_of_another_run_or_an_unended_one_is_no_note(self):
        d = self.note("W", 1)
        self.assertEqual(self.s.no_artifact(d)["minutes"], 300)
        for change in ({"run": "1"}, {"status": "queued"}, {"conclusion": ""}):
            with self.subTest(change):
                keep = (d / self.s.NOTE).read_text()
                self.edit(d / self.s.NOTE, lambda x: x.update(change))
                self.assertIsNone(self.s.no_artifact(d))
                (d / self.s.NOTE).write_text(keep)

    def test_the_command_line_form(self):
        self.full(notes=[(("W", 1), {})])
        args = ["--replace", "W", "1", str(self.tmp), str(self.tmp / "dispatched.txt")]
        for a, rc in ((args, 0), (["--replace", "W", "2", *args[3:]], 1)):
            r = subprocess.run(
                ["python3", "-I", "-B", str(DIR / "score.py"), *a],
                capture_output=True,
                text=True,
                timeout=60,
            )
            self.assertEqual(r.returncode, rc, r.stderr)

    def test_missing_extra_and_repeated_results_are_refused(self):
        d = self.full()
        extra = self.tmp / "runner" / "99999"
        extra.mkdir()
        with self.assertRaisesRegex(ValueError, "not in dispatched.txt"):
            self.s.score()
        extra.rmdir()
        self.order.append(self.order[0])
        self.save()
        with self.assertRaisesRegex(ValueError, "listed twice"):
            self.s.score()
        self.order.pop()
        self.save()
        shutil.rmtree(d["W", 1])
        with self.assertRaisesRegex(ValueError, "no results"):
            self.s.score()


class Dry(Fixture):
    def setUp(self):
        super().setUp()
        s, P = self.s, self.s.P
        self.d = self.tmp / "dry"
        log = [
            f"cmd: echo {JOB_B64} | base64 -d | gunzip > /tmp/ltm-job.sh"
            f" && echo {DRY_B64} | base64 -d | gunzip > /tmp/ltm-dry.sh"
            f" && PIN={s.PIN} JOBSH=/tmp/ltm-job.sh bash /tmp/ltm-dry.sh"
        ]
        for mode in ("toy", "timing"):
            spec = P["dry"][mode]
            prof = s.profile(
                spec.get("limit_bytes", s.LIMIT),
                spec.get("memtable_mib"),
                spec.get("cache_mib"),
                spec["run_secs"],
                spec["warmup_secs"],
            )
            for job in spec["jobs"]:
                base = "YW100" if job == "T100" else job
                cells = spec.get(job, s.JOB_TYPES[base]["cells"])
                k = base if base[0] in "WL" else "Y" + base[2:]
                n = spec.get("records", {}).get(k)
                self.write_part(
                    self.d / f"{mode}-{job}",
                    base,
                    1,
                    prof,
                    s.expected_runs(base, 1, cells, spec["rounds"][s.kind(base)]),
                    lambda c, n=n: n or s.CELLS[c]["records"],
                    dry=mode,
                    name=job,
                )
                tag = f"{mode}-{job}"
                log += [
                    s.header(job, 1, mode).strip(),
                    f"RESULT {tag} limit ok",
                    f"RESULT {tag} fileread ok",
                ]
        (self.d / "offload.json").write_text(json.dumps({"commit": s.PIN, "rc": 0}))
        (self.d / "offload.log").write_text("\n".join(log) + "\n")

    def bad(self):
        return sorted(k for k, ok in self.s.dry(self.d).items() if not ok)

    def test_a_good_dry_run_passes(self):
        self.assertEqual(self.bad(), [])
        self.assertEqual(self.s.main(["--dry", str(self.d)]), 0)

    def test_a_failed_run_a_missing_proof_and_a_marker_fail_it(self):
        self.edit(
            self.d / "timing-T100" / "cg" / "r1-o-l-C100.json",
            lambda x: x.update(memory_max=1),
        )
        self.assertEqual(self.bad(), ["timing-T100_r1-o-l-C100", "timing-T100_runs"])
        self.assertEqual(self.s.main(["--dry", str(self.d)]), 1)
        (self.d / "toy-W" / "void").write_text("x\n")
        self.assertIn("toy-W_no_void_marker", self.bad())
        log = self.d / "offload.log"
        log.write_text(log.read_text().replace("RESULT toy-L1000 limit ok\n", ""))
        self.assertIn("toy-L1000_limit_proof", self.bad())

    def test_an_engine_over_its_own_memory_bound_fails_it(self):
        bound = 1200 * 2**20
        cg = self.d / "timing-L100" / "cg" / "r1-o-l-FR100L.json"
        row = self.d / "timing-L100" / "rows" / "r1-o-l-FR100L.json"
        self.edit(cg, lambda x: x.update(anon_peak_sampled=bound))
        self.edit(row, lambda x: x["os"].update(ru_maxrss_kib=bound // 1024))
        self.assertEqual(self.bad(), [])
        self.edit(cg, lambda x: x.update(anon_peak_sampled=bound + 1))
        self.assertEqual(self.bad(), ["timing-L100_own_memory"])
        self.edit(cg, lambda x: x.update(anon_peak_sampled=None))
        self.assertEqual(self.bad(), ["timing-L100_own_memory"])
        self.edit(cg, lambda x: x.update(anon_peak_sampled=1))
        self.edit(row, lambda x: x["os"].update(ru_maxrss_kib=bound // 1024 + 1))
        self.assertEqual(self.bad(), ["timing-L100_own_memory"])
        self.edit(row, lambda x: x["os"].pop("ru_maxrss_kib"))
        self.assertEqual(self.bad(), ["timing-L100_own_memory"])

    def test_rocksdb_is_held_to_the_same_memory_bound(self):
        cg = self.d / "timing-T100" / "cg" / "r2-l-o-An100.json"
        self.edit(cg, lambda x: x.update(anon_peak_sampled=1201 * 2**20))
        self.assertEqual(self.bad(), ["timing-T100_own_memory"])

    def test_the_first_versions_dry_run_breaks_its_own_bound(self):
        x = STOPPED / "dry-run" / "53060355810" / "timing-L1000"
        runs = [{"name": "r1-o-o-FR1000L"}, {"name": "r1-o-l-FR1000L"}]
        bound = self.s.P["dry"]
        bound["max_own_memory_bytes"] = 800 * 2**20
        self.assertTrue(self.s.own_memory_ok(x, runs[:1]))
        self.assertFalse(self.s.own_memory_ok(x, runs))

    def test_another_script_fails_it(self):
        log = self.d / "offload.log"
        log.write_text(log.read_text().replace(DRY_B64, JOB_B64))
        self.assertEqual(self.bad(), ["carried"])


class Texts(Fixture):
    """The frozen text, protocol.json and the scripts say the same."""

    def setUp(self):
        super().setUp()
        self.text = (DIR / "prediction.md").read_text()
        self.flat = flat(self.text)

    def test_the_scripts_carry_the_frozen_text_and_pin(self):
        want = f"\nPREDICTION={self.s.digest()}\n"
        for f in ("job.sh", "dry.sh"):
            self.assertIn(want, (DIR / f).read_text(), f)
        self.assertIn(f"\nPIN={self.s.PIN}\n", (DIR / "dispatch.sh").read_text())
        self.assertIn(f"`{self.s.PIN}`", self.text)

    def test_every_band_and_its_floor_are_in_the_text(self):
        for b, v in self.s.BANDS.items():
            lo, hi = v["band"]
            row = next(x for x in self.text.splitlines() if x.startswith(f"| {b} |"))
            _, _, cells, band, floor, *_ = [x.strip() for x in row.split("|")]
            self.assertEqual(cells.split(", "), v["cells"])
            self.assertEqual(band, f"{lo:.2f} to {hi:.2f}")
            self.assertEqual(float(floor.rstrip("%")), round(100 * v["floor"], 1))
            self.assertGreater(hi / lo, (1 + v["floor"]) / (1 - v["floor"]), b)
        cells = [c for v in self.s.BANDS.values() for c in v["cells"]]
        self.assertEqual(sorted(cells), sorted(self.s.CELLS))

    def test_the_rules_numbers(self):
        for x in (
            "at least 0.667",
            "is at least 0.70",
            "are between 0.70 and 1.50 in every Y cell",
            "under 4.5 times the limit or its memory peak under 95%",
            "under 4 KiB for 5% of its reads",
            "with a run under 5 s is reported",
            "Two jobs of each type, 14 in all",
            "the 4 replacements go to the first failed jobs in dispatch order, 18 jobs at most",
            "queued or running 300 minutes",
            "(a dry run: 310 minutes)",
            "a fill that was killed counts whatever size its data had reached",
            "any kill of RocksDB misses it",
            "warms up for 15 s (not recorded) and measures for 40 s",
            "64 MiB memtables, a 256 MiB block cache",
            self.s.P["fsync_wording"],
        ):
            self.assertIn(x, self.flat)
        P = self.s.P
        self.assertEqual((self.s.H2_MIN, self.s.H3_MIN), (0.667, 0.7))
        self.assertEqual(P["p99"]["band"], [0.7, 1.5])
        self.assertEqual(
            (self.s.MIN_DATA_OVER_LIMIT, self.s.MIN_PEAK_FRACTION), (4.5, 0.95)
        )
        self.assertEqual((P["run_secs"], P["warmup_secs"]), (40, 15))
        self.assertEqual((P["memtable_mib"], P["cache_mib"]), (64, 256))
        self.assertEqual(P["max_jobs"], len(self.s.FIRST) + self.s.REPLACEMENTS)
        self.assertEqual((self.s.LIMIT, P["swap_max"]), (3 * 2**29, 0))
        self.assertNotIn("durable to media", self.flat)

    def test_the_cells_and_sizes(self):
        for c, v in self.s.CELLS.items():
            row = next(
                x
                for x in self.text.splitlines()
                if re.match(rf"\|[^|]*\b{c}\b[^|]*\| (fill|YCSB)", x)
            )
            over = v["records"] * (20 + v["value_size"]) / self.s.LIMIT
            self.assertEqual(v["binds"], over > 4.5, c)
            self.assertEqual("| yes" in row, v["binds"], c)
            self.assertIn(f"| {v['threads']} |", row)
            if "the same" not in row:
                self.assertIn(f"{v['records']:,} of {v['value_size']} B", row)
            if v["workload"] != "c":
                self.assertEqual("every write group" in row, v["sync"], c)

    def test_the_bands_and_rules_are_the_first_versions(self):
        old = json.loads((STOPPED / "protocol.json").read_text())
        for k in ("pin", "bands", "p99", "h1_cells", "h2_cells", "h2_min", "h3_min"):
            self.assertEqual(self.s.P[k], old[k], k)
        for k in ("h4_cell", "h5_cell", "h5_in_memory", "void", "build", "reference"):
            self.assertEqual(self.s.P[k], old[k], k)
        for c, v in old["cells"].items():
            n = v["records"] * 3 // 2 if v["binds"] else v["records"]
            self.assertEqual(self.s.CELLS[c], {**v, "records": n}, c)
        self.assertEqual(self.s.LIMIT * 2, old["limit_bytes"] * 3)
        for part in ("## Bands", "## Headline predictions", "- **Noise floor**"):
            a, b = (
                x.split(part)[1].split("\n## ")[0].split("- **A void run**")[0]
                for x in ((STOPPED / "prediction.md").read_text(), self.text)
            )
            self.assertEqual(a, b, part)

    def test_the_first_version_was_stopped_and_nothing_was_scored(self):
        self.assertFalse((STOPPED / "runner").exists())
        self.assertFalse((STOPPED / "scored.json").exists())
        for x in (
            "stopped by its own rule before any scored job, and the cause was this engine",
            "The first dry run's rates had been seen when this was written.",
            "passes **1,200 MiB** in any run of the dry run",
            "no third version follows",
            "**Neither is a bound.**",
            "was chosen after seeing the 869.6 MiB",
        ):
            self.assertIn(x, self.flat)
        dry = self.s.P["dry"]
        self.assertEqual(dry["max_own_memory_bytes"], 1200 * 2**20)
        self.assertEqual(dry["max_own_memory_bytes"] / self.s.LIMIT, 800 / 1024)
        for v in self.s.P["expected_peak_mib"].values():
            self.assertIn(f"**{v[0]} MiB**", self.text)
            self.assertLess(v[1] + 16, 1200)

    def test_the_job_types_rounds_and_time_limits(self):
        for t, v in self.s.JOB_TYPES.items():
            self.assertIn(
                f"| {t} | {', '.join(v['cells'])} | {v['rounds']} | {v['timeout_min']} min |",
                self.text,
            )

    def dispatch(self, *args):
        return subprocess.run(
            ["bash", str(DIR / "dispatch.sh"), *args],
            capture_output=True,
            text=True,
            timeout=60,
        )

    def test_dispatch_prints_the_14_commands_the_scorer_accepts(self):
        r = self.dispatch("plan")
        self.assertEqual(r.returncode, 0, r.stderr)
        text = r.stdout + r.stderr
        names = re.findall(r"^# (\S+) ([12])$", text, re.M)
        self.assertEqual([(a, int(b)) for a, b in names], self.s.FIRST)
        limits = re.findall(r" -t (\d+) ", text)
        self.assertEqual(
            [int(x) for x in limits],
            [self.s.JOB_TYPES[j]["timeout_min"] for j, _ in self.s.FIRST],
        )
        script = (DIR / "dispatch.sh").read_text()
        stop = self.s.P["stop_bound_min"]
        self.assertIn(f"STOP_JOB={stop['job']} STOP_DRY={stop['dry']}", script)
        self.assertIn(f"T_DRY={self.s.P['dry']['timeout_min']}", script)
        self.assertIn("IN_FLIGHT=1 ", script)
        cmds = re.findall(
            r"echo [A-Za-z0-9+/=]+ \| base64.*?ltm-job\.sh(?=['\"\s]*$)", text, re.M
        )
        self.assertEqual(len(cmds), 14)
        for c, (job, idx) in zip(cmds, self.s.FIRST):
            self.assertTrue(self.s.carried(f"cmd: {c}\n", job, idx), (job, idx))

    def test_dispatch_prints_the_dry_command_the_scorer_accepts(self):
        r = self.dispatch("dry")
        self.assertEqual(r.returncode, 0, r.stderr)
        c = re.search(
            r"echo [A-Za-z0-9+/=]+ \| base64.*ltm-dry\.sh(?=['\"\s]*$)", r.stdout, re.M
        )
        self.assertTrue(self.s.carried_dry(f"cmd: {c.group(0)}\n"))
        self.assertLess(len(c.group(0)), 60000)  # a workflow input holds 65,535

    def test_dispatch_refuses_an_unknown_job(self):
        for args in (("job", "X", "1"), ("job", "W", "3"), ("job", "W"), ()):
            self.assertEqual(self.dispatch(*args).returncode, 2, args)


class Go(Fixture):
    """dispatch.sh --go in a copy of the directory, with a made-up offload and
    gh: nothing leaves this machine."""

    def setUp(self):
        super().setUp()
        self.dir = self.tmp / "copy"
        self.dir.mkdir()
        for f in DIR.iterdir():
            if f.is_file():
                shutil.copy(f, self.dir / f.name)
        (self.dir / "dispatched.txt").write_text("# list\n")
        self.calls = self.tmp / "calls"
        self.calls.write_text("")
        self.state = {
            "status": "completed",
            "conclusion": "failure",
            "createdAt": "2026-01-01T00:00:00Z",
            "updatedAt": "2026-01-01T05:00:00Z",
        }
        self.tool(
            "offload",
            f'echo "offload $1 $2 $3 $4 $5" >> {self.calls}\n'
            '[ "$1" = wait ] && exit 1\n'
            f"n=$(wc -l < {self.calls} | tr -d ' ')\n"
            'echo "https://github.com/x/y/actions/runs/70$n"\n',
        )
        self.tool(
            "gh",
            f'echo "gh $1 $2 $3" >> {self.calls}\n'
            f'[ "$2" = view ] && cat {self.tmp}/state\nexit 0\n',
        )

    def tool(self, name, body):
        p = self.tmp / name
        p.write_text("#!/bin/bash\n" + body)
        p.chmod(0o755)

    def go(self, *args):
        (self.tmp / "state").write_text(json.dumps(self.state))
        return subprocess.run(
            ["bash", str(self.dir / "dispatch.sh"), *args, "--go"],
            capture_output=True,
            text=True,
            timeout=60,
            env={
                "PATH": os.environ["PATH"],
                "HOME": str(self.tmp),
                "TMPDIR": str(self.tmp),
                "OFFLOAD": str(self.tmp / "offload"),
                "OFFLOAD_DIR": str(self.tmp / "downloads"),
                "GH": str(self.tmp / "gh"),
            },
        )

    def list(self):
        return (self.dir / "dispatched.txt").read_text().splitlines()[1:]

    def test_jobs_go_in_turn_one_at_a_time(self):
        self.assertIn("job 1 is W 1", self.go("job", "L100", "1").stderr)
        self.assertEqual(self.go("job", "W", "1").returncode, 0)
        self.assertIn("job 2 is L100 1", self.go("job", "W", "1").stderr)
        r = self.go("job", "L100", "1")
        self.assertEqual(r.returncode, 2)
        self.assertIn("at most 1 in flight", r.stderr)
        self.assertEqual(self.list(), ["W 1 701"])
        calls = self.calls.read_text().splitlines()
        self.assertEqual(
            calls,
            [f"offload -n -t {t} Savi-Swar/storage-engine {self.s.PIN}" for t in (75,)],
        )

    def test_a_run_with_no_artifact_is_noted_and_frees_its_place(self):
        self.go("job", "W", "1")
        r = self.go("collect", "701")
        self.assertEqual(r.returncode, 0, r.stderr)
        self.s.HERE = self.dir
        self.assertEqual(
            self.s.no_artifact(self.dir / "runner" / "701")["minutes"], 300
        )
        self.assertEqual(self.go("job", "L100", "1").returncode, 0)
        self.assertIn("exists already", self.go("collect", "701").stderr)

    def test_a_run_that_has_not_ended_is_not_noted(self):
        self.go("job", "W", "1")
        self.state.update(status="in_progress", conclusion="")
        r = self.go("collect", "701")
        self.assertEqual(r.returncode, 2)
        self.assertIn("has not ended", r.stderr)
        self.assertFalse((self.dir / "runner" / "701").exists())

    def test_a_download_is_copied_whole(self):
        self.go("job", "W", "1")
        for run, where in (("701", "runner"), ("999", "dry-run")):
            src = self.tmp / "downloads" / run / f"offload-{run}-x"
            (src / "rows").mkdir(parents=True)
            (src / "offload.json").write_text("{}")
            (src / "offload.log").write_text("--- rc=0 seconds=1\n")
            (src / "rows" / "a.json").write_text("{}")
            self.assertIn("--- rc=0", self.go("collect", run).stdout)
            self.assertTrue((self.dir / where / run / "rows" / "a.json").exists())

    def test_cancel_waits_for_the_stop_bound(self):
        self.go("job", "W", "1")
        self.state.update(status="in_progress", conclusion="")
        now = datetime.datetime.now(datetime.timezone.utc)

        def made(minutes):
            t = now - datetime.timedelta(minutes=minutes)
            self.state["createdAt"] = t.strftime("%Y-%m-%dT%H:%M:%SZ")

        made(290)
        self.assertIn("the stop bound is 300", self.go("cancel", "701").stderr)
        self.assertNotIn("gh run cancel", self.calls.read_text())
        made(301)
        self.assertIn("the stop bound is 310", self.go("cancel", "999").stderr)
        self.assertEqual(self.go("cancel", "701").returncode, 0)
        self.assertIn("gh run cancel 701", self.calls.read_text())

    def test_a_replacement_asks_the_scorer(self):
        ids = [f"8{n:02d}" for n in range(14)]
        (self.dir / "dispatched.txt").write_text(
            "# list\n"
            + "".join(f"{j} {i} {r}\n" for (j, i), r in zip(self.s.FIRST, ids))
        )
        r = self.go("job", "W", "1", "--replace")
        self.assertIn("is not collected", r.stderr)
        for r in ids:
            self.assertEqual(self.go("collect", r).returncode, 0)
        self.assertIn("all 14 first jobs", self.go("job", "W", "1").stderr)
        self.assertEqual(self.go("job", "W", "1", "--replace").returncode, 0)
        self.assertRegex(self.list()[-1], r"^W 1 70\d+$")
        r = self.go("job", "W", "1", "--replace")
        self.assertIn("replaced already", r.stderr)
        r = self.go("job", "YW100", "1", "--replace")
        self.assertIn("the replacements go to", r.stderr)


if __name__ == "__main__":
    unittest.main()
