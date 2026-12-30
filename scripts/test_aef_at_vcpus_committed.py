"""YCSB A, E and F at threads = vCPUs against RocksDB, read from its
committed rows: summaries and scored.json regenerate byte for byte, the
scorer refuses job folders that are not what it says, T1-T14 are scored by
the prediction's words and scopes, and every number sentence of the outcome,
the README and the audit row says what scored.json and the rows show."""

import copy
import csv
import importlib.util
import json
import re
import shutil
import sys
import tempfile
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
RUN = ROOT / "results/2026-12-17-aef-at-vcpus"
sys.path.insert(0, str(ROOT / "scripts"))
import h2h_aef_table as ha  # noqa: E402
from check_readme_numbers import down, up

spec = importlib.util.spec_from_file_location("aef_at_vcpus_score", RUN / "score.py")
score = importlib.util.module_from_spec(spec)
spec.loader.exec_module(score)

A6a, A6b, A77 = "49963570993", "49968659886", "49975478753"
E6, E83 = "49963597547", "49968688245"
F6, F74 = "49963623252", "49968717483"
ORDER = (A6a, A6b, A77, E6, E83, F6, F74)
SIX = "Xeon 6975P-C"
NAMES = {
    "Intel(R) Xeon(R) 6975P-C": SIX,
    "AMD EPYC 7763 64-Core Processor": "AMD EPYC 7763",
    "Intel(R) Xeon(R) Platinum 8370C CPU @ 2.80GHz": "Xeon Platinum 8370C",
    "AMD EPYC 9V74 80-Core Processor": "AMD EPYC 9V74",
    "AMD EPYC 9V45 96-Core Processor": "AMD EPYC 9V45",
    "INTEL(R) XEON(R) PLATINUM 8573C": "Xeon Platinum 8573C",
}
LABEL = {
    "rate": "ops/s",
    "read_p99": "read p99",
    "update_p99": "update p99",
    "scan_p99": "scan p99",
    "insert_p99": "insert p99",
    "rmw_p99": "read-modify-write p99",
}
NOISE = "no difference beyond the noise"


def flat(text):
    return " ".join(text.split())


def x3(v):
    return f"{v:.3f}x"


def pair(v):
    return f"{x3(v[0])} and {x3(v[1])}"


def k1(v):
    return f"{v / 1000:.1f}k"


def rows(job):
    """{row file name: row} of one committed job."""
    return {
        p.name: json.loads(p.read_text())
        for p in (RUN / "runner" / job / "rows").glob("*.json")
    }


class Committed(unittest.TestCase):
    def setUp(self):
        self.text = (RUN / "scored.json").read_text()
        self.scored = json.loads(self.text)
        self.jobs = self.scored["jobs"]
        self.raw = (RUN / "outcome.md").read_text()
        self.outcome = flat(self.raw)

    def c4(self, j):
        return self.jobs[j]["cells"][f"{self.jobs[j]['workload']}4"]

    def cell(self, j, n):
        return self.jobs[j]["cells"][f"{self.jobs[j]['workload']}{n}"]

    # ---- regeneration ----------------------------------------------------

    def test_each_summary_regenerates_byte_for_byte(self):
        for job in score.JOBS:
            d = RUN / "runner" / job
            with self.subTest(job=job):
                got = (
                    json.dumps(ha.summarise(ha.load(d)), indent=1, sort_keys=True)
                    + "\n"
                )
                self.assertEqual(got, (d / "summary.json").read_text())

    def test_scored_json_regenerates_byte_for_byte(self):
        self.assertEqual(
            json.dumps(score.scored(), indent=1, sort_keys=True) + "\n", self.text
        )

    def test_every_job_is_in_the_folder_and_in_jobs(self):
        self.assertEqual(
            sorted(p.name for p in (RUN / "runner").iterdir()), sorted(score.JOBS)
        )
        self.assertEqual(sorted(self.jobs), sorted(ORDER))
        for j in ORDER:
            with self.subTest(job=j):
                d = RUN / "runner" / j
                self.assertEqual(list(d.rglob("*.log")), [])
                self.assertTrue((d / "offload-log.txt").exists())
                self.assertIn("--- rc=0 ", (d / "offload-log.txt").read_text())
                self.assertEqual(json.loads((d / "offload.json").read_text())["rc"], 0)

    # ---- T1-T14 ------------------------------------------------------------

    def test_each_prediction_as_scored(self):
        self.assertEqual(
            self.scored["predictions"],
            {
                "T1": {A6a: True, A6b: True, A77: True},
                "T2": {E6: True, E83: True},
                "T3": {F6: True, F74: True},
                "T4": {A77: True},
                "T5": {A6a: True, A6b: True, A77: False},
                "T6": {A6a: True, A6b: True, A77: True},
                "T7": {E83: True},
                "T8": {E83: True},
                "T9": {E83: True},
                "T10": {F6: True, F74: True},
                "T11": {F6: True, F74: True},
                "T12": {F74: True},
                "T13": {j: True for j in ORDER},
                "T14": {j: True for j in ORDER},
            },
        )

    def test_each_predictions_numbers(self):
        r = lambda j, k: self.c4(j)["ratios"][k]  # noqa: E731
        v = lambda j, k: self.c4(j)["verdicts"][k]  # noqa: E731
        for j in (A6a, A6b, A77, E6, E83, F6, F74):  # T1-T3
            self.assertTrue(self.c4(j)["within_1_5x"])
            self.assertGreaterEqual(min(r(j, "rate")), 1 / 1.5)
        self.assertEqual(v(A77, "rate"), "this engine faster")  # T4
        self.assertEqual(
            [f"{x:.3f}" for x in r(A77, "read_p99")], ["1.379", "1.955"]
        )  # T5
        self.assertLess(r(A77, "read_p99")[0], 1.5)
        self.assertGreater(r(A77, "read_p99")[1], 1.5)
        self.assertEqual(v(A77, "read_p99"), NOISE)
        for j in (A6a, A6b):
            self.assertLess(max(r(j, "read_p99")), 1.5)
            self.assertEqual(v(j, "read_p99"), "this engine's read p99 higher")
        self.assertEqual(
            [v(j, "update_p99") for j in (A6a, A6b, A77)],
            [NOISE, NOISE, "this engine's update p99 lower"],
        )  # T6
        self.assertEqual(v(E83, "rate"), "this engine faster")  # T7
        self.assertEqual(v(E83, "scan_p99"), "this engine's scan p99 lower")  # T8
        self.assertEqual(v(E83, "insert_p99"), "this engine's insert p99 lower")  # T9
        self.assertEqual([v(j, "rate") for j in (F6, F74)], [NOISE, NOISE])  # T10
        for j in (F6, F74):  # T11
            self.assertLess(max(r(j, "read_p99")), 1.5)
        self.assertEqual(
            v(F74, "rmw_p99"), "this engine's read-modify-write p99 lower"
        )  # T12
        for j in ORDER:  # T13, T14
            self.assertEqual(
                (self.jobs[j]["runs"], self.jobs[j]["failed_runs"]), (24, 0)
            )
            self.assertGreater(self.c4(j)["run_secs"]["min"], 30)
            self.assertTrue(self.c4(j)["scored"])

    def test_the_unscored_items(self):
        n = self.scored["not_scored"]
        self.assertEqual(n["A4 ops/s verdict on a Xeon"], {A6a: NOISE, A6b: NOISE})
        self.assertEqual(
            n["E4 verdicts on the Xeon 6975P-C"],
            {
                "rate": {E6: NOISE},
                "scan_p99": {E6: NOISE},
                "insert_p99": {E6: "this engine's insert p99 lower"},
            },
        )
        self.assertEqual(n["F4 ops/s verdict on other models"], {})
        self.assertEqual(n["F4 read-modify-write p99 on the Xeon 6975P-C"], {F6: NOISE})
        self.assertEqual(
            {j: x["rate"] for j, x in n["every 8-thread cell"].items()},
            {j: "this engine faster" for j in ORDER},
        )
        a, b = self.c4(A6a)["ratios"]["rate"], self.c4(A6b)["ratios"]["rate"]
        self.assertIn(
            f"no difference beyond the noise in both Xeon 6975P-C jobs ({pair(a)}, {pair(b)})",
            self.outcome,
        )
        self.assertIn(
            f"ops/s no difference beyond the noise ({pair(self.c4(E6)['ratios']['rate'])}), scan p99 no difference beyond the noise, and this engine's insert p99 lower",
            self.outcome,
        )
        f = self.c4(F6)
        self.assertIn(
            f"no difference beyond the noise ({pair(f['ratios']['rmw_p99'])}, floor {f['floors']['rmw_p99']:.1%})",
            self.outcome,
        )
        self.assertIn(
            f"This engine was faster at 8 threads in all {len(ORDER)} jobs.",
            self.outcome,
        )

    # ---- the outcome's tables ---------------------------------------------

    def test_the_per_job_tables(self):
        for j in ORDER:
            x = self.jobs[j]
            w = x["workload"]
            head = f"### `{j}`: {w} on the {NAMES[x['cpu']]}"
            self.assertEqual(self.raw.count(head), 1)
            part = re.split(r"\n##+ ", self.raw.split(head, 1)[1], maxsplit=1)[0]
            lines = [l for l in part.splitlines() if l.startswith(f"| {w}")]
            want = []
            for n in "48":
                c = x["cells"][f"{w}{n}"]
                for k in ha.FIGURES[w]:
                    rr = c["ratios"][k]
                    want.append(
                        f"| {w}{n} | {LABEL[k]} | {x3(rr[0])} | {x3(rr[1])} | {c['floors'][k]:.1%} | {c['verdicts'][k]} |"
                    )
            with self.subTest(job=j):
                self.assertEqual(lines, want)
                within = "; ".join(
                    f"{w}{n} {'yes' if x['cells'][w + n]['within_1_5x'] else '**no**'} (RocksDB's ops/s "
                    f"{1 / x['cells'][w + n]['ratios']['rate'][0]:.2f}x and {1 / x['cells'][w + n]['ratios']['rate'][1]:.2f}x this engine's)"
                    for n in "48"
                )
                self.assertIn(f"Within 1.5x: {within}.", flat(part))

    def test_the_predictions_table(self):
        pred = (RUN / "prediction.md").read_text()
        words = {
            m[0]: (m[1].strip(), m[2].strip())
            for m in re.findall(r"^\| (T\d+) +\| (.+?) \| (.+?) +\|$", pred, re.M)
        }
        self.assertEqual(sorted(words), sorted(self.scored["predictions"]))
        ev = {
            "T1": ("rate", 0),
            "T2": ("rate", 0),
            "T3": ("rate", 0),
            "T4": ("rate", 1),
            "T5": ("read_p99", 0),
            "T6": ("update_p99", 1),
            "T7": ("rate", 1),
            "T8": ("scan_p99", 1),
            "T9": ("insert_p99", 1),
            "T10": ("rate", 1),
            "T11": ("read_p99", 0),
            "T12": ("rmw_p99", 1),
        }
        for t, q in self.scored["predictions"].items():
            row = [l for l in self.raw.splitlines() if l.startswith(f"| {t} |")]
            self.assertEqual(len(row), 1, t)
            res = "held" if all(q.values()) else "**missed**"
            with self.subTest(t=t):
                self.assertTrue(
                    row[0].startswith(
                        f"| {t} | {words[t][0]} | {words[t][1]} | {res} | "
                    ),
                    row[0][:120],
                )
                cells = row[0].split(" | ")[4].rstrip(" |").split("; ")
                self.assertEqual(len(cells), len(q))
                for j, held in q.items():
                    c = self.c4(j)
                    if t == "T13":
                        e = f"{self.jobs[j]['runs'] - self.jobs[j]['failed_runs']} of {self.jobs[j]['runs']} runs passed"
                    elif t == "T14":
                        e = f"shortest 4-thread run phase {c['run_secs']['min']:.2f} s"
                    else:
                        k, verdict = ev[t]
                        e = (f"{c['verdicts'][k]}, " if verdict else "") + pair(
                            c["ratios"][k]
                        )
                    self.assertIn(
                        f"`{j}` ({NAMES[self.jobs[j]['cpu']]}) {'held' if held else '**missed**'}: {e}",
                        cells,
                    )

    # ---- the outcome's sentences ------------------------------------------

    def test_the_lead(self):
        lo = self.scored["roadmap"]["lowest"]
        self.assertEqual(
            (lo["workload"], lo["job"], NAMES[lo["cpu"]]), ("B", "49898032217", SIX)
        )
        held = sum(all(q.values()) for q in self.scored["predictions"].values())
        missed = [
            t for t, q in self.scored["predictions"].items() if not all(q.values())
        ]
        self.assertEqual(missed, ["T5"])
        self.assertIn(
            f"on A, E and F in all {len(ORDER)} jobs: T1, T2 and T3 held.", self.outcome
        )
        self.assertIn(
            f"is still B's {lo['ratio']:.3f}x on the Xeon 6975P-C (Dec 16): RocksDB at {lo['rocksdb_over_this']:.2f} times this engine's rate.",
            self.outcome,
        )
        a = self.c4(A77)
        self.assertIn(
            f"on the AMD EPYC 7763 ({pair(a['ratios']['read_p99'])}), where the verdict is no difference beyond the noise of a {a['floors']['read_p99']:.1%} floor. The other {held} held.",
            self.outcome,
        )
        n = sum(self.jobs[j]["runs"] for j in ORDER)
        self.assertIn(
            f"Seven runner jobs, {n} runs, all passed, at commit `{score.COMMIT[:7]}`",
            self.outcome,
        )
        self.assertEqual(len(ORDER), 7)

    def test_coverage(self):
        first, second = (A6a, E6, F6), (A6b, E83, F74)
        self.assertEqual({NAMES[self.jobs[j]["cpu"]] for j in first}, {SIX})
        self.assertEqual(
            [NAMES[self.jobs[j]["cpu"]] for j in second],
            [SIX, "Xeon Platinum 8370C", "AMD EPYC 9V74"],
        )
        self.assertIn(
            "E landed on a Xeon Platinum 8370C, F on an AMD EPYC 9V74, and A on the Xeon 6975P-C again",
            self.outcome,
        )
        self.assertIn(
            f"the retry dispatched `{A77}`, which landed on an {NAMES[self.jobs[A77]['cpu']]}. That is {len(ORDER)} of the allowed 12 jobs",
            self.outcome,
        )
        for w in "AEF":
            cpus = [self.jobs[j]["cpu"] for j in ORDER if self.jobs[j]["workload"] == w]
            self.assertIn(score.SIX, cpus)
            self.assertTrue(any(c != score.SIX for c in cpus))

    def test_the_t5_rounds(self):
        rs = rows(A77)
        this = {
            int(n[1]): r["run"]["per_op"]["read"]["p99_us"]
            for n, r in rs.items()
            if n.endswith("-l-A4.json")
        }
        rocks = [
            r["run"]["per_op"]["read"]["p99_us"]
            for n, r in rs.items()
            if n.endswith("-o-A4.json")
        ]
        slow = sorted(k for k, v in this.items() if v > 100)
        self.assertEqual(slow, [1, 4])
        rest = [v for k, v in this.items() if k not in slow]
        self.assertIn(
            f"in two of the six A4 rounds (1 and 4) this engine's read p99 was {this[1]:.1f} and {this[4]:.1f} us, "
            f"in the other four {min(rest):.1f} to {max(rest):.1f} us, while RocksDB's was {min(rocks):.1f} to {max(rocks):.1f} us in all six.",
            self.outcome,
        )
        m = self.c4(A77)["medians"]
        self.assertIn(
            f"This engine's medians ({m['o_first']['l']['read_p99']:.1f} and {m['l_first']['l']['read_p99']:.1f} us) are above "
            f"RocksDB's ({m['o_first']['o']['read_p99']:.1f} and {m['l_first']['o']['read_p99']:.1f} us) in both orders.",
            self.outcome,
        )
        six = self.c4(A6a)["ratios"]["read_p99"] + self.c4(A6b)["ratios"]["read_p99"]
        self.assertIn(
            f"On the Xeon 6975P-C T5 held, at {x3(min(six))} to {x3(max(six))}, but this engine's read p99 was higher beyond the noise in both A jobs.",
            self.outcome,
        )

    def test_f_on_the_6975p_c_and_the_calibration(self):
        f = self.c4(F6)
        self.assertIn(
            f"{pair(f['ratios']['rate'])}, RocksDB ahead in both orders, no difference beyond a {f['floors']['rate']:.1%} floor; "
            f"its read p99 was higher beyond the noise ({pair(f['ratios']['read_p99'])}). T3 held there with RocksDB at "
            f"{1 / min(f['ratios']['rate']):.2f} times this engine's rate",
            self.outcome,
        )
        self.assertEqual(f["verdicts"]["read_p99"], "this engine's read p99 higher")
        self.assertLess(max(f["ratios"]["rate"]), 1)
        with open(RUN / "calibration.tsv") as fh:
            cal = {
                (r["cell"], r["engine"]): float(r["ops_per_sec"])
                for r in csv.DictReader(
                    (l for l in fh if not l.startswith("#")), delimiter="\t"
                )
            }
        self.assertIn(
            "EPYC 9V74", (RUN / "calibration.tsv").read_text().splitlines()[1]
        )
        g = self.c4(F74)
        self.assertIn(
            f"Its one unpaired F4 pair on the EPYC 9V74 gave {cal[('F4', 'lsm')] / cal[('F4', 'rocksdb')]:.2f}x; this run's F4 job on that model gave "
            f"{pair(g['ratios']['rate'])}, no difference beyond the noise.",
            self.outcome,
        )

    def test_the_epyc_8_thread_medians(self):
        def med(j, n, e):
            m = self.cell(j, n)["medians"]
            return f"{k1(m['o_first'][e]['rate'])} and {k1(m['l_first'][e]['rate'])}"

        self.assertIn(
            f"On the EPYC 7763, RocksDB's A medians were {med(A77, '4', 'o')} ops/s at 4 threads and {med(A77, '8', 'o')} at 8, "
            f"while this engine's were {med(A77, '4', 'l')} at 4 and {med(A77, '8', 'l')} at 8. On the EPYC 9V74, RocksDB's F medians were "
            f"{med(F74, '4', 'o')} at 4 threads and {med(F74, '8', 'o')} at 8. Hence A8's {pair(self.cell(A77, '8')['ratios']['rate'])} "
            f"and F8's {pair(self.cell(F74, '8')['ratios']['rate'])} there.",
            self.outcome,
        )

    def test_the_roadmap_section(self):
        rm = self.scored["roadmap"]
        self.assertTrue(rm["met"])
        self.assertEqual(list(rm["workloads"]), list("ABCDEF"))
        for w, x in rm["workloads"].items():
            line = f"| {w} | {x['jobs']} | {', '.join(NAMES[c] for c in x['cpus'])} | {x3(x['min'])} | {x3(x['max'])} | {'yes' if x['within_1_5x'] else '**no**'} |"
            with self.subTest(w=w):
                self.assertIn(line, self.raw)
        # the Dec 16 cells, read here from their own scored.json
        bd = json.loads(
            (ROOT / "results/2026-12-16-bd-at-vcpus/scored.json").read_text()
        )["jobs"]
        c = json.loads(
            (ROOT / "results/2026-12-16-c-at-vcpus/scored.json").read_text()
        )["jobs"]
        dec16 = [
            r
            for x in bd.values()
            for k, cell in x["cells"].items()
            if k.endswith("4")
            for r in cell["rate"]
        ]
        dec16 += [r for x in c.values() for r in x["cells"]["C4"]["rate"]]
        here = [r for j in ORDER for r in self.c4(j)["ratios"]["rate"]]
        self.assertEqual(rm["lowest"]["ratio"], min(dec16 + here))
        self.assertEqual(len(dec16), 12)
        lo = rm["lowest"]
        self.assertIn(
            f"The lowest ratio is {x3(lo['ratio'])}, B on the Xeon 6975P-C (`{lo['job']}`, Dec 16): RocksDB at {lo['rocksdb_over_this']:.2f} times this engine's rate. "
            f"Of A, E and F the lowest is {x3(min(here))}, F on the Xeon 6975P-C.",
            self.outcome,
        )
        self.assertEqual(min(here), min(self.c4(F6)["ratios"]["rate"]))
        on_six = [
            r
            for x in list(bd.values()) + list(c.values())
            if NAMES[x["cpu"]] == SIX
            for k, cell in x["cells"].items()
            if k.endswith("4")
            for r in cell["rate"]
        ]
        on_six += [
            r
            for j in ORDER
            if NAMES[self.jobs[j]["cpu"]] == SIX and self.jobs[j]["workload"] != "E"
            for r in self.c4(j)["ratios"]["rate"]
        ]
        self.assertLess(max(on_six), 1)
        self.assertGreater(min(self.c4(E6)["ratios"]["rate"]), 1)
        self.assertIn(
            f"every workload's ratios are below 1 except E's ({pair(self.c4(E6)['ratios']['rate'])}), which are no difference beyond the noise.",
            self.outcome,
        )

    def test_run_phases(self):
        allrows = sorted(
            (r["run"]["secs"], j, n) for j in ORDER for n, r in rows(j).items()
        )
        self.assertEqual(len(allrows), 168)
        self.assertGreater(allrows[0][0], 30)
        (s0, j0, n0), (s1, j1, n1) = allrows[0], allrows[-1]
        self.assertEqual((n0[5], n0[7:9], n1[5], n1[7:9]), ("o", "A4", "o", "A8"))
        self.assertIn(
            f"The shortest of the 168 was {s0:.2f} s (RocksDB, A4, `{j0}`), the longest {s1:.2f} s (RocksDB, A8, `{j1}`).",
            self.outcome,
        )
        self.assertIn(
            f"up to {self.c4(A77)['run_secs']['max']:.2f} s for A4 on the EPYC 7763, {self.c4(E83)['run_secs']['max']:.2f} s for E4 on the Xeon Platinum 8370C "
            f"and {self.c4(F74)['run_secs']['max']:.2f} s for F4 on the EPYC 9V74.",
            self.outcome,
        )
        for j in (A77, E83, F74):
            self.assertGreater(self.c4(j)["run_secs"]["max"], 60)
        for j in (A6a, A6b, E6, F6):
            self.assertLess(self.c4(j)["run_secs"]["max"], 60)

    def test_the_limits(self):
        a = self.jobs[A77]["cells"]
        self.assertIn(
            f"Some floors are wide: {a['A4']['floors']['read_p99']:.1%} and {a['A8']['floors']['read_p99']:.1%} for read p99 on the EPYC 7763",
            self.outcome,
        )
        fl = [
            self.jobs[j]["cells"][c]["floors"][k]
            for j, k in ((A6a, "update_p99"), (A6b, "update_p99"), (F6, "rmw_p99"))
            for c in self.jobs[j]["cells"]
        ]
        vs = [
            self.jobs[j]["cells"][c]["verdicts"][k]
            for j, k in ((A6a, "update_p99"), (A6b, "update_p99"), (F6, "rmw_p99"))
            for c in self.jobs[j]["cells"]
        ]
        self.assertEqual(set(vs), {NOISE})
        self.assertIn(
            f"and {min(fl):.1%} to {max(fl):.1%} for update and read-modify-write p99 on the Xeon 6975P-C.",
            self.outcome,
        )

    # ---- README and audit ---------------------------------------------------

    def test_the_readme_sentence(self):
        readme = flat((ROOT / "README.md").read_text())

        def rg(js, c, k):
            # Rounded against this engine: its rate ratio down, its p99 ratio up.
            v = [r for j in js for r in self.jobs[j]["cells"][c]["ratios"][k]]
            how = down if k == "rate" else up
            a, b = how(min(v), ".2f") + "x", how(max(v), ".2f") + "x"
            return a if a == b else f"{a} to {b}"

        cells4 = [
            c
            for x in self.jobs.values()
            for n, c in x["cells"].items()
            if n.endswith("4")
        ]
        lo = down(min(c["run_secs"]["min"] for c in cells4), ".0f")
        hi = up(max(c["run_secs"]["max"] for c in cells4), ".0f")
        rm = self.scored["roadmap"]
        self.assertIn(
            f"On A, E and F at 4 threads (Dec 17 at commit {self.scored['commit'][:7]}, {len(ORDER)} more runners, run phases of {lo} to {hi} s at 4 threads), RocksDB's ops/s was within 1.5x of this engine's in every job: "
            f"this engine ran A at {rg([A6a, A6b], 'A4', 'rate')} RocksDB's on the Xeon 6975P-C and {rg([A77], 'A4', 'rate')} on an AMD EPYC 7763, "
            f"E at {rg([E6], 'E4', 'rate')} on the Xeon 6975P-C and {rg([E83], 'E4', 'rate')} on a Xeon Platinum 8370C, "
            f"and F at {rg([F6], 'F4', 'rate')} on the Xeon 6975P-C and {rg([F74], 'F4', 'rate')} on an AMD EPYC 9V74. "
            f"This engine's A read p99 was {rg([A6a, A6b], 'A4', 'read_p99')} RocksDB's on the Xeon 6975P-C, higher beyond the noise, "
            f"and {rg([A77], 'A4', 'read_p99')} on the EPYC 7763, no difference beyond that cell's {self.c4(A77)['floors']['read_p99']:.0%} floor",
            readme,
        )
        self.assertIn(
            "([B and D at 4 threads](results/2026-12-16-bd-at-vcpus/outcome.md)). On A, E and F at 4 threads",
            readme,
        )
        # The Dec 30 rerun on main replaced the "lowest ratio" sentence; this
        # run's lowest stays in its outcome.md and scored.json.
        self.assertEqual(rm["lowest"]["workload"], "B")
        self.assertIn(f"{down(rm['lowest']['ratio'], '.2f')}x", "0.88x")
        self.assertNotIn("With B, C and D, RocksDB is therefore within 1.5x", readme)

    def test_the_audit_row(self):
        audit = (ROOT / "docs/rocksdb-build-audit.md").read_text()
        row = [l for l in audit.splitlines() if "`2026-12-17-aef-at-vcpus`" in l]
        self.assertEqual(len(row), 1)
        self.assertTrue(row[0].endswith("| current |"))
        lo = min(x["run_secs"]["min"] for x in self.jobs.values())
        hi = max(x["run_secs"]["max"] for x in self.jobs.values())
        self.assertIn(f"run phases of {lo:.0f} to {hi:.0f} s", row[0])
        cpus = row[0].split(" | ")[2].split(", ")
        self.assertEqual(
            sorted(cpus), sorted({NAMES[x["cpu"]] for x in self.jobs.values()})
        )


class Refusals(unittest.TestCase):
    JOB = A6a

    def refuses(self, change, job=None, resummarise=False, match=None):
        """`change` makes the copy of `job` refused. With `resummarise`,
        summary.json is rebuilt from the changed job the way the runner
        builds it, so the summary-against-rows check cannot be what refuses."""
        job = job or self.JOB
        d = Path(tempfile.mkdtemp())
        self.addCleanup(shutil.rmtree, d)
        shutil.copytree(RUN / "runner" / job, d / job)
        change(d / job)
        if resummarise:
            s = ha.summarise(ha.load(d / job))
            (d / job / "summary.json").write_text(
                json.dumps(s, indent=1, sort_keys=True) + "\n"
            )
        with self.assertRaises(ValueError) as cm:
            score.score(d, {job: score.JOBS[job]})
        if match:
            self.assertIn(match, str(cm.exception))

    def edit(self, rel, a, b):
        def f(j):
            p = j / rel
            t = p.read_text()
            assert a in t, (rel, a)
            p.write_text(t.replace(a, b, 1))

        return f

    def test_untampered_copies_score(self):
        for job in (A6a, E83, F74):
            d = Path(tempfile.mkdtemp())
            self.addCleanup(shutil.rmtree, d)
            shutil.copytree(RUN / "runner" / job, d / job)
            with self.subTest(job=job):
                self.assertEqual(
                    score.score(d, {job: score.JOBS[job]})["jobs"][job],
                    json.loads((RUN / "scored.json").read_text())["jobs"][job],
                )

    def test_another_cpu(self):
        self.refuses(
            self.edit("machine.txt", "Xeon(R) 6975P-C", "Xeon(R) Platinum 8573C")
        )

    def test_the_job_dict_names_the_cpu(self):
        d = Path(tempfile.mkdtemp())
        self.addCleanup(shutil.rmtree, d)
        shutil.copytree(RUN / "runner" / A77, d / A77)
        with self.assertRaises(ValueError):
            score.score(d, {A77: ("A", score.SIX)})

    def test_eight_vcpus(self):
        self.refuses(
            self.edit(
                "machine.txt",
                "CPU(s):                                  4",
                "CPU(s):                                  8",
            )
        )

    def test_another_workload(self):
        self.refuses(self.edit("cells.txt", "A4 A8", "F4 F8"))

    def test_another_op_count(self):
        self.refuses(self.edit("ops.txt", "17000000", "4000000"))
        self.refuses(self.edit("ops.txt", "4000000", "17000000"), job=E6)

    def test_the_workloads_op_count(self):
        # ops.txt and the rows agree with each other; the count must also be
        # the one the prediction fixed for the workload
        self.assertEqual(score.OPS, {"A": 17_000_000, "E": 4_000_000, "F": 17_000_000})
        d = Path(tempfile.mkdtemp())
        self.addCleanup(shutil.rmtree, d)
        shutil.copytree(RUN / "runner" / self.JOB, d / self.JOB)
        saved = dict(score.OPS)
        self.addCleanup(score.OPS.update, saved)
        score.OPS["A"] = 16_999_999
        with self.assertRaises(ValueError):
            score.score(d, {self.JOB: score.JOBS[self.JOB]})

    def test_software_crc(self):
        self.refuses(
            self.edit(
                "rocksdb/log-lines.txt", "Supported on x86", "Not supported on x86"
            )
        )

    def test_another_commit(self):
        self.refuses(self.edit("offload.json", score.COMMIT, "0" * 40))

    def test_a_row_of_another_commit(self):
        self.refuses(self.edit("rows/r3-o-l-A8.json", score.COMMIT, "1" * 40))

    def test_a_failed_run(self):
        def f(j):
            p = j / "runs.tsv"
            lines = p.read_text().splitlines()
            cols = lines[1].split("\t")
            cols[5] = "1"
            lines[1] = "\t".join(cols)
            p.write_text("\n".join(lines) + "\n")

        self.refuses(f)
        # As a failed job's runner would leave it: its summary agrees.
        self.refuses(f, resummarise=True, match="failed ['r1-o-o-A4']")

    def test_a_missing_row(self):
        gone = lambda j: (j / "rows" / "r6-l-o-A4.json").unlink()  # noqa: E731
        self.refuses(gone)
        self.refuses(gone, resummarise=True, match="23 rows")

    def test_an_edited_summary(self):
        def f(j):
            p = j / "summary.json"
            s = json.loads(p.read_text())
            s["cells"]["A4"]["floors"]["read_p99"] = 0.5
            p.write_text(json.dumps(s))

        self.refuses(f)


class Predictions(unittest.TestCase):
    """T1-T14 on made-up jobs: bounds, both orders and each T's scope."""

    CPUS = {
        "six": score.SIX,
        "7763": "AMD EPYC 7763 64-Core Processor",
        "8370": "Intel(R) Xeon(R) Platinum 8370C CPU @ 2.80GHz",
        "v74": score.V74,
        "v45": "AMD EPYC 9V45 96-Core Processor",
        "8573": "Intel(R) Xeon(R) Platinum 8573C",
    }

    def job(
        self, w, cpu, within=True, ratios=None, verdicts=None, secs=40.0, under_30=0
    ):
        figs = ha.FIGURES[w]
        r = {k: [1.0, 1.0] for k in figs}
        r.update(ratios or {})
        v = {k: NOISE for k in figs}
        v.update(verdicts or {})
        return {
            "workload": w,
            "cpu": self.CPUS[cpu],
            "runs": 24,
            "failed_runs": 0,
            "cells": {
                f"{w}4": {
                    "within_1_5x": within,
                    "ratios": r,
                    "verdicts": v,
                    "scored": secs >= 20,
                    "run_secs": {"min": secs, "max": 60.0, "under_30": under_30},
                },
                f"{w}8": {
                    "within_1_5x": True,
                    "ratios": {k: [1.0, 1.0] for k in figs},
                    "verdicts": {k: NOISE for k in figs},
                    "scored": True,
                    "run_secs": {"min": 40.0, "max": 60.0, "under_30": 0},
                },
            },
        }

    def test_scopes(self):
        J = {
            "a6": self.job("A", "six"),
            "a77": self.job("A", "7763"),
            "a83": self.job("A", "8370"),
            "e6": self.job("E", "six"),
            "e83": self.job("E", "8370"),
            "e45": self.job("E", "v45"),
            "f6": self.job("F", "six"),
            "f74": self.job("F", "v74"),
            "f45": self.job("F", "v45"),
            "f85": self.job("F", "8573"),
        }
        q = score.predictions(J)
        scope = {t: sorted(x) for t, x in q.items()}
        self.assertEqual(
            scope,
            {
                "T1": ["a6", "a77", "a83"],
                "T2": ["e45", "e6", "e83"],
                "T3": ["f45", "f6", "f74", "f85"],
                "T4": ["a77"],
                "T5": ["a6", "a77", "a83"],
                "T6": ["a6", "a77", "a83"],
                "T7": ["e45", "e83"],
                "T8": ["e45", "e83"],
                "T9": ["e45", "e83"],
                "T10": ["f6", "f74"],
                "T11": ["f45", "f6", "f74", "f85"],
                "T12": ["f45", "f74", "f85"],
                "T13": sorted(J),
                "T14": sorted(J),
            },
        )
        self.assertTrue(all(all(x.values()) for x in q.values()))

    def one(self, t, j):
        return score.predictions({"x": j})[t]["x"]

    def test_within(self):
        for t, w in (("T1", "A"), ("T2", "E"), ("T3", "F")):
            self.assertTrue(self.one(t, self.job(w, "six")))
            self.assertFalse(self.one(t, self.job(w, "six", within=False)))

    def test_under_1_5x_in_both_orders(self):
        for t, w in (("T5", "A"), ("T11", "F")):
            self.assertTrue(
                self.one(t, self.job(w, "six", ratios={"read_p99": [1.49, 1.499]}))
            )
            self.assertFalse(
                self.one(t, self.job(w, "six", ratios={"read_p99": [1.2, 1.5]}))
            )
            self.assertFalse(
                self.one(t, self.job(w, "six", ratios={"read_p99": [1.5, 1.2]}))
            )
            # the verdict does not decide it
            self.assertFalse(
                self.one(
                    t,
                    self.job(
                        w,
                        "six",
                        ratios={"read_p99": [1.379, 1.955]},
                        verdicts={"read_p99": NOISE},
                    ),
                )
            )
            self.assertTrue(
                self.one(
                    t,
                    self.job(
                        w,
                        "six",
                        ratios={"read_p99": [1.3, 1.3]},
                        verdicts={"read_p99": "this engine's read p99 higher"},
                    ),
                )
            )

    def test_verdict_words(self):
        cases = (
            ("T4", "A", "7763", "rate", "RocksDB faster", "this engine faster"),
            (
                "T6",
                "A",
                "six",
                "update_p99",
                "this engine's update p99 higher",
                "this engine's update p99 lower",
            ),
            ("T7", "E", "8370", "rate", "RocksDB faster", "this engine faster"),
            (
                "T8",
                "E",
                "8370",
                "scan_p99",
                "this engine's scan p99 higher",
                "this engine's scan p99 lower",
            ),
            (
                "T9",
                "E",
                "8370",
                "insert_p99",
                "this engine's insert p99 higher",
                "this engine's insert p99 lower",
            ),
            ("T10", "F", "v74", "rate", "this engine faster", "RocksDB faster"),
            (
                "T12",
                "F",
                "v74",
                "rmw_p99",
                "this engine's read-modify-write p99 higher",
                "this engine's read-modify-write p99 lower",
            ),
        )
        for t, w, cpu, k, bad, other in cases:
            with self.subTest(t=t):
                self.assertFalse(self.one(t, self.job(w, cpu, verdicts={k: bad})))
                self.assertTrue(self.one(t, self.job(w, cpu, verdicts={k: other})))
                self.assertTrue(self.one(t, self.job(w, cpu)))

    def test_run_phases(self):
        self.assertFalse(self.one("T14", self.job("A", "six", under_30=1)))
        self.assertTrue(self.one("T14", self.job("A", "six", secs=30.0)))
        # a 4-thread cell with a phase under 20 s is reported, not scored
        q = score.predictions({"x": self.job("A", "six", secs=19.9)})
        self.assertEqual({t for t, v in q.items() if "x" in v}, {"T13", "T14"})
        q = score.predictions({"x": self.job("A", "six", secs=20.0)})
        self.assertIn("x", q["T1"])

    def test_a_cell_under_20_s_is_not_scored(self):
        s = json.loads((RUN / "runner" / A6a / "summary.json").read_text())
        for secs, scored in ((19.99, False), (20.0, True), (41.0, True)):
            c = dict(s["cells"]["A4"], _w="A")
            c["run_secs"] = dict(c["run_secs"], min=secs)
            with self.subTest(secs=secs):
                self.assertIs(score.cell_out(c)["scored"], scored)

    def test_failed_runs(self):
        j = self.job("A", "six")
        j["failed_runs"] = 1
        self.assertFalse(self.one("T13", j))
        j = self.job("A", "six")
        j["runs"] = 23
        self.assertFalse(self.one("T13", j))


class Roadmap(unittest.TestCase):
    def test_the_bound_and_the_lowest(self):
        J = copy.deepcopy(json.loads((RUN / "scored.json").read_text())["jobs"])
        rm = score.roadmap(J)
        self.assertTrue(rm["met"])
        self.assertEqual(rm["lowest"]["workload"], "B")
        J[F74]["cells"]["F4"]["ratios"]["rate"] = [1.0, 0.66]
        rm = score.roadmap(J)
        self.assertFalse(rm["met"])
        self.assertFalse(rm["workloads"]["F"]["within_1_5x"])
        self.assertEqual((rm["lowest"]["job"], rm["lowest"]["ratio"]), (F74, 0.66))
        J[F74]["cells"]["F4"]["ratios"]["rate"] = [1.0, 1 / 1.5]
        self.assertTrue(score.roadmap(J)["met"])
        # an unscored cell drops out
        J[F74]["cells"]["F4"]["ratios"]["rate"] = [0.1, 0.1]
        J[F74]["cells"]["F4"]["scored"] = False
        self.assertTrue(score.roadmap(J)["met"])

    def test_a_missing_workload_is_refused(self):
        J = {
            j: x
            for j, x in json.loads((RUN / "scored.json").read_text())["jobs"].items()
            if x["workload"] != "E"
        }
        with self.assertRaises(ValueError):
            score.roadmap(J)


if __name__ == "__main__":
    unittest.main()
