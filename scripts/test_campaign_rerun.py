"""Tests for the 2026-12-30 campaign rerun: the scorer
(results/evidence/campaigns/2026-12-30-main/score.py) on synthetic chunk
files, the pin between prediction.md, bands.json and the old campaigns'
committed files, the seed rule, and the driver's queue
(scripts/campaign_rerun.py) against a fake `offload` and `gh`."""

import base64
import contextlib
import copy
import gzip
import hashlib
import io
import json
import os
import shutil
import signal
import subprocess
import sys
import tempfile
import time
import unittest
from pathlib import Path

HERE = os.path.dirname(os.path.abspath(__file__))
ROOT = os.path.dirname(HERE)
sys.path.insert(0, HERE)

import campaign_node_check
import campaign_rerun as cr
import campaign_summary
import nemesis_counts

score = cr.score
FROZEN = cr.FROZEN
B = json.loads((FROZEN / "bands.json").read_text())
T0 = 1798600000  # the epoch second every synthetic load starts at
JEPSEN = [n for n in B["order"] if B["campaigns"][n]["kind"] == "jepsen"]

# Per-chunk figures of a synthetic passing chunk, inside every band.
SHAPE = {
    "txn": dict(
        kill=47,
        pause=47,
        partition=47,
        stall=48,
        committed=90000,
        conflicts=43200,
        wall=604,
        rss=600,
    ),
    "txn-skew": dict(
        kill=36,
        pause=36,
        partition=37,
        stall=37,
        skew=36,
        committed=100000,
        conflicts=48000,
        wall=607,
        rss=600,
    ),
    "linear-skew": dict(
        kill=37,
        pause=37,
        partition=37,
        stall=36,
        skew=36,
        events=3000000,
        wall=607,
        rss=80,
    ),
    "linear-split": dict(
        kill=43,
        pause=43,
        partition=43,
        stall=44,
        split=22,
        merge=21,
        events=4000000,
        wall=607,
        rss=150,
    ),
}
PAIRS = {
    "kill": ("kill -9 node 1", "restart node 1"),
    "pause": ("SIGSTOP node 2", "SIGCONT node 2"),
    "partition": ("isolate node 3", "heal partition"),
    "stall": ("disk stall 200 ms on node 3", "stall off on node 3"),
}
SWEEP_LINE = json.loads((Path(ROOT) / "results/evidence/raft-sweep.jsonl").read_text())


def schedule(shape: dict) -> list[dict]:
    """A nemesis schedule with the given faults, all in the first 50 s."""
    acts: list[str] = []
    for k, (a, b) in PAIRS.items():
        acts += [a, b] * shape.get(k, 0)
    acts += ["clock of node 2 at +1.500 s"] * shape.get("skew", 0)
    acts += ["split shard 0 at reg2 into shard 1"] * shape.get("split", 0)
    acts += ["merge shard 1 into shard 0"] * shape.get("merge", 0)
    step = 50000 // max(len(acts), 1)
    return [{"action": a, "at_ms": 100 + i * step} for i, a in enumerate(acts)]


def make_report(bands: dict, name: str, seed: int, secs: int, control: bool) -> dict:
    c = bands["campaigns"][name]
    shape = SHAPE[name]
    txn = c["report_mode"] == "txn"
    brk = c["control"].get("rkv_break") if control else None
    r = {
        "timestamp": T0 + secs + 5,
        "started_epoch_ms": T0 * 1000,
        "machine": {
            "arch": "x86_64",
            "os": "linux",
            "load_before": "1.0 0.5 0.2 1/300 3000",
            "load_after": "3.0 3.0 2.0 1/300 8000",
        },
        "mode": c["report_mode"],
        "txn": {
            "accounts": 8,
            "audits": 45000,
            "expected_total": 800,
            "final_total": 800,
            "problems": [],
            "si_violation": None,
        }
        if txn
        else None,
        "stats": {
            "reads_ok": 0 if txn else shape["events"] * 7 // 10,
            "reads_unresponded": 0,
            "rejected": 0,
            "txn_audits": 45000 if txn else 0,
            "txn_begin_failed": 0,
            "txn_committed": shape["committed"] if txn else 0,
            "txn_conflicts": shape["conflicts"] if txn else 0,
            "txn_read_failed": 0,
            "txn_unknown": 0,
            "writes_ok": 0 if txn else shape["events"] * 3 // 10,
            "writes_unresponded": 0,
        },
        "history_len": 0 if txn else shape["events"],
        "checker": {
            "seconds": 2.0,
            "peak_rss_mb_before": 100,
            "peak_rss_mb_after": 200,
        },
        "oracle": {"absent_reads": 0, "stale_reads": 0, "lost_writes": 0, "keys": []},
        "search": "linearizable",
        "zone_test": {"refused_keys": [], "decided": "linearizable"},
        "checkers_agree": True,
        "nemesis_schedule": schedule(shape),
        "final_state_mismatch": [],
        "linearizable": True,
        "violation": None,
        "checker_unknown": None,
        "min_ops": secs * (2 if txn else 10),
        "ok_ops": 135000 if txn else shape.get("events", 0),
        "sanity_failures": [],
        "node_problems": [],
        "params": {
            "nodes": 3,
            "duration_s": secs,
            "clients": 4,
            "accounts": 8 if txn else None,
            "keys": 5,
            "nemesis": c["nemesis"],
            "seed": seed,
            "op_timeout_ms": 3000,
            "tick_ms": 10,
            "check_quorum": True,
            "pinned_readers": not txn,
            "meta": False,
            "base_port": 7100,
            "meta_port": None,
            "lock_ttl_ms": 3000 if txn else None,
            "negative_controls_build": control,
            "rkv_break": brk,
        },
        "rkv_break_fired": {brk: 16} if control else {},
        "apply_errors": 0,
        "meta": None,
    }
    if control and txn:
        r["txn"]["problems"] = ["audit at 1 saw a total of 0, not 800"]
        r["txn"]["si_violation"] = "a transaction committed at 5, not after its start 9"
    elif control:
        r.update(
            linearizable=False, violation="key 1: 3 events", search="not linearizable"
        )
        r["oracle"] = {
            "absent_reads": 34,
            "stale_reads": 0,
            "lost_writes": 0,
            "keys": [1],
        }
        r["zone_test"] = {"refused_keys": [1], "decided": "not linearizable"}
    return r


def resources(secs: int) -> str:
    out = []
    for k in range(1, secs // 60 + 1):
        t = T0 + 60 * k
        out.append(f"== {t} 2026-12-30T00:00:00Z\ndf / 10G\nfree Mem: 16000\n")
        out += [f"rss {t} n{i} 900000 800000\n" for i in (1, 2, 3)]
    return "".join(out)


def digest(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


def run_id_of(name: str, job: int) -> int:
    return 60000000000 + list(B["campaigns"]).index(name) * 100000 + job


def base_record(bands: dict, name: str, job: int, kind: str, rc, seed, secs) -> dict:
    run = run_id_of(name, job)
    return {
        "schema": score.SCHEMA,
        "campaign": name,
        "job": job,
        "kind": kind,
        "plumbing": False,
        "planned": {"seed": seed, "secs": secs},
        "offload": {
            "repo": cr.OFFLOAD_REPO,
            "run_id": run,
            "url": f"https://github.com/{cr.OFFLOAD_REPO}/actions/runs/{run}",
            "rc": rc,
            "seconds": 680,
            "commit": bands["commit"],
            "runner_label": bands["runner_label"],
        },
        "attempts": [
            {
                "run_id": run,
                "utc": "2026-12-30T00:00:00Z",
                "outcome": "verdict",
                "rc": rc,
            }
        ],
        "runner": {
            "github_run_id": str(run),
            "commit": bands["commit"],
            "utc_start": "2026-12-30T00:00:00Z",
            "epoch_start": T0 - 100,
            "nproc": 4,
            "cpu": "a 4-vCPU test cpu",
            "rustc": "rustc 1.90.0",
            "image": "ubuntu26/1",
            "build_seconds": 60,
        },
        "chunk": None,
        "files": None,
        "no_verdict": None,
        "collected_utc": "2026-12-30T00:12:00Z",
    }


def write_job(
    root: Path,
    name: str,
    job: int,
    rec: dict,
    raw: dict[str, bytes] | None,
    rawdir: str,
) -> None:
    cdir = root / name / "chunks"
    cdir.mkdir(parents=True, exist_ok=True)
    d = cdir / rawdir
    shutil.rmtree(d, ignore_errors=True)
    if raw is not None:
        d.mkdir()
        for n, data in raw.items():
            (d / n).write_bytes(data)
        rec["files"] = {
            "dir": rawdir,
            "raw": {
                n: {"sha256": digest(data), "bytes": len(data)}
                for n, data in raw.items()
            },
        }
    (cdir / f"{job}.json").write_text(json.dumps(rec))


def put_chunk(
    root,
    bands,
    name,
    job,
    *,
    code=None,
    rc=None,
    secs=None,
    seed=None,
    edit=None,
    chunk_edit=None,
    rec_edit=None,
    raw_edit=None,
    no_verdict=None,
):
    """One jepsen job's record and raw files; a passing chunk (or a caught
    control) unless the arguments say otherwise."""
    c = bands["campaigns"][name]
    kind = score.job_kind(bands, c, job)
    control = kind == "control"
    seed = score.seed_for(bands, name, job) if seed is None else seed
    secs = bands["chunk_secs"] if secs is None else secs
    code = (1 if control else 0) if code is None else code
    rc = (0 if control else code) if rc is None else rc
    rec = base_record(bands, name, job, kind, rc, seed, secs)
    raw = None
    if no_verdict is not None:
        rec["no_verdict"] = no_verdict
        rec["runner"] = None
    else:
        report = make_report(bands, name, seed, secs, control)
        if edit:
            edit(report)
        shape = SHAPE[name]
        chunk = {
            "chunk": 0,
            "seed": seed,
            "duration_s": secs,
            "exit_code": code,
            "wall_s": shape["wall"] - 600 + secs,
            "peak_rss_mb": {
                "n1": shape["rss"],
                "n2": shape["rss"] - 1,
                "n3": shape["rss"] - 2,
            },
        }
        if chunk_edit:
            chunk_edit(chunk)
        rec["chunk"] = chunk
        raw = {
            "chunk.json": (json.dumps(chunk) + "\n").encode(),
            f"{T0 + secs + 5}.json": json.dumps(report).encode(),
            "resources.log": resources(secs).encode(),
        }
        if raw_edit:
            raw_edit(raw)
    if rec_edit:
        rec_edit(rec)
    write_job(root, name, job, rec, raw, score.raw_dir(c, kind, job))


def put_sweep(root, bands, job, *, rc=0, line=None, lines=None):
    c = bands["campaigns"]["raft-sweep"]
    rec = base_record(bands, "raft-sweep", job, "sweep", rc, None, None)
    line = dict(SWEEP_LINE) if line is None else line
    lines = [line] if lines is None else lines
    raw = (
        {"raft-sweep.jsonl": "".join(json.dumps(x) + "\n" for x in lines).encode()}
        if lines
        else {}
    )
    write_job(root, "raft-sweep", job, rec, raw, score.raw_dir(c, "sweep", job))


def put_script_control(root, bands, job=999, *, rc=0, edit=None):
    c = bands["campaigns"]["txn"]
    rec = base_record(
        bands, "txn", job, "script-control", rc, None, c["control"]["secs"]
    )
    raw = {}
    for bug in c["control"]["bugs"] + ["learner-read-quorum"]:
        txn = bug != "learner-read-quorum"
        d = {
            "timestamp": T0,
            "mode": "txn" if txn else "register",
            "params": {
                "duration_s": c["control"]["secs"],
                "seed": 1,
                "nemesis": [],
                "negative_controls_build": True,
                "rkv_break": bug,
            },
            "txn": {
                "problems": ["audit at 3 saw a total of 790, not 800"],
                "si_violation": "two writers overlap",
                "final_total": 790,
                "expected_total": 800,
            }
            if txn
            else None,
            "negative_control": {"bug": bug, "exit_code": 1},
        }
        if edit:
            edit(bug, d)
        raw[f"negative-{bug}.json"] = json.dumps(d).encode()
    write_job(root, "txn", job, rec, raw, score.raw_dir(c, "script-control", job))


def put_campaign(root, bands, name):
    c = bands["campaigns"][name]
    if c["kind"] == "sweep":
        for j in score.main_jobs(c):
            put_sweep(root, bands, j)
        return
    if c["control"]["kind"] == "script":
        put_script_control(root, bands)
    else:
        put_chunk(root, bands, name, score.control_jobs(bands, c)[0])
    for j in score.main_jobs(c):
        put_chunk(root, bands, name, j)


def small(chunks: int = 2) -> dict:
    """The real constants with fewer chunks per campaign (the queue tests)."""
    b = copy.deepcopy(B)
    for n in JEPSEN:
        b["campaigns"][n]["chunks"] = chunks
    b["campaigns"]["txn-skew"]["comparison"]["jobs"] = chunks
    # A total over fewer chunks cannot be inside a band made for all of them.
    for n in JEPSEN:
        for k, band in b["campaigns"][n]["bands"]["total"].items():
            if k != "failed_turn_fraction":
                band.update(low=0, high=10**12)
    return b


class Tmp(unittest.TestCase):
    def setUp(self):
        self.tmp = Path(tempfile.mkdtemp(prefix="campaign-rerun-test."))
        self.addCleanup(shutil.rmtree, self.tmp, ignore_errors=True)


class ScorerBase(Tmp):
    """score.py on synthetic chunk files. Most cases change one job of a
    complete passing linear-split campaign of 4 chunks (the real constants
    with fewer chunks); `full` is the real 36."""

    @classmethod
    def setUpClass(cls):
        cls.base = Path(tempfile.mkdtemp(prefix="campaign-rerun-base."))
        cls.b = small(4)
        put_campaign(cls.base / "mini", cls.b, "linear-split")
        put_campaign(cls.base / "full", B, "linear-split")

    @classmethod
    def tearDownClass(cls):
        shutil.rmtree(cls.base, ignore_errors=True)

    def copy(self, which: str) -> Path:
        root = Path(tempfile.mkdtemp(dir=self.tmp))
        shutil.copytree(self.base / which, root, dirs_exist_ok=True)
        return root

    def s(self, root, name="linear-split", bands=None):
        return score.score_campaign(root, bands or self.b, name)

    def case(self, root, job, **kw) -> dict:
        """Score with one job changed, then put the passing job back."""
        put_chunk(root, self.b, "linear-split", job, **kw)
        s = self.s(root)
        put_chunk(root, self.b, "linear-split", job)
        return s


class Scorer(ScorerBase):
    def test_a_complete_clean_run_of_every_campaign_passes(self):
        root = self.tmp / "ev"
        for name in B["order"]:
            put_campaign(root, B, name)
        shutil.copy(FROZEN / "bands.json", root / "bands.json")
        with contextlib.redirect_stdout(io.StringIO()) as out:
            rc = score.main(["--dir", str(root)])
        result = json.loads((root / "scored.json").read_text())
        for name, s in result["campaigns"].items():
            self.assertEqual(
                (s["verdict"], s["predictions_held"], s["stop"], s["bands_missed"]),
                ("passed", True, [], []),
                name,
            )
            self.assertFalse(any(s["must_be_zero"].values()), name)
            self.assertTrue(
                all(b["held"] is True for b in s["bands"].values()), (name, s["bands"])
            )
        self.assertEqual(rc, 0)
        c = result["campaigns"]
        self.assertEqual(
            [
                c[n]["totals"]["chunks_counted"]
                for n in (
                    "txn",
                    "linear-split",
                    "linear-skew",
                    "txn-skew",
                    "raft-sweep",
                )
            ],
            [300, 36, 60, 60, 2],
        )
        self.assertEqual(
            [
                c[n]["totals"]["load_hours"]
                for n in ("txn", "linear-split", "linear-skew", "txn-skew")
            ],
            [50.0, 6.0, 10.0, 10.0],
        )
        self.assertEqual(c["txn"]["totals"]["faults"], 300 * 189)
        self.assertEqual(c["txn"]["totals"]["txn_committed"], 300 * 90000)
        self.assertEqual(c["linear-split"]["totals"]["split"], 36 * 22)
        self.assertEqual(c["linear-split"]["totals"]["history_events"], 36 * 4000000)
        self.assertEqual(c["txn-skew"]["comparison"]["clean"], True)
        self.assertEqual(c["txn-skew"]["comparison"]["band"]["held"], True)
        self.assertEqual(c["txn"]["control"]["state"], "caught")
        self.assertEqual(len(c["txn"]["offload_run_ids"]), 301)
        self.assertEqual(c["txn"]["offload_run_ids"]["17"], run_id_of("txn", 17))
        self.assertEqual(
            set(c["txn"]["must_be_zero"]),
            {
                "violations",
                "undecided_chunks",
                "failed_chunks",
                "invalid_chunks",
                "nonzero_exits",
                "evidence_errors",
                "lost_acknowledged_writes",
                "apply_errors",
                "node_problems",
            },
        )
        self.assertIn("== txn: PASSED, every band held", out.getvalue())
        self.assertEqual(
            sum(len(s["bands"]) for s in c.values()) + 1, len(cr.flat_bands(B))
        )

    def test_a_violation_fails_and_stops_the_campaign(self):
        root = self.copy("mini")
        self.assertEqual(
            (self.s(root)["verdict"], self.s(root)["predictions_held"]),
            ("passed", True),
        )
        cases = {
            "exit 1, not linearizable": dict(
                code=1, edit=lambda r: r.update(linearizable=False, violation="key 1")
            ),
            "exit 0 with a lost write": dict(
                edit=lambda r: r["oracle"].update(lost_writes=1)
            ),
            "exit 0 with a stale read": dict(
                edit=lambda r: r["oracle"].update(stale_reads=2)
            ),
            "checkers disagree": dict(edit=lambda r: r.update(checkers_agree=False)),
            "final state differs": dict(
                code=2, edit=lambda r: r.update(final_state_mismatch=["key 3"])
            ),
            "apply errors": dict(
                code=3,
                edit=lambda r: r.update(
                    apply_errors=2, sanity_failures=["2 apply errors"]
                ),
            ),
        }
        for what, kw in cases.items():
            s = self.case(root, 2, **kw)
            self.assertEqual(s["classes"]["2"], "violation", what)
            self.assertEqual(
                (s["verdict"], s["must_be_zero"]["violations"]), ("failed", 1), what
            )
            self.assertTrue(
                s["stop"] and s["stop"][0].startswith("job 2 violation"), what
            )
        self.assertEqual(
            self.case(root, 2, edit=lambda r: r["oracle"].update(lost_writes=3))[
                "must_be_zero"
            ]["lost_acknowledged_writes"],
            3,
        )
        s = self.case(root, 2, code=3, edit=lambda r: r.update(apply_errors=2))
        self.assertEqual(
            (s["must_be_zero"]["apply_errors"], s["must_be_zero"]["nonzero_exits"]),
            (2, 1),
        )

    def test_a_txn_violation_fails_and_stops_the_campaign(self):
        b = small(2)
        root = self.tmp / "ev"
        put_campaign(root, b, "txn")
        self.assertEqual(self.s(root, "txn", b)["verdict"], "passed")
        for what, edit in {
            "si": lambda r: r["txn"].update(
                si_violation="read of an uncommitted value"
            ),
            "audit": lambda r: r["txn"].update(problems=["audit saw 790"]),
            "total": lambda r: r["txn"].update(final_total=790),
        }.items():
            put_chunk(root, b, "txn", 1, code=1 if what != "total" else 0, edit=edit)
            s = self.s(root, "txn", b)
            self.assertEqual(
                (s["classes"]["1"], s["verdict"]), ("violation", "failed"), what
            )
            self.assertTrue(s["stop"], what)

    def test_an_undecided_chunk_fails_and_stops_the_campaign(self):
        s = self.case(
            self.copy("mini"),
            3,
            code=3,
            edit=lambda r: r.update(
                linearizable=None, checker_unknown="budget", search="unknown"
            ),
        )
        self.assertEqual(
            (s["classes"]["3"], s["verdict"], s["must_be_zero"]["undecided_chunks"]),
            ("undecided", "failed", 1),
        )
        self.assertTrue(s["stop"][0].startswith("job 3 undecided"))

    def test_a_missed_or_missing_control_is_never_a_pass(self):
        root, b, ctl = self.copy("mini"), self.b, 999
        missed = {
            "jepsen exit 0": dict(code=0),
            "exit 4, a node problem": dict(code=4),
            "no violation in the report": dict(
                edit=lambda r: r.update(
                    linearizable=True,
                    violation=None,
                    oracle={
                        "absent_reads": 0,
                        "stale_reads": 0,
                        "lost_writes": 0,
                        "keys": [],
                    },
                )
            ),
            "the bug never fired": dict(edit=lambda r: r.update(rkv_break_fired={})),
            "the summary script said not caught": dict(rc=1),
        }
        for what, kw in missed.items():
            s = self.case(root, ctl, **kw)
            self.assertEqual(
                (s["control"]["state"], s["verdict"]), ("missed", "failed"), what
            )
            self.assertTrue(any("control job 999 missed" in x for x in s["stop"]), what)
        (root / "linear-split/chunks/999.json").unlink()
        s = self.s(root)
        self.assertEqual(
            (s["control"]["state"], s["control"]["next_job"], s["verdict"]),
            ("missing", 999, "incomplete"),
        )
        # A control on the normal build is not the control: void, and the next seed is asked for.
        put_chunk(
            root,
            b,
            "linear-split",
            ctl,
            edit=lambda r: r["params"].update(negative_controls_build=False),
        )
        s = self.s(root)
        self.assertEqual(
            (
                s["classes"]["999"],
                s["control"]["state"],
                s["control"]["next_job"],
                s["verdict"],
            ),
            ("void", "missing", 998, "incomplete"),
        )
        put_chunk(root, b, "linear-split", 998)
        self.assertEqual(
            (self.s(root)["control"]["state"], self.s(root)["verdict"]),
            ("caught", "passed"),
        )
        # A second control after one gave a verdict is an error, not a second chance.
        put_chunk(root, b, "linear-split", ctl, code=0)
        s = self.s(root)
        self.assertEqual((s["control"]["state"], s["verdict"]), ("missed", "failed"))
        self.assertTrue(any("ran after control job 999" in e for e in s["errors"]))

    def test_a_band_miss_is_reported_and_is_not_a_failure(self):
        root = self.copy("full")

        def many_faults(r):
            r["nemesis_schedule"] = schedule({**SHAPE["linear-split"], "kill": 120})

        put_chunk(root, B, "linear-split", 4, edit=many_faults)
        s = self.s(root, bands=B)
        self.assertEqual((s["verdict"], s["predictions_held"]), ("passed", False))
        self.assertEqual(s["bands"]["per_chunk.faults"]["held"], False)
        self.assertEqual(
            (
                s["bands"]["per_chunk.faults"]["outside"],
                s["bands"]["per_chunk.faults"]["max"],
            ),
            (1, 250),
        )
        self.assertEqual(s["bands_missed"], ["per_chunk.faults"])
        self.assertEqual(s["stop"], [])
        # Throughput, wall time and memory bands read the chunk files too.
        put_chunk(
            root,
            B,
            "linear-split",
            4,
            edit=lambda r: r.update(history_len=20000000),
            chunk_edit=lambda c: c.update(wall_s=700, peak_rss_mb={"n1": 900}),
        )
        self.assertEqual(
            self.s(root, bands=B)["bands_missed"],
            [
                "per_chunk.history_events",
                "per_chunk.node_peak_rss_mb",
                "per_chunk.wall_s",
            ],
        )
        # A total outside its band with every chunk inside its own.
        for j in range(36):
            put_chunk(
                root,
                B,
                "linear-split",
                j,
                edit=lambda r: r.update(
                    nemesis_schedule=schedule({**SHAPE["linear-split"], "split": 30})
                ),
            )
        s = self.s(root, bands=B)
        self.assertEqual(s["bands_missed"], ["total.split"])
        self.assertEqual(
            (s["bands"]["total.split"]["max"], s["verdict"], s["predictions_held"]),
            (1080, "passed", False),
        )
        # Failed split turns over 2% of the turns miss their band.
        put_chunk(
            root,
            B,
            "linear-split",
            0,
            edit=lambda r: r.update(
                nemesis_schedule=schedule(SHAPE["linear-split"])
                + [{"action": "split at reg2 failed: timeout", "at_ms": 55000}] * 60
            ),
        )
        self.assertIn(
            "total.failed_turn_fraction", self.s(root, bands=B)["bands_missed"]
        )

    def test_a_void_chunk_does_not_count_and_needs_its_replacement_seed(self):
        root, b = self.copy("mini"), self.b
        nv = {
            "reason": "rc None, no verdict in the artifact; the load had started",
            "load_started": True,
            "timed_out": False,
            "printed_exit_code": None,
        }
        put_chunk(root, b, "linear-split", 3, no_verdict=nv)
        s = self.s(root)
        self.assertEqual(
            (
                s["classes"]["3"],
                s["voids"]["count"],
                s["verdict"],
                s["missing_jobs"],
                s["replacements_needed"],
            ),
            ("void", 1, "incomplete", [900], 1),
        )
        self.assertEqual((s["totals"]["chunks_counted"], s["stop"]), (3, []))
        put_chunk(root, b, "linear-split", 900)
        s = self.s(root)
        self.assertEqual(
            (
                s["verdict"],
                s["totals"]["chunks_counted"],
                s["totals"]["load_hours"],
                s["missing_jobs"],
            ),
            ("passed", 4, round(4 * 600 / 3600, 3), []),
        )
        self.assertEqual(score.seed_for(B, "linear-split", 900), 6200900000)
        # A void replacement needs the next one; one void more than tolerated stops the campaign.
        put_chunk(root, b, "linear-split", 900, no_verdict=nv)
        self.assertEqual(
            (self.s(root)["missing_jobs"], self.s(root)["stop"]), ([901], [])
        )
        put_chunk(root, b, "linear-split", 901, no_verdict=nv)
        s = self.s(root)
        self.assertEqual(
            (s["voids"]["count"], s["voids"]["tolerated"], s["verdict"]),
            (3, 2, "failed"),
        )
        self.assertTrue(any("3 void chunks, 2 tolerated" in x for x in s["stop"]))

    def test_a_replacement_nobody_needed_is_an_error(self):
        root = self.copy("mini")
        put_chunk(root, self.b, "linear-split", 900)
        s = self.s(root)
        self.assertEqual(s["verdict"], "failed")
        self.assertTrue(
            any("replacement job 900 has a record" in e for e in s["errors"])
        )

    def test_a_plumbing_shaped_chunk_is_void_not_a_pass(self):
        plumb = cr.job_spec(B, "linear-split", 0, plumbing=True)
        self.assertEqual(
            (plumb["secs"], plumb["seed"] >= B["plumbing"]["seed_base"]), (30, True)
        )
        root = self.copy("mini")
        for what, kw in {
            "the plumbing run's duration and seed": dict(
                secs=plumb["secs"], seed=plumb["seed"]
            ),
            "the planned seed with a 30 s load": dict(secs=30),
            "a 600 s load on a seed outside the plan": dict(seed=plumb["seed"]),
            "chunk.json alone says 30 s": dict(
                chunk_edit=lambda c: c.update(duration_s=30)
            ),
            "the report alone says 30 s": dict(
                edit=lambda r: r["params"].update(duration_s=30)
            ),
            "chunk.json alone has another seed": dict(
                chunk_edit=lambda c: c.update(seed=plumb["seed"])
            ),
            "the report alone has another seed": dict(
                edit=lambda r: r["params"].update(seed=plumb["seed"])
            ),
            "another commit": dict(
                rec_edit=lambda r: r["offload"].update(commit="0" * 40)
            ),
            "another runner label": dict(
                rec_edit=lambda r: r["offload"].update(runner_label="ubuntu-24.04")
            ),
            "files of another run": dict(
                rec_edit=lambda r: r["runner"].update(github_run_id="1")
            ),
            "another nemesis": dict(
                edit=lambda r: r["params"].update(nemesis=["kill"])
            ),
            "a negative-controls build": dict(
                edit=lambda r: r["params"].update(negative_controls_build=True)
            ),
            "txn mode": dict(edit=lambda r: r.update(mode="txn")),
        }.items():
            s = self.case(root, 0, **kw)
            self.assertEqual(s["classes"]["0"], "void", what)
            self.assertEqual(
                (s["verdict"], s["totals"]["chunks_counted"], s["missing_jobs"]),
                ("incomplete", 3, [900]),
                what,
            )
        # A whole directory of plumbing-shaped results: nothing counts.
        root = self.tmp / "plumbing"
        for j in (0, 999):
            p = cr.job_spec(B, "linear-split", j, plumbing=True)
            put_chunk(root, B, "linear-split", j, secs=p["secs"], seed=p["seed"])
        s = self.s(root, bands=B)
        self.assertEqual(
            (s["classes"], s["totals"]["chunks_counted"]),
            ({"0": "void", "999": "void"}, 0),
        )
        self.assertNotEqual(s["verdict"], "passed")

    def test_a_missing_chunk_is_not_a_pass(self):
        root = self.copy("full")
        (root / "linear-split/chunks/17.json").unlink()
        s = self.s(root, bands=B)
        self.assertEqual(
            (s["verdict"], s["missing_jobs"], s["predictions_held"]),
            ("incomplete", [17], False),
        )
        self.assertEqual(s["bands"]["total.faults"]["held"], None)
        self.assertEqual(s["bands"]["per_chunk.faults"]["held"], None)
        empty = self.s(self.tmp / "nothing", bands=B)
        self.assertEqual(
            (empty["verdict"], len(empty["missing_jobs"]), empty["control"]["state"]),
            ("incomplete", 36, "missing"),
        )
        shutil.copy(FROZEN / "bands.json", root / "bands.json")
        with contextlib.redirect_stdout(io.StringIO()):
            self.assertEqual(
                score.main(["--dir", str(root), "--out", str(self.tmp / "s.json")]), 1
            )

    def test_a_duplicate_seed_is_an_error(self):
        s = self.case(self.copy("mini"), 3, seed=score.seed_for(B, "linear-split", 2))
        self.assertEqual(s["verdict"], "failed")
        self.assertTrue(
            any(
                "seed 6200002000 is in the records of jobs [2, 3]" in e
                for e in s["errors"]
            ),
            s["errors"],
        )
        self.assertEqual(s["must_be_zero"]["evidence_errors"], 1)

    def test_an_invalid_chunk_misses_its_prediction_and_three_stop(self):
        root, b = self.copy("mini"), self.b
        put_chunk(
            root,
            b,
            "linear-split",
            2,
            code=4,
            edit=lambda r: r.update(node_problems=["node 2 exited"]),
        )
        s = self.s(root)
        self.assertEqual(
            (s["classes"]["2"], s["verdict"], s["stop"], s["missing_jobs"]),
            ("invalid", "failed", [], [900]),
        )
        self.assertEqual(
            (
                s["must_be_zero"]["invalid_chunks"],
                s["must_be_zero"]["node_problems"],
                s["must_be_zero"]["nonzero_exits"],
            ),
            (1, 1, 1),
        )
        # A node missing from a resource sample outside its kill windows is invalid too.
        gone = resources(600).replace(f"rss {T0 + 300} n2 900000 800000\n", "")
        put_chunk(
            root,
            b,
            "linear-split",
            1,
            raw_edit=lambda raw: raw.update({"resources.log": gone.encode()}),
        )
        s = self.s(root)
        self.assertEqual(
            (s["classes"]["1"], s["invalid"]["reasons"]["1"]),
            (
                "invalid",
                ["a node missing from a sample outside its kill windows: n2 at 300 s"],
            ),
        )
        self.assertEqual(s["stop"], [])
        put_chunk(root, b, "linear-split", 0, code=4)
        self.assertTrue(
            any("3 invalid chunks (stop at 3)" in x for x in self.s(root)["stop"])
        )

    def test_any_other_failure_fails_and_stops_the_campaign(self):
        root = self.copy("mini")
        cases = {
            "jepsen ran past its limit": dict(code=124),
            "too few operations": dict(
                code=3,
                edit=lambda r: r.update(
                    sanity_failures=["only 5 operations completed (minimum 6000)"]
                ),
            ),
            "the command's rc is not the chunk's": dict(rc=97),
            "no report": dict(raw_edit=lambda raw: raw.pop(f"{T0 + 605}.json")),
            "no start time in the report": dict(
                edit=lambda r: r.pop("started_epoch_ms")
            ),
            "no resources.log": dict(raw_edit=lambda raw: raw.pop("resources.log")),
            "the command timed out with no verdict": dict(
                no_verdict={
                    "reason": "rc 124",
                    "load_started": True,
                    "timed_out": True,
                    "printed_exit_code": None,
                }
            ),
            "a non-zero verdict seen only in the job log": dict(
                no_verdict={
                    "reason": "no artifact",
                    "load_started": True,
                    "timed_out": False,
                    "printed_exit_code": 1,
                }
            ),
        }
        for what, kw in cases.items():
            s = self.case(root, 1, **kw)
            self.assertEqual(
                (s["classes"]["1"], s["verdict"], s["must_be_zero"]["failed_chunks"]),
                ("failed", "failed", 1),
                what,
            )
            self.assertTrue(s["stop"][0].startswith("job 1 failed"), what)

    def test_files_that_contradict_their_record_are_errors(self):
        root = self.copy("mini")
        d = root / "linear-split/chunks/campaign-linear-split-job1-chunk0"
        (d / "chunk.json").write_text(
            (d / "chunk.json").read_text().replace('"wall_s": 607', '"wall_s": 608')
        )
        s = self.s(root)
        self.assertEqual((s["classes"]["1"], s["verdict"]), ("error", "failed"))
        self.assertTrue(any("sha256 differs" in e for e in s["errors"]))
        root = self.copy("mini")
        c = root / "linear-split/chunks"
        (c / "campaign-linear-split-job1-chunk0/extra.json").write_text("{}")
        shutil.copy(c / "2.json", c / "4.json")
        (c / "notes.json").write_text("{}")
        errors = " | ".join(self.s(root)["errors"])
        for want in (
            "files the record does not name: ['extra.json']",
            "job 4 is not in the plan",
            "notes.json: not a job record name",
        ):
            self.assertIn(want, errors)

    def test_the_sweep_must_pass_twice_with_identical_counts(self):
        def sweep(*jobs) -> dict:
            root = Path(tempfile.mkdtemp(dir=self.tmp))
            for kw in jobs:
                put_sweep(root, B, **kw)
            return self.s(root, "raft-sweep", B)

        s = sweep(
            dict(job=0),
            dict(
                job=1,
                line={**SWEEP_LINE, "secs": 412.9, "loadavg_before": "0.1 0.1 0.1"},
            ),
        )
        self.assertEqual(
            (s["verdict"], s["predictions_held"], s["fields_that_differ"]),
            ("passed", True, []),
        )
        self.assertEqual(s["totals"]["secs"], [100.5, 412.9])
        s = sweep(dict(job=0))
        self.assertEqual((s["verdict"], s["missing_jobs"]), ("incomplete", [1]))
        s = sweep(
            dict(job=0),
            dict(job=1, line={**SWEEP_LINE, "elections": SWEEP_LINE["elections"] + 1}),
        )
        self.assertEqual(
            (
                s["verdict"],
                s["fields_that_differ"],
                s["must_be_zero"]["fields_that_differ_between_runs"],
            ),
            ("failed", ["elections"], 1),
        )
        s = sweep(dict(job=0, rc=101, lines=[]), dict(job=1))
        self.assertEqual((s["classes"]["0"], s["verdict"]), ("failed", "failed"))
        s = sweep(
            dict(job=0, line={**SWEEP_LINE, "violations": 1}),
            dict(job=1, line={**SWEEP_LINE, "violations": 1}),
        )
        self.assertEqual(
            (s["classes"]["0"], s["must_be_zero"]["violations"]), ("violation", 2)
        )
        s = sweep(dict(job=0, lines=[SWEEP_LINE, SWEEP_LINE]), dict(job=1))
        self.assertEqual(s["classes"]["0"], "failed")
        s = sweep(dict(job=0, line={**SWEEP_LINE, "steps": 200}), dict(job=1))
        self.assertEqual((s["classes"]["0"], s["verdict"]), ("void", "failed"))
        far = {**SWEEP_LINE, "partitions": 20000}
        s = sweep(dict(job=0, line=far), dict(job=1, line=far))
        self.assertEqual(
            (s["verdict"], s["predictions_held"], s["bands_missed"]),
            ("passed", False, ["record.partitions"]),
        )

    def test_the_plain_txn_controls_must_each_record_a_problem(self):
        b = small(2)
        root = self.tmp / "ev"
        put_campaign(root, b, "txn")

        def txn(**kw) -> dict:
            put_script_control(root, b, **kw)
            return self.s(root, "txn", b)

        s = txn()
        self.assertEqual((s["control"]["state"], s["verdict"]), ("caught", "passed"))
        self.assertEqual(txn(rc=1)["control"]["state"], "missed")

        def no_problem(bug, d):
            if bug == "ignore-locks":
                d["txn"].update(problems=[], si_violation=None)

        def old(bug, d):
            d["timestamp"] = T0 - 5000

        def normal_build(bug, d):
            d["params"]["negative_controls_build"] = False

        for edit in (no_problem, old, normal_build):
            s = txn(edit=edit)
            self.assertEqual(
                (s["control"]["state"], s["verdict"]),
                ("missed", "failed"),
                edit.__name__,
            )
            self.assertTrue(s["stop"], edit.__name__)

    def test_txn_skew_is_compared_with_the_first_plain_txn_chunks(self):
        b = small(3)
        b["campaigns"]["txn-skew"]["comparison"]["jobs"] = 2
        root = self.tmp / "ev"
        (root).mkdir()
        (root / "bands.json").write_text(json.dumps(b))
        for name in b["order"]:
            put_campaign(root, b, name)
        r = score.score_all(root)["campaigns"]["txn-skew"]
        self.assertEqual(
            (
                r["comparison"]["clean"],
                r["comparison"]["counted"],
                r["comparison"]["band"]["held"],
            ),
            (True, 2, True),
        )
        # Skew at 0.48 against a plain median of 0.60: outside the 0.03 band.
        for j in (0, 1):
            put_chunk(
                root, b, "txn", j, edit=lambda r: r["stats"].update(txn_conflicts=54000)
            )
        r = score.score_all(root)["campaigns"]["txn-skew"]
        self.assertEqual(
            (r["comparison"]["band"]["held"], r["predictions_held"]), (False, False)
        )
        self.assertIn(
            "comparison.conflicts_per_commit_median_abs_diff", r["bands_missed"]
        )
        # A comparison chunk that is not there: not clean, and the prediction is not held.
        (root / "txn/chunks/1.json").unlink()
        r = score.score_all(root)["campaigns"]["txn-skew"]
        self.assertEqual(
            (r["comparison"]["clean"], r["verdict"], r["predictions_held"]),
            (False, "passed", False),
        )


class Pinned(ScorerBase):
    """Rules of the frozen text that a scorer read's hand mutants changed
    with no test failing (verifier read of fb0837a, 2026-12-31)."""

    def txn_root(self, chunks=3):
        b = small(chunks)
        root = self.tmp / "ev"
        root.mkdir()
        (root / "bands.json").write_text(json.dumps(b))
        for name in b["order"]:
            put_campaign(root, b, name)
        return b, root

    def test_the_largest_node_peak_rss_counts(self):  # s51
        m = score.measures({}, {"peak_rss_mb": {"n1": 5, "n2": 9, "n3": 7}}, {})
        self.assertEqual(m["node_peak_rss_mb"], 9)

    def test_conflicts_per_commit_is_a_median(self):  # s53
        b, root = self.txn_root()
        committed = SHAPE["txn"]["committed"]
        for j, rate in zip((0, 1, 2), (0.1, 0.2, 0.9)):
            put_chunk(
                root,
                b,
                "txn",
                j,
                edit=lambda r, x=rate: r["stats"].update(
                    txn_conflicts=round(x * committed)
                ),
            )
        s = score.score_campaign(root, b, "txn")
        self.assertEqual(s["totals"]["conflicts_per_commit_median"], 0.2)
        self.assertEqual(s["bands"]["campaign.conflicts_per_commit_median"]["min"], 0.2)

    def test_failed_turns_are_a_fraction_of_splits_and_merges(self):  # s52
        root = self.copy("mini")
        sched = (
            [{"at_ms": 1000 + i, "action": f"split shard 1 at k{i}"} for i in range(40)]
            + [
                {"at_ms": 2000 + i, "action": f"merge shard 2 into 1 #{i}"}
                for i in range(60)
            ]
            + [{"at_ms": 3000 + i, "action": f"split at k{i} failed"} for i in range(2)]
        )
        for j in score.main_jobs(self.b["campaigns"]["linear-split"]):
            put_chunk(
                root,
                self.b,
                "linear-split",
                j,
                edit=lambda r: r.update(nemesis_schedule=sched),
            )
        band = self.s(root)["bands"]["total.failed_turn_fraction"]
        self.assertAlmostEqual(band["min"], 2 / 102)
        self.assertTrue(band["held"])

    def test_the_comparison_is_an_absolute_difference(self):  # s43
        b, root = self.txn_root()
        b["campaigns"]["txn-skew"]["comparison"]["jobs"] = 2
        (root / "bands.json").write_text(json.dumps(b))
        mine = score.score_all(root)["campaigns"]["txn-skew"]["totals"][
            "conflicts_per_commit_median"
        ]
        committed = SHAPE["txn"]["committed"]
        for j in (0, 1):  # the plain chunks 0.01 above the skewed median
            put_chunk(
                root,
                b,
                "txn",
                j,
                edit=lambda r: r["stats"].update(
                    txn_conflicts=round((mine + 0.01) * committed)
                ),
            )
        r = score.score_all(root)["campaigns"]["txn-skew"]["comparison"]
        self.assertGreater(r["comparison_median"], r["median"])
        self.assertTrue(r["band"]["held"])

    def test_a_control_that_broke_another_bug_is_not_caught(self):  # s06
        root = self.copy("mini")
        j = score.control_jobs(self.b, self.b["campaigns"]["linear-split"])[0]
        s = self.case(
            root, j, edit=lambda r: r["params"].update(rkv_break="some-other-bug")
        )
        self.assertEqual(s["classes"][str(j)], "void")
        self.assertNotEqual(s["control"]["state"], "caught")

    def test_a_record_naming_another_job_is_an_error(self):  # s01
        s = self.case(self.copy("mini"), 1, rec_edit=lambda r: r.update(job=2))
        self.assertEqual(s["classes"]["1"], "error")

    def test_the_records_chunk_copy_must_be_the_file(self):  # s61
        s = self.case(
            self.copy("mini"), 1, rec_edit=lambda r: r["chunk"].update(wall_s=1)
        )
        self.assertEqual(s["classes"]["1"], "error")

    def test_a_register_report_without_its_checks_fails(self):  # s24
        root = self.copy("mini")
        for edit in (
            lambda r: r.pop("oracle"),
            lambda r: r.update(checkers_agree=None),
        ):
            self.assertEqual(self.case(root, 1, edit=edit)["classes"]["1"], "failed")

    def test_a_txn_report_without_its_txn_section_fails(self):  # s25
        b, root = self.txn_root()
        put_chunk(root, b, "txn", 1, edit=lambda r: r.pop("txn"))
        self.assertEqual(score.score_campaign(root, b, "txn")["classes"]["1"], "failed")

    def test_node_problems_with_exit_0_are_invalid(self):  # s19
        s = self.case(
            self.copy("mini"), 1, edit=lambda r: r.update(node_problems=["n2 exited 1"])
        )
        self.assertEqual(s["classes"]["1"], "invalid")

    def test_node_check_slack_and_window_end(self):  # s31, s32
        slack = score.NODE_SLACK_S
        report = {
            "params": {"nodes": 3, "nemesis": []},
            "started_epoch_ms": 1_000_500,
            "nemesis_schedule": [
                {"at_ms": 100_000, "action": "kill -9 node 2"},
                {"at_ms": 200_000, "action": "restart node 2"},
            ],
        }
        start = 1000.0  # started_epoch_ms / 1000 - 0.5

        def at(rel, nodes=("n1", "n3")):
            return f"== {int(start + rel)}\n" + "".join(
                f"rss 0 {n} 1 1\n" for n in nodes
            )

        nc = lambda text, dur=600.0: score.node_check(report, dur, text)
        self.assertEqual(nc(at(200 + slack)), [])
        self.assertEqual(len(nc(at(200 + slack + 2))), 1)
        self.assertEqual(nc(at(100 - slack)), [])
        self.assertEqual(len(nc(at(100 - slack - 2))), 1)
        # Samples after the load's end plus the slack are not read.
        self.assertEqual(nc(at(600 + slack + 2)), [])
        self.assertEqual(len(nc(at(600 + slack - 1))), 1)

    def test_a_band_with_a_missing_value_is_missed(self):  # s34
        b = {"low": 0, "high": 10}
        self.assertFalse(score.score_band(b, [1, None])["held"])
        self.assertTrue(score.score_band(b, [1, 2])["held"])
        self.assertIsNone(score.score_band(b, [None])["held"])

    def test_a_script_control_whose_jepsen_exited_0_is_missed(self):  # s48
        b, root = self.txn_root()
        bug = b["campaigns"]["txn"]["control"]["bugs"][0]
        put_script_control(
            root,
            b,
            edit=lambda x, d: (
                d["negative_control"].update(exit_code=0) if x == bug else None
            ),
        )
        s = score.score_campaign(root, b, "txn")
        self.assertEqual(s["classes"]["999"], "missed")


class Pins(unittest.TestCase):
    def test_bands_json_is_what_the_old_campaigns_files_give(self):
        self.assertEqual(cr.derive_bands(), B)

    def test_prediction_md_restates_bands_json(self):
        doc = (FROZEN / "prediction.md").read_text()
        tables = cr.doc_tables(B)
        self.assertEqual(
            sorted(tables),
            [
                "bands-linear-skew",
                "bands-linear-split",
                "bands-raft-sweep",
                "bands-txn",
                "bands-txn-skew",
                "campaigns",
                "constants",
                "rules",
            ],
        )
        for name, text in tables.items():
            self.assertIn(
                text,
                doc,
                f"prediction.md does not contain the {name} table bands.json gives",
            )
        head, sep, _ = doc.partition("\n## Outcome\n")
        self.assertTrue(sep, "prediction.md has no `## Outcome` line")
        for name, text in tables.items():
            self.assertIn(text, head, f"the {name} table is below the outcome line")
        # Every band of bands.json is a row of those tables.
        rows = cr.flat_bands(B)
        in_doc = sum(
            len(t.strip().splitlines()) - 2
            for n, t in tables.items()
            if n.startswith("bands-")
        )  # less the two header lines
        self.assertEqual((len(rows), in_doc), (55, 55))
        # The constants the tables do not carry, as the prose states them.
        c = B["campaigns"]
        for phrase in (
            f"{c['raft-sweep']['seeds_3_nodes']:,} three-node and\n{c['raft-sweep']['seeds_5_nodes']:,} five-node seeds of {c['raft-sweep']['steps']:,} steps",
            f"the first {c['txn-skew']['comparison']['jobs']} chunks of the\n`txn` campaign (jobs 0 to {c['txn-skew']['comparison']['jobs'] - 1})",
            f"`scripts/negative-controls.sh {c['txn']['control']['secs']}` exited 0",
            f"seven jobs of\n{B['plumbing']['secs']} s",
            f"seeds from {B['plumbing']['seed_base']}, written outside the repository",
            f"`timeout {cr.SWEEP_TIMEOUT_S} cargo test --release --test raft_sim -- --ignored --exact thousands_of_seeds --nocapture`",
            f"at\n  most {B['max_attempts']} attempts",
            f"That is {len([x for x in cr.plan(B, False, None) if not x['note']])} jobs when nothing is void",
        ):
            self.assertIn(phrase, head)
        self.assertEqual(len(cr.plan(B, True, None)), 7)
        # The file only grows at its end: the text as first pushed (fb0837a)
        # is a byte prefix, and what follows it is dated addenda.
        data = (FROZEN / "prediction.md").read_bytes()
        self.assertEqual(
            hashlib.sha256(data[:28399]).hexdigest(),
            "395ce42e817d888c1027027794398169738787a71a5d3f0030a293c060ef7d13",
        )
        self.assertTrue(
            data[:28399].endswith(b"\n## Outcome\n\nNot run when this was written.\n")
        )
        self.assertTrue(data[28399:].startswith(b"\n## Addendum, 2026-12-31 "))

    def test_the_pin_sees_a_changed_number(self):
        doc = (FROZEN / "prediction.md").read_text()
        for path in (
            ("campaigns", "txn", "bands", "per_chunk", "faults", "low"),
            ("campaigns", "txn", "chunks"),
            ("campaigns", "linear-skew", "seed_base"),
            (
                "campaigns",
                "txn-skew",
                "comparison",
                "conflicts_per_commit_median_abs_diff",
                "high",
            ),
            ("campaigns", "raft-sweep", "bands", "record", "crashes", "high"),
            ("campaigns", "txn", "void_tolerated"),
            ("invalid_stop_at",),
        ):
            b = copy.deepcopy(B)
            d = b
            for k in path[:-1]:
                d = d[k]
            d[path[-1]] += 1
            self.assertFalse(all(t in doc for t in cr.doc_tables(b).values()), path)

    def test_the_scorer_reads_its_constants_from_bands_json(self):
        self.assertEqual(score.load_bands(FROZEN), B)
        src = (FROZEN / "score.py").read_text()
        for n in (6100000000, 6200000000, 54715, 58427, 215494, "306ff06"):
            self.assertNotIn(str(n), src)

    def test_the_old_per_chunk_counts_add_up_to_the_committed_totals(self):
        src = json.loads((FROZEN / "sources/old-per-chunk-nemesis.json").read_text())[
            "campaigns"
        ]
        self.assertEqual(
            sorted(src), ["linear-skew-10h", "split", "txn-10h", "txn-skew-10h"]
        )
        for camp, v in src.items():
            d = Path(ROOT) / "results/evidence/campaigns" / camp
            summary, nem = (
                json.loads((d / "summary.json").read_text()),
                json.loads((d / "nemesis.json").read_text()),
            )
            rows = v["rows"]
            self.assertEqual(
                (v["run_id"], len(rows)), (summary["run_id"], summary["chunks"]), camp
            )
            self.assertEqual(nem["run_id"], summary["run_id"])
            for k in ("faults", "recoveries", "other", "events"):
                self.assertEqual(sum(r[k] for r in rows), nem[k], (camp, k))
            for k, n in summary["faults_by_type"].items():
                self.assertEqual(sum(r.get(k, 0) for r in rows), n, (camp, k))
            self.assertEqual(len({(r["job"], r["chunk"]) for r in rows}), len(rows))

    def test_the_seed_rule(self):
        seeds = {}
        for name in JEPSEN:
            c = B["campaigns"][name]
            jobs = (
                score.main_jobs(c)
                + score.replacement_jobs(B, c)
                + (score.control_jobs(B, c) if c["control"]["kind"] == "chunk" else [])
            )
            for j in jobs:
                s = score.seed_for(B, name, j)
                self.assertEqual(s, c["seed_base"] + 1000 * j)
                self.assertNotIn(s, seeds, (name, j, seeds.get(s)))
                seeds[s] = (name, j)
            self.assertEqual(
                len(score.replacement_jobs(B, c)),
                c["void_tolerated"] + B["invalid_stop_at"] - 1,
            )
            self.assertEqual(score.replacement_jobs(B, c)[0], 900)
            self.assertLess(c["chunks"], 900)
        self.assertEqual(
            [
                B["campaigns"][n]["chunks"]
                for n in ("txn", "linear-split", "linear-skew", "txn-skew")
            ],
            [300, 36, 60, 60],
        )
        self.assertEqual(
            [
                B["campaigns"][n]["seed_base"]
                for n in ("txn", "linear-split", "linear-skew", "txn-skew")
            ],
            [6100000000, 6200000000, 6300000000, 6400000000],
        )
        self.assertEqual(
            (
                score.seed_for(B, "txn", 0),
                score.seed_for(B, "txn", 299),
                score.seed_for(B, "txn-skew", 999),
            ),
            (6100000000, 6100299000, 6400999000),
        )
        # No seed of the plan was used by an old campaign, and no plumbing seed is in the plan.
        old = set()
        for p in (Path(ROOT) / "results/evidence/campaigns").glob("**/*.json*"):
            if "2026-12-30-main" in p.parts or p.name not in (
                "chunks.jsonl",
                "negative-control-chunk.json",
            ):
                continue
            old |= {
                json.loads(x)["seed"] for x in p.read_text().splitlines() if x.strip()
            }
        self.assertGreater(len(old), 500)
        self.assertFalse(old & set(seeds))
        self.assertLess(max(old), min(seeds))
        plumbing = [s["seed"] for s in cr.plan(B, True, None)]
        self.assertEqual(len(plumbing), len(set(plumbing)))
        self.assertFalse(set(plumbing) & set(seeds))
        self.assertTrue(all(s["secs"] == 30 for s in cr.plan(B, True, None)))

    def test_the_plan_is_462_jobs_with_controls_first(self):
        jobs = [s for s in cr.plan(B, False, None) if not s["note"]]
        self.assertEqual(len(jobs), 462)
        by = {}
        for s in jobs:
            by.setdefault(s["campaign"], []).append(s)
        self.assertEqual(
            list(by), ["raft-sweep", "linear-split", "linear-skew", "txn-skew", "txn"]
        )
        self.assertEqual(
            {n: len(v) for n, v in by.items()},
            {
                "raft-sweep": 2,
                "linear-split": 37,
                "linear-skew": 61,
                "txn-skew": 61,
                "txn": 301,
            },
        )
        for name in JEPSEN:
            self.assertEqual(
                (
                    by[name][0]["job"],
                    by[name][0]["kind"] in ("control", "script-control"),
                ),
                (999, True),
            )
            self.assertTrue(
                all(
                    s["secs"] == 600 and s["minutes"] == 40
                    for s in by[name]
                    if s["kind"] in ("chunk", "control")
                )
            )
        self.assertEqual(
            sum(s["secs"] for s in jobs if s["kind"] == "chunk"), 76 * 3600
        )

    def test_the_rules_restated_in_the_scorer_are_the_repos(self):
        self.assertEqual(score.FAULT_STARTS, campaign_summary.FAULT_STARTS)
        actions = [a for pair in PAIRS.values() for a in pair] + [
            "clock of node 2 at +1.500 s",
            "clock of node 2 at +0.000 s",
            "clock of node 1 not stepped: paused",
            "split shard 0 at reg2 into shard 1",
            "merge shard 1 into shard 0",
            "split at reg2 failed: timeout",
            "merge into shard 0 failed: frozen",
            "isolate leader 2 with a learner",
            "add node 4 as a learner",
            "heal partition (retried)",
            "restart node 3",
            "something else",
        ]
        for a in actions:
            self.assertEqual(score.fault_type(a), campaign_summary.fault_type(a), a)
            self.assertEqual(score.nemesis_kind(a), nemesis_counts.kind(a), a)
        base = make_report(B, "linear-split", 1, 600, False)
        variants = [
            base,
            {},
            {"linearizable": None},
            {"linearizable": False},
            {"violation": "x"},
            {"checkers_agree": False},
            {"sanity_failures": ["x"]},
            {"final_state_mismatch": [1]},
            {"txn": {"problems": ["x"]}},
            {"txn": {"si_violation": "x"}},
            {"txn": {"problems": [], "si_violation": None}},
        ]
        for v in variants:
            self.assertEqual(
                score.is_bad(v),
                campaign_summary.is_bad(v),
                v if v is not base else "base",
            )

    def test_the_scorers_node_check_is_the_repos(self):
        with tempfile.TemporaryDirectory() as tmp:
            for i, (drop, sched) in enumerate(
                [
                    (None, []),
                    (f"rss {T0 + 300} n2 900000 800000\n", []),
                    (
                        f"rss {T0 + 300} n2 900000 800000\n",
                        [
                            {"action": "kill -9 node 2", "at_ms": 290000},
                            {"action": "restart node 2", "at_ms": 310000},
                        ],
                    ),
                    (
                        f"rss {T0 + 300} n2 900000 800000\n",
                        [
                            {"action": "kill -9 node 2", "at_ms": 100000},
                            {"action": "restart node 2", "at_ms": 200000},
                        ],
                    ),
                    (
                        f"rss {T0 + 540} n3 900000 800000\n",
                        [{"action": "kill -9 node 3", "at_ms": 500000}],
                    ),
                    (f"rss {T0 + 600} n1 900000 800000\n", []),
                    (
                        f"rss {T0 + 60} n1 900000 800000\n",
                        [
                            {"action": "kill -9 node 1", "at_ms": 61200},
                            {"action": "restart node 1", "at_ms": 70000},
                        ],
                    ),
                ]
            ):
                d = Path(tmp, f"campaign-x-job0-chunk{i}")
                d.mkdir()
                report = make_report(B, "linear-split", 1, 600, False)
                report["nemesis_schedule"] = sched
                log = (
                    resources(600) if drop is None else resources(600).replace(drop, "")
                )
                (d / "resources.log").write_text(log)
                (d / "chunk.json").write_text(
                    json.dumps({"duration_s": 600, "wall_s": 607})
                )
                (d / f"{T0 + 605}.json").write_text(json.dumps(report))
                theirs = campaign_node_check.check_chunk(str(d))
                mine = score.node_check(report, 600.0, log)
                self.assertEqual(
                    mine, theirs["unexplained_missing"] if theirs else [], i
                )
            self.assertEqual(i, 6)


class Payload(Tmp):
    def test_each_job_script_is_its_template_with_the_fields_filled(self):
        chunk = cr.render(B, cr.job_spec(B, "txn", 17)).decode()
        want = (FROZEN / "job-chunk.sh").read_text()
        for k, v in {
            "__MODE__": "txn",
            "__JOB__": "17",
            "__SECS__": "600",
            "__SEED__": "6100017000",
            "__DIR__": "campaign-txn-job17-chunk0",
            "__FEATURES__": "",
            "__EXPORT_BREAK__": ":",
            "__AFTER__": ":",
        }.items():
            want = want.replace(k, v)
        self.assertEqual(chunk, want)
        self.assertIn("bash scripts/campaign_chunk.sh\n", chunk)
        self.assertIn(
            'cargo build --release $FEATURES --bin rkv --bin jepsen > "$OUT/build.log"',
            chunk,
        )
        ctl = cr.render(B, cr.job_spec(B, "txn-skew", 999)).decode()
        for line in (
            'FEATURES="--features negative-controls"; D=negative-control-job999',
            "export RKV_BREAK=tso-trusts-clock\n",
            "SEED_BASE=6400999000 ",
            'scripts/campaign_summary.py --negative-control "$c"',
        ):
            self.assertIn(line, ctl)
        self.assertLess(ctl.index("cargo build"), ctl.index("export RKV_BREAK"))
        self.assertIn(
            'bash scripts/negative-controls.sh "$SECS"',
            cr.render(B, cr.job_spec(B, "txn", 999)).decode(),
        )
        sweep = cr.render(B, cr.job_spec(B, "raft-sweep", 1)).decode()
        self.assertIn(
            'LSM_EVIDENCE_DIR="$OUT/$D" timeout 1800 cargo test --release --test raft_sim -- --ignored --exact thousands_of_seeds --nocapture',
            sweep,
        )
        plumb = cr.render(B, cr.job_spec(B, "txn", 0, plumbing=True)).decode()
        self.assertIn("SECS=30;", plumb)
        self.assertIn("SEED_BASE=7003000000 ", plumb)
        for i, text in enumerate(
            (
                chunk,
                ctl,
                sweep,
                plumb,
                cr.render(B, cr.job_spec(B, "txn", 999)).decode(),
            )
        ):
            f = self.tmp / f"{i}.sh"
            f.write_text(text)
            self.assertEqual(subprocess.run(["bash", "-n", str(f)]).returncode, 0, i)
            self.assertNotIn("__", text.replace("__pycache__", ""), i)

    def test_the_command_carries_the_script_byte_for_byte(self):
        spec = cr.job_spec(B, "linear-split", 3)
        script = cr.render(B, spec)
        cmd = cr.command(script)
        words = cmd.split()
        self.assertEqual((words[0], words[2:6]), ("echo", ["|", "base64", "-d", "|"]))
        self.assertEqual(gzip.decompress(base64.b64decode(words[1])), script)
        self.assertIn(
            f'echo "{digest(script)}  $OUT/job.sh" | sha256sum -c - && bash "$OUT/job.sh"',
            cmd,
        )
        argv = cr.offload_argv(B, spec, "offload", cmd)
        self.assertEqual(
            argv[:7],
            [
                "offload",
                "-L",
                "-t",
                "40",
                "-n",
                "Savi-Swar/storage-engine",
                "306ff0617a03b187de0c60291451f6931022d04a",
            ],
        )
        self.assertLess(len(cmd), 20000)

    def test_the_offload_log_is_read_for_the_commands_own_rc(self):
        log = (
            "repo Savi-Swar/storage-engine commit "
            + "a" * 40
            + '\nrunner x86_64 nproc 4 mem 15G\ncmd: x\n---\n=====HOST mode=txn\n--- rc=7 seconds=1\n=====BUILD seconds=50 Finished\n=====LOAD utc=x\n=====BEGIN chunk.json d\n{"chunk": 0, "exit_code": 1}\n=====END chunk.json\n=====BEGIN report d/17.json sha256='
            + "b" * 64
            + "\n{}\n=====END report\n=====DONE rc=1\n--- reaped 0 process(es) left in the command's group\n--- rc=1 seconds=678\n"
        )
        p = cr.parse_offload_log(log)
        self.assertEqual((p["rc"], p["seconds"], p["commit"]), (1, 678, "a" * 40))
        self.assertEqual(
            p["markers"], {"HOST": True, "BUILD": True, "LOAD": True, "DONE": True}
        )
        self.assertEqual(
            (p["printed_chunk"], p["printed_sha256"]),
            ('{"chunk": 0, "exit_code": 1}', {"17.json": "b" * 64}),
        )
        self.assertEqual(cr.parse_offload_log("no trailer\n")["rc"], None)
        prefixed = 'run\tUNKNOWN STEP\t2026-12-30T00:00:00.0000000Z =====BEGIN chunk.json d\nrun\tUNKNOWN STEP\t2026-12-30T00:00:00.0000000Z {"chunk": 0, "seed": 5, "exit_code": 3}\n'
        self.assertEqual(cr.printed_exit_code(prefixed), 3)
        self.assertEqual(cr.printed_exit_code("=====LOAD utc=x\n"), None)


# ---- the driver against a fake offload and gh --------------------------------

FAKE_OFFLOAD = r"""#!/bin/sh
# A stand-in for ~/Projects/bin/offload: `-n` dispatches (a run id per call,
# the job from $CAMPAIGN_JOB_KEY), `wait ID` blocks while $FAKE_DIR/hold
# exists and exits with the rc the scenario gave that attempt.
D=$FAKE_DIR
if [ "$1" = wait ]; then
  id=$2
  echo $$ > "$D/wait-$id.pid"
  while [ -e "$D/hold" ]; do sleep 0.05; done
  [ -n "${FAKE_WAIT:-}" ] && sleep "$FAKE_WAIT"
  echo "waitdone $id" >> "$D/events"
  read -r key < "$D/run-$id.key"; read -r att < "$D/run-$id.attempt"
  rc=0; [ -r "$D/arts/$key/$att/wait-rc" ] && read -r rc < "$D/arts/$key/$att/wait-rc"
  exit "$rc"
fi
key=$CAMPAIGN_JOB_KEY
if [ -s "$D/cap" ]; then
  read -r n < "$D/cap"; : > "$D/cap"; [ "$n" -gt 1 ] && echo $((n - 1)) > "$D/cap"
  echo "refused $key" >> "$D/events"
  echo "offload: still at the cap (or no count) after 0 min; not dispatched" >&2
  exit 75
fi
id=70000000000; [ -r "$D/next" ] && read -r id < "$D/next"
id=$((id + 1)); echo "$id" > "$D/next"
att=0; [ -r "$D/arts/$key/n" ] && read -r att < "$D/arts/$key/n"
att=$((att + 1)); echo "$att" > "$D/arts/$key/n"
echo "$key" > "$D/run-$id.key"; echo "$att" > "$D/run-$id.attempt"
echo "dispatch $id $key" >> "$D/events"
echo "$1 $2 $3 $4 $5 $6" > "$D/run-$id.argv"
for a in "$@"; do last=$a; done
echo "$last" > "$D/run-$id.cmd"
echo "https://github.com/Savi-Swar/offload/actions/runs/$id"
echo "offload: dispatched" >&2
"""

FAKE_GH = r"""#!/bin/sh
# A stand-in for gh: `run download ID -R REPO -D DIR` copies the artifact
# the scenario prepared for that run's job and attempt; `run view` answers
# completed, or with --log prints the scenario's job log.
D=$FAKE_DIR
echo "gh $*" >> "$D/events"
id=$3
read -r key < "$D/run-$id.key"; read -r att < "$D/run-$id.attempt"
src="$D/arts/$key/$att"
case "$2" in
  download)
    [ -e "$D/no-download" ] && { echo "HTTP 502: Bad Gateway" >&2; exit 1; }
    [ -e "$src/no-artifact" ] && { echo "no valid artifacts found to download" >&2; exit 1; }
    cp -R "$src/art" "$7/offload-$id-tag"
    f="$7/offload-$id-tag/job.json"
    if [ -f "$f" ]; then read -r line < "$f"; echo "${line%%@RUN@*}$id${line#*@RUN@}" > "$f"; fi ;;
  view)
    if [ "$6" = --log ]; then cat "$src/run.log"; else echo '{"status": "completed", "conclusion": "success"}'; fi ;;
esac
exit 0
"""


class Fake:
    """A scenario: the artifact each job's each attempt leaves."""

    def __init__(self, tmp: Path, bands: dict):
        self.tmp, self.bands = tmp, bands
        self.dir = tmp / "fake"
        self.ev = tmp / "evidence"
        self.st = tmp / "state"
        (self.dir / "arts").mkdir(parents=True)
        self.ev.mkdir()
        (self.ev / "bands.json").write_text(json.dumps(bands))
        for name, text in (("offload", FAKE_OFFLOAD), ("gh", FAKE_GH)):
            p = self.dir / name
            p.write_text(text)
            p.chmod(0o755)
        self.default = {}

    def art(
        self,
        name: str,
        job: int,
        attempt: int = 1,
        *,
        plumbing=False,
        code=None,
        rc="same",
        verdict=True,
        started=True,
        artifact=True,
        edit=None,
        wait_rc=None,
        run_log=None,
        line=None,
    ):
        """Prepare what one attempt of one job leaves on the runner."""
        spec = cr.job_spec(self.bands, name, job, plumbing)
        d = (
            self.dir
            / "arts"
            / (("p:" if plumbing else "") + f"{name}/{job}")
            / str(attempt)
        )
        shutil.rmtree(d, ignore_errors=True)
        art = d / "art"
        art.mkdir(parents=True)
        if wait_rc is not None:
            (d / "wait-rc").write_text(str(wait_rc))
        if run_log is not None:
            (d / "run.log").write_text(run_log)
        if not artifact:
            (d / "no-artifact").write_text("")
            return
        kind = spec["kind"]
        control = kind == "control"
        log = [
            f"repo {self.bands['repo']} commit {self.bands['commit']}",
            "runner x86_64 nproc 4 mem 15G",
            "cmd: echo ...",
            "---",
            "=====HOST mode=x job=1 run=1",
        ]
        runner = {
            "github_run_id": "@RUN@",
            "commit": self.bands["commit"],
            "utc_start": "2026-12-30T00:00:00Z",
            "epoch_start": T0 - 100,
            "kernel": "6.8",
            "nproc": 4,
            "cpu": "a 4-vCPU test cpu",
            "loadavg_start": "0.5 0.2 0.1",
            "memavail_mb_start": 15000,
            "rustc": "rustc 1.90.0",
            "image": "ubuntu26/1",
            "build_seconds": 60,
        }
        if started:
            log += [
                "=====BUILD seconds=60 Finished",
                "=====LOAD utc=2026-12-30T00:01:02Z",
            ]
            (art / "job.json").write_text(json.dumps(runner) + "\n")
        out_rc = 90 if not started else 97
        if verdict and started:
            src = art / spec["dir"]
            src.mkdir()
            if kind in ("chunk", "control"):
                code_ = (1 if control else 0) if code is None else code
                report = make_report(
                    self.bands, name, spec["seed"], spec["secs"], control
                )
                if edit:
                    edit(report)
                chunk = {
                    "chunk": 0,
                    "seed": spec["seed"],
                    "duration_s": spec["secs"],
                    "exit_code": code_,
                    "wall_s": spec["secs"] + 7,
                    "peak_rss_mb": {"n1": 150, "n2": 149, "n3": 148},
                }
                cj = json.dumps(chunk) + "\n"
                rj = json.dumps(report)
                (src / "chunk.json").write_text(cj)
                (src / f"{T0 + spec['secs'] + 5}.json").write_text(rj)
                (src / "resources.log").write_text(resources(spec["secs"]))
                (src / "log.txt.gz").write_bytes(gzip.compress(b"jepsen log"))
                log += [
                    f"=====BEGIN chunk.json {spec['dir']}",
                    cj.strip(),
                    "=====END chunk.json",
                    f"=====BEGIN report {spec['dir']}/{T0 + spec['secs'] + 5}.json sha256={digest(rj.encode())}",
                    rj,
                    "=====END report",
                ]
                out_rc = 0 if control and code_ == 1 else code_
            elif kind == "sweep":
                (src / "raft-sweep.jsonl").write_text(
                    json.dumps(SWEEP_LINE if line is None else line) + "\n"
                )
                out_rc = 0
            else:
                for bug in self.bands["campaigns"][name]["control"]["bugs"]:
                    d_ = {
                        "timestamp": T0,
                        "mode": "txn",
                        "params": {
                            "duration_s": 30,
                            "negative_controls_build": True,
                            "rkv_break": bug,
                        },
                        "txn": {"problems": ["audit saw 790"], "si_violation": None},
                        "negative_control": {"bug": bug, "exit_code": 1},
                    }
                    (src / f"negative-{bug}.json").write_text(json.dumps(d_))
                    log.append(
                        f"=====BEGIN report {spec['dir']}/negative-{bug}.json sha256={digest(json.dumps(d_).encode())}"
                    )
                out_rc = 0
            log.append(f"=====DONE rc={out_rc}")
        out_rc = out_rc if rc == "same" else rc
        if out_rc is not None:
            log += [
                "--- reaped 0 process(es) left in the command's group",
                f"--- rc={out_rc} seconds=678",
            ]
            (art / "offload.json").write_text(
                json.dumps(
                    {"rc": out_rc, "seconds": 678, "commit": self.bands["commit"]}
                )
                + "\n"
            )
        (art / "offload.log").write_text("\n".join(log) + "\n")

    def arts(self, name: str, plumbing=False):
        """Clean artifacts for every job the campaign can ask for."""
        c = self.bands["campaigns"][name]
        for j in (
            score.control_jobs(self.bands, c)
            + score.main_jobs(c)
            + score.replacement_jobs(self.bands, c)
        ):
            self.art(name, j, plumbing=plumbing)

    def argv(self, *more: str) -> list[str]:
        return [
            "--evidence-dir",
            str(self.ev),
            "--state-dir",
            str(self.st),
            "run",
            "--offload",
            str(self.dir / "offload"),
            "--gh",
            str(self.dir / "gh"),
            "--tick",
            "0.01",
            "--retry-wait",
            "0.03",
            *more,
        ]

    def run(self, *more: str) -> tuple[int, str]:
        old = os.environ.get("FAKE_DIR")
        os.environ["FAKE_DIR"] = str(self.dir)
        try:
            with contextlib.redirect_stdout(io.StringIO()) as out:
                rc = cr.main(self.argv(*more))
        finally:
            if old is None:
                del os.environ["FAKE_DIR"]
            else:
                os.environ["FAKE_DIR"] = old
        return rc, out.getvalue()

    def events(self) -> list[list[str]]:
        p = self.dir / "events"
        return [x.split() for x in p.read_text().splitlines()] if p.exists() else []

    def dispatched(self) -> list[str]:
        return [e[2] for e in self.events() if e[0] == "dispatch"]

    def most_in_flight(self) -> int:
        live, most = set(), 0
        for e in self.events():
            if e[0] == "dispatch":
                live.add(e[1])
                most = max(most, len(live))
            elif e[0] == "waitdone":
                live.discard(e[1])
        return most

    def state(self) -> dict:
        return json.loads((self.st / "state.json").read_text())

    def record(self, name: str, job: int, plumbing=False) -> dict:
        root = self.st / "plumbing" if plumbing else self.ev
        return json.loads((root / name / "chunks" / f"{job}.json").read_text())

    def scored(self, name: str) -> dict:
        return score.score_campaign(self.ev, self.bands, name)


class Queue(Tmp):
    def fake(self, chunks=3) -> Fake:
        return Fake(self.tmp, small(chunks))

    def test_a_campaign_runs_to_the_end_two_jobs_at_a_time_control_first(self):
        f = self.fake(4)
        f.arts("linear-split")
        os.environ["FAKE_WAIT"] = "0.03"
        self.addCleanup(os.environ.pop, "FAKE_WAIT", None)
        rc, out = f.run("--max-in-flight", "2", "--only", "linear-split")
        self.assertEqual(rc, 0, out)
        self.assertEqual(
            f.dispatched(),
            [
                "linear-split/999",
                "linear-split/0",
                "linear-split/1",
                "linear-split/2",
                "linear-split/3",
            ],
        )
        ev = f.events()
        first_chunk = next(
            i
            for i, e in enumerate(ev)
            if e[0] == "dispatch" and e[2] == "linear-split/0"
        )
        self.assertIn(
            ["gh", "run", "download", ev[0][1], "-R", cr.OFFLOAD_REPO, "-D"],
            [e[:7] for e in ev[:first_chunk]],
        )
        self.assertEqual(f.most_in_flight(), 2)
        s = f.scored("linear-split")
        self.assertEqual(
            (s["verdict"], s["classes"]),
            (
                "passed",
                {"0": "pass", "1": "pass", "2": "pass", "3": "pass", "999": "caught"},
            ),
        )
        # Each record names its own run; runs.json lists them; raw files are the runner's.
        ids = {e[2]: int(e[1]) for e in ev if e[0] == "dispatch"}
        for j in (0, 1, 2, 3, 999):
            r = f.record("linear-split", j)
            self.assertEqual(
                (
                    r["offload"]["run_id"],
                    r["offload"]["rc"],
                    r["runner"]["github_run_id"],
                ),
                (ids[f"linear-split/{j}"], 0, str(ids[f"linear-split/{j}"])),
            )
            self.assertEqual(r["log_checks"]["printed_chunk_json_matches"], True)
            self.assertEqual(r["log_checks"]["printed_report_sha256_matches"], True)
            self.assertEqual(
                sorted(r["files"]["raw"]),
                sorted(["chunk.json", "resources.log", f"{T0 + 605}.json"]),
            )
            self.assertIn(
                f"{r['files']['dir']}/log.txt.gz", r["artifact_files_not_copied"]
            )
        runs = json.loads((f.ev / "linear-split/runs.json").read_text())
        self.assertEqual(
            [(j["job"], j["offload_run_id"]) for j in runs["jobs"]],
            [(j, ids[f"linear-split/{j}"]) for j in (0, 1, 2, 3, 999)],
        )
        self.assertEqual(runs["commit"], B["commit"])
        # The state is outside the evidence directory, and nothing temporary is left in it.
        self.assertTrue((f.st / "state.json").is_file())
        self.assertEqual([p.name for p in f.ev.rglob(".tmp*")], [])
        self.assertEqual({e["status"] for e in f.state()["jobs"].values()}, {"done"})
        # The payload that was sent decodes to the job script, and offload got -L and the commit.
        cmd = (f.dir / f"run-{ids['linear-split/2']}.cmd").read_text().split()
        self.assertEqual(
            gzip.decompress(base64.b64decode(cmd[1])),
            cr.render(f.bands, cr.job_spec(f.bands, "linear-split", 2)),
        )
        self.assertEqual(
            (f.dir / f"run-{ids['linear-split/2']}.argv").read_text().split(),
            ["-L", "-t", "40", "-n", "Savi-Swar/storage-engine", B["commit"]],
        )
        log = (f.st / "driver.log").read_text()
        self.assertEqual(
            log.count("call rc=0"), 5 + 5 + 5
        )  # dispatch, wait and download of each job
        self.assertIn("stderr: offload: dispatched", log)
        # Running again dispatches nothing.
        rc, _ = f.run("--max-in-flight", "2", "--only", "linear-split")
        self.assertEqual((rc, len(f.dispatched())), (0, 5))

    def test_limit_and_max_in_flight_bound_what_one_run_dispatches(self):
        f = self.fake(3)
        f.arts("raft-sweep")
        f.arts("linear-split")
        rc, _ = f.run("--max-in-flight", "1", "--limit", "3")
        self.assertEqual(
            (rc, f.dispatched(), f.most_in_flight()),
            (0, ["raft-sweep/0", "raft-sweep/1", "linear-split/999"], 1),
        )
        self.assertEqual(f.scored("raft-sweep")["verdict"], "passed")
        for bad in (
            ["--max-in-flight", "3"],
            ["--max-in-flight", "0"],
            ["--max-in-flight", "2", "--poll", "60"],
            ["--max-in-flight", "2", "--only", "nope"],
        ):
            with self.assertRaises(SystemExit):
                with contextlib.redirect_stderr(io.StringIO()):
                    f.run(*bad)
        self.assertEqual(len(f.dispatched()), 3)

    def test_a_job_with_no_verdict_before_its_load_is_retried_on_the_same_seed(self):
        f = self.fake(2)
        f.arts("linear-split")
        f.art(
            "linear-split", 1, 1, started=False
        )  # the build failed: rc 90, no chunk.json
        f.art("linear-split", 1, 2)
        rc, out = f.run("--max-in-flight", "2", "--only", "linear-split")
        self.assertEqual(rc, 0, out)
        self.assertEqual(f.dispatched().count("linear-split/1"), 2)
        r = f.record("linear-split", 1)
        self.assertEqual(
            [
                (a["outcome"].split(";")[0], a["load_started"])
                if a["outcome"] != "verdict"
                else "verdict"
                for a in r["attempts"]
            ],
            [("rc 90, no verdict in the artifact", False), "verdict"],
        )
        self.assertEqual(r["chunk"]["seed"], score.seed_for(f.bands, "linear-split", 1))
        self.assertEqual(len({a["run_id"] for a in r["attempts"]}), 2)
        self.assertEqual(
            json.loads((f.ev / "linear-split/runs.json").read_text())["jobs"][1][
                "attempt_run_ids"
            ],
            [a["run_id"] for a in r["attempts"]],
        )
        self.assertEqual(f.scored("linear-split")["verdict"], "passed")
        self.assertIn("the same job runs again (attempt 2 of 3)", out)

    def test_three_attempts_without_a_verdict_make_the_job_void(self):
        f = self.fake(2)
        f.arts("linear-split")
        for a in (1, 2, 3):
            f.art("linear-split", 0, a, started=False)
        rc, _ = f.run("--max-in-flight", "2", "--only", "linear-split")
        self.assertEqual(
            (
                rc,
                f.dispatched().count("linear-split/0"),
                f.dispatched().count("linear-split/900"),
            ),
            (0, 3, 1),
        )
        r = f.record("linear-split", 0)
        self.assertEqual(
            (len(r["attempts"]), r["files"], r["no_verdict"]["load_started"]),
            (3, None, False),
        )
        s = f.scored("linear-split")
        self.assertEqual(
            (s["classes"]["0"], s["classes"]["900"], s["verdict"]),
            ("void", "pass", "passed"),
        )

    def test_a_chunk_that_died_after_its_load_began_is_void_and_never_run_again(self):
        f = self.fake(2)
        f.arts("linear-split")
        f.art(
            "linear-split", 1, 1, verdict=False, rc=None
        )  # the runner went away mid-load
        rc, out = f.run("--max-in-flight", "2", "--only", "linear-split")
        self.assertEqual(rc, 0, out)
        d = f.dispatched()
        self.assertEqual(
            (
                d.count("linear-split/1"),
                d.count("linear-split/900"),
                d.count("linear-split/901"),
            ),
            (1, 1, 0),
        )
        r = f.record("linear-split", 1)
        self.assertEqual(
            (
                r["no_verdict"]["load_started"],
                r["no_verdict"]["timed_out"],
                r["files"],
                r["chunk"],
            ),
            (True, False, None, None),
        )
        s = f.scored("linear-split")
        self.assertEqual(
            (s["classes"]["1"], s["classes"]["900"], s["verdict"], s["voids"]["count"]),
            ("void", "pass", "passed", 1),
        )

    def test_the_stop_rule_ends_a_campaign_at_its_first_violation(self):
        f = self.fake(6)
        f.arts("linear-split")
        f.arts("raft-sweep")
        # Green run, `offload wait` exit 0, but the command's own rc and chunk.json say 1.
        f.art(
            "linear-split",
            1,
            code=1,
            wait_rc=0,
            edit=lambda r: r.update(linearizable=False, violation="key 1: 3 events"),
        )
        rc, out = f.run("--max-in-flight", "2", "--only", "linear-split")
        self.assertEqual(rc, 1, out)
        d = f.dispatched()
        self.assertEqual(
            d[:3], ["linear-split/999", "linear-split/0", "linear-split/1"]
        )
        # At most the one job that was already in flight beside it ran after it; nothing later.
        self.assertLessEqual(len([x for x in d if x.startswith("linear-split/")]), 4)
        self.assertNotIn("linear-split/4", d)
        self.assertEqual(f.record("linear-split", 1)["offload"]["rc"], 1)
        s = f.scored("linear-split")
        self.assertEqual((s["classes"]["1"], s["verdict"]), ("violation", "failed"))
        self.assertIn("linear-split", f.state()["stopped"])
        self.assertIn("STOP linear-split: job 1 violation", out)
        # Everything is kept; a later run dispatches nothing more for it, and another campaign still runs.
        self.assertTrue(
            (
                f.ev
                / "linear-split/chunks/campaign-linear-split-job1-chunk0/chunk.json"
            ).is_file()
        )
        rc, _ = f.run("--max-in-flight", "2", "--only", "linear-split")
        self.assertEqual((rc, f.dispatched()), (1, d))
        rc, _ = f.run("--max-in-flight", "2", "--only", "raft-sweep")
        self.assertEqual(
            (rc, f.dispatched()[len(d) :]), (0, ["raft-sweep/0", "raft-sweep/1"])
        )

    def test_a_missed_control_stops_its_campaign_before_any_chunk(self):
        f = self.fake(2)
        f.arts("txn-skew")
        f.art(
            "txn-skew",
            999,
            code=0,
            edit=lambda r: r["txn"].update(problems=[], si_violation=None),
        )
        rc, out = f.run("--max-in-flight", "2", "--only", "txn-skew")
        self.assertEqual((rc, f.dispatched()), (1, ["txn-skew/999"]))
        self.assertIn("STOP txn-skew: control job 999 missed", out)
        f2 = Fake(self.tmp / "b", small(2))
        f2.arts("txn")
        rc, _ = f2.run("--max-in-flight", "2", "--only", "txn")
        self.assertEqual(
            (
                rc,
                f2.dispatched()[0],
                f2.scored("txn")["control"]["state"],
                f2.scored("txn")["verdict"],
            ),
            (0, "txn/999", "caught", "passed"),
        )

    def test_a_command_that_timed_out_with_no_verdict_stops_the_campaign(self):
        f = self.fake(3)
        f.arts("linear-split")
        f.art("linear-split", 0, verdict=False, rc=124)
        rc, _ = f.run("--max-in-flight", "1", "--only", "linear-split")
        self.assertEqual(
            (rc, f.dispatched()), (1, ["linear-split/999", "linear-split/0"])
        )
        self.assertEqual(
            (
                f.record("linear-split", 0)["no_verdict"]["timed_out"],
                f.scored("linear-split")["classes"]["0"],
            ),
            (True, "failed"),
        )

    def test_a_chunk_that_exited_non_zero_with_no_report_is_failed_not_void(self):
        f = self.fake(3)
        f.arts("linear-split")
        f.art("linear-split", 0, verdict=False, rc=97)  # artifact, no chunk.json
        rc, _ = f.run("--max-in-flight", "1", "--only", "linear-split")
        self.assertEqual(
            (rc, f.dispatched()), (1, ["linear-split/999", "linear-split/0"])
        )
        nv = f.record("linear-split", 0)["no_verdict"]
        self.assertEqual(
            (nv["printed_exit_code"], nv["timed_out"], nv["load_started"]),
            (97, False, True),
        )
        s = f.scored("linear-split")
        self.assertEqual((s["classes"]["0"], s["verdict"]), ("failed", "failed"))

    def test_rc_137_is_a_timeout(self):  # d01
        f = self.fake(3)
        f.arts("linear-split")
        f.art("linear-split", 0, verdict=False, rc=137)
        rc, _ = f.run("--max-in-flight", "1", "--only", "linear-split")
        self.assertEqual(rc, 1)
        self.assertEqual(
            (
                f.record("linear-split", 0)["no_verdict"]["timed_out"],
                f.scored("linear-split")["classes"]["0"],
            ),
            (True, "failed"),
        )

    def test_a_timed_out_sweep_is_not_run_again(self):  # d02
        f = self.fake(3)
        f.arts("raft-sweep")
        j = score.main_jobs(f.bands["campaigns"]["raft-sweep"])[0]
        f.art("raft-sweep", j, verdict=False, rc=124)
        f.run("--max-in-flight", "1", "--only", "raft-sweep")
        self.assertEqual(f.dispatched().count(f"raft-sweep/{j}"), 1)
        self.assertTrue(f.record("raft-sweep", j)["no_verdict"]["timed_out"])

    def test_three_infrastructure_failures_in_a_row_stop_the_driver(self):
        f = self.fake(2)
        f.arts("raft-sweep")
        (f.dir / "no-download").write_text("")
        rc, out = f.run("--max-in-flight", "2", "--only", "raft-sweep")
        self.assertEqual(rc, 70, out)
        self.assertEqual(
            len([e for e in f.events() if e[:3] == ["gh", "run", "download"]]), 3
        )
        st = f.state()["jobs"]
        self.assertEqual({e["status"] for e in st.values()}, {"in_flight"})
        self.assertTrue(all(e["run_id"] for e in st.values()))
        self.assertEqual(list((f.ev).glob("raft-sweep/chunks/*")), [])
        log = (f.st / "driver.log").read_text()
        self.assertEqual(log.count("stderr: HTTP 502: Bad Gateway"), 3)
        self.assertIn("infrastructure failure 3 in a row", log)
        # Once downloads work again the same runs are collected; nothing is dispatched twice.
        (f.dir / "no-download").unlink()
        rc, out = f.run("--max-in-flight", "2", "--only", "raft-sweep")
        self.assertEqual(
            (rc, f.dispatched(), f.scored("raft-sweep")["verdict"]),
            (0, ["raft-sweep/0", "raft-sweep/1"], "passed"),
        )

    def test_a_lost_artifact_is_settled_from_the_job_log(self):
        f = self.fake(3)
        f.arts("linear-split")
        printed = 'x\ty\tz =====LOAD utc=1\nx\ty\tz =====BEGIN chunk.json d\nx\ty\tz {"chunk": 0, "seed": 1, "exit_code": 0}\n'
        f.art("linear-split", 0, artifact=False, run_log=printed)
        f.art(
            "linear-split", 1, artifact=False, run_log="x\ty\tz =====HOST\n"
        )  # died before its load
        f.art("linear-split", 1, 2)
        rc, out = f.run("--max-in-flight", "1", "--only", "linear-split")
        self.assertEqual(rc, 0, out)
        r = f.record("linear-split", 0)
        self.assertEqual((r["no_verdict"]["printed_exit_code"], r["files"]), (0, None))
        d = f.dispatched()
        self.assertEqual(
            (
                d.count("linear-split/0"),
                d.count("linear-split/1"),
                d.count("linear-split/900"),
            ),
            (1, 2, 1),
        )
        s = f.scored("linear-split")
        self.assertEqual(
            (s["classes"]["0"], s["classes"]["1"], s["verdict"]),
            ("void", "pass", "passed"),
        )

    def test_offloads_cap_is_waited_out_and_is_not_a_failure(self):
        f = self.fake(2)
        f.arts("raft-sweep")
        (f.dir / "cap").write_text("4")
        rc, out = f.run("--max-in-flight", "2", "--only", "raft-sweep")
        self.assertEqual((rc, f.dispatched()), (0, ["raft-sweep/0", "raft-sweep/1"]))
        self.assertEqual(len([e for e in f.events() if e[0] == "refused"]), 4)
        self.assertNotIn("infrastructure failure", out)
        self.assertEqual((f.st / "driver.log").read_text().count("call rc=75"), 4)

    def test_a_plumbing_run_writes_outside_the_evidence_and_scores_void(self):
        f = Fake(self.tmp, copy.deepcopy(B))
        for s in cr.plan(B, True, None):
            f.art(s["campaign"], s["job"], plumbing=True)
        os.environ["FAKE_WAIT"] = "0.03"
        self.addCleanup(os.environ.pop, "FAKE_WAIT", None)
        rc, out = f.run("--max-in-flight", "2", "--plumbing")
        self.assertEqual(rc, 0, out)
        self.assertEqual(
            sorted(f.dispatched()),
            sorted(f"p:{s['campaign']}/{s['job']}" for s in cr.plan(B, True, None)),
        )
        self.assertEqual(len(f.dispatched()), 7)
        self.assertEqual(f.most_in_flight(), 2)
        self.assertEqual([p.name for p in f.ev.iterdir()], ["bands.json"])
        r = f.record("txn", 0, plumbing=True)
        self.assertEqual(
            (r["plumbing"], r["chunk"]["duration_s"], r["chunk"]["seed"]),
            (True, 30, 7003000000),
        )
        self.assertEqual(out.count("scored void"), 7)
        self.assertIn("read for plumbing only", out)
        # The same files put where the scorer looks are void there too.
        shutil.copytree(f.st / "plumbing" / "txn", f.ev / "txn")
        s = f.scored("txn")
        self.assertEqual(
            (
                s["classes"]["0"],
                s["totals"]["chunks_counted"],
                s["verdict"] == "passed",
            ),
            ("void", 0, False),
        )

    def test_plumbing_scripts_runs_the_sweep_and_the_script_control_once(self):
        f = Fake(self.tmp, copy.deepcopy(B))
        specs = cr.plan(B, True, None, True)
        self.assertEqual(
            [(s["campaign"], s["kind"], s["minutes"]) for s in specs],
            [("raft-sweep", "sweep", 45), ("txn", "script-control", 30)],
        )
        for s in specs:
            f.art(s["campaign"], s["job"], plumbing=True)
        os.environ["FAKE_WAIT"] = "0.03"
        self.addCleanup(os.environ.pop, "FAKE_WAIT", None)
        rc, out = f.run("--max-in-flight", "2", "--plumbing-scripts")
        self.assertEqual(rc, 0, out)
        self.assertEqual(
            sorted(f.dispatched()),
            sorted(f"p:{s['campaign']}/{s['job']}" for s in specs),
        )
        self.assertEqual([p.name for p in f.ev.iterdir()], ["bands.json"])
        sweep = score.main_jobs(B["campaigns"]["raft-sweep"])[0]
        self.assertIn(f"raft-sweep/{sweep} (sweep)", out)
        self.assertIn("txn/999 (script-control)", out)
        self.assertIn("scored caught", out)
        self.assertIn("scored pass", out)
        # The seven-job plumbing plan is unchanged.
        self.assertEqual(len(cr.plan(B, True, None)), 7)

    def test_an_interrupted_dispatch_needs_a_person(self):
        f = self.fake(2)
        f.arts("raft-sweep")
        f.st.mkdir()
        spec = cr.job_spec(f.bands, "raft-sweep", 0)
        entry = {
            **spec,
            "key": "raft-sweep/0",
            "attempts": [],
            "status": "dispatching",
            "run_id": None,
            "phase": "wait",
            "collect_failures": 0,
            "next_try": 0,
        }
        (f.st / "state.json").write_text(
            json.dumps({"version": 1, "jobs": {"raft-sweep/0": entry}, "stopped": {}})
        )
        rc, out = f.run("--max-in-flight", "2", "--only", "raft-sweep")
        self.assertEqual((rc, f.dispatched()), (3, []))
        self.assertIn("settle each with `adopt KEY RUN_ID` or `forget KEY`", out)
        with contextlib.redirect_stdout(io.StringIO()):
            self.assertEqual(
                cr.main(
                    [
                        "--evidence-dir",
                        str(f.ev),
                        "--state-dir",
                        str(f.st),
                        "forget",
                        "raft-sweep/0",
                    ]
                ),
                0,
            )
        rc, _ = f.run("--max-in-flight", "2", "--only", "raft-sweep")
        self.assertEqual(
            (rc, sorted(f.dispatched())), (0, ["raft-sweep/0", "raft-sweep/1"])
        )

    def test_term_stops_a_real_driver_cleanly_and_the_next_run_resumes(self):
        f = self.fake(2)
        f.arts("raft-sweep")
        (f.dir / "hold").write_text("")
        env = {**os.environ, "FAKE_DIR": str(f.dir)}
        cmd = [
            sys.executable,
            "-I",
            "-B",
            os.path.join(HERE, "campaign_rerun.py"),
            *f.argv("--max-in-flight", "2", "--only", "raft-sweep"),
        ]
        p = subprocess.Popen(
            cmd, env=env, stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True
        )
        self.addCleanup(lambda: p.poll() is None and p.kill())
        pids = []
        try:
            end = time.time() + 20
            while time.time() < end:
                pids = sorted(f.dir.glob("wait-*.pid"))
                if len(pids) == 2 and all(x.read_text().strip() for x in pids):
                    break
                time.sleep(0.02)
            self.assertEqual(len(pids), 2, "the driver never had two jobs in flight")
            watchers = [int(x.read_text()) for x in pids]
            p.send_signal(signal.SIGTERM)
            out, _ = p.communicate(timeout=20)
            # Its watchers are gone while the runs they waited for are still going.
            alive = set(watchers)
            for _ in range(100):
                for pid in sorted(alive):
                    try:
                        os.kill(pid, 0)
                    except ProcessLookupError:
                        alive.discard(pid)
                if not alive:
                    break
                time.sleep(0.02)
            self.assertTrue((f.dir / "hold").exists())
        finally:
            (f.dir / "hold").unlink()
        self.assertEqual(alive, set(), "watchers outlived the driver")
        self.assertEqual(p.returncode, 128 + signal.SIGTERM, out)
        self.assertIn(
            "stopped by signal 15; 2 in flight are kept in the state file", out
        )
        # The state names both runs, and no file was half-written.
        st = f.state()["jobs"]
        self.assertEqual(
            sorted((e["status"], bool(e["run_id"])) for e in st.values()),
            [("in_flight", True)] * 2,
        )
        self.assertEqual(
            [x.name for x in f.ev.rglob("*") if x.name != "bands.json"], []
        )
        self.assertFalse([e for e in f.events() if e[:3] == ["gh", "run", "download"]])
        # The next run waits for the same two runs and dispatches nothing new.
        rc, out2 = f.run("--max-in-flight", "2", "--only", "raft-sweep")
        self.assertEqual(
            (rc, f.dispatched()), (0, ["raft-sweep/0", "raft-sweep/1"]), out2
        )
        self.assertEqual(f.scored("raft-sweep")["verdict"], "passed")
        self.assertEqual(
            [f.record("raft-sweep", j)["offload"]["run_id"] for j in (0, 1)],
            [st["raft-sweep/0"]["run_id"], st["raft-sweep/1"]["run_id"]],
        )

    def test_a_write_cut_short_leaves_nothing_the_scorer_reads(self):
        f = self.fake(2)
        f.arts("raft-sweep")
        c = f.ev / "raft-sweep/chunks"
        (c / ".tmp-0-123").mkdir(parents=True)
        (c / ".tmp-0-123/raft-sweep.jsonl").write_text("{")
        (c / ".tmp-1.json").write_text('{"schema": 1, "half')
        (c / "sweep-job0").mkdir()  # renamed into place, its record never written
        (c / "sweep-job0/raft-sweep.jsonl").write_text("{")
        self.assertEqual(f.scored("raft-sweep")["classes"], {})
        rc, _ = f.run("--max-in-flight", "2", "--only", "raft-sweep")
        self.assertEqual((rc, f.scored("raft-sweep")["verdict"]), (0, "passed"))
        self.assertEqual(
            sorted(p.name for p in c.iterdir()),
            ["0.json", "1.json", "sweep-job0", "sweep-job1"],
        )


if __name__ == "__main__":
    unittest.main()
