#!/usr/bin/env python3
"""Driver of the 2026-12-30 rerun of the fault campaigns on main.

The plan, the seeds, the bands and the stop rule are frozen in
results/evidence/campaigns/2026-12-30-main/ (prediction.md, bands.json,
score.py, job-*.sh). This script only carries them out: one chunk per
offload job, at most --max-in-flight jobs of its own at a time.

Usage (run as python3 -I -B scripts/campaign_rerun.py ...):

  plan [--plumbing] [--only CAMPAIGN] [--full]
      Print every job: campaign, job index, kind, seed, minutes limit and
      the offload command (--full: with the whole encoded payload).
  payload CAMPAIGN JOB [--plumbing]
      Print the script one job runs on the runner.
  run --max-in-flight 2 [--only CAMPAIGN] [--limit N] [--plumbing]
      Dispatch the next jobs with `offload -n`, wait for each with
      `offload wait`, download each run's artifact into its own fresh
      directory, read the command's rc from the `--- rc=` line of its
      offload.log, write the chunk's files under the evidence directory
      and apply the stop rule (score.py's) after every chunk. Resumable:
      run ids are kept in STATE_DIR/state.json, outside the repo.
  status
      What the state file holds.
  adopt KEY RUN_ID | forget KEY
      Settle a job whose dispatch was interrupted (its state is
      `dispatching`): name the run it created, or say that it created none.
  derive-bands
      Recompute bands.json from the old campaigns' committed files (the
      test compares the result with the committed bands.json).
  doc-tables
      The tables of prediction.md that restate bands.json (the test
      requires prediction.md to contain them verbatim).

Rules the driver keeps:
- A job that returned a verdict (a chunk.json, a sweep exit code) is never
  run again. A job is retried, with the same seed and at most MAX_ATTEMPTS
  times in all, only when the runner gave no verdict and the load had not
  started (build or checkout failed, the runner never came). A chunk whose
  load started and whose verdict never arrived is void: a replacement seed
  runs instead (score.py decides which). The deterministic jobs (the sweep,
  the plain-txn control script) are retried either way.
- A green run is not a passed command: the verdict is the rc in the
  run's own offload.log and the files in its artifact. A run that left no
  artifact is settled from its job log: a verdict printed there makes the
  job void (failed if its exit code is not 0), never a second run.
- Every gh and offload call is logged with its rc and stderr in
  STATE_DIR/driver.log. Three infrastructure failures in a row stop the
  driver (exit 70); the state file keeps what is in flight.
- GitHub is polled by `offload wait` only, every OFFLOAD_POLL = 300 s,
  one watcher per job in flight. A dispatch refused at offload's cap
  (exit 75) is tried again after --retry-wait seconds (300).
- INT and TERM end the run cleanly: a dispatch under way is finished and
  its run id recorded, watchers are stopped, nothing is half-written
  (every file is written under a temporary name and renamed).
- Plumbing jobs (--plumbing: 30 s chunks on seeds outside the plan) write
  under STATE_DIR/plumbing/, never under the evidence directory, and
  score.py scores every one of them void.
"""

from __future__ import annotations

import argparse
import base64
import fcntl
import gzip
import hashlib
import importlib.util
import json
import math
import os
import re
import shutil
import signal
import statistics
import subprocess
import sys
import tempfile
import time
from fractions import Fraction
from pathlib import Path

HERE = Path(__file__).resolve().parent
ROOT = HERE.parent
CAMPAIGNS = ROOT / "results" / "evidence" / "campaigns"
FROZEN = CAMPAIGNS / "2026-12-30-main"
OFFLOAD_REPO = "Savi-Swar/offload"
DEFAULT_STATE = Path.home() / "Projects" / ".storage-campaign"
DEFAULT_OFFLOAD = Path.home() / "Projects" / "bin" / "offload"
# Minutes limit of each kind of job (offload -t): the chunk's own limit is
# its load plus 900 s (scripts/campaign_chunk.sh), so the job's must be
# longer than build + load + 900 s, or a hung chunk would look like a
# runner that gave no verdict.
MINUTES = {"chunk": 40, "control": 40, "script-control": 30, "sweep": 45}
PLUMBING_MINUTES = 25
SWEEP_TIMEOUT_S = 1800
FEATURES = "--features negative-controls"
MARK = "====="


def load_score():
    spec = importlib.util.spec_from_file_location(
        "campaign_rerun_score", FROZEN / "score.py"
    )
    mod = importlib.util.module_from_spec(spec)
    sys.modules[spec.name] = mod
    spec.loader.exec_module(mod)
    return mod


score = load_score()


def utc() -> str:
    return time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())


def atomic_write(path: Path, text: str) -> None:
    tmp = path.with_name(f".tmp-{path.name}")
    tmp.write_text(text)
    os.replace(tmp, path)


# ---- bands derived from the old campaigns' committed files -----------------

RULES = {
    "R1": "per-chunk count: floor(0.85 x old min) to ceil(1.15 x old max) over the old chunks",
    "R1r": "median over chunks of a per-chunk ratio: 0.85 x old per-chunk min to 1.15 x old per-chunk max, rounded outward to 0.01",
    "R2": "campaign total of all faults: floor(0.97 x lowest) to ceil(1.03 x highest) old total, each scaled to the planned load",
    "R3": "campaign total of one kind: floor(0.90 x lowest) to ceil(1.10 x highest) old total, each scaled to the planned load",
    "R4": "throughput, per chunk or in all: floor(0.5 x old min) to ceil(2 x old max); totals scaled to the planned load",
    "R5": "wall seconds of a chunk: its load to its load + 60 s",
    "R6": "largest node peak RSS of a chunk: 0 to 2 x the old largest",
    "R7": "sweep counts from the one old record: the simulator's own draws within 5%, what Raft's behaviour decides within 25%",
    "R8": "failed split or merge turns: 0 to 2% of the turns",
    "R9": "difference of the two medians of conflicts per committed transaction: at most 0.03",
}


def _jsonl(path: Path) -> list[dict]:
    return [json.loads(x) for x in path.read_text().splitlines() if x.strip()]


def _mmm(xs: list) -> str:
    med = f"{statistics.median(xs):,.1f}".removesuffix(".0")
    return f"{min(xs):,} / {med} / {max(xs):,} (n {len(xs)})"


def _b(low, high, old: str, rule: str, source: str) -> dict:
    return {"low": low, "high": high, "old": old, "rule": rule, "source": source}


def _r1(xs: list[int], source: str) -> dict:
    return _b(
        math.floor(Fraction(17, 20) * min(xs)),
        math.ceil(Fraction(23, 20) * max(xs)),
        _mmm(xs),
        "R1",
        source,
    )


def _r4(xs: list[int], source: str) -> dict:
    return _b(math.floor(Fraction(1, 2) * min(xs)), 2 * max(xs), _mmm(xs), "R4", source)


def _scaled(
    olds: list[tuple[int, int, str]],
    planned_s: int,
    lo: Fraction,
    hi: Fraction,
    rule: str,
    source: str,
) -> dict:
    """olds: (total, load seconds, label). Each total is scaled to the
    planned load before the widths are applied."""
    scaled = [Fraction(t * planned_s, s) for t, s, _ in olds]
    old = "; ".join(f"{t:,} in {s // 3600} h ({label})" for t, s, label in olds)
    return _b(
        math.floor(lo * min(scaled)), math.ceil(hi * max(scaled)), old, rule, source
    )


def _by_kind(summary: dict) -> dict:
    return summary["faults_by_type"]


def _kinds_from_actions(nem: dict) -> dict:
    out: dict = {}
    for action, n in nem["by_action"].items():
        k = score.fault_type(action)
        if k:
            out[k] = out.get(k, 0) + n
    return out


def derive_bands() -> dict:
    C = CAMPAIGNS
    rel = "results/evidence/campaigns/"
    src = json.loads((FROZEN / "sources" / "old-per-chunk-nemesis.json").read_text())[
        "campaigns"
    ]
    SRC = "sources/old-per-chunk-nemesis.json"
    secs, wall = 600, 60
    tol = lambda n: max(2, math.ceil(Fraction(2, 100) * n))  # noqa: E731
    invalid_stop = 3

    def load(p: str):
        return json.loads((C / p).read_text())

    def rss_max(rows: list[dict]) -> int:
        return max(max(r["peak_rss_mb"].values()) for r in rows if r.get("peak_rss_mb"))

    def ratio_band(stats: dict, source: str) -> dict:
        rates = [Fraction(r["conflicts"], r["committed"]) for r in stats["per_chunk"]]
        low = math.floor(Fraction(17, 20) * min(rates) * 100) / 100
        high = math.ceil(Fraction(23, 20) * max(rates) * 100) / 100
        old = f"{float(min(rates)):.3f} / {float(statistics.median(rates)):.4g} / {float(max(rates)):.3f} (n {len(rates)})"
        return _b(low, high, old, "R1r", source)

    def campaign(mode, report_mode, seed_base, chunks, nemesis, control, bands, **more):
        return {
            "kind": "jepsen",
            "mode": mode,
            "report_mode": report_mode,
            "seed_base": seed_base,
            "chunks": chunks,
            "void_tolerated": tol(chunks),
            "replacements": tol(chunks) + invalid_stop - 1,
            "nemesis": nemesis,
            "control": control,
            **more,
            "bands": bands,
        }

    four = ["kill", "pause", "partition", "stall"]
    out: dict = {
        "_doc": "The constants of prediction.md, read by score.py and scripts/campaign_rerun.py. Generated by `scripts/campaign_rerun.py derive-bands` from the committed files of the old campaigns; frozen with prediction.md.",
        "repo": "Savi-Swar/storage-engine",
        "commit": "306ff0617a03b187de0c60291451f6931022d04a",
        "runner_label": "ubuntu-latest",
        "chunk_secs": secs,
        "seed_step": 1000,
        "replacement_first_job": 900,
        "control_jobs": [999, 998, 997],
        "invalid_stop_at": invalid_stop,
        "max_attempts": 3,
        "order": ["raft-sweep", "linear-split", "linear-skew", "txn-skew", "txn"],
        "plumbing": {"secs": 30, "seed_base": 7000000000},
        "rules": RULES,
        "campaigns": {},
    }

    # txn: 300 chunks. Old: txn-50h (c468b48) and txn-10h (bddd6ef).
    n = 300
    t50, t50n = load("txn-50h/summary.json"), load("txn-50h/nemesis.json")
    t10, t10n, t10s = (
        load("txn-10h/summary.json"),
        load("txn-10h/nemesis.json"),
        load("txn-10h/txn-stats.json"),
    )
    rows50 = _jsonl(C / "txn-50h/chunks.jsonl")
    k50 = _kinds_from_actions(t50n)
    olds = lambda a, b: [
        (a, t50["load_seconds"], "txn-50h"),
        (b, t10["load_seconds"], "txn-10h"),
    ]  # noqa: E731
    both = f"{rel}txn-50h/nemesis.json, {rel}txn-10h/nemesis.json"
    total = {
        "faults": _scaled(
            olds(t50n["faults"], t10n["faults"]),
            n * secs,
            Fraction(97, 100),
            Fraction(103, 100),
            "R2",
            both,
        )
    }
    for k in four:
        total[k] = _scaled(
            olds(k50[k], _by_kind(t10)[k]),
            n * secs,
            Fraction(9, 10),
            Fraction(11, 10),
            "R3",
            f"{rel}txn-50h/nemesis.json by_action, {rel}txn-10h/summary.json",
        )
    total["committed"] = _scaled(
        [(t10s["committed"], t10["load_seconds"], "txn-10h")],
        n * secs,
        Fraction(1, 2),
        Fraction(2),
        "R4",
        f"{rel}txn-10h/txn-stats.json",
    )
    out["campaigns"]["txn"] = campaign(
        "txn",
        "txn",
        6100000000,
        n,
        four,
        {
            "kind": "script",
            "bugs": ["ignore-locks", "no-first-committer-wins"],
            "secs": 30,
        },
        {
            "per_chunk": {
                "faults": _r1(
                    [r["faults"] for r in src["txn-10h"]["rows"]], f"{SRC} txn-10h"
                ),
                "committed": _r4(
                    [r["committed"] for r in t10s["per_chunk"]],
                    f"{rel}txn-10h/txn-stats.json",
                ),
                "wall_s": _b(
                    secs,
                    secs + wall,
                    _mmm([r["wall_s"] for r in rows50 if r["duration_s"] == secs]),
                    "R5",
                    f"{rel}txn-50h/chunks.jsonl",
                ),
                "node_peak_rss_mb": _b(
                    0,
                    2 * rss_max(rows50),
                    f"largest {rss_max(rows50)}",
                    "R6",
                    f"{rel}txn-50h/chunks.jsonl",
                ),
            },
            "total": total,
            "campaign": {
                "conflicts_per_commit_median": ratio_band(
                    t10s, f"{rel}txn-10h/txn-stats.json"
                )
            },
        },
    )

    # txn-skew: 60 chunks. Old: txn-skew-10h (bddd6ef).
    n = 60
    s, sn, ss = (
        load("txn-skew-10h/summary.json"),
        load("txn-skew-10h/nemesis.json"),
        load("txn-skew-10h/txn-stats.json"),
    )
    rows = _jsonl(C / "txn-skew-10h/chunks.jsonl")
    one = lambda a: [(a, s["load_seconds"], "txn-skew-10h")]  # noqa: E731
    total = {
        "faults": _scaled(
            one(sn["faults"]),
            n * secs,
            Fraction(97, 100),
            Fraction(103, 100),
            "R2",
            f"{rel}txn-skew-10h/nemesis.json",
        )
    }
    for k in four + ["skew"]:
        total[k] = _scaled(
            one(_by_kind(s)[k]),
            n * secs,
            Fraction(9, 10),
            Fraction(11, 10),
            "R3",
            f"{rel}txn-skew-10h/summary.json",
        )
    total["committed"] = _scaled(
        one(ss["committed"]),
        n * secs,
        Fraction(1, 2),
        Fraction(2),
        "R4",
        f"{rel}txn-skew-10h/txn-stats.json",
    )
    out["campaigns"]["txn-skew"] = campaign(
        "txn-skew",
        "txn",
        6400000000,
        n,
        four + ["skew"],
        {"kind": "chunk", "rkv_break": "tso-trusts-clock"},
        {
            "per_chunk": {
                "faults": _r1(
                    [r["faults"] for r in src["txn-skew-10h"]["rows"]],
                    f"{SRC} txn-skew-10h",
                ),
                "skew": _r1(
                    [r["skew"] for r in src["txn-skew-10h"]["rows"]],
                    f"{SRC} txn-skew-10h",
                ),
                "committed": _r4(
                    [r["committed"] for r in ss["per_chunk"]],
                    f"{rel}txn-skew-10h/txn-stats.json",
                ),
                "wall_s": _b(
                    secs,
                    secs + wall,
                    _mmm([r["wall_s"] for r in rows]),
                    "R5",
                    f"{rel}txn-skew-10h/chunks.jsonl",
                ),
                "node_peak_rss_mb": _b(
                    0,
                    2 * rss_max(rows),
                    f"largest {rss_max(rows)}",
                    "R6",
                    f"{rel}txn-skew-10h/chunks.jsonl",
                ),
            },
            "total": total,
            "campaign": {
                "conflicts_per_commit_median": ratio_band(
                    ss, f"{rel}txn-skew-10h/txn-stats.json"
                )
            },
        },
        comparison={
            "campaign": "txn",
            "jobs": 60,
            "conflicts_per_commit_median_abs_diff": _b(
                0,
                0.03,
                f"{ss['conflicts_per_commit_median']} against {t10s['conflicts_per_commit_median']}",
                "R9",
                f"{rel}txn-skew-10h/txn-stats.json, {rel}txn-10h/txn-stats.json",
            ),
        },
    )

    # linear-skew: 60 chunks. Old: linear-skew-10h (bddd6ef, the old search).
    s, sn = load("linear-skew-10h/summary.json"), load("linear-skew-10h/nemesis.json")
    rows = _jsonl(C / "linear-skew-10h/chunks.jsonl")
    one = lambda a: [(a, s["load_seconds"], "linear-skew-10h")]  # noqa: E731
    total = {
        "faults": _scaled(
            one(sn["faults"]),
            n * secs,
            Fraction(97, 100),
            Fraction(103, 100),
            "R2",
            f"{rel}linear-skew-10h/nemesis.json",
        )
    }
    for k in four + ["skew"]:
        total[k] = _scaled(
            one(_by_kind(s)[k]),
            n * secs,
            Fraction(9, 10),
            Fraction(11, 10),
            "R3",
            f"{rel}linear-skew-10h/summary.json",
        )
    pipe = _jsonl(C / "pipelined-1h-linear-skew/chunks.jsonl")
    out["campaigns"]["linear-skew"] = campaign(
        "linear-skew",
        "register",
        6300000000,
        n,
        four + ["skew"],
        {"kind": "chunk", "rkv_break": "local-reads"},
        {
            "per_chunk": {
                "faults": _r1(
                    [r["faults"] for r in src["linear-skew-10h"]["rows"]],
                    f"{SRC} linear-skew-10h",
                ),
                "skew": _r1(
                    [r["skew"] for r in src["linear-skew-10h"]["rows"]],
                    f"{SRC} linear-skew-10h",
                ),
                "wall_s": _b(
                    secs,
                    secs + wall,
                    _mmm([r["wall_s"] for r in pipe])
                    + " on the search main uses; "
                    + _mmm([r["wall_s"] for r in rows])
                    + " on the old search",
                    "R5",
                    f"{rel}pipelined-1h-linear-skew/chunks.jsonl, {rel}linear-skew-10h/chunks.jsonl",
                ),
                "node_peak_rss_mb": _b(
                    0,
                    2 * rss_max(rows),
                    f"largest {rss_max(rows)}",
                    "R6",
                    f"{rel}linear-skew-10h/chunks.jsonl",
                ),
            },
            "total": total,
        },
    )

    # linear-split: 36 chunks. Old: split runs 49190855190 (4a5964b) and 49233649272 (4cd407b).
    n = 36
    s1, s2 = load("split/run-49190855190/summary.json"), load("split/summary.json")
    n1, n2 = load("split/run-49190855190/nemesis.json"), load("split/nemesis.json")
    t1, t2 = (
        load("split/run-49190855190/totals.json")["all_chunks"],
        load("split/run-49233649272/totals.json"),
    )
    tab = _jsonl(C / "split/run-49190855190/chunk-table.jsonl") + _jsonl(
        C / "split/run-49233649272/chunk-table.jsonl"
    )
    rows = _jsonl(C / "split/run-49190855190/chunks.jsonl") + _jsonl(
        C / "split/chunks.jsonl"
    )
    full = (
        36 * secs
    )  # both old runs ran 36 chunks of 600 s (run 1's summary counts 4 h of them)
    two = lambda a, b: [(a, full, "run 49190855190"), (b, full, "run 49233649272")]  # noqa: E731
    srcs = f"{rel}split/run-49190855190/, {rel}split/run-49233649272/"
    total = {
        "faults": _scaled(
            two(n1["faults"], n2["faults"]),
            n * secs,
            Fraction(97, 100),
            Fraction(103, 100),
            "R2",
            f"{rel}split/run-49190855190/nemesis.json, {rel}split/nemesis.json",
        )
    }
    for k in four + ["split", "merge"]:
        total[k] = _scaled(
            two(_by_kind(s1)[k], _by_kind(s2)[k]),
            n * secs,
            Fraction(9, 10),
            Fraction(11, 10),
            "R3",
            f"{rel}split/run-49190855190/summary.json, {rel}split/summary.json",
        )
    total["history_events"] = _scaled(
        two(t1["events"], t2["events"]),
        n * secs,
        Fraction(1, 2),
        Fraction(2),
        "R4",
        f"{srcs}totals.json",
    )
    turns = t1["splits"] + t1["merges"] + t2["splits"] + t2["merges"]
    failed = t1["failed_split_or_merge_turns"] + t2["failed_split_or_merge_turns"]
    total["failed_turn_fraction"] = _b(
        0, 0.02, f"{failed} of {turns:,} turns", "R8", f"{srcs}totals.json"
    )
    out["campaigns"]["linear-split"] = campaign(
        "linear-split",
        "register",
        6200000000,
        n,
        ["split"] + four,
        {"kind": "chunk", "rkv_break": "reads-skip-serve-bounds"},
        {
            "per_chunk": {
                "faults": _r1(
                    [r["faults"] for r in src["split"]["rows"]], f"{SRC} split"
                ),
                "split": _r1([r["splits"] for r in tab], f"{srcs}chunk-table.jsonl"),
                "merge": _r1([r["merges"] for r in tab], f"{srcs}chunk-table.jsonl"),
                "history_events": _r4(
                    [r["events"] for r in tab], f"{srcs}chunk-table.jsonl"
                ),
                "wall_s": _b(
                    secs,
                    secs + wall,
                    _mmm([r["wall_s"] for r in rows]),
                    "R5",
                    f"{rel}split/run-49190855190/chunks.jsonl, {rel}split/chunks.jsonl",
                ),
                "node_peak_rss_mb": _b(
                    0,
                    2 * rss_max(rows),
                    f"largest {rss_max(rows)}",
                    "R6",
                    f"{rel}split/run-49190855190/chunks.jsonl, {rel}split/chunks.jsonl",
                ),
            },
            "total": total,
        },
    )

    # The Raft simulator sweep, twice. Old: the one line of raft-sweep.jsonl.
    old = _jsonl(ROOT / "results/evidence/raft-sweep.jsonl")
    assert len(old) == 1
    old = old[0]
    rec = {}
    for key, pct in (
        ("partitions", 5),
        ("crashes", 5),
        ("elections", 25),
        ("ops_ok", 25),
        ("ops_timeout", 25),
    ):
        rec[key] = _b(
            math.floor(Fraction(100 - pct, 100) * old[key]),
            math.ceil(Fraction(100 + pct, 100) * old[key]),
            f"{old[key]:,}",
            "R7",
            "results/evidence/raft-sweep.jsonl",
        )
    out["campaigns"]["raft-sweep"] = {
        "kind": "sweep",
        "runs": 2,
        "seeds_3_nodes": old["seeds_3_nodes"],
        "seeds_5_nodes": old["seeds_5_nodes"],
        "steps": old["steps"],
        "deterministic_fields": [
            k for k in old if k not in ("secs", "loadavg_before", "loadavg_after")
        ],
        "bands": {"record": rec},
    }
    return out


def flat_bands(B: dict) -> list[tuple[str, str, str, dict]]:
    rows = []
    for name in ["txn", "linear-split", "linear-skew", "txn-skew", "raft-sweep"]:
        c = B["campaigns"][name]
        for scope, d in c["bands"].items():
            for key, b in d.items():
                rows.append((name, scope, key, b))
        if "comparison" in c:
            rows.append(
                (
                    name,
                    "comparison",
                    "conflicts_per_commit_median_abs_diff",
                    c["comparison"]["conflicts_per_commit_median_abs_diff"],
                )
            )
    return rows


def _num(x) -> str:
    return f"{x:,}" if isinstance(x, int) else f"{x:.2f}"


def doc_tables(B: dict) -> dict[str, str]:
    """The parts of prediction.md that restate bands.json, by name."""
    t: dict = {}
    lines = ["| Constant | Value |", "|---|---|"]
    for k in (
        "repo",
        "commit",
        "runner_label",
        "chunk_secs",
        "seed_step",
        "replacement_first_job",
        "control_jobs",
        "invalid_stop_at",
        "max_attempts",
    ):
        v = B[k]
        lines.append(
            f"| `{k}` | {', '.join(map(str, v)) if isinstance(v, list) else v} |"
        )
    t["constants"] = "\n".join(lines) + "\n"
    lines = [
        "| Campaign | Mode | Chunks | Seed base | Seeds of jobs 0 to N-1 | Replacement jobs | Voids tolerated | Nemesis | Control |",
        "|---|---|---|---|---|---|---|---|---|",
    ]
    for name in ["txn", "linear-split", "linear-skew", "txn-skew"]:
        c = B["campaigns"][name]
        r = score.replacement_jobs(B, c)
        ctl = c["control"]
        ctl = (
            "`scripts/negative-controls.sh "
            + str(ctl["secs"])
            + "`: "
            + ", ".join(ctl["bugs"])
            if ctl["kind"] == "script"
            else f"`RKV_BREAK={ctl['rkv_break']}`"
        )
        lines.append(
            f"| {name} | `{c['mode']}` | {c['chunks']} | {c['seed_base']} | {score.seed_for(B, name, 0)} to {score.seed_for(B, name, c['chunks'] - 1)} | "
            f"{r[0]} to {r[-1]} ({len(r)}) | {c['void_tolerated']} | {','.join(c['nemesis'])} | {ctl} |"
        )
    t["campaigns"] = "\n".join(lines) + "\n"
    for name in ["txn", "linear-split", "linear-skew", "txn-skew", "raft-sweep"]:
        lines = [
            "| Campaign | Scope | Figure | Low | High | Old figure | Rule | Computed from |",
            "|---|---|---|---|---|---|---|---|",
        ]
        for cname, scope, key, b in flat_bands(B):
            if cname == name:
                lines.append(
                    f"| {cname} | {scope} | `{key}` | {_num(b['low'])} | {_num(b['high'])} | {b['old']} | {b['rule']} | `{b['source']}` |"
                )
        t[f"bands-{name}"] = "\n".join(lines) + "\n"
    t["rules"] = "".join(f"- {k}: {v}.\n" for k, v in B["rules"].items())
    return t


# ---- jobs and their commands ------------------------------------------------


def job_spec(B: dict, name: str, job: int, plumbing: bool = False) -> dict:
    c = B["campaigns"][name]
    kind = score.job_kind(B, c, job)
    if kind is None:
        raise SystemExit(f"{name} has no job {job}")
    spec = {
        "campaign": name,
        "job": job,
        "kind": kind,
        "plumbing": plumbing,
        "dir": score.raw_dir(c, kind, job),
    }
    if kind in ("chunk", "control"):
        if plumbing:
            names = [n for n in B["order"] if B["campaigns"][n]["kind"] == "jepsen"]
            spec["seed"] = (
                B["plumbing"]["seed_base"]
                + names.index(name) * 1000000
                + job * B["seed_step"]
            )
            spec["secs"] = B["plumbing"]["secs"]
        else:
            spec["seed"], spec["secs"] = score.seed_for(B, name, job), B["chunk_secs"]
    elif kind == "script-control":
        spec["seed"], spec["secs"] = None, c["control"]["secs"]
    else:
        spec["seed"], spec["secs"] = None, None
    spec["minutes"] = (
        PLUMBING_MINUTES if plumbing and kind in ("chunk", "control") else MINUTES[kind]
    )
    return spec


def render(B: dict, spec: dict) -> bytes:
    """The script one job runs on the runner."""
    c = B["campaigns"][spec["campaign"]]
    kind = spec["kind"]
    if kind in ("chunk", "control"):
        text = (FROZEN / "job-chunk.sh").read_text()
        control = kind == "control"
        subs = {
            "__MODE__": c["mode"],
            "__JOB__": str(spec["job"]),
            "__SECS__": str(spec["secs"]),
            "__SEED__": str(spec["seed"]),
            "__DIR__": spec["dir"],
            "__FEATURES__": FEATURES if control else "",
            "__EXPORT_BREAK__": f"export RKV_BREAK={c['control']['rkv_break']}"
            if control
            else ":",
            "__AFTER__": 'python3 -I scripts/campaign_summary.py --negative-control "$c" > "$OUT/negative-control.json" 2> "$OUT/negative-control.err"; rc=$?; cat "$OUT/negative-control.json" "$OUT/negative-control.err"'
            if control
            else ":",
        }
    elif kind == "script-control":
        text = (FROZEN / "job-txn-controls.sh").read_text()
        subs = {
            "__JOB__": str(spec["job"]),
            "__SECS__": str(spec["secs"]),
            "__DIR__": spec["dir"],
        }
    else:
        text = (FROZEN / "job-sweep.sh").read_text()
        subs = {
            "__JOB__": str(spec["job"]),
            "__DIR__": spec["dir"],
            "__TIMEOUT__": str(SWEEP_TIMEOUT_S),
        }
    for k, v in subs.items():
        if k not in text:
            raise SystemExit(f"the template has no {k}")
        text = text.replace(k, v)
    left = re.findall(r"__[A-Z_]+__", text)
    if left:
        raise SystemExit(f"unfilled fields in the job script: {left}")
    return text.encode()


def encode(script: bytes) -> str:
    return base64.b64encode(gzip.compress(script, mtime=0)).decode()


def command(script: bytes) -> str:
    """The offload command: decode the payload into $OUT/job.sh (so the
    artifact holds the script that ran), check its hash, run it."""
    digest = hashlib.sha256(script).hexdigest()
    return f'echo {encode(script)} | base64 -d | gunzip > "$OUT/job.sh" && echo "{digest}  $OUT/job.sh" | sha256sum -c - && bash "$OUT/job.sh"'


def offload_argv(B: dict, spec: dict, offload: str, cmd: str) -> list[str]:
    assert B["runner_label"] == "ubuntu-latest"  # offload -L
    return [
        offload,
        "-L",
        "-t",
        str(spec["minutes"]),
        "-n",
        B["repo"],
        B["commit"],
        cmd,
    ]


def plan(
    B: dict, plumbing: bool, only: str | None, scripts: bool = False
) -> list[dict]:
    """Every job in dispatch order. Replacement and spare control jobs are
    listed too; they run only if score.py asks for them. `scripts` (with
    plumbing) is the two jobs the seven-job plumbing run leaves out: the
    sweep's first run and the plain txn script control, at their planned
    size, written under the plumbing directory like the rest."""
    out = []
    for name in B["order"]:
        if only and name != only:
            continue
        c = B["campaigns"][name]
        if plumbing and scripts:
            if c["kind"] == "sweep":
                out.append(job_spec(B, name, score.main_jobs(c)[0], True))
            elif c["control"]["kind"] == "script":
                out.append(job_spec(B, name, score.control_jobs(B, c)[0], True))
            continue
        if plumbing:
            if c["kind"] != "jepsen":
                continue
            out.append(job_spec(B, name, 0, True))
            if c["control"]["kind"] == "chunk":
                out.append(job_spec(B, name, score.control_jobs(B, c)[0], True))
            continue
        cj = score.control_jobs(B, c)
        for i, j in enumerate(cj):
            out.append(
                {
                    **job_spec(B, name, j),
                    "note": "" if i == 0 else "only if the control before it is void",
                }
            )
        for j in score.main_jobs(c):
            out.append({**job_spec(B, name, j), "note": ""})
        for j in score.replacement_jobs(B, c):
            out.append({**job_spec(B, name, j), "note": "only as a replacement"})
    return out


# ---- reading what a run left ------------------------------------------------


def parse_offload_log(text: str) -> dict:
    out: dict = {"rc": None, "seconds": None, "commit": None, "markers": {}}
    m = re.findall(r"^--- rc=(\d+) seconds=(\d+)\s*$", text, re.M)
    if m:
        out["rc"], out["seconds"] = int(m[-1][0]), int(m[-1][1])
    m = re.search(r"^repo (\S+) commit ([0-9a-f]{40})\s*$", text, re.M)
    if m:
        out["commit"] = m.group(2)
    for name in ("HOST", "BUILD", "LOAD", "DONE"):
        out["markers"][name] = bool(re.search(rf"^{MARK}{name} ", text, re.M))
    m = re.search(
        rf"^{MARK}BEGIN chunk\.json [^\n]*\n(.*?)\n{MARK}END chunk\.json",
        text,
        re.M | re.S,
    )
    out["printed_chunk"] = m.group(1) if m else None
    out["printed_sha256"] = dict(
        (os.path.basename(a), b)
        for a, b in re.findall(
            rf"^{MARK}BEGIN report (\S+) sha256=([0-9a-f]{{64}})\s*$", text, re.M
        )
    )
    return out


def printed_exit_code(log: str) -> int | None:
    """The exit code in a chunk.json printed between the markers of a job
    log (the lines of `gh run view --log` carry a prefix)."""
    m = re.search(rf"{MARK}BEGIN chunk\.json[^\n]*\n[^\n]*?(\{{[^\n]*\}})", log)
    if not m:
        return None
    try:
        return int(json.loads(m.group(1))["exit_code"])
    except (ValueError, KeyError, TypeError):
        return None


def sha256(path: Path) -> str:
    return hashlib.sha256(path.read_bytes()).hexdigest()


# ---- the driver --------------------------------------------------------------


class Halt(Exception):
    """The driver cannot go on without a person."""


class Driver:
    def __init__(self, a: argparse.Namespace):
        self.a = a
        self.evidence = Path(a.evidence_dir).resolve()
        self.state_dir = Path(a.state_dir).resolve()
        self.B = json.loads((self.evidence / "bands.json").read_text())
        self.state_path = self.state_dir / "state.json"
        self.state: dict = {"version": 1, "jobs": {}, "stopped": {}}
        self.waiters: dict[str, subprocess.Popen] = {}
        self.infra = 0
        self.dispatched = 0
        self.signal: int | None = None
        self.scored: dict = {}
        self.lock = None

    # -- small things

    def log(self, msg: str) -> None:
        with open(self.state_dir / "driver.log", "a") as f:
            f.write(f"{utc()} {msg}\n")

    def say(self, msg: str) -> None:
        print(f"{utc()} {msg}", flush=True)
        self.log(msg)

    def save(self) -> None:
        atomic_write(
            self.state_path, json.dumps(self.state, indent=1, sort_keys=True) + "\n"
        )

    def key(self, spec: dict) -> str:
        return ("p:" if spec["plumbing"] else "") + f"{spec['campaign']}/{spec['job']}"

    def root(self, plumbing: bool) -> Path:
        return self.state_dir / self.a.plumbing_dir if plumbing else self.evidence

    def record_path(self, e: dict) -> Path:
        return self.root(e["plumbing"]) / e["campaign"] / "chunks" / f"{e['job']}.json"

    def in_flight(self) -> list[dict]:
        return [
            e
            for e in self.state["jobs"].values()
            if e["status"] in ("dispatching", "in_flight")
        ]

    def env(self, **more: str) -> dict:
        env = dict(os.environ)
        env.update(OFFLOAD_POLL=str(self.a.poll), OFFLOAD_CAP_WAIT="0", **more)
        return env

    def call(
        self, argv: list[str], env: dict | None = None, timeout: float = 900
    ) -> tuple[int, str, str]:
        """Run gh or offload; log its rc and stderr whatever they are."""
        t = time.time()
        try:
            p = subprocess.run(
                argv,
                capture_output=True,
                text=True,
                env=env,
                timeout=timeout,
                start_new_session=True,
            )
            rc, out, err = p.returncode, p.stdout, p.stderr
        except subprocess.TimeoutExpired:
            rc, out, err = 124, "", f"no answer in {timeout} s"
        except OSError as e:
            rc, out, err = 127, "", str(e)
        shown = " ".join(
            x if len(x) < 120 else x[:60] + f"...({len(x)} chars)" for x in argv
        )
        self.log(
            f"call rc={rc} in {time.time() - t:.1f} s: {shown}\n    stderr: {err.strip()[-2000:] or '(empty)'}"
        )
        return rc, out, err

    def failed(self, what: str) -> None:
        self.infra += 1
        self.say(f"infrastructure failure {self.infra} in a row: {what}")

    # -- the queue

    def rescore(self, name: str) -> dict:
        s = score.score_campaign(self.evidence, self.B, name)
        self.scored[name] = s
        if s["stop"] and name not in self.state["stopped"]:
            self.state["stopped"][name] = s["stop"]
            self.save()
            self.say(f"STOP {name}: " + " | ".join(s["stop"]))
        return s

    def wanted(self) -> list[dict]:
        """Jobs that should run next, in order."""
        if self.a.plumbing:
            specs = plan(self.B, True, self.a.only, self.a.plumbing_scripts)
            return [s for s in specs if not self.record_path(s).exists()]
        out = []
        for name in self.B["order"]:
            if self.a.only and name != self.a.only:
                continue
            s = self.scored.get(name) or self.rescore(name)
            if s["stop"] or name in self.state["stopped"]:
                continue
            ctl = s["control"]
            if ctl["needed"] and ctl["state"] != "caught":
                # No chunk runs before its campaign's control was caught.
                if ctl["state"] == "missing" and ctl["next_job"] is not None:
                    out.append(job_spec(self.B, name, ctl["next_job"]))
                continue
            out += [job_spec(self.B, name, j) for j in s["missing_jobs"]]
        return out

    def fill(self) -> str:
        """Dispatch while there is room. Returns `idle` when nothing is
        left to dispatch, `waiting` when something is but not now."""
        state = "idle"
        for spec in self.wanted():
            if self.signal or self.infra >= 3:
                return "waiting"
            if self.a.limit is not None and self.dispatched >= self.a.limit:
                return "idle"
            e = self.state["jobs"].get(self.key(spec))
            if e and e["status"] in ("dispatching", "in_flight"):
                continue
            if e and e["status"] == "done":
                raise Halt(
                    f"{self.key(spec)} is done in the state file but its record {self.record_path(e)} is missing"
                )
            state = "waiting"
            if len(self.in_flight()) >= self.a.max_in_flight:
                return state
            if e and e.get("next_try", 0) > time.time():
                continue
            if not self.dispatch(spec, e):
                return state
        return state

    def dispatch(self, spec: dict, e: dict | None) -> bool:
        key = self.key(spec)
        if self.record_path(spec).exists():
            raise Halt(f"{key} already has a record; a job is never run twice")
        if len(self.in_flight()) >= self.a.max_in_flight:
            raise Halt("in-flight cap reached at dispatch")
        script = render(self.B, spec)
        pdir = self.state_dir / "payload"
        pdir.mkdir(parents=True, exist_ok=True)
        pfile = pdir / (key.replace("/", "-").replace(":", "-") + ".sh")
        pfile.write_bytes(script)
        cmd = command(script)
        # What the runner will decode must be the file, byte for byte.
        decoded = pfile.with_suffix(".decoded")
        decoded.write_bytes(gzip.decompress(base64.b64decode(cmd.split()[1])))
        if (
            not script
            or subprocess.run(["cmp", "-s", str(pfile), str(decoded)]).returncode != 0
        ):
            raise Halt(f"the encoded payload of {key} does not decode to {pfile}")
        e = e or {**spec, "key": key, "attempts": []}
        e.update(
            status="dispatching",
            run_id=None,
            phase="wait",
            collect_failures=0,
            next_try=0,
            dispatching_since=utc(),
        )
        self.state["jobs"][key] = e
        self.save()
        rc, out, err = self.call(
            offload_argv(self.B, spec, self.a.offload, cmd),
            self.env(CAMPAIGN_JOB_KEY=key),
            timeout=600,
        )
        m = re.search(r"/actions/runs/(\d+)", out)
        if rc == 0 and m:
            e.update(status="in_flight", run_id=int(m.group(1)), dispatched_utc=utc())
            e.pop("dispatching_since", None)
            self.save()
            self.infra = 0
            self.dispatched += 1
            self.say(f"dispatched {key} (seed {spec['seed']}) as run {e['run_id']}")
            self.watch(e)
            return True
        if (
            "dispatched but could not find run" in err
            or (rc == 0 and not m)
            or rc in (124, 129, 130, 143)
        ):
            # A run may exist that the state file cannot name.
            self.save()
            raise Halt(
                f"the dispatch of {key} ended with rc {rc} and no run id; find its run in {OFFLOAD_REPO} and `adopt {key} RUN_ID`, or `forget {key}` if there is none"
            )
        e.update(
            status="retry" if e["attempts"] else "new",
            next_try=time.time() + self.a.retry_wait,
        )
        e.pop("dispatching_since", None)
        self.save()
        if rc == 75:
            self.say(
                f"offload is at its cap; {key} is tried again in {self.a.retry_wait:g} s"
            )
        else:
            self.failed(f"offload -n for {key} exited {rc}")
        return False

    # -- waiting and collecting

    def watch(self, e: dict) -> None:
        wdir = self.state_dir / "wait"
        wdir.mkdir(parents=True, exist_ok=True)
        log = open(wdir / f"{e['run_id']}.log", "a")
        p = subprocess.Popen(
            [self.a.offload, "wait", str(e["run_id"])],
            stdout=log,
            stderr=subprocess.STDOUT,
            env=self.env(),
            start_new_session=True,
        )
        log.close()
        self.waiters[e["key"]] = p
        self.log(f"watching run {e['run_id']} for {e['key']} (pid {p.pid})")

    def reap(self) -> None:
        for key, p in list(self.waiters.items()):
            rc = p.poll()
            if rc is None:
                continue
            del self.waiters[key]
            e = self.state["jobs"][key]
            tail = ""
            try:
                tail = (
                    (self.state_dir / "wait" / f"{e['run_id']}.log")
                    .read_text(errors="replace")
                    .strip()[-600:]
                )
            except OSError:
                pass
            self.log(
                f"call rc={rc}: offload wait {e['run_id']} ({key})\n    output tail: {tail or '(empty)'}"
            )
            if rc < 0 or rc in (2, 70):
                # The watcher itself failed (status checks, or its own download).
                e.update(phase="check", next_try=time.time() + self.a.retry_wait)
                self.save()
                self.failed(f"offload wait {e['run_id']} exited {rc}")
                continue
            e["phase"] = "collect"
            self.save()
            self.collect(e)

    def due(self) -> None:
        """Jobs in flight with no watcher: check, watch or collect them."""
        for e in self.in_flight():
            if (
                e["status"] != "in_flight"
                or e["key"] in self.waiters
                or e.get("next_try", 0) > time.time()
            ):
                continue
            if self.signal or self.infra >= 3:
                return
            if e["phase"] == "check":
                rc, out, _ = self.call(
                    [
                        self.a.gh,
                        "run",
                        "view",
                        str(e["run_id"]),
                        "-R",
                        OFFLOAD_REPO,
                        "--json",
                        "status,conclusion",
                    ]
                )
                try:
                    done = rc == 0 and json.loads(out)["status"] == "completed"
                except (ValueError, KeyError):
                    done, rc = False, rc or 1
                if rc != 0:
                    e["next_try"] = time.time() + self.a.retry_wait
                    self.save()
                    self.failed(f"gh run view {e['run_id']} exited {rc}")
                    continue
                self.infra = 0
                e["phase"] = "collect" if done else "wait"
                self.save()
            if e["phase"] == "wait":
                self.watch(e)
            else:
                self.collect(e)

    def collect(self, e: dict) -> None:
        run = e["run_id"]
        ddir = self.state_dir / "dl"
        ddir.mkdir(parents=True, exist_ok=True)
        # Its own fresh directory, never the one offload shares between sessions.
        dl = Path(
            tempfile.mkdtemp(
                prefix=e["key"].replace("/", "-").replace(":", "-") + f"-{run}.",
                dir=ddir,
            )
        )
        rc, _, err = self.call(
            [self.a.gh, "run", "download", str(run), "-R", OFFLOAD_REPO, "-D", str(dl)]
        )
        logs = sorted(dl.rglob("offload.log"))
        if rc != 0 and "no valid artifacts found" in err:
            # gh's answer for a run that uploaded nothing: not a failed call.
            self.infra = 0
            return self.from_log(e, dl)
        if rc != 0 or len(logs) != 1:
            shutil.rmtree(dl, ignore_errors=True)
            e["collect_failures"] += 1
            e["next_try"] = time.time() + self.a.retry_wait
            self.save()
            self.failed(
                f"gh run download {run} exited {rc} with {len(logs)} offload.log"
            )
            return
        self.infra = 0
        art = logs[0].parent
        log = parse_offload_log(logs[0].read_text(errors="replace"))
        try:
            oj = json.loads((art / "offload.json").read_text())
        except (OSError, ValueError):
            oj = {}
        off = {
            "repo": OFFLOAD_REPO,
            "run_id": run,
            "url": f"https://github.com/{OFFLOAD_REPO}/actions/runs/{run}",
            "rc": log["rc"],
            "rc_offload_json": oj.get("rc"),
            "seconds": log["seconds"],
            "commit": log["commit"] or oj.get("commit"),
            "runner_label": self.B["runner_label"],
            "minutes_limit": e["minutes"],
        }
        try:
            runner = json.loads((art / "job.json").read_text())
        except (OSError, ValueError):
            runner = None
        src = art / e["dir"]
        names = self.verdict_files(e, src, log, runner)
        if names is None:
            started = log["markers"]["LOAD"]
            timed_out = log["rc"] in (124, 137)
            why = f"rc {log['rc']}, no verdict in the artifact" + (
                "; the load had started" if started else "; the load had not started"
            )
            # The artifact came back, so the runner did not go away: a chunk
            # whose command exited non-zero after its load began with no
            # report is a failed chunk ("no report", "another non-zero
            # exit"), never a void. The rc goes where score.py reads an exit
            # code with no verdict file.
            printed = None
            if (
                started
                and not timed_out
                and e["kind"] in ("chunk", "control")
                and isinstance(log["rc"], int)
                and log["rc"] != 0
            ):
                printed = log["rc"]
                why += f"; the artifact came back, so exit {printed} fails the chunk"
            return self.no_verdict(e, off, runner, why, started, timed_out, printed)
        checks = {"markers": log["markers"]}
        if (src / "chunk.json").is_file():
            checks["printed_chunk_json_matches"] = (
                log["printed_chunk"] == (src / "chunk.json").read_text().strip()
            )
        checks["printed_report_sha256_matches"] = all(
            log["printed_sha256"].get(n) == sha256(src / n)
            for n in names
            if n[:1].isdigit() or n.startswith("negative-")
        )
        kept = sorted(
            str(p.relative_to(art))
            for p in art.rglob("*")
            if p.is_file() and not (p.parent == src and p.name in names)
        )
        self.write_record(
            e,
            off,
            runner,
            src,
            names,
            None,
            {"log_checks": checks, "artifact_files_not_copied": kept},
        )

    def verdict_files(
        self, e: dict, src: Path, log: dict, runner: dict | None
    ) -> list[str] | None:
        """The raw files that make this job's verdict, or None if the run
        gave none."""
        if log["rc"] is None or runner is None or not src.is_dir():
            return None
        if e["kind"] in ("chunk", "control"):
            try:
                json.loads((src / "chunk.json").read_text())["exit_code"]
            except (OSError, ValueError, KeyError, TypeError):
                return None
            names = ["chunk.json"] + sorted(p.name for p in src.glob("[0-9]*.json"))
            return names + (
                ["resources.log"] if (src / "resources.log").is_file() else []
            )
        if e["kind"] == "sweep":
            if not log["markers"]["DONE"]:
                return None
            return ["raft-sweep.jsonl"] if (src / "raft-sweep.jsonl").is_file() else []
        names = sorted(p.name for p in src.glob("negative-*.json"))
        bugs = self.B["campaigns"][e["campaign"]]["control"]["bugs"]
        return names if any(f"negative-{b}.json" in names for b in bugs) else None

    def from_log(self, e: dict, dl: Path) -> None:
        """The artifact cannot be had: read the job log for a printed verdict."""
        rc, out, _ = self.call(
            [self.a.gh, "run", "view", str(e["run_id"]), "-R", OFFLOAD_REPO, "--log"]
        )
        if rc != 0:
            shutil.rmtree(dl, ignore_errors=True)
            e["next_try"] = time.time() + self.a.retry_wait
            self.save()
            self.failed(f"gh run view --log {e['run_id']} exited {rc}")
            return
        self.infra = 0
        (dl / "run.log").write_text(out)
        printed = printed_exit_code(out)
        started = f"{MARK}LOAD " in out
        if printed is None and e["kind"] in ("sweep", "script-control"):
            # These jobs print no chunk.json; their last line carries the rc.
            m = re.search(rf"{MARK}DONE rc=(\d+)", out)
            printed = int(m.group(1)) if m else None
        off = {
            "repo": OFFLOAD_REPO,
            "run_id": e["run_id"],
            "url": f"https://github.com/{OFFLOAD_REPO}/actions/runs/{e['run_id']}",
            "rc": None,
            "commit": None,
            "runner_label": self.B["runner_label"],
            "minutes_limit": e["minutes"],
        }
        why = (
            "the run left no artifact"
            + (
                f"; the job log prints a verdict with exit code {printed}"
                if printed is not None
                else "; the job log prints no verdict"
            )
            + ("; the load had started" if started else "; the load had not started")
        )
        self.no_verdict(e, off, None, why, started, False, printed)

    def no_verdict(
        self,
        e: dict,
        off: dict,
        runner: dict | None,
        why: str,
        started: bool,
        timed_out: bool,
        printed: int | None,
    ) -> None:
        e["attempts"].append(
            {
                "run_id": e["run_id"],
                "utc": utc(),
                "outcome": why,
                "load_started": started,
                "rc": off.get("rc"),
            }
        )
        again = (
            (not started or e["kind"] in ("sweep", "script-control"))
            and not timed_out
            and printed is None
        )
        if again and len(e["attempts"]) < self.B["max_attempts"]:
            e.update(status="retry", run_id=None, next_try=0)
            self.save()
            self.say(
                f"{e['key']}: run {off['run_id']} gave no verdict ({why}); the same job runs again (attempt {len(e['attempts']) + 1} of {self.B['max_attempts']})"
            )
            return
        nv = {
            "reason": why,
            "load_started": started,
            "timed_out": timed_out,
            "printed_exit_code": printed,
        }
        self.write_record(e, off, runner, None, None, nv, {})

    def write_record(
        self,
        e: dict,
        off: dict,
        runner: dict | None,
        src: Path | None,
        names: list[str] | None,
        nv: dict | None,
        extra: dict,
    ) -> None:
        final = self.record_path(e)
        cdir = final.parent
        cdir.mkdir(parents=True, exist_ok=True)
        if final.exists():
            raise Halt(f"{final} exists; a job is never collected twice")
        files = None
        if names is not None:
            dest = cdir / e["dir"]
            if dest.exists():
                shutil.rmtree(
                    dest
                )  # left by a write that was cut short before its record
            tmp = cdir / f".tmp-{e['job']}-{os.getpid()}"
            shutil.rmtree(tmp, ignore_errors=True)
            tmp.mkdir()
            raw = {}
            for n in names:
                shutil.copyfile(src / n, tmp / n)
                raw[n] = {"sha256": sha256(tmp / n), "bytes": (tmp / n).stat().st_size}
            os.rename(tmp, dest)
            files = {"dir": e["dir"], "raw": raw}
        chunk = None
        if files and "chunk.json" in files["raw"]:
            chunk = json.loads((cdir / e["dir"] / "chunk.json").read_text())
        if nv is None:
            e["attempts"].append(
                {
                    "run_id": e["run_id"],
                    "utc": utc(),
                    "outcome": "verdict",
                    "rc": off.get("rc"),
                }
            )
        rec = {
            "schema": score.SCHEMA,
            "campaign": e["campaign"],
            "job": e["job"],
            "kind": e["kind"],
            "plumbing": e["plumbing"],
            "planned": {"seed": e["seed"], "secs": e["secs"]},
            "offload": off,
            "attempts": e["attempts"],
            "runner": runner,
            "chunk": chunk,
            "files": files,
            "no_verdict": nv,
            "collected_utc": utc(),
            **extra,
        }
        atomic_write(final, json.dumps(rec, indent=1) + "\n")
        e.update(status="done")
        self.save()
        self.write_runs(e)
        if e["plumbing"]:
            self.say(
                f"{e['key']}: run {off['run_id']} collected (plumbing), rc {off.get('rc')}"
            )
            return
        s = self.rescore(e["campaign"])
        cls = s["classes"].get(str(e["job"]))
        self.say(
            f"{e['key']}: run {off['run_id']} collected, rc {off.get('rc')}, class {cls}; {e['campaign']} has {s['totals']['chunks_counted']} of {s['totals']['chunks_planned']} counted"
        )

    def write_runs(self, e: dict) -> None:
        """runs.json: every job of the campaign with its offload run ids."""
        cdir = self.record_path(e).parent
        jobs = []
        for p in sorted(cdir.glob("[0-9]*.json"), key=lambda p: int(p.stem)):
            r = json.loads(p.read_text())
            jobs.append(
                {
                    "job": r["job"],
                    "kind": r["kind"],
                    "seed": r["planned"]["seed"],
                    "offload_run_id": r["offload"]["run_id"],
                    "rc": r["offload"].get("rc"),
                    "attempt_run_ids": [a["run_id"] for a in r["attempts"]],
                }
            )
        doc = {
            "campaign": e["campaign"],
            "commit": self.B["commit"],
            "runner_label": self.B["runner_label"],
            "offload_repo": OFFLOAD_REPO,
            "jobs": jobs,
        }
        atomic_write(cdir.parent / "runs.json", json.dumps(doc, indent=1) + "\n")

    # -- the loop

    def on_signal(self, signum, _frame) -> None:
        self.signal = signum

    def stop_waiters(self) -> None:
        for p in self.waiters.values():
            try:
                os.killpg(p.pid, signal.SIGTERM)
            except OSError:
                pass
        end = time.time() + 5
        for p in self.waiters.values():
            try:
                p.wait(max(0.1, end - time.time()))
            except subprocess.TimeoutExpired:
                try:
                    os.killpg(p.pid, signal.SIGKILL)
                except OSError:
                    pass
                p.wait()
        self.waiters.clear()

    def run(self) -> int:
        self.state_dir.mkdir(parents=True, exist_ok=True)
        self.lock = open(self.state_dir / "driver.lock", "w")
        try:
            fcntl.flock(self.lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except OSError:
            print(
                "another campaign_rerun.py run holds this state directory",
                file=sys.stderr,
            )
            return 3
        if self.state_path.exists():
            self.state = json.loads(self.state_path.read_text())
        for root in (self.evidence, self.root(True)):
            for tmp in root.glob("*/chunks/.tmp-*"):
                shutil.rmtree(tmp) if tmp.is_dir() else tmp.unlink()
        old = {
            s: signal.signal(s, self.on_signal) for s in (signal.SIGINT, signal.SIGTERM)
        }
        self.say(
            f"run: plumbing={self.a.plumbing} only={self.a.only} limit={self.a.limit} max-in-flight={self.a.max_in_flight}; {len(self.in_flight())} in flight from before"
        )
        code = 0
        try:
            stuck = [e["key"] for e in self.in_flight() if e["status"] == "dispatching"]
            if stuck:
                raise Halt(
                    f"{stuck} were being dispatched when an earlier run ended; settle each with `adopt KEY RUN_ID` or `forget KEY`"
                )
            while True:
                self.reap()
                if self.signal or self.infra >= 3:
                    break
                self.due()
                state = self.fill()
                if self.signal or self.infra >= 3:
                    break
                if state == "idle" and not self.in_flight():
                    break
                time.sleep(self.a.tick)
        except Halt as h:
            self.say(f"HALT: {h}")
            code = 3
        finally:
            self.stop_waiters()
            self.save()
            for s, h in old.items():
                signal.signal(s, h)
            fcntl.flock(self.lock, fcntl.LOCK_UN)
            self.lock.close()
        if code == 0 and self.signal:
            self.say(
                f"stopped by signal {self.signal}; {len(self.in_flight())} in flight are kept in the state file"
            )
            code = 128 + self.signal
        elif code == 0 and self.infra >= 3:
            self.say(
                "stopped after 3 infrastructure failures in a row; run again to resume"
            )
            code = 70
        elif (
            code == 0
            and not self.a.plumbing
            and any(
                n in self.state["stopped"]
                for n in self.B["order"]
                if not self.a.only or n == self.a.only
            )
        ):
            code = 1
        if self.a.plumbing and code == 0:
            print(plumbing_report(self.B, self.root(True)), end="")
        self.say(f"run ends with exit code {code}")
        return code


def plumbing_report(B: dict, root: Path) -> str:
    """What the plumbing run proved, and nothing about throughput."""
    lines = [f"plumbing results under {root} (read for plumbing only):"]
    extra = [
        s
        for s in plan(B, True, None, True)
        if (root / s["campaign"] / "chunks" / f"{s['job']}.json").exists()
    ]
    for spec in plan(B, True, None) + extra:
        p = root / spec["campaign"] / "chunks" / f"{spec['job']}.json"
        if not p.exists():
            lines.append(
                f"  {spec['campaign']}/{spec['job']} ({spec['kind']}): no record"
            )
            continue
        r = json.loads(p.read_text())
        cls = score.classify(
            B, spec["campaign"], spec["job"], score.load_job(p.parent, p)
        )
        ck = r.get("log_checks") or {}
        ch = r.get("chunk") or {}
        files = sorted((r.get("files") or {}).get("raw", {}))
        lines.append(
            f"  {spec['campaign']}/{spec['job']} ({spec['kind']}): run {r['offload']['run_id']}, command rc {r['offload'].get('rc')}, "
            f"jepsen exit {ch.get('exit_code')}, seed as sent {ch.get('seed') == spec['seed']}, duration as sent {ch.get('duration_s') == spec['secs']}, "
            f"files {files}, markers {ck.get('markers')}, printed chunk.json matches {ck.get('printed_chunk_json_matches')}, "
            f"printed report hashes match {ck.get('printed_report_sha256_matches')}, runner {(r.get('runner') or {}).get('image')} {(r.get('runner') or {}).get('rustc')}, "
            f"build {(r.get('runner') or {}).get('build_seconds')} s, job {r['offload'].get('seconds')} s; scored {cls['class']} ({'; '.join(cls['reasons'][:2])})"
        )
    return "\n".join(lines) + "\n"


# ---- command line ------------------------------------------------------------


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    ap.add_argument(
        "--evidence-dir",
        default=str(FROZEN),
        help="where bands.json is and chunks are written",
    )
    ap.add_argument(
        "--state-dir", default=os.environ.get("CAMPAIGN_STATE_DIR", str(DEFAULT_STATE))
    )
    sub = ap.add_subparsers(dest="cmd", required=True)
    p = sub.add_parser("plan")
    p.add_argument("--plumbing", action="store_true")
    p.add_argument("--plumbing-scripts", action="store_true")
    p.add_argument("--only")
    p.add_argument("--full", action="store_true")
    p = sub.add_parser("payload")
    p.add_argument("campaign")
    p.add_argument("job", type=int)
    p.add_argument("--plumbing", action="store_true")
    p = sub.add_parser("run")
    p.add_argument("--max-in-flight", type=int, required=True)
    p.add_argument("--only")
    p.add_argument("--limit", type=int)
    p.add_argument("--plumbing", action="store_true")
    p.add_argument(
        "--plumbing-scripts",
        action="store_true",
        help="plumbing for the sweep and the txn script control only",
    )
    p.add_argument("--plumbing-dir", default="plumbing")
    p.add_argument(
        "--offload", default=os.environ.get("CAMPAIGN_OFFLOAD", str(DEFAULT_OFFLOAD))
    )
    p.add_argument("--gh", default=os.environ.get("CAMPAIGN_GH", "gh"))
    p.add_argument(
        "--poll", type=int, default=300, help="OFFLOAD_POLL for the watchers, seconds"
    )
    p.add_argument(
        "--retry-wait",
        type=float,
        default=300.0,
        help="seconds before a refused dispatch or a failed download is tried again",
    )
    p.add_argument(
        "--tick",
        type=float,
        default=5.0,
        help="seconds between looks at the local watchers",
    )
    sub.add_parser("status")
    p = sub.add_parser("adopt")
    p.add_argument("key")
    p.add_argument("run_id", type=int)
    p = sub.add_parser("forget")
    p.add_argument("key")
    sub.add_parser("derive-bands")
    sub.add_parser("doc-tables")
    a = ap.parse_args(argv)
    if getattr(a, "plumbing_scripts", False):
        a.plumbing = True

    if a.cmd == "derive-bands":
        print(json.dumps(derive_bands(), indent=1))
        return 0
    B = json.loads((Path(a.evidence_dir) / "bands.json").read_text())
    if a.cmd == "doc-tables":
        for name, text in doc_tables(B).items():
            print(f"<!-- {name} -->\n{text}")
        return 0
    if a.cmd == "plan":
        if a.only and a.only not in B["campaigns"]:
            raise SystemExit(f"no campaign {a.only}")
        for s in plan(B, a.plumbing, a.only, a.plumbing_scripts):
            script = render(B, s)
            cmd = command(script)
            if not a.full:
                cmd = cmd.replace(
                    encode(script),
                    f"<gzip+base64 of the job script, sha256 {hashlib.sha256(script).hexdigest()}>",
                )
            argv_ = offload_argv(B, s, "offload", cmd)
            note = f" ({s['note']})" if s.get("note") else ""
            print(
                f"{s['campaign']}\tjob {s['job']}\t{s['kind']}{note}\tseed {s['seed']}\t{' '.join(argv_[:-1])} '{argv_[-1]}'"
            )
        return 0
    if a.cmd == "payload":
        sys.stdout.write(render(B, job_spec(B, a.campaign, a.job, a.plumbing)).decode())
        return 0
    if a.cmd == "run":
        if a.max_in_flight < 1 or a.max_in_flight > 2:
            raise SystemExit(
                "--max-in-flight must be 1 or 2: this lane may have at most 2 jobs in flight"
            )
        if a.only and a.only not in B["campaigns"]:
            raise SystemExit(f"no campaign {a.only}")
        if a.poll < 300:
            raise SystemExit(
                "--poll under 300 s is not allowed: GitHub is polled at most every 5 minutes per watcher"
            )
        return Driver(a).run()
    state_path = Path(a.state_dir) / "state.json"
    state = (
        json.loads(state_path.read_text())
        if state_path.exists()
        else {"version": 1, "jobs": {}, "stopped": {}}
    )
    if a.cmd == "status":
        by: dict = {}
        for e in state["jobs"].values():
            by.setdefault(e["status"], []).append(e)
        print(f"state file {state_path}")
        for st, es in sorted(by.items()):
            print(
                f"  {st}: {len(es)}"
                + (
                    ""
                    if st == "done"
                    else " "
                    + ", ".join(f"{e['key']} (run {e.get('run_id')})" for e in es)
                )
            )
        for name, why in state["stopped"].items():
            print(f"  STOPPED {name}: " + " | ".join(why))
        return 0
    e = state["jobs"].get(a.key)
    if not e or e["status"] != "dispatching":
        raise SystemExit(f"{a.key} is not a job whose dispatch was interrupted")
    if a.cmd == "adopt":
        e.update(
            status="in_flight", run_id=a.run_id, phase="check", dispatched_utc=utc()
        )
    else:
        e.update(status="retry" if e["attempts"] else "new", run_id=None)
    e.pop("dispatching_since", None)
    atomic_write(state_path, json.dumps(state, indent=1, sort_keys=True) + "\n")
    print(f"{a.key}: {e['status']}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
