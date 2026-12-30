#!/usr/bin/env python3
"""Score the 2026-12-30 rerun of the fault campaigns against prediction.md.

Usage: python3 -I -B score.py [--dir DIR] [--out FILE] [--quiet]

Reads only DIR/bands.json (the prediction's constants; DIR defaults to this
file's directory) and the chunk files the driver (scripts/campaign_rerun.py)
wrote under DIR/<campaign>/chunks/:

  <job>.json                          the job's record: its offload run id and
                                      rc, the runner's own job.json (under
                                      "runner"), and the sha256 of each raw
                                      file below
  campaign-<mode>-job<J>-chunk0/      a chunk as the runner wrote it:
                                      chunk.json, <ts>.json (the jepsen
                                      report), resources.log
  negative-control-job<J>/            the same for a control chunk
  txn-negative-controls-job<J>/       scripts/negative-controls.sh's reports
  sweep-job<J>/                       raft-sweep.jsonl as the test wrote it

Writes scored.json (--out) and prints one verdict per campaign: every
must-be-0 item, each band held or missed, the control, voids, totals.

A job's class:
  pass       a planned chunk that ran as planned and that every check passed
  violation  a checker found something (exit 1 or 2, or any of the report's
             own findings); one stops the campaign
  undecided  the linearizability search ran out of budget; stops the campaign
  failed     any other non-zero exit, a missing report, a command that timed
             out with no verdict; stops the campaign
  invalid    jepsen exit 4, a node problem, or a resource sample with a node
             missing outside its kill windows: the load does not count and a
             replacement seed runs; the third stops the campaign
  void       not a scored chunk: the runner gave no verdict after the load
             began, or the files are not the planned shape (duration, seed,
             nemesis, build, commit, runner label). A replacement seed runs.
  caught / missed   a negative control
  error      the files contradict each other (hash, job number, duplicate
             seed, an unplanned job)

A campaign is `passed` only when every planned chunk (or its replacement)
is there and passed, every must-be-0 item is 0, the control was caught and
the voids are within the tolerance. A missing chunk makes it `incomplete`.
Bands are scored separately and never turn a failed campaign into a pass.

The rules of scripts/campaign_summary.py (is_bad, fault_type),
scripts/nemesis_counts.py (kind) and scripts/campaign_node_check.py (the
reported-start check) are restated here, so that a later change to those
scripts cannot move this score; scripts/test_campaign_rerun.py fails if
the two disagree.
"""

from __future__ import annotations

import hashlib
import json
import statistics
import sys
from pathlib import Path

HERE = Path(__file__).resolve().parent
SCHEMA = 1
STOP_CLASSES = ("violation", "undecided", "failed", "missed", "error")

# ---- rules restated from scripts/ (pinned by the test) ---------------------

FAULT_STARTS = [
    ("kill", "kill -9 node"),
    ("pause", "SIGSTOP node"),
    ("partition", "isolate node"),
    ("stall", "disk stall"),
    ("learner", "as a learner"),
    ("skew", "clock of node"),
    ("split", "split shard"),
    ("merge", "merge shard"),
    ("split_failed", "split at"),
    ("merge_failed", "merge into shard"),
]
NEM_FAULT = ("kill -9 ", "SIGSTOP ", "isolate ", "disk stall ")
NEM_RECOVERY = ("restart ", "SIGCONT ", "heal partition", "stall off ")
NEM_CLOCK = "clock of node "
NEM_SKIPPED = "not stepped: paused"
NODE_SLACK_S = 1.0


def fault_type(action: str) -> str | None:
    if "not stepped" in action:
        return None
    for kind, marker in FAULT_STARTS:
        if marker in action:
            return kind
    return None


def nemesis_kind(action: str) -> str:
    if action.startswith(NEM_CLOCK) and not action.endswith(NEM_SKIPPED):
        return "fault"
    if action.startswith(NEM_FAULT):
        return "fault"
    if action.startswith(NEM_RECOVERY):
        return "recovery"
    return "other"


def is_bad(d: dict) -> bool:
    t = d.get("txn") or {}
    return bool(
        d.get("linearizable", True) is False
        or d.get("violation") is not None
        or d.get("checkers_agree") is False
        or d.get("sanity_failures")
        or d.get("final_state_mismatch")
        or t.get("problems")
        or t.get("si_violation") is not None
    )


def node_check(report: dict, duration_s: float, resources: str) -> list[str]:
    """Resource samples with a node missing outside its kill windows, with
    the load's start as the report gives it (started_epoch_ms)."""
    samples: list[tuple[int, set[str]]] = []
    for line in resources.splitlines():
        if line.startswith("== "):
            samples.append((int(line.split()[1]), set()))
        elif line.startswith("rss ") and samples:
            samples[-1][1].add(line.split()[2])
    p = report.get("params") or {}
    nodes = p.get("nodes", 3) + (1 if "learner" in (p.get("nemesis") or []) else 0)
    windows: dict[str, list[tuple[float, float]]] = {}
    for i in range(1, nodes + 1):
        w, killed = [], None
        for e in report.get("nemesis_schedule", []):
            if not isinstance(e, dict):
                continue
            t = e["at_ms"] / 1000
            if e["action"] == f"kill -9 node {i}":
                killed = t
            elif e["action"] == f"restart node {i}" and killed is not None:
                w.append((killed, t))
                killed = None
        if killed is not None:
            w.append((killed, float("inf")))
        windows[f"n{i}"] = w
    start = report["started_epoch_ms"] / 1000 - 0.5
    misses = []
    for t, present in samples:
        rel = t - start
        if rel < 0 or rel > duration_s + NODE_SLACK_S:
            continue
        for n, w in windows.items():
            if n in present:
                continue
            if not any(a - NODE_SLACK_S <= rel <= b + NODE_SLACK_S for a, b in w):
                misses.append(f"{n} at {rel:.0f} s")
    return misses


# ---- the plan: which jobs exist and which seed each has --------------------


def load_bands(root: Path) -> dict:
    return json.loads((root / "bands.json").read_text())


def band(b: dict) -> tuple[float, float]:
    return b["low"], b["high"]


def seed_for(B: dict, name: str, job: int) -> int:
    """The seed rule: a campaign's base plus 1000 per job index."""
    return B["campaigns"][name]["seed_base"] + job * B["seed_step"]


def main_jobs(c: dict) -> list[int]:
    return list(range(c["runs"] if c["kind"] == "sweep" else c["chunks"]))


def replacement_jobs(B: dict, c: dict) -> list[int]:
    return [B["replacement_first_job"] + i for i in range(c.get("replacements", 0))]


def control_jobs(B: dict, c: dict) -> list[int]:
    return list(B["control_jobs"]) if c.get("control") else []


def job_kind(B: dict, c: dict, job: int) -> str | None:
    if job in control_jobs(B, c):
        return "script-control" if c["control"]["kind"] == "script" else "control"
    if job in main_jobs(c) or job in replacement_jobs(B, c):
        return "sweep" if c["kind"] == "sweep" else "chunk"
    return None


def raw_dir(c: dict, kind: str, job: int) -> str:
    if kind == "chunk":
        return f"campaign-{c['mode']}-job{job}-chunk0"
    if kind == "control":
        return f"negative-control-job{job}"
    if kind == "script-control":
        return f"txn-negative-controls-job{job}"
    return f"sweep-job{job}"


# ---- reading one job --------------------------------------------------------


def sha256(path: Path) -> str:
    return hashlib.sha256(path.read_bytes()).hexdigest()


def load_job(cdir: Path, path: Path) -> dict:
    """A job's record and the raw files it names, hashes checked."""
    L: dict = {"record": None, "errors": [], "raw": {}, "text": {}}
    try:
        rec = json.loads(path.read_text())
    except (OSError, ValueError) as e:
        L["errors"].append(f"{path.name}: unreadable record ({e})")
        return L
    if not isinstance(rec, dict) or rec.get("schema") != SCHEMA:
        L["errors"].append(f"{path.name}: not a schema-{SCHEMA} record")
        return L
    L["record"] = rec
    files = rec.get("files")
    if not files:
        return L
    d = cdir / files["dir"]
    for name, meta in sorted(files["raw"].items()):
        f = d / name
        if not f.is_file():
            L["errors"].append(
                f"{files['dir']}/{name}: named in the record, not on disk"
            )
            continue
        if sha256(f) != meta["sha256"]:
            L["errors"].append(f"{files['dir']}/{name}: sha256 differs from the record")
            continue
        if name.endswith(".json") or name.endswith(".jsonl"):
            try:
                text = f.read_text()
                L["raw"][name] = (
                    [json.loads(x) for x in text.splitlines() if x.strip()]
                    if name.endswith(".jsonl")
                    else json.loads(text)
                )
            except ValueError as e:
                L["errors"].append(f"{files['dir']}/{name}: not JSON ({e})")
        else:
            L["text"][name] = f.read_text(errors="replace")
    if d.is_dir():
        extra = sorted(p.name for p in d.iterdir() if p.name not in files["raw"])
        if extra:
            L["errors"].append(
                f"{files['dir']}: files the record does not name: {extra}"
            )
    return L


def reports_of(L: dict) -> list[dict]:
    return [
        v
        for k, v in sorted(L["raw"].items())
        if k[:1].isdigit() and k.endswith(".json")
    ]


# ---- classifying one job ----------------------------------------------------


def measures(c: dict, chunk: dict, r: dict) -> dict:
    m: dict = {"wall_s": chunk.get("wall_s"), "duration_s": chunk.get("duration_s")}
    rss = chunk.get("peak_rss_mb") or {}
    m["node_peak_rss_mb"] = max(rss.values()) if rss else None
    kinds = {
        k: 0 for k in ("kill", "pause", "partition", "stall", "skew", "split", "merge")
    }
    kinds.update(split_failed=0, merge_failed=0)
    nk = {"fault": 0, "recovery": 0, "other": 0}
    sched = r.get("nemesis_schedule") or []
    for e in sched:
        a = e.get("action", "") if isinstance(e, dict) else ""
        k = fault_type(a)
        if k in kinds:
            kinds[k] += 1
        nk[nemesis_kind(a)] += 1
    m.update(kinds)
    m["faults"], m["recoveries"], m["other"], m["events"] = (
        nk["fault"],
        nk["recovery"],
        nk["other"],
        len(sched),
    )
    s = r.get("stats") or {}
    for k in (
        "txn_committed",
        "txn_conflicts",
        "txn_audits",
        "writes_ok",
        "reads_ok",
        "writes_unresponded",
        "reads_unresponded",
    ):
        m[k] = s.get(k, 0)
    m["committed"] = m["txn_committed"]
    m["history_events"] = r.get("history_len", 0)
    m["conflicts_per_commit"] = (
        m["txn_conflicts"] / m["txn_committed"] if m["txn_committed"] else None
    )
    m["check_seconds"] = (r.get("checker") or {}).get("seconds")
    m["jepsen_peak_rss_mb"] = (r.get("checker") or {}).get("peak_rss_mb_after")
    o = r.get("oracle") or {}
    m["lost_writes"] = o.get("lost_writes", 0) or 0
    m["apply_errors"] = r.get("apply_errors", 0) or 0
    m["node_problems"] = len(r.get("node_problems") or [])
    return m


def findings(c: dict, r: dict) -> list[str]:
    """What a checker found in one report (a violation, not a shortfall)."""
    why = []
    if r.get("linearizable") is False:
        why.append("not linearizable")
    if r.get("violation") is not None:
        why.append("the report records a violation")
    if r.get("checkers_agree") is False:
        why.append("search, oracle and zone test disagree")
    if r.get("final_state_mismatch"):
        why.append("final state differs between nodes")
    o = r.get("oracle") or {}
    for k in ("absent_reads", "stale_reads", "lost_writes"):
        if o.get(k):
            why.append(f"oracle: {o[k]} {k.replace('_', ' ')}")
    if r.get("apply_errors"):
        why.append(f"{r['apply_errors']} apply errors")
    t = r.get("txn") or {}
    if t.get("problems"):
        why.append(f"{len(t['problems'])} audit problems")
    if t.get("si_violation") is not None:
        why.append("snapshot isolation violated")
    if c["report_mode"] == "txn" and t.get("final_total") != t.get("expected_total"):
        why.append(f"final total {t.get('final_total')} of {t.get('expected_total')}")
    return why


def shape_problems(
    B: dict, c: dict, name: str, job: int, control: bool, chunk: dict, reports: list
) -> list[str]:
    """Why these files are not the planned chunk (a void, never a pass)."""
    seed, secs = seed_for(B, name, job), B["chunk_secs"]
    why = []
    if chunk.get("seed") != seed:
        why.append(f"seed {chunk.get('seed')} is not the planned {seed}")
    if chunk.get("duration_s") != secs:
        why.append(f"duration {chunk.get('duration_s')} s is not the planned {secs} s")
    if chunk.get("chunk") != 0:
        why.append(f"chunk index {chunk.get('chunk')}, not 0")
    brk = c["control"]["rkv_break"] if control else None
    for r in reports:
        p = r.get("params") or {}
        if p.get("seed") != seed:
            why.append(f"report seed {p.get('seed')} is not the planned {seed}")
        if p.get("duration_s") != secs:
            why.append(
                f"report duration {p.get('duration_s')} s is not the planned {secs} s"
            )
        if p.get("nemesis") != c["nemesis"]:
            why.append(f"nemesis {p.get('nemesis')} is not the planned {c['nemesis']}")
        if r.get("mode") != c["report_mode"]:
            why.append(f"report mode {r.get('mode')}, not {c['report_mode']}")
        if bool(p.get("negative_controls_build")) != control:
            why.append(
                "built with negative controls"
                if not control
                else "not a negative-controls build"
            )
        if p.get("rkv_break") != brk:
            why.append(f"RKV_BREAK {p.get('rkv_break')}, planned {brk}")
    return why


def classify(B: dict, name: str, job: int, L: dict) -> dict:
    c = B["campaigns"][name]
    out: dict = {
        "job": job,
        "class": None,
        "reasons": [],
        "kind": None,
        "run_id": None,
        "seed": None,
        "exit_code": None,
        "measures": {},
    }

    def done(cls: str, *why: str) -> dict:
        out["class"] = cls
        out["reasons"] += [w for w in why if w]
        return out

    if L["errors"]:
        return done("error", *L["errors"])
    rec = L["record"]
    kind = job_kind(B, c, job)
    out["kind"] = rec.get("kind")
    off = rec.get("offload") or {}
    out["run_id"] = off.get("run_id")
    if kind is None:
        return done("error", f"job {job} is not in the plan")
    if rec.get("kind") != kind or rec.get("campaign") != name or rec.get("job") != job:
        return done(
            "error",
            f"the record says {rec.get('campaign')}/{rec.get('job')} ({rec.get('kind')}), the plan {name}/{job} ({kind})",
        )
    nv = rec.get("no_verdict")
    if nv:
        if nv.get("timed_out"):
            return done(
                "failed",
                "the command timed out with no verdict: " + str(nv.get("reason")),
            )
        if nv.get("printed_exit_code") not in (None, 0):
            return done(
                "failed",
                f"exit code {nv['printed_exit_code']} is in the job log and the run left no artifact",
            )
        return done("void", str(nv.get("reason")))
    shape = []
    if off.get("commit") != B["commit"]:
        shape.append(f"commit {off.get('commit')} is not {B['commit']}")
    if off.get("runner_label") != B["runner_label"]:
        shape.append(
            f"runner label {off.get('runner_label')} is not {B['runner_label']}"
        )
    info = rec.get("runner") or {}
    if str(info.get("github_run_id")) != str(off.get("run_id")):
        shape.append(
            f"the files are of run {info.get('github_run_id')}, the record names {off.get('run_id')}"
        )
    if info.get("commit") != B["commit"]:
        shape.append(f"the runner built {info.get('commit')}")
    if not isinstance(off.get("rc"), int):
        return done("error", "the record has no command rc")
    if kind == "sweep":
        return classify_sweep(B, c, L, off, shape, done, out)
    if kind == "script-control":
        return classify_script_control(B, c, L, off, info, shape, done, out)
    chunk = L["raw"].get("chunk.json")
    if not isinstance(chunk, dict):
        return done("error", "a verdict record without chunk.json")
    if rec.get("chunk") != chunk:
        return done("error", "the record's copy of chunk.json differs from the file")
    reports = reports_of(L)
    control = kind == "control"
    out["seed"], out["exit_code"] = chunk.get("seed"), chunk.get("exit_code")
    shape += shape_problems(B, c, name, job, control, chunk, reports)
    if shape:
        return done("void", *shape)
    code = chunk.get("exit_code")
    if not isinstance(code, int):
        return done("failed", "chunk.json has no exit code")
    if len(reports) == 1:
        out["measures"] = measures(c, chunk, reports[0])
    if control:
        fired = (
            sum((reports[0].get("rkv_break_fired") or {}).values())
            if len(reports) == 1
            else 0
        )
        out["fired"] = reports[0].get("rkv_break_fired") if len(reports) == 1 else None
        out["oracle"] = reports[0].get("oracle") if len(reports) == 1 else None
        out["found"] = findings(c, reports[0]) if len(reports) == 1 else []
        why = []
        if code != 1:
            why.append(f"jepsen exited {code}, not 1")
        if len(reports) != 1:
            why.append(f"{len(reports)} reports")
        elif not is_bad(reports[0]):
            why.append("the report records no violation")
        if fired <= 0:
            why.append("the planted bug never fired")
        if off["rc"] != 0:
            why.append(
                f"scripts/campaign_summary.py --negative-control exited {off['rc']}"
            )
        return done("missed" if why else "caught", *why)
    if len(reports) != 1:
        if code == 0:
            return done("failed", f"exit 0 with {len(reports)} reports")
        return done("failed", f"jepsen exited {code} and left {len(reports)} reports")
    r = reports[0]
    found = findings(c, r)
    if code in (1, 2) or found:
        return done("violation", f"jepsen exited {code}", *found)
    if r.get("linearizable") is None and c["report_mode"] == "register":
        return done(
            "undecided",
            f"jepsen exited {code}; the search did not decide: {r.get('checker_unknown')}",
        )
    if code == 4 or r.get("node_problems"):
        return done(
            "invalid",
            f"jepsen exited {code}",
            *[str(x) for x in r.get("node_problems") or []],
        )
    if code != 0:
        return done(
            "failed",
            f"jepsen exited {code}",
            *[str(x) for x in r.get("sanity_failures") or []],
        )
    if off["rc"] != 0:
        return done(
            "failed",
            f"the job's command exited {off['rc']} after a chunk that exited 0",
        )
    if r.get("sanity_failures"):
        return done("failed", *[str(x) for x in r["sanity_failures"]])
    if r.get("started_epoch_ms") is None:
        return done("failed", "the report does not say when its load started")
    if c["report_mode"] == "register" and not (
        isinstance(r.get("oracle"), dict)
        and r.get("checkers_agree") is True
        and r.get("linearizable") is True
    ):
        return done(
            "failed",
            "the report lacks the oracle's counts or the three checks' agreement",
        )
    if c["report_mode"] == "txn" and not isinstance(r.get("txn"), dict):
        return done("failed", "the report has no txn section")
    if "resources.log" not in L["text"]:
        return done("failed", "no resources.log")
    missing = node_check(r, float(chunk["duration_s"]), L["text"]["resources.log"])
    if missing:
        return done(
            "invalid",
            "a node missing from a sample outside its kill windows: "
            + "; ".join(missing),
        )
    return done("pass")


def classify_sweep(B, c, L, off, shape, done, out) -> dict:
    if shape:
        return done("void", *shape)
    lines = L["raw"].get("raft-sweep.jsonl")
    out["exit_code"] = off["rc"]
    if off["rc"] != 0:
        return done("failed", f"the sweep exited {off['rc']}")
    if not isinstance(lines, list) or len(lines) != 1:
        return done(
            "failed", f"{0 if lines is None else len(lines)} record lines, not 1"
        )
    line = lines[0]
    out["measures"] = line
    why = []
    for k in ("seeds_3_nodes", "seeds_5_nodes", "steps"):
        if line.get(k) != c[k]:
            why.append(f"{k} {line.get(k)}, planned {c[k]}")
    if why:
        return done("void", *why)
    if line.get("violations") != 0:
        return done("violation", f"violations {line.get('violations')}")
    return done("pass")


def classify_script_control(B, c, L, off, info, shape, done, out) -> dict:
    ctl = c["control"]
    if shape:
        return done("void", *shape)
    out["exit_code"] = off["rc"]
    why, out["found"] = [], {}
    if off["rc"] != 0:
        why.append(f"scripts/negative-controls.sh exited {off['rc']}")
    for bug in ctl["bugs"]:
        d = L["raw"].get(f"negative-{bug}.json")
        if not isinstance(d, dict):
            why.append(f"{bug}: no report")
            continue
        p, t, nc = (
            d.get("params") or {},
            d.get("txn") or {},
            d.get("negative_control") or {},
        )
        if (
            p.get("rkv_break") != bug
            or not p.get("negative_controls_build")
            or d.get("mode") != "txn"
        ):
            why.append(f"{bug}: the report is not of a txn run on the broken build")
        if p.get("duration_s") != ctl["secs"]:
            why.append(
                f"{bug}: duration {p.get('duration_s')} s, planned {ctl['secs']} s"
            )
        if not isinstance(d.get("timestamp"), int) or d["timestamp"] < (
            info.get("epoch_start") or float("inf")
        ):
            why.append(f"{bug}: the report is older than the job")
        if not nc.get("exit_code"):
            why.append(f"{bug}: jepsen exited {nc.get('exit_code')}")
        problems, si = t.get("problems") or [], t.get("si_violation")
        out["found"][bug] = {
            "exit_code": nc.get("exit_code"),
            "audit_problems": len(problems),
            "si_violation": si is not None,
        }
        if not problems and si is None:
            why.append(f"{bug}: no audit problem and no SI violation recorded")
    return done("missed" if why else "caught", *why)


# ---- scoring a campaign -----------------------------------------------------


def score_band(b: dict, values: list) -> dict:
    lo, hi = band(b)
    vals = [v for v in values if v is not None]
    if not vals:
        return {"low": lo, "high": hi, "held": None, "note": "no value yet"}
    outside = [v for v in vals if not lo <= v <= hi]
    return {
        "low": lo,
        "high": hi,
        "min": min(vals),
        "max": max(vals),
        "n": len(vals),
        "outside": len(outside),
        "held": not outside and len(vals) == len(values),
    }


def read_campaign(root: Path, B: dict, name: str) -> tuple[dict, list[str]]:
    cdir = root / name / "chunks"
    jobs, errors = {}, []
    for path in sorted(cdir.glob("*.json")) if cdir.is_dir() else []:
        if not path.stem.isdigit() or str(int(path.stem)) != path.stem:
            errors.append(f"{name}/chunks/{path.name}: not a job record name")
            continue
        job = int(path.stem)
        jobs[job] = classify(B, name, job, load_job(cdir, path))
    return jobs, errors


def score_campaign(root: Path, B: dict, name: str) -> dict:
    c = B["campaigns"][name]
    jobs, errors = read_campaign(root, B, name)
    sweep = c["kind"] == "sweep"
    S: dict = {"campaign": name, "kind": c["kind"]}

    # The control: the first control job that is not void decides.
    control = {
        "needed": bool(c.get("control")),
        "state": "none",
        "job": None,
        "next_job": None,
    }
    cj = control_jobs(B, c)
    if cj:
        control["state"] = "missing"
        for i, j in enumerate(cj):
            if j not in jobs:
                control["next_job"] = j
                break
            control["job"] = j
            if jobs[j]["class"] != "void":
                control["state"] = jobs[j]["class"]
                control["reasons"] = jobs[j]["reasons"]
                for k in ("fired", "oracle", "found"):
                    if k in jobs[j]:
                        control[k] = jobs[j][k]
                later = [x for x in cj[i + 1 :] if x in jobs]
                if later:
                    errors.append(
                        f"control job {later[0]} ran after control job {j} gave a verdict"
                    )
                break
        else:
            control["state"] = "void"

    # Chunks: the planned jobs, plus one replacement seed per chunk whose
    # load does not count, taken in order.
    mains, repl = main_jobs(c), replacement_jobs(B, c)
    k = 0
    while True:
        expected = mains + repl[:k]
        k2 = sum(
            1 for j in expected if j in jobs and jobs[j]["class"] in ("void", "invalid")
        )
        if k2 == k or k2 > len(repl):
            k = k2
            break
        k = k2
    expected = mains + repl[: min(k, len(repl))]
    for j in sorted(jobs):
        if j in repl and j not in expected:
            errors.append(
                f"replacement job {j} has a record, but only {k} chunks needed a replacement"
            )
    seeds: dict = {}
    for j in sorted(jobs):
        s = jobs[j]["seed"]
        if s is not None and jobs[j]["kind"] in ("chunk", "control"):
            seeds.setdefault(s, []).append(j)
    for s, js in sorted(seeds.items()):
        if len(js) > 1:
            errors.append(f"seed {s} is in the records of jobs {js}")
    chunk_jobs = [j for j in expected if j in jobs]
    missing = [j for j in expected if j not in jobs]
    by = {}
    for j in chunk_jobs:
        by.setdefault(jobs[j]["class"], []).append(j)
    for j, v in jobs.items():
        if v["class"] == "error":
            errors.append(f"job {j}: " + "; ".join(v["reasons"]))
    counted = by.get("pass", [])
    voids, invalid = by.get("void", []), by.get("invalid", [])
    ms = [jobs[j]["measures"] for j in counted]
    allm = [jobs[j]["measures"] for j in chunk_jobs if jobs[j]["measures"]]
    planned = len(mains)

    zero = {
        "violations": len(by.get("violation", [])),
        "undecided_chunks": len(by.get("undecided", [])),
        "failed_chunks": len(by.get("failed", [])),
        "invalid_chunks": len(invalid),
        "nonzero_exits": sum(
            1 for j in chunk_jobs if jobs[j]["exit_code"] not in (0, None)
        ),
        "evidence_errors": len(errors),
    }
    if not sweep:
        zero["lost_acknowledged_writes"] = sum(m.get("lost_writes", 0) for m in allm)
        zero["apply_errors"] = sum(m.get("apply_errors", 0) for m in allm)
        zero["node_problems"] = sum(m.get("node_problems", 0) for m in allm)
    void_tol = c.get("void_tolerated", 0)

    stop = []
    for cls in ("violation", "undecided", "failed"):
        for j in by.get(cls, []):
            stop.append(f"job {j} {cls}: " + "; ".join(jobs[j]["reasons"]))
    if control["state"] in ("missed", "error", "failed"):
        stop.append(
            f"control job {control['job']} {control['state']}: "
            + "; ".join(control.get("reasons", []))
        )
    if control["state"] == "void":
        stop.append("every control seed was void")
    if len(invalid) >= B["invalid_stop_at"]:
        stop.append(
            f"{len(invalid)} invalid chunks (stop at {B['invalid_stop_at']}): jobs {invalid}"
        )
    if len(voids) > void_tol:
        stop.append(f"{len(voids)} void chunks, {void_tol} tolerated: jobs {voids}")
    if k > len(repl):
        stop.append(
            f"{k} chunks need a replacement and only {len(repl)} seeds are set aside"
        )
    stop += [f"evidence error: {e}" for e in errors]

    complete = (
        not missing
        and len(counted) == planned
        and control["state"] in ("none", "caught")
    )
    if stop or any(zero.values()):
        verdict = "failed"
    elif not complete:
        verdict = "incomplete"
    else:
        verdict = "passed"

    bands: dict = {}
    spec = c.get("bands", {})
    if sweep:
        first = ms[0] if ms else {}
        for key, b in spec.get("record", {}).items():
            bands[f"record.{key}"] = score_band(b, [first.get(key)] if ms else [])
        det = c["deterministic_fields"]
        differ = sorted(f for f in det if len({json.dumps(m.get(f)) for m in ms}) > 1)
        zero["fields_that_differ_between_runs"] = len(differ)
        S["fields_that_differ"] = differ
        if differ:
            stop.append(f"the runs differ in {differ}")
            verdict = "failed"
    else:
        for key, b in spec.get("per_chunk", {}).items():
            sb = score_band(b, [m.get(key) for m in ms])
            if sb["held"] and not complete:
                # A miss is final; a hold is not until every chunk is in.
                sb["held"], sb["note"] = None, "inside so far"
            bands[f"per_chunk.{key}"] = sb
        for key, b in spec.get("total", {}).items():
            if complete:
                if key == "failed_turn_fraction":
                    turns = sum(
                        m["split"] + m["merge"] + m["split_failed"] + m["merge_failed"]
                        for m in ms
                    )
                    val = (
                        sum(m["split_failed"] + m["merge_failed"] for m in ms) / turns
                        if turns
                        else None
                    )
                else:
                    val = sum(m.get(key) or 0 for m in ms)
                bands[f"total.{key}"] = score_band(b, [val])
            else:
                bands[f"total.{key}"] = {
                    "low": b["low"],
                    "high": b["high"],
                    "held": None,
                    "note": "scored when the campaign is complete",
                }
        for key, b in spec.get("campaign", {}).items():
            rates = [
                m["conflicts_per_commit"]
                for m in ms
                if m.get("conflicts_per_commit") is not None
            ]
            val = round(statistics.median(rates), 3) if rates and complete else None
            bands[f"campaign.{key}"] = (
                score_band(b, [val])
                if complete
                else {
                    "low": b["low"],
                    "high": b["high"],
                    "held": None,
                    "note": "scored when the campaign is complete",
                }
            )
    missed = sorted(k for k, v in bands.items() if v["held"] is False)

    totals: dict = {"chunks_counted": len(counted), "chunks_planned": planned}
    if sweep:
        totals["record"] = ms[0] if ms else None
        totals["secs"] = [m.get("secs") for m in ms]
    else:
        totals["load_hours"] = round(sum(m["duration_s"] for m in ms) / 3600, 3)
        for key in (
            "faults",
            "recoveries",
            "other",
            "events",
            "kill",
            "pause",
            "partition",
            "stall",
            "skew",
            "split",
            "merge",
            "split_failed",
            "merge_failed",
        ):
            totals[key] = sum(m[key] for m in ms)
        if c["report_mode"] == "txn":
            for key in ("txn_committed", "txn_conflicts", "txn_audits"):
                totals[key] = sum(m[key] for m in ms)
            rates = [
                m["conflicts_per_commit"]
                for m in ms
                if m["conflicts_per_commit"] is not None
            ]
            totals["conflicts_per_commit_median"] = (
                round(statistics.median(rates), 3) if rates else None
            )
        else:
            for key in (
                "writes_ok",
                "reads_ok",
                "writes_unresponded",
                "reads_unresponded",
                "history_events",
            ):
                totals[key] = sum(m[key] for m in ms)
            cs = [m["check_seconds"] for m in ms if m["check_seconds"] is not None]
            totals["check_seconds_max"] = round(max(cs), 3) if cs else None
        w = [m["wall_s"] for m in ms if m["wall_s"] is not None]
        totals["wall_s_min_max"] = [min(w), max(w)] if w else None
        rss = [m["node_peak_rss_mb"] for m in ms if m["node_peak_rss_mb"] is not None]
        totals["node_peak_rss_mb_max"] = max(rss) if rss else None

    S.update(
        verdict=verdict,
        predictions_held=verdict == "passed" and not missed,
        stop=stop,
        must_be_zero=zero,
        control=control,
        voids={
            "count": len(voids),
            "tolerated": void_tol,
            "jobs": voids,
            "reasons": {str(j): jobs[j]["reasons"] for j in voids},
        },
        invalid={
            "count": len(invalid),
            "jobs": invalid,
            "reasons": {str(j): jobs[j]["reasons"] for j in invalid},
        },
        replacements_needed=k,
        missing_jobs=missing,
        bands=bands,
        bands_missed=missed,
        totals=totals,
        offload_run_ids={str(j): jobs[j]["run_id"] for j in sorted(jobs)},
        classes={str(j): jobs[j]["class"] for j in sorted(jobs)},
        errors=errors,
    )
    S["_counted_measures"] = {j: jobs[j]["measures"] for j in counted}
    return S


def score_comparison(B: dict, scored: dict, name: str) -> dict | None:
    """txn-skew against the first jobs of the plain txn campaign, the
    no-skew comparison at the same commit."""
    cmp_ = B["campaigns"][name].get("comparison")
    if not cmp_:
        return None
    other = scored[cmp_["campaign"]]
    want = list(range(cmp_["jobs"]))
    have = other["_counted_measures"]
    out: dict = {
        "campaign": cmp_["campaign"],
        "jobs": cmp_["jobs"],
        "counted": sum(1 for j in want if j in have),
    }
    out["clean"] = out["counted"] == cmp_["jobs"] and not other["stop"]
    mine = scored[name]["totals"].get("conflicts_per_commit_median")
    rates = [
        have[j]["conflicts_per_commit"]
        for j in want
        if j in have and have[j]["conflicts_per_commit"] is not None
    ]
    b = cmp_["conflicts_per_commit_median_abs_diff"]
    if (
        out["clean"]
        and scored[name]["verdict"] == "passed"
        and mine is not None
        and rates
    ):
        theirs = round(statistics.median(rates), 3)
        out.update(median=mine, comparison_median=theirs)
        out["band"] = score_band(b, [round(abs(mine - theirs), 3)])
    else:
        out["band"] = {
            "low": b["low"],
            "high": b["high"],
            "held": None,
            "note": "scored when both are complete",
        }
    return out


def score_all(root: Path) -> dict:
    B = load_bands(root)
    scored = {name: score_campaign(root, B, name) for name in B["order"]}
    for name in B["order"]:
        cmp_ = score_comparison(B, scored, name)
        if cmp_:
            scored[name]["comparison"] = cmp_
            if cmp_["band"]["held"] is False:
                scored[name]["bands_missed"].append(
                    "comparison.conflicts_per_commit_median_abs_diff"
                )
                scored[name]["predictions_held"] = False
            if not cmp_["clean"] and scored[name]["verdict"] == "passed":
                scored[name]["predictions_held"] = False
    for s in scored.values():
        del s["_counted_measures"]
    return {
        "commit": B["commit"],
        "runner_label": B["runner_label"],
        "campaigns": scored,
    }


def render(result: dict) -> str:
    lines = [f"commit {result['commit']}, runner label {result['runner_label']}"]
    for name, s in result["campaigns"].items():
        t = s["totals"]
        lines.append("")
        lines.append(
            f"== {name}: {s['verdict'].upper()}"
            + (
                ""
                if s["verdict"] != "passed"
                else (
                    ", every band held"
                    if s["predictions_held"]
                    else ", not every prediction held"
                )
            )
        )
        lines.append(
            f"   chunks counted {t['chunks_counted']} of {t['chunks_planned']}"
            + (f", {t['load_hours']} h of load" if "load_hours" in t else "")
            + (f"; missing jobs: {len(s['missing_jobs'])}" if s["missing_jobs"] else "")
        )
        lines.append(
            "   must be 0: "
            + ", ".join(f"{k} {v}" for k, v in s["must_be_zero"].items())
        )
        if s["control"]["needed"]:
            lines.append(
                f"   control: {s['control']['state']} (job {s['control']['job']})"
                + (
                    f", fired {s['control']['fired']}"
                    if s["control"].get("fired")
                    else ""
                )
            )
        lines.append(
            f"   void {s['voids']['count']} (tolerated {s['voids']['tolerated']}), invalid {s['invalid']['count']}, replacements needed {s['replacements_needed']}"
        )
        for k, b in s["bands"].items():
            state = {True: "held", False: "MISSED", None: "pending"}[b["held"]]
            seen = (
                f"observed {b['min']} to {b['max']} (n {b['n']}, outside {b['outside']}) "
                if "min" in b
                else ""
            ) + b.get("note", "")
            lines.append(f"   band {k} [{b['low']}, {b['high']}]: {state}; {seen}")
        if "comparison" in s:
            cp = s["comparison"]
            b = cp["band"]
            state = {True: "held", False: "MISSED", None: "pending"}[b["held"]]
            lines.append(
                f"   comparison with {cp['campaign']} jobs 0 to {cp['jobs'] - 1}: counted {cp['counted']}, clean {cp['clean']}; median difference band [{b['low']}, {b['high']}]: {state}"
                + (
                    f" ({cp['median']} against {cp['comparison_median']})"
                    if "median" in cp
                    else ""
                )
            )
        keys = [
            k for k in t if k not in ("chunks_counted", "chunks_planned", "load_hours")
        ]
        lines.append("   totals: " + ", ".join(f"{k} {t[k]}" for k in keys))
        for why in s["stop"]:
            lines.append(f"   STOP: {why}")
    return "\n".join(lines) + "\n"


def main(argv: list[str]) -> int:
    root, out, quiet = HERE, None, False
    it = iter(argv)
    for a in it:
        if a == "--dir":
            root = Path(next(it))
        elif a == "--out":
            out = Path(next(it))
        elif a == "--quiet":
            quiet = True
        else:
            sys.exit(__doc__)
    result = score_all(root)
    out = out or root / "scored.json"
    tmp = out.with_name(out.name + ".tmp")
    tmp.write_text(json.dumps(result, indent=1, sort_keys=True) + "\n")
    tmp.replace(out)
    if not quiet:
        sys.stdout.write(render(result))
    return 0 if all(s["predictions_held"] for s in result["campaigns"].values()) else 1


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
