"""Add up a fault campaign's per-chunk artifacts into summary.json.

Usage: campaign_summary.py ARTS_DIR MODE PLANNED_SECONDS JOBS
       campaign_summary.py --negative-control CHUNK_DIR

ARTS_DIR holds one directory per downloaded artifact:
  campaign-<mode>-job<J>-chunk<N>/  a chunk: <ts>.json (the jepsen result),
                                    chunk.json, log.txt.gz, resources.log
  campaign-<mode>-job<J>-state/     written by the job's last step: left_s
  campaign-<mode>-negative-control/  a learner or -skew campaign's chunk
                                    on a broken build (learner:
                                    RKV_BREAK=learner-read-quorum;
                                    linear-skew: RKV_BREAK=local-reads;
                                    txn-skew: tso-trusts-clock;
                                    linear-split: reads-skip-serve-bounds)

A job without a state artifact died before its last step (runner killed or
timed out); it is listed under killed_jobs. Load that never ran is planned
minus measured, so it is counted whether or not a job reported it.

A chunk is invalid, and its load does not count, when jepsen exited 4 (a
node was down without the nemesis killing it: it never started, or died)
or, for runs from before that check, when its resources.log shows a node
missing outside its kill windows (campaign_node_check.py). Invalid chunks
are listed under invalid_chunks, not under failed_chunks.

The node check needs to know when a chunk's load started. A report that
says (started_epoch_ms) is checked against that; one that does not has
its start estimated, and the estimate is biased (campaign_node_check.py).
node_check_start counts both kinds, and a campaign with an estimated
start fails: its validity check was not the one the campaign claims.
Each chunk's row gets start_estimate_early_s, the reported start minus
the estimate, so the bias is on record.

A chunk whose linearizability check ran out of search budget reports
"linearizable": null and exits 3. It is listed under unknown_chunks, never
under anomalous_chunks: it is not a violation, only undecided.
A learner, -skew or linear-split campaign's negative control must have been caught:
jepsen exited 1 and its report records the violation (not linearizable, or
an SI violation or audit problem). It is reported under negative_control
and never counted as load or as an anomaly; such a campaign without one,
or with one not caught, fails. With
--negative-control, only that check, on one chunk directory.

Exits non-zero if any chunk is anomalous, failed or unknown, if any job
died, or if invalid chunks left the campaign short of its planned load. An
invalid chunk whose load was rerun (campaign_chunk.sh does not count it
toward the job's time) stays listed but does not fail the summary.
"""

import glob
import json
import os
import re
import sys
from pathlib import Path

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import campaign_node_check


# Modes whose campaign must include a caught negative-control chunk.
NEGATIVE_CONTROL_MODES = ("learner", "linear-skew", "txn-skew", "linear-split")


def is_bad(d: dict) -> bool:
    t = d.get("txn") or {}
    return bool(
        d.get("linearizable", True) is False
        or d.get("violation") is not None
        # Search, oracle and zone test gave different answers (register mode).
        or d.get("checkers_agree") is False
        or d.get("sanity_failures")
        or d.get("final_state_mismatch")
        or t.get("problems")
        or t.get("si_violation") is not None
    )


def negative_control(cdir: str) -> dict:
    """Whether a negative-control chunk was caught: jepsen exited 1 (a
    violation, not a node problem or an undecided check) and its one
    report records the violation."""
    cj = os.path.join(cdir, "chunk.json")
    row = json.loads(Path(cj).read_text()) if os.path.exists(cj) else {}
    reports = sorted(glob.glob(os.path.join(cdir, "[0-9]*.json")))
    docs = [json.loads(Path(f).read_text()) for f in reports]
    lin = [d.get("linearizable") for d in docs]
    return {
        "artifact": os.path.basename(os.path.normpath(cdir)),
        "seed": row.get("seed"),
        "duration_s": row.get("duration_s"),
        "exit_code": row.get("exit_code"),
        "linearizable": lin,
        # Whether the planted bug fired at all (jepsen counts it from the
        # node logs): a control that is not caught and never fired was not
        # exercised; one that fired and was not caught is a checker gap.
        "fired": docs[0].get("rkv_break_fired") if len(docs) == 1 else None,
        # Register mode: what the search-free oracle counted in the
        # control's history (absent reads, stale reads, lost writes).
        "oracle": docs[0].get("oracle") if len(docs) == 1 else None,
        "caught": row.get("exit_code") == 1 and len(docs) == 1 and is_bad(docs[0]),
    }


# The nemesis line that starts each kind of fault (heals and restarts are
# not counted again).
FAULT_STARTS = [
    ("kill", "kill -9 node"),
    ("pause", "SIGSTOP node"),
    ("partition", "isolate node"),
    ("stall", "disk stall"),
    ("learner", "as a learner"),
    ("skew", "clock of node"),
    # The split nemesis: a split or a merge that was acknowledged. One that
    # failed ("split at reg2 failed: ...") is counted on its own, so the
    # summary shows how many were attempted and how many went through.
    ("split", "split shard"),
    ("merge", "merge shard"),
    ("split_failed", "split at"),
    ("merge_failed", "merge into shard"),
]


def fault_type(action: str) -> str | None:
    """Which fault a nemesis schedule line starts, or None for the lines
    that end or follow one."""
    if "not stepped" in action:
        return None
    for kind, marker in FAULT_STARTS:
        if marker in action:
            return kind
    return None


def summarize(arts: str, mode: str, planned: int, jobs: int, env: dict) -> dict:
    chunks, secs, faults, anomalies, failed, rows = 0, 0, 0, [], [], []
    by_type: dict[str, int] = {}
    bad_by_type: dict[str, int] = {}
    unknown, invalid = [], []
    checker_s, checker_mb = 0.0, 0
    peak: dict[str, int] = {}
    starts = {"reported": 0, "estimated": 0}
    for cdir in sorted(glob.glob(os.path.join(arts, "campaign-*-chunk*"))):
        name = os.path.basename(cdir)
        idx = re.search(r"chunk(\d+)$", name).group(1)
        undecided = False
        cj = os.path.join(cdir, "chunk.json")
        row = json.loads(Path(cj).read_text()) if os.path.exists(cj) else {}
        why = []
        if row.get("exit_code") == 4:
            why.append("jepsen: a node was down on its own")
        monitored = os.path.exists(os.path.join(cdir, "resources.log"))
        if monitored:
            flag = campaign_node_check.check_chunk(cdir)
            if flag:
                why.append(flag.get("why") or "; ".join(flag["unexplained_missing"]))
        if why:
            invalid.append({"artifact": name, "why": why, **row})
        for f in sorted(glob.glob(os.path.join(cdir, "[0-9]*.json"))):
            d = json.loads(Path(f).read_text())
            chunks += 1
            if monitored:
                started = d.get("started_epoch_ms")
                starts["reported" if started is not None else "estimated"] += 1
                if started is not None and "wall_s" in row:
                    estimate = int(Path(f).stem) - row["wall_s"]
                    row["start_estimate_early_s"] = round(started / 1000 - estimate, 3)
            if "linearizable" in d and d["linearizable"] is None:
                undecided = True
                unknown.append(f"arts/{name}/{idx}/{os.path.basename(f)}")
            if not why:
                secs += d["params"]["duration_s"]
            ck = d.get("checker") or {}
            checker_s = max(checker_s, ck.get("seconds") or 0.0)
            checker_mb = max(checker_mb, ck.get("peak_rss_mb_after") or 0)
            faults += len(d.get("nemesis_schedule", []))
            kinds = set()
            for ev in d.get("nemesis_schedule", []):
                k = fault_type(ev.get("action", "") if isinstance(ev, dict) else "")
                if k:
                    kinds.add(k)
                    by_type[k] = by_type.get(k, 0) + 1
            if is_bad(d) and row.get("exit_code") != 4:
                for k in kinds:
                    bad_by_type[k] = bad_by_type.get(k, 0) + 1
                # arts/<artifact>/<chunk>/<file>, the layout build_site.py's
                # nbad() pairs with failed_chunks' (artifact, chunk).
                anomalies.append(f"arts/{name}/{idx}/{os.path.basename(f)}")
        if os.path.exists(cj):
            r = dict(row)
            m = re.search(r"job(\d+)-chunk(\d+)$", name)
            r = {"job": int(m.group(1)), **r} if m else r
            rows.append(r)
            if r["exit_code"] == 3 and undecided:
                pass  # listed under unknown_chunks
            elif r["exit_code"] == 4:
                pass  # listed under invalid_chunks
            elif r["exit_code"] != 0:
                failed.append({"artifact": name, **r})
            for node, mb in (r.get("peak_rss_mb") or {}).items():
                peak[node] = max(peak.get(node, 0), mb)
    reported = {
        int(re.search(r"job(\d+)-state$", p).group(1))
        for p in glob.glob(os.path.join(arts, "campaign-*-state"))
    }
    killed = sorted(set(range(jobs)) - reported)
    neg = os.path.join(arts, f"campaign-{mode}-negative-control")
    extra = {"negative_control": negative_control(neg)} if os.path.isdir(neg) else {}
    return {
        "mode": mode,
        **extra,
        "run_id": env.get("GITHUB_RUN_ID", ""),
        "commit": env.get("GITHUB_SHA", ""),
        "chunks": chunks,
        "load_seconds": secs,
        "load_hours": round(secs / 3600, 2),
        "planned_seconds": planned,
        "nemesis_events": faults,
        # Faults started, by kind; and for each kind, how many anomalous
        # chunks had it in their schedule (a chunk mixes kinds, so a
        # violation cannot be pinned on one).
        "faults_by_type": dict(sorted(by_type.items())),
        "anomalous_chunks_by_fault": dict(sorted(bad_by_type.items())),
        "anomalous_chunks": anomalies,
        "failed_chunks": failed,
        "unknown_chunks": unknown,
        "invalid_chunks": invalid,
        "node_check_start": starts,
        "killed_jobs": killed,
        "unrun_seconds": max(planned - secs, 0),
        "peak_node_rss_mb": dict(sorted(peak.items())),
        # The jepsen process's peak RSS after its check (Linux VmHWM) and the
        # longest check, over all chunks.
        "checker_max_seconds": round(checker_s, 3),
        "jepsen_peak_rss_mb": checker_mb,
        "chunk_rows": sorted(rows, key=lambda r: (r.get("job", 0), r["chunk"])),
    }


def problems(s: dict) -> list[str]:
    """What fails a campaign. Invalid chunks fail it only if their load
    was not made up by reruns."""
    keys = ["anomalous_chunks", "failed_chunks", "unknown_chunks", "killed_jobs"]
    out = [k for k in keys if s[k]]
    if s["invalid_chunks"] and s["unrun_seconds"] > 0:
        out.append("invalid_chunks (load not made up)")
    if s.get("node_check_start", {}).get("estimated"):
        out.append("node_check_start (a report without started_epoch_ms)")
    if s["mode"] in NEGATIVE_CONTROL_MODES and not s.get("negative_control", {}).get(
        "caught"
    ):
        out.append("negative_control (missing or not caught)")
    return out


def main() -> None:
    if sys.argv[1] == "--negative-control":
        r = negative_control(sys.argv[2])
        print(json.dumps(r))
        if not r["caught"]:
            raise SystemExit("the negative control was not caught")
        return
    arts, mode, planned, jobs = (
        sys.argv[1],
        sys.argv[2],
        int(sys.argv[3]),
        int(sys.argv[4]),
    )
    s = summarize(arts, mode, planned, jobs, dict(os.environ))
    rows = s.pop("chunk_rows")
    Path("chunks.jsonl").write_text("".join(json.dumps(r) + "\n" for r in rows))
    Path("summary.json").write_text(json.dumps(s, indent=2) + "\n")
    print(json.dumps(s, indent=2))
    if problems(s):
        raise SystemExit("campaign found problems: " + ", ".join(problems(s)))


if __name__ == "__main__":
    main()
