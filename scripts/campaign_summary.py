"""Add up a fault campaign's per-chunk artifacts into summary.json.

Usage: campaign_summary.py ARTS_DIR MODE PLANNED_SECONDS JOBS

ARTS_DIR holds one directory per downloaded artifact:
  campaign-<mode>-job<J>-chunk<N>/  a chunk: <ts>.json (the jepsen result),
                                    chunk.json, log.txt.gz, resources.log
  campaign-<mode>-job<J>-state/     written by the job's last step: left_s

A job without a state artifact died before its last step (runner killed or
timed out); it is listed under killed_jobs. Load that never ran is planned
minus measured, so it is counted whether or not a job reported it.

A chunk whose linearizability check ran out of search budget reports
"linearizable": null and exits 3. It is listed under unknown_chunks, never
under anomalous_chunks: it is not a violation, only undecided.
Exits non-zero if any chunk is anomalous, failed or unknown, or any job died.
"""

import glob
import json
import os
import re
import sys
from pathlib import Path


def is_bad(d: dict) -> bool:
    t = d.get("txn") or {}
    return bool(
        d.get("linearizable", True) is False
        or d.get("violation") is not None
        or d.get("sanity_failures")
        or d.get("final_state_mismatch")
        or t.get("problems")
        or t.get("si_violation") is not None
    )


def summarize(arts: str, mode: str, planned: int, jobs: int, env: dict) -> dict:
    chunks, secs, faults, anomalies, failed, rows = 0, 0, 0, [], [], []
    unknown = []
    checker_s, checker_mb = 0.0, 0
    peak: dict[str, int] = {}
    for cdir in sorted(glob.glob(os.path.join(arts, "campaign-*-chunk*"))):
        name = os.path.basename(cdir)
        idx = re.search(r"chunk(\d+)$", name).group(1)
        undecided = False
        for f in sorted(glob.glob(os.path.join(cdir, "[0-9]*.json"))):
            d = json.loads(Path(f).read_text())
            chunks += 1
            if "linearizable" in d and d["linearizable"] is None:
                undecided = True
                unknown.append(f"arts/{name}/{idx}/{os.path.basename(f)}")
            secs += d["params"]["duration_s"]
            ck = d.get("checker") or {}
            checker_s = max(checker_s, ck.get("seconds") or 0.0)
            checker_mb = max(checker_mb, ck.get("peak_rss_mb_after") or 0)
            faults += len(d.get("nemesis_schedule", []))
            if is_bad(d):
                # arts/<artifact>/<chunk>/<file>, the layout build_site.py's
                # nbad() pairs with failed_chunks' (artifact, chunk).
                anomalies.append(f"arts/{name}/{idx}/{os.path.basename(f)}")
        cj = os.path.join(cdir, "chunk.json")
        if os.path.exists(cj):
            r = json.loads(Path(cj).read_text())
            m = re.search(r"job(\d+)-chunk(\d+)$", name)
            r = {"job": int(m.group(1)), **r} if m else r
            rows.append(r)
            if r["exit_code"] == 3 and undecided:
                pass  # listed under unknown_chunks
            elif r["exit_code"] != 0:
                failed.append({"artifact": name, **r})
            for node, mb in (r.get("peak_rss_mb") or {}).items():
                peak[node] = max(peak.get(node, 0), mb)
    reported = {
        int(re.search(r"job(\d+)-state$", p).group(1))
        for p in glob.glob(os.path.join(arts, "campaign-*-state"))
    }
    killed = sorted(set(range(jobs)) - reported)
    return {
        "mode": mode,
        "run_id": env.get("GITHUB_RUN_ID", ""),
        "commit": env.get("GITHUB_SHA", ""),
        "chunks": chunks,
        "load_seconds": secs,
        "load_hours": round(secs / 3600, 2),
        "planned_seconds": planned,
        "nemesis_events": faults,
        "anomalous_chunks": anomalies,
        "failed_chunks": failed,
        "unknown_chunks": unknown,
        "killed_jobs": killed,
        "unrun_seconds": max(planned - secs, 0),
        "peak_node_rss_mb": dict(sorted(peak.items())),
        # The jepsen process's peak RSS after its check (Linux VmHWM) and the
        # longest check, over all chunks.
        "checker_max_seconds": round(checker_s, 3),
        "jepsen_peak_rss_mb": checker_mb,
        "chunk_rows": sorted(rows, key=lambda r: (r.get("job", 0), r["chunk"])),
    }


def main() -> None:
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
    if (
        s["anomalous_chunks"]
        or s["failed_chunks"]
        or s["unknown_chunks"]
        or s["killed_jobs"]
    ):
        raise SystemExit("campaign found problems")


if __name__ == "__main__":
    main()
