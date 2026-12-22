"""Summarize the exploratory cluster jobs (UNSCORED) into summary.json.

Every job folder <harness>-<offload run>/ is read: its rc, commit, CPU and
runs.jsonl. v1 rows are not usable for throughput (the v1 client stayed on
a deposed leader); for them only the read errors and whether every put was
answered are summarized. For v2 and v3, per configuration (the run name
without its -r1/-r2 round) the lowest and highest Ok/s, and per job the
range at each shard count over the default election timeout.

python3 -I results/cluster/2026-12-22-explore/summarize.py
"""

import json
import pathlib
import re

HERE = pathlib.Path(__file__).resolve().parent


def cpu(folder: pathlib.Path) -> str:
    for line in (folder / "machine.txt").read_text().splitlines():
        if line.startswith("Model name:"):
            return line.split(":", 1)[1].strip()
    raise ValueError(f"no CPU in {folder}")


def main() -> None:
    jobs = []
    for folder in sorted(HERE.iterdir()):
        m = re.fullmatch(r"(v[123])-(\d+)", folder.name)
        if not m or not folder.is_dir():
            continue
        rows = [json.loads(line) for line in (folder / "runs.jsonl").open()]
        job = {
            "harness": m.group(1),
            "offload_run": int(m.group(2)),
            "job_rc": int((folder / "job_rc.txt").read_text()),
            "commit": (folder / "commit.txt").read_text().strip(),
            "cpu": cpu(folder),
            "rows": len(rows),
        }
        if job["harness"] == "v1":
            errored = [r for r in rows if r["errors"]]
            job["rows_with_read_errors"] = len(errored)
            job["errored_rows_all_answered"] = sum(
                r["sent"] == r["answered"] for r in errored
            )
            job["not_leader_answers"] = sum(
                r["window_kinds"].get("NotLeader", 0) for r in rows
            )
        else:
            configs: dict[str, list[float]] = {}
            for r in rows:
                name = re.sub(r"-r[12]$", "", r["label"])
                configs.setdefault(name, []).append(r["ok_per_sec"])
            job["configs"] = {
                k: {"min": min(v), "max": max(v), "runs": len(v)}
                for k, v in sorted(configs.items())
            }
            by_shards: dict[int, list[float]] = {}
            for r in rows:
                if r["sync"] or r["election_tick"] is not None:
                    continue
                by_shards.setdefault(r["shards"], []).append(r["ok_per_sec"])
            job["default_by_shards"] = {
                str(s): {"min": min(v), "max": max(v), "runs": len(v)}
                for s, v in sorted(by_shards.items())
            }
            job["unanswered"] = sum(r["unanswered"] for r in rows)
            job["elections"] = sum(
                sum(v for v in r["terms_after"].values() if v is not None)
                - sum(r["terms_before"].values())
                for r in rows
            )
            job["elections_e50"] = sum(
                sum(v for v in r["terms_after"].values() if v is not None)
                - sum(r["terms_before"].values())
                for r in rows
                if r["election_tick"] == 50
            )
            if job["harness"] == "v3":
                job["late_max_ms"] = max(r["late_max_ms"] for r in rows)
                job["late_answers"] = sum(sum(r["late_kinds"].values()) for r in rows)
                job["readback"] = sum(
                    sum(r["unanswered_readback"].values()) for r in rows
                )
                # v3's error field counts legs whose reader was woken by the
                # drainer's shutdown after its last answer (fixed later);
                # every such message reads "N of N answered".
                msgs = [e for r in rows for e in r["errors"]]
                job["error_messages"] = len(msgs)
                job["error_messages_all_answered"] = sum(
                    bool(re.search(r"broke with (\d+) of \1 answered", e)) for e in msgs
                )
        jobs.append(job)
    usable = [j for j in jobs if j["harness"] != "v1"]
    out = {
        "_doc": "UNSCORED exploration of replicated write throughput on one 4-vCPU runner (docs/cluster-throughput.md). Written by summarize.py.",
        "jobs": jobs,
        "jobs_total": len(jobs),
        "usable_runs": sum(j["rows"] for j in usable),
        "max_ok_per_sec": max(c["max"] for j in usable for c in j["configs"].values()),
        "unanswered_total": sum(j["unanswered"] for j in usable),
    }
    (HERE / "summary.json").write_text(json.dumps(out, indent=1) + "\n")


if __name__ == "__main__":
    main()
