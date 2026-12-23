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


def rise(r: dict) -> int:
    """Shard terms gained over a run: one per election."""
    return sum(
        r["terms_after"][k] - v
        for k, v in r["terms_before"].items()
        if r["terms_after"].get(k) is not None
    )


def share(r: dict, who: str | None = None) -> float:
    """CPU ticks over the window as a share of 4 vCPUs at 100 Hz."""
    ticks = r["cpu_ticks"][who] if who else sum(r["cpu_ticks"].values())
    return ticks / (r["secs"] * 100 * 4)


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
            # Workers sent back to the current leader, and the NotLeader
            # answers that remain (v1 had no reroute).
            job["reroutes"] = sum(r["reroutes"] for r in rows)
            job["not_leader_answers"] = sum(
                r["window_kinds"].get("NotLeader", 0) for r in rows
            )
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
            # Elections in the plain default runs (no fsync, default
            # timeout), and in those of them with the same configurations as
            # the 500 ms runs, so the two timeouts compare like for like.
            plain = [r for r in rows if not r["sync"] and r["election_tick"] is None]
            e50 = [r for r in rows if r["election_tick"] == 50]
            e50_cfgs = {(r["shards"], r["conns"], r["depth"]) for r in e50}
            job["elections_default"] = sum(rise(r) for r in plain)
            job["elections_default_same_configs"] = sum(
                rise(r) for r in plain if (r["shards"], r["conns"], r["depth"]) in e50_cfgs
            )
            job["elections_default_1_shard"] = sum(
                rise(r) for r in plain if r["shards"] == 1
            )
            # Raft log fsynced: each such run beside the no-fsync runs of
            # its configuration.
            job["fsync"] = {
                str(r["shards"]): {
                    "ok_per_sec": r["ok_per_sec"],
                    "no_sync": sorted(
                        x["ok_per_sec"]
                        for x in plain
                        if (x["shards"], x["conns"], x["depth"])
                        == (r["shards"], r["conns"], r["depth"])
                    ),
                }
                for r in rows
                if r["sync"]
            }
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
        # CPU over the window, as a share of the runner's 4 vCPUs (Linux
        # ticks at 100 Hz): the load client's and the whole machine's.
        job["client_cpu_share"] = {
            "min": min(share(r, "client") for r in rows),
            "max": max(share(r, "client") for r in rows),
        }
        if job["harness"] != "v1":
            plain1 = [
                r
                for r in rows
                if r["shards"] == 1 and not r["sync"] and r["election_tick"] is None
            ]
            job["machine_cpu_share_mean_1_shard"] = sum(
                share(r) for r in plain1
            ) / len(plain1)
            many = [r for r in rows if r["shards"] >= 3]
            job["machine_cpu_share_mean_3_shards_up"] = {
                str(s): sum(share(r) for r in many if r["shards"] == s)
                / sum(1 for r in many if r["shards"] == s)
                for s in sorted({r["shards"] for r in many})
            }
            job["max_errors_per_run"] = max(len(r["errors"]) for r in rows)
            job["runs_at_error_cap"] = sum(len(r["errors"]) >= 20 for r in rows)
        jobs.append(job)
    usable = [j for j in jobs if j["harness"] != "v1"]
    out = {
        "_doc": "UNSCORED exploration of replicated write throughput on one 4-vCPU runner (docs/cluster-throughput.md). Written by summarize.py.",
        "jobs": jobs,
        "jobs_total": len(jobs),
        "usable_runs": sum(j["rows"] for j in usable),
        "max_ok_per_sec": max(c["max"] for j in usable for c in j["configs"].values()),
        "unanswered_total": sum(j["unanswered"] for j in usable),
        # The best run's CPU ticks: the client beside the three nodes.
        "max_run_cpu_ticks": max(
            (
                json.loads(line)
                for j in usable
                for line in (HERE / f"{j['harness']}-{j['offload_run']}" / "runs.jsonl").open()
            ),
            key=lambda r: r["ok_per_sec"],
        )["cpu_ticks"],
    }
    (HERE / "summary.json").write_text(json.dumps(out, indent=1) + "\n")


if __name__ == "__main__":
    main()
