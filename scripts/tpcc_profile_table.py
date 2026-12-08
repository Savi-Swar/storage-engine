"""Print where a TPC-C read's time goes, from tpcc reports with server_reads.

Usage: python3 -I scripts/tpcc_profile_table.py results/tpcc-profile/<run>/*.json

Client ms/read is the transactions' read time (lock waits excluded) over
their reads; server columns are the rkv servers' own split of a read:
queue (event loop to ReadIndex issued), index (the ReadIndex quorum
round), apply (wait for the applied index), serve (the read itself).
"""

import json
import sys
from pathlib import Path

COLS = [
    "config",
    "nodes",
    "terminals",
    "nice",
    "tps",
    "client_ms_per_read",
    "queue_ms",
    "index_ms",
    "apply_ms",
    "serve_ms",
    "raft_msgs_per_read",
    "runnable_p50",
    "cpu_pressure_pct",
]


def row(path: Path) -> dict:
    d = json.loads(path.read_text())
    ph = d["phases"].values()
    read_ms = sum(
        p["ms_per_commit"]["read_excluding_lock_wait"] * p["commits"] for p in ph
    )
    reads = sum(p["per_commit"]["reads"] * p["commits"] for p in ph)
    s = d["server_reads"]
    q = d["run_queue"]
    return {
        # tpcc names a report by its timestamp; the directory names the run.
        "config": path.parent.name if path.stem.isdigit() else path.stem,
        "nodes": d["nodes"],
        "terminals": d["terminals"],
        "nice": d.get("terminal_nice", 0),
        "tps": d["transactions_per_sec"],
        "client_ms_per_read": read_ms / reads,
        **{f"{k}_ms": v for k, v in s["ms_per_read"].items()},
        "raft_msgs_per_read": s["raft_msgs_in_per_sec"] / s["reads_per_sec"],
        "runnable_p50": q["runnable_p50"],
        "cpu_pressure_pct": q["cpu_pressure_some_pct"],
    }


def table(paths: list[str]) -> str:
    lines = ["| " + " | ".join(COLS) + " |", "|" + "---|" * len(COLS)]
    for p in sorted(paths):
        r = row(Path(p))
        cells = [f"{r[c]:.2f}" if isinstance(r[c], float) else str(r[c]) for c in COLS]
        lines.append("| " + " | ".join(cells) + " |")
    return "\n".join(lines)


if __name__ == "__main__":
    print(table(sys.argv[1:]))
