"""Where each TPC-C transaction type's time goes, from tpcc reports.

Usage: python3 -I scripts/tpcc_phase_table.py <report.json>...

One table per report: per transaction type, the commits, attempts per
commit (above 1 means conflicts were retried), conflict retries, latency,
and the client's mean milliseconds per committed transaction by phase
(timestamps, reads, lock waits, prewrite, commit, rollback, row holds,
backoff), with the reads, read requests and timestamp calls per commit.
Under a table, when the report has them: each type's conflict retries by
the table of the key that refused the attempt and by what refused it.
"""

import json
import sys
from pathlib import Path

KINDS = ["new_order", "payment", "order_status", "delivery", "stock_level"]
PHASES = [
    ("total", "total"),
    ("tso", "tso"),
    ("read", "read_excluding_lock_wait"),
    ("lock wait", "lock_wait"),
    ("prewrite", "prewrite"),
    ("commit", "commit"),
    ("rollback", "rollback"),
    ("hold", "hold"),
    ("backoff", "backoff"),
    ("other", "other"),
]
COUNTS = [
    ("reads", "reads"),
    ("read requests", "read_rounds"),
    ("tso calls", "tso_calls"),
]


def header(d: dict, name: str) -> str:
    reads = {True: "batched reads", False: "single reads"}.get(d.get("batched_reads"))
    holds = {True: "row holds", False: "no row holds"}.get(d.get("row_holds"))
    parts = [
        name,
        f"{d['nodes']} nodes",
        f"{d['warehouses']} warehouses",
        f"{d['terminals']} terminals",
        "fsync on" if d["fsync"] else "fsync off",
        reads,
        holds,
        f"{d['tpmc_equivalent']:.0f} tpmC-equivalent",
        f"{d['transactions_per_sec']:.1f} tx/s",
    ]
    return ", ".join(p for p in parts if p)


def table(d: dict, name: str) -> str:
    cols = (
        [
            "type",
            "commits",
            "attempts per commit",
            "conflict retries",
            "p50 ms",
            "p99 ms",
        ]
        + [f"{label} ms" for label, _ in PHASES]
        + [label for label, _ in COUNTS]
    )
    lines = [
        header(d, name),
        "",
        "| " + " | ".join(cols) + " |",
        "|" + " --- |" * len(cols),
    ]
    for kind in KINDS:
        ph, pk = d["phases"].get(kind), d["per_kind"].get(kind)
        if not ph or not pk:
            continue
        cells = [
            kind.replace("_", "-"),
            str(ph["commits"]),
            f"{ph['attempts'] / max(ph['commits'], 1):.2f}",
            str(pk["conflict_retries"]),
            f"{pk['p50_ms']:.1f}",
            f"{pk['p99_ms']:.1f}",
        ]
        # Reports from before row holds have no hold phase.
        cells += [f"{ph['ms_per_commit'].get(key, 0.0):.2f}" for _, key in PHASES]
        # Reports from before batched reads have no read_rounds: one request per read.
        counts = dict(ph["per_commit"])
        counts.setdefault("read_rounds", counts["reads"])
        cells += [f"{counts[key]:.1f}" for _, key in COUNTS]
        lines.append("| " + " | ".join(cells) + " |")
    return "\n".join(lines)


def causes(d: dict) -> str:
    """Conflict retries by what refused the attempt, most frequent first.

    One line per transaction type that had any; empty for a report from
    before tpcc recorded them.
    """
    lines = []
    for kind in KINDS:
        c = (d["per_kind"].get(kind) or {}).get("conflict_causes") or {}
        if c:
            ranked = sorted(c.items(), key=lambda kv: (-kv[1], kv[0]))
            parts = ", ".join(f"{cause} {n}" for cause, n in ranked)
            lines.append(f"{kind.replace('_', '-')} conflicts: {parts}")
    return "\n".join(lines)


def name_of(path: Path) -> str:
    # tpcc names a report by its timestamp; the directory names the run.
    return path.parent.name if path.stem.isdigit() else path.stem


if __name__ == "__main__":
    for p in sys.argv[1:]:
        report = json.loads(Path(p).read_text())
        print(table(report, name_of(Path(p))))
        print()
        if causes(report):
            print(causes(report))
            print()
