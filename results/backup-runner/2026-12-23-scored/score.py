"""Scorer for the backup runner measurement (prediction.md beside this file).

Usage: python3 -I score.py RUNS_DIR

RUNS_DIR holds one folder per attempt (offload run id), each with
commit.txt, job.txt and bench/round<N>/<record>.json written by job.sh.
Prints one JSON object: per-round figures, each claim's verdict, the 1 TiB
projection and what this run can and cannot conclude about the 1 TB row.
"""

import json
import re
import statistics
import sys
from pathlib import Path

MIB = 2**20
TIB = 2**40
TARGET_MINUTES = 30

ROUNDS = 3
RUNNERS = 4
MIN_ROUNDS = 9  # fewer scored rounds than this: every claim "not called"
MIN_RUNNERS = 3

C1_BAND = (130.0, 230.0)  # median backup MiB/s over all rounds
C2_BAND = (130.0, 230.0)  # median restore MiB/s over all rounds
C3_MIN = 0.85  # backup and restore over the round's median ceiling
C4_CRC_MAX = 0.02  # crc share of backup thread-seconds
C4_IO_MIN = 0.90  # read + sync share of backup thread-seconds
C4_PAUSE_MAX = 0.05  # seconds writers were paused
C6_MIN = 0.80  # last-quarter rate over the step's mean rate
C7_MIN = 0.80  # slowest round over fastest round, per runner

ROW_STATUS = "not measured"


def last_quarter_mib_s(report):
    """Rate over the last quarter of bytes: from the last progress point below
    75% of the bytes to the end of the copy step."""
    total = report["bytes"]
    pts = report["trace"]["progress"]
    t0, b0 = 0.0, 0
    for t, b in pts:
        if b < 0.75 * total:
            t0, b0 = t, b
    t_end = pts[-1][0]
    if t_end <= t0:
        return None
    return (total - b0) / (t_end - t0) / MIB


def round_of(path, attempt, source_bytes):
    d = json.loads(path.read_text())
    b, s, c = d["backup"], d["restore"], d["ceiling"]
    ph = b["trace"]["phases"]
    thread_secs = sum(ph.values())
    sizes = [b["bytes"], d["verify"]["bytes"], s["bytes"], c["before"]["bytes"], c["after"]["bytes"]]
    drops = [x["before"] for x in d.get("drop_caches") or []]
    return {
        "attempt": attempt,
        "round": int(path.parent.name.removeprefix("round")),
        "backup_mib_s": d["backup_mib_s"],
        "restore_mib_s": d["restore_mib_s"],
        "verify_mib_s": d["verify"]["bytes"] / d["verify"]["secs"] / MIB,
        "ceiling_mib_s": c["median_mib_s"],
        "ceiling_spread": abs(c["mib_s"][0] - c["mib_s"][1]) / c["median_mib_s"],
        "backup_over_ceiling": c["backup_over_ceiling"],
        "restore_over_ceiling": c["restore_over_ceiling"],
        "backup_last_quarter_mib_s": last_quarter_mib_s(b),
        "restore_last_quarter_mib_s": last_quarter_mib_s(s),
        "backup_secs": b["secs"],
        "verify_secs": d["verify"]["secs"],
        "restore_secs": s["secs"],
        "crc_share": ph["crc_secs"] / thread_secs,
        "io_share": (ph["read_secs"] + ph["sync_secs"]) / thread_secs,
        "pause_secs": b["pause_secs"],
        "bytes": b["bytes"],
        "sizes_equal": len(set(sizes)) == 1 and b["files"] == s["files"],
        "source_bytes": source_bytes,
        "keys": d["keys"],
        "drops": drops,
    }


def rounds_of(runs):
    out = []
    for att in sorted(p for p in Path(runs).iterdir() if p.is_dir()):
        job = (att / "job.txt").read_text() if (att / "job.txt").exists() else ""
        m = re.search(r"source_bytes (\d+)", job)
        source_bytes = int(m.group(1)) if m else None
        for rec in sorted(att.glob("bench/round*/*.json")):
            out.append(round_of(rec, att.name, source_bytes))
    return out


DROPS = ["ceiling-before", "backup", "verify", "restore", "ceiling-after"]


def _verdict(ok):
    return "met" if ok else "missed"


def projection(rounds):
    """1 TiB minutes at the slower of each round's mean and last-quarter rate,
    median over rounds. A projection, never a measurement."""
    out = {}
    for step in ("backup", "restore"):
        mins = []
        for r in rounds:
            rates = [r[f"{step}_mib_s"]] + [x for x in [r[f"{step}_last_quarter_mib_s"]] if x]
            mins.append(TIB / (min(rates) * MIB) / 60)
        out[step] = statistics.median(mins)
    return out


def row_1tb(rounds, bytes_per_round):
    proj = projection(rounds) if rounds else None
    gib = round(bytes_per_round / 2**30, 2) if bytes_per_round else None
    return {
        "status": ROW_STATUS,
        "projected_minutes": proj,
        "label": f"projected from {gib} GiB per round on hosted runners, not a measurement",
        "assumptions": [
            "the rate measured on one copy of D GiB holds for 1 TiB (2^40 bytes) on the same kind of device",
            "a device holding 3 TiB (source, backup, restored copy) has the runner disk's copy rate",
            "the slower of each round's mean rate and its last-quarter rate holds to the end",
            "fsync on the runner can be acknowledged by a cache in the provider's storage; a local disk may differ",
            "the page cache is dropped before each step, so reads come from the device",
        ],
        "can_conclude": [
            "the runner-scale throughput, step times and sizes in the claims",
            "whether the backup runs at the runner disk's plain-copy rate (C3)",
            "where backup thread time goes on this device (C4)",
            "the projection's arithmetic under the listed assumptions",
        ],
        "cannot_conclude": [
            "that 1 TB backs up or restores in under 30 minutes: no 1 TB copy was made",
            "the rate on any device other than a hosted runner's disk",
            "whether the rate holds past the bytes written in one job",
        ],
        "target_minutes": TARGET_MINUTES,
    }


def score(rounds):
    out = {"rounds": rounds}
    runners = sorted({r["attempt"] for r in rounds})
    called = len(rounds) >= MIN_ROUNDS and len(runners) >= MIN_RUNNERS
    out["n_rounds"], out["n_runners"], out["called"] = len(rounds), len(runners), called
    v = {}
    if called:
        mb = statistics.median(r["backup_mib_s"] for r in rounds)
        ms = statistics.median(r["restore_mib_s"] for r in rounds)
        out["median_backup_mib_s"], out["median_restore_mib_s"] = mb, ms
        v["C1"] = _verdict(C1_BAND[0] <= mb <= C1_BAND[1])
        v["C2"] = _verdict(C2_BAND[0] <= ms <= C2_BAND[1])
        v["C3"] = _verdict(
            all(r["backup_over_ceiling"] >= C3_MIN and r["restore_over_ceiling"] >= C3_MIN for r in rounds)
        )
        v["C4"] = _verdict(
            all(
                r["crc_share"] <= C4_CRC_MAX and r["io_share"] >= C4_IO_MIN and r["pause_secs"] <= C4_PAUSE_MAX
                for r in rounds
            )
        )
        v["C5"] = _verdict(
            all(r["sizes_equal"] and r["source_bytes"] is not None and r["bytes"] == r["source_bytes"] for r in rounds)
        )
        v["C6"] = _verdict(
            all(
                r[f"{s}_last_quarter_mib_s"] is not None
                and r[f"{s}_last_quarter_mib_s"] >= C6_MIN * r[f"{s}_mib_s"]
                for r in rounds
                for s in ("backup", "restore")
            )
        )
        full = [a for a in runners if sum(r["attempt"] == a for r in rounds) == ROUNDS]
        c7 = {}
        for a in full:
            mine = [r for r in rounds if r["attempt"] == a]
            c7[a] = {
                s: min(r[f"{s}_mib_s"] for r in mine) / max(r[f"{s}_mib_s"] for r in mine)
                for s in ("backup", "restore")
            }
        out["c7_ratios"] = c7
        v["C7"] = (
            _verdict(all(x >= C7_MIN for d in c7.values() for x in d.values()))
            if len(full) >= MIN_RUNNERS
            else "not called"
        )
        out["drops_complete"] = all(r["drops"] == DROPS for r in rounds)
        v["all"] = _verdict(all(x == "met" for x in v.values()))
    else:
        v = dict.fromkeys(["C1", "C2", "C3", "C4", "C5", "C6", "C7", "all"], "not called")
    out["verdicts"] = v
    out["row_1tb"] = row_1tb(rounds, rounds[0]["bytes"] if rounds else None)
    return out


if __name__ == "__main__":
    print(json.dumps(score(rounds_of(sys.argv[1])), indent=1, sort_keys=True))
