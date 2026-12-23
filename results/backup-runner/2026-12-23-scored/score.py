"""Scorer for the backup runner measurement (prediction.md beside this file).

Usage: python3 -I score.py RUNS_DIR COMMIT

RUNS_DIR holds one folder per attempt (offload run id), each with
commit.txt, job.txt and bench/round<N>/<record>.json written by job.sh.
COMMIT is the full SHA the scored jobs ran at. Attempts and records that
fail the gates (addendum of 2026-12-23) are listed under "excluded" with
the reason and are not scored.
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
DROPS = ["ceiling-before", "backup", "verify", "restore", "ceiling-after"]

# Gates (addendum of 2026-12-23, stricter only).
SOURCE_ROWS = 161682476  # job.sh's row count at D_GIB=8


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


def tail_adjusted_mib_s(report, threads):
    """Not scored (addendum): the last-quarter rate less an estimate of the
    bytes the other threads had written into files still in flight at the
    window's start, taken as half a mean file each."""
    total = report["bytes"]
    pts = report["trace"]["progress"]
    t0, b0 = 0.0, 0
    for t, b in pts:
        if b < 0.75 * total:
            t0, b0 = t, b
    t_end = pts[-1][0]
    if t_end <= t0 or b0 == 0:
        return None
    inflight = (threads - 1) / 2 * total / report["files"]
    return (total - b0 - inflight) / (t_end - t0) / MIB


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
        "backup_tail_adjusted_mib_s": tail_adjusted_mib_s(b, b["threads"]),
        "restore_tail_adjusted_mib_s": tail_adjusted_mib_s(s, s["threads"]),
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


def _read(path):
    return path.read_text() if path.exists() else ""


REPLACEABLE_RC = {103, 124, 137}  # frozen text: re-dispatched once (addendum items 2 and 6)


def _rc(att):
    """offload's rc for an attempt, None if offload.json is absent (host failure)."""
    f = att / "offload.json"
    return json.loads(f.read_text())["rc"] if f.exists() else None


def rounds_of(runs, commit):
    """Scored rounds and the excluded attempts and records, with reasons."""
    out, excluded, by_idx = [], [], {}
    for att in sorted((p for p in Path(runs).iterdir() if p.is_dir()), key=lambda p: p.name):
        if not att.name.isdigit():
            excluded.append({"attempt": att.name, "reason": "not an offload run id"})
            continue
        lines = _read(att / "commit.txt").splitlines()
        if not lines or lines[0] != commit:
            excluded.append({"attempt": att.name, "reason": f"commit.txt is not {commit}"})
            continue
        m = re.fullmatch(r"IDX=(\d+)", lines[1] if len(lines) > 1 else "")
        if not m or not 1 <= int(m.group(1)) <= RUNNERS:
            excluded.append({"attempt": att.name, "reason": f"IDX is not 1 to {RUNNERS}"})
            continue
        by_idx.setdefault(int(m.group(1)), []).append(att)
    for idx in sorted(by_idx):
        atts = sorted(by_idx[idx], key=lambda p: int(p.name))
        # One re-dispatch, and only after a host failure, a -t kill or rc 103.
        pick = 1 if len(atts) > 1 and (_rc(atts[0]) is None or _rc(atts[0]) in REPLACEABLE_RC) else 0
        if pick:
            excluded.append({"attempt": atts[0].name, "reason": f"IDX {idx} re-dispatched after rc {_rc(atts[0])}"})
        for extra in atts[pick + 1 :]:
            excluded.append({"attempt": extra.name, "reason": f"IDX {idx}: beyond the re-dispatch rule"})
        att = atts[pick]
        job = _read(att / "job.txt")
        rows = re.search(r"source_rows (\d+)", job)
        if not rows or int(rows.group(1)) != SOURCE_ROWS:
            excluded.append({"attempt": att.name, "reason": f"source_rows is not {SOURCE_ROWS}"})
            continue
        m = re.search(r"source_bytes (\d+)", job)
        source_bytes = int(m.group(1)) if m else None
        for rd in sorted(p for p in (att / "bench").glob("round*") if p.is_dir()):
            recs = sorted(rd.glob("*.json"))
            if rd.name not in {f"round{i}" for i in range(1, ROUNDS + 1)}:
                excluded.append({"attempt": att.name, "record": rd.name, "reason": f"not a round 1 to {ROUNDS}"})
                continue
            if len(recs) != 1:
                if recs:
                    excluded.append({"attempt": att.name, "record": rd.name, "reason": "more than one record in a round"})
                continue
            r = round_of(recs[0], att.name, source_bytes)
            if r["drops"] != DROPS:
                excluded.append({"attempt": att.name, "record": rd.name, "reason": "page cache not dropped before each step"})
                continue
            out.append(r)
    return out, excluded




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


def projection_adjusted_tail(rounds):
    """Not scored, not primary (addendum): 1 TiB minutes at the slower of each
    round's mean rate and its adjusted tail rate, median over rounds."""
    out = {}
    for step in ("backup", "restore"):
        mins = []
        for r in rounds:
            rates = [r[f"{step}_mib_s"]] + [x for x in [r[f"{step}_tail_adjusted_mib_s"]] if x]
            mins.append(TIB / (min(rates) * MIB) / 60)
        out[step] = statistics.median(mins)
    return out


def row_1tb(rounds, bytes_per_round):
    proj = projection(rounds) if rounds else None
    gib = round(bytes_per_round / 2**30, 2) if bytes_per_round else None
    return {
        "status": ROW_STATUS,
        "projected_minutes": proj,
        "projected_minutes_adjusted_tail": projection_adjusted_tail(rounds) if rounds else None,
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


def score(rounds, excluded=()):
    out = {"rounds": rounds, "excluded": list(excluded)}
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
        out["lowest_over_ceiling"] = {
            s: min(r[f"{s}_over_ceiling"] for r in rounds) for s in ("backup", "restore")
        }
        out["ceiling_spreads"] = [r["ceiling_spread"] for r in rounds]
        v["all"] = _verdict(all(x == "met" for x in v.values()))
    else:
        v = dict.fromkeys(["C1", "C2", "C3", "C4", "C5", "C6", "C7", "all"], "not called")
    out["verdicts"] = v
    out["row_1tb"] = row_1tb(rounds, rounds[0]["bytes"] if rounds else None)
    return out


if __name__ == "__main__":
    print(json.dumps(score(*rounds_of(sys.argv[1], sys.argv[2])), indent=1, sort_keys=True))
