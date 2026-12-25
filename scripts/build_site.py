"""Build the results page for saviturswarup.com/storage-engine/ into _site/.

    python3 -I scripts/build_site.py [--out _site] [--commit SHA]

Every number on the page is computed here from committed files under
results/ (and scripts/readme_numbers.json's generated-block source); nothing
is typed. A target with no committed result is shown as "not run", and a
target the results miss is shown as "missed", in red, with the measured
value. Standard library only, so the Pages workflow needs no Rust.
"""

from __future__ import annotations

import argparse
import glob
import html
import json
import re
import shutil
import subprocess
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT / "scripts"))
import report  # noqa: E402

REPO = "https://github.com/Savi-Swar/storage-engine"
STYLE = (
    "body{font:15px/1.5 -apple-system,BlinkMacSystemFont,Segoe UI,Helvetica,Arial,sans-serif;"
    "max-width:960px;margin:2rem auto;padding:0 1rem;color:#1b1f23}"
    "h1{font-size:1.7rem}h2{font-size:1.25rem;margin-top:2.2rem;border-bottom:1px solid #e1e4e8;"
    "padding-bottom:.3rem}h3{font-size:1.05rem;margin-top:1.4rem}"
    "table{border-collapse:collapse;width:100%;margin:.8rem 0}"
    "th,td{border:1px solid #e1e4e8;padding:.35rem .6rem;text-align:right;"
    "font-variant-numeric:tabular-nums;vertical-align:top}"
    "th{background:#f6f8fa}td.l,th.l{text-align:left}"
    ".meta{color:#586069;font-size:.9rem}.miss{color:#b31d28;font-weight:600}"
    ".met{color:#22863a;font-weight:600}.pending{color:#735c0f;font-weight:600}"
    "code{background:#f6f8fa;padding:.1rem .3rem;border-radius:3px}"
)


# ---- loading -----------------------------------------------------------------


def rel(p: Path | str) -> str:
    return str(Path(p).resolve().relative_to(ROOT))


def load(path: str):
    p = ROOT / path
    return json.loads(p.read_text()) if p.exists() else None


def jsonl(path: str) -> list[dict]:
    p = ROOT / path
    if not p.exists():
        return []
    return [json.loads(line) for line in p.read_text().splitlines() if line.strip()]


def files(pattern: str) -> list[Path]:
    return sorted(Path(p) for p in glob.glob(str(ROOT / pattern)))


def get(obj, dotted):
    for part in dotted.split("."):
        obj = obj[part]
    return obj


def cell(rows, engine, workload, field):
    return [
        get(r, field)
        for r in rows
        if r["engine"] == engine and r["workload"] == workload
    ]


med = report.median
spread = report.spread
fk = report.fmt_k


def esc(x) -> str:
    return html.escape(str(x))


def src(*paths) -> str:
    links = ", ".join(
        f"<a href='{REPO}/blob/{COMMIT}/{esc(p)}'><code>{esc(p)}</code></a>"
        for p in paths
    )
    return f"<p class=meta>Source: {links}</p>"


def status(kind: str) -> str:
    label = {
        "met": "met",
        "miss": "missed",
        "pending": "not done yet",
        "partial": "partly met",
        "notmeasured": "not measured",
        "notrun": "not run",
        "unverified": "unverified: RocksDB ran with its statistics on",
    }[kind]
    return f"<span class={'met' if kind == 'met' else 'miss' if kind == 'miss' else 'pending'}>{label}</span>"


def table(head: list[str], rows: list[list], left: int = 1) -> str:
    th = "".join(
        f"<th class=l>{esc(h)}</th>" if i < left else f"<th>{esc(h)}</th>"
        for i, h in enumerate(head)
    )
    body = ""
    for r in rows:
        body += (
            "<tr>"
            + "".join(
                f"<td class=l>{c}</td>" if i < left else f"<td>{c}</td>"
                for i, c in enumerate(r)
            )
            + "</tr>"
        )
    return f"<table><tr>{th}</tr>{body}</table>"


COMMIT = "main"

# ---- data --------------------------------------------------------------------

YCSB = "results/2026-12-03/ycsb.jsonl"


def ycsb():
    rows = jsonl(YCSB)
    wls = [w for w in "abcdef" if cell(rows, "lsm", w, "run.ops_per_sec")]
    out = []
    for w in wls:
        lt, rt = (
            cell(rows, "lsm", w, "run.ops_per_sec"),
            cell(rows, "rocksdb", w, "run.ops_per_sec"),
        )
        overlap = min(lt) <= max(rt) and min(rt) <= max(lt)
        out.append(
            {
                "w": w.upper(),
                "lsm": lt,
                "rocks": rt,
                "ratio": med(rt) / med(lt),
                "overlap": overlap,
                "read_p99": med(cell(rows, "lsm", w, "run.per_op.read.p99_us"))
                if w != "e"
                else None,
                "p999": (
                    med(cell(rows, "lsm", w, "run.latency.p999_us")),
                    med(cell(rows, "rocksdb", w, "run.latency.p999_us")),
                ),
                "wamp": (
                    med(cell(rows, "lsm", w, "run.write_amplification")),
                    med(cell(rows, "rocksdb", w, "run.write_amplification")),
                ),
                "samp": (
                    med(cell(rows, "lsm", w, "run.space_amplification")),
                    med(cell(rows, "rocksdb", w, "run.space_amplification")),
                ),
            }
        )
    loads = {
        (r["engine"], r["value_size"]): r["load"]["ops_per_sec"]
        for r in rows
        if r["workload"] == "load"
    }
    scans = {r["engine"]: r["scan"]["secs"] for r in rows if r["workload"] == "scan1m"}
    return rows, out, loads, scans


def backups():
    return [load(rel(p)) for p in files("results/backup/*.json")]


def tpcc():
    return [load(rel(p)) for p in files("results/tpcc/*.json")]


def tpcc_runner():
    """(configuration, report) for each run of the latest fsync on/off
    comparison on one GitHub runner, e.g. ("sync-t32-r1", {...}). Only
    baselines live in `baseline-*` directories; A/B runs of a change go
    elsewhere, so they are never read as the baseline."""
    dirs = files("results/tpcc/*-runner-fsync/baseline-*")
    if not dirs:
        return []
    out = []
    for p in files(f"{rel(dirs[-1])}/*/[0-9]*.json"):
        out.append((Path(p).parent.name, load(rel(p))))
    return out


def columnar():
    lsm = [
        r
        for p in files("results/columnar/query-lsm-stats-*.jsonl")
        for r in jsonl(rel(p))
    ]
    duck = [
        r for p in files("results/columnar/query-duckdb-*.jsonl") for r in jsonl(rel(p))
    ]
    loads = [load(rel(p)) for p in files("results/columnar/load-*.json")]
    return lsm, duck, loads


def box_swap() -> str:
    import re

    t = (ROOT / "results/2026-12-03/box-before.txt").read_text()
    m = re.search(r"total = ([\d.]+)M\s+used = ([\d.]+)M", t)
    return f"swap was {float(m.group(2)) / 1024:.1f} of {float(m.group(1)) / 1024:.1f} GiB used" if m else "swap use was not recorded"


def slot_record(step: str):
    """The latest slot record of exactly this step (not steps it prefixes)."""
    recs = [r for r in (load(rel(p)) for p in files(f"results/slot/{step}-*.json")) if r.get("step") == step]
    return recs[-1] if recs else None


def quiet_note(step_prefix: str) -> str:
    """A note when a slot step started above the quiet gate (1-minute load)."""
    rec = slot_record(step_prefix)
    if not rec or rec.get("quiet_gate_met", True):
        return ""
    load1 = float(re.search(r"load averages: ([\d.]+)", rec["before"]["uptime"]).group(1))
    return f"not fully quiet: 1-minute load {load1:.2f} at the start, gate {rec['quiet_gate_load1_max']}"


def slot_conditions():
    """Slot steps above the quiet gate, and the foreign processes recorded."""
    recs = [load(rel(p)) for p in files("results/slot/*.json")]
    noisy = []
    foreign = []
    for r in recs:
        if not r.get("quiet_gate_met", True):
            noisy.append((r["step"], float(re.search(r"load averages: ([\d.]+)", r["before"]["uptime"]).group(1))))
        for when in ("before", "after"):
            for cmd, cpu, mem in foreign_procs(r[when]):
                foreign.append((r["step"], when, process_label(cmd), cpu, mem))
    return recs, noisy, foreign


HOST_CATEGORIES = ("claude/session", "build/compile", "browser", "docker/vm", "system", "other")


def process_label(cmd: str) -> str:
    """A committed record names a process category (scripts/host_categories.py),
    which is shown whole; an older one names a path, shown by its last part."""
    return cmd if cmd in HOST_CATEGORIES else cmd.rsplit("/", 1)[-1]


def foreign_procs(state: dict) -> list:
    """(command, cpu, rss) of processes over 50% CPU or 1 GB RSS in a slot
    record's machine state. Older records list them in `foreign`; records
    from the timed-step procedure keep the top 10 by CPU (`ps -Ao
    pcpu,rss,comm -r`) instead, and the same thresholds apply to those."""
    if "foreign" in state:
        out = []
        for item in filter(None, (x.strip() for x in state["foreign"].split(";"))):
            _pid, cpu, mem, cmd = item.split(None, 3)
            out.append((cmd, cpu, mem))
        return out
    out = []
    for line in state.get("top10", "").splitlines()[1:]:
        cpu, rss_kb, cmd = line.split(None, 2)
        if float(cpu) > 50 or int(rss_kb) > 1048576:
            out.append((cmd, f"{float(cpu)}%", f"{int(rss_kb) // 1024}MB"))
    return out


def nbad(c) -> int:
    """Bad chunks of a campaign summary. A chunk can be both anomalous (its
    record) and failed (its exit code); count chunks, not entries."""
    return len(
        {tuple(a.split("/")[1:3]) for a in c["anomalous_chunks"]}
        | {(f["artifact"], str(f["chunk"])) for f in c["failed_chunks"]}
    )


def compaction_study():
    rows = jsonl("results/compaction/ycsb.jsonl")
    groups = {}
    for r in rows:
        key = (r["workload"], r["engine"], r.get("compaction_threads"), r.get("compaction_pick"))
        groups.setdefault(key, []).append(r)
    out = []
    for (w, e, t, p), rs in sorted(groups.items(), key=lambda kv: str(kv[0])):
        ph = "load" if w == "load" else "run"
        sa_field = "space_amplification" if ph == "run" else "space_amplification_after_settle"
        out.append({
            "workload": w, "engine": e, "threads": t, "pick": {"rr": "round-robin", "min": "min-overlap"}.get(p, p),
            "wa": med([r[ph]["write_amplification"] for r in rs]),
            "sa": med([r[ph][sa_field] for r in rs]),
            "sa_max": max(r[ph][sa_field] for r in rs),
            "wa_max": max(r[ph]["write_amplification"] for r in rs),
            "tp": med([r[ph]["ops_per_sec"] for r in rs]),
            "p999": med([r[ph]["latency"]["p999_us"] for r in rs]),
            "n": len(rs),
        })
    return out


def norm_result(xs):
    return [
        str(int(float(x)))
        if isinstance(x, (int, float)) or str(x).lstrip("-").isdigit()
        else str(x)
        for x in xs
    ]


def clean_replays(r) -> int:
    """Replays in a repro summary (scripts/repro_summary.py) that ended clean."""
    return sum(
        1
        for a in r["attempts"]
        if a["exit_code"] == 0 and a["problems"] == 0 and not a["si_violation"] and a["final_total"] == a["expected_total"]
    )


def campaign(mode):
    return load(f"results/evidence/campaigns/{mode}/summary.json")


# What each campaign mode's negative-control build does wrong. A mode that is
# not here gets no description, only "a deliberately broken build".
CONTROL_BUILDS = {
    "learner": "a server built to confirm reads through a learner",
    "linear-skew": "a server whose nodes serve reads with no ReadIndex round",
    "txn-skew": "a timestamp oracle that takes the leader's clock even when it is behind the last timestamp",
    "linear-split": "a replica that serves a read without checking its keys against the shard's bounds again",
}


def control_sentence(mode, nc) -> str:
    """A campaign's negative control: what the build breaks, by the campaign's
    mode, and how it was caught, from the control's own record. Only a
    register run that came out not linearizable is called that; a
    transactional control is caught by its own check."""
    build = CONTROL_BUILDS.get(mode, "a deliberately broken build")
    how = "not linearizable" if nc.get("linearizable") == [False] else "its check failed"
    return f" Negative control: the same chunk on {esc(build)} (seed {nc['seed']}) " + (
        f"was caught: {how}, as required." if nc["caught"] else "<span class=miss>was not caught</span>."
    )


def split_actions(c) -> str:
    """For a campaign whose nemesis splits and merges: how many of each. They
    are the "other actions" of its fault count."""
    f = c.get("faults_by_type") or {}
    if "split" not in f:
        return ""
    return f" The other actions are {f['split']:,} splits and {f.get('merge', 0):,} merges."


def earlier_runs_sentence(runs) -> str:
    """One sentence for each run summary that left chunks out as invalid: the
    hours it counts, and the bad chunks among the chunks it kept."""
    out = ""
    for r in runs:
        left = len(r.get("invalid_chunks") or [])
        if left:
            bad = nbad(r)
            out += (
                f" An earlier run ({r['run_id']}) counts {r['load_hours']} h of its {r['planned_seconds'] / 3600:g} h: "
                f"{left} of its {r['chunks']} chunks were left out as invalid, and the rest had {bad} bad chunk{'' if bad == 1 else 's'} "
                "(<code>results/evidence/campaigns/split/outcome.md</code> says why they were left out)."
            )
    return out


def earlier_split_run() -> str:
    """The split campaign's runs that count only part of their hours."""
    return earlier_runs_sentence(load(rel(p)) for p in files("results/evidence/campaigns/split/run-*/summary.json"))


def faults(c) -> str:
    """A campaign's fault count from its nemesis.json (scripts/nemesis_counts.py),
    which splits its nemesis events into faults, recoveries and other actions
    (a learner's adds and removes); without one, only the event total."""
    for p in files("results/evidence/campaigns/*/nemesis.json"):
        n = load(rel(p))
        if str(n["run_id"]) == str(c["run_id"]):
            other = f" and {n['other']:,} other actions" if n.get("other") else ""
            return f"{n['faults']:,} faults ({n['events']:,} nemesis events: {n['recoveries']:,} recoveries{other})"
    return f"{c['nemesis_events']:,} nemesis events"


# ---- page ------------------------------------------------------------------------


def scorecard() -> tuple[str, list[str]]:
    rows, wl, loads, scans = ycsb()
    misses = []
    R = []

    worst = max(wl, key=lambda x: x["ratio"])
    real = [x for x in wl if not x["overlap"]]
    gap_txt = (
        ", ".join(
            f"{x['w']} {'RocksDB' if x['ratio'] > 1 else 'this engine'} {max(x['ratio'], 1 / x['ratio']):.2f}x faster"
            for x in real
        )
        or "none"
    )
    for lim, label in (
        (2.0, "YCSB A to F within 2x of RocksDB"),
        (1.5, "Within 1.5x of RocksDB on every YCSB workload"),
    ):
        ok = all(x["ratio"] <= lim for x in wl)
        R.append(
            [
                label,
                f"largest median gap {worst['ratio']:.2f}x ({worst['w']}); gaps outside run-to-run noise: {gap_txt}",
                status("unverified" if ok else "miss"),
            ]
        )

    best = max(v for (e, _), v in loads.items() if e == "lsm")
    txt = "; ".join(
        f"{fk(loads[('lsm', s)])} writes/s at {s} B values (RocksDB {fk(loads[('rocksdb', s)])})"
        for s in sorted({s for _, s in loads}, reverse=True)
    )
    R.append(
        [
            "500k writes/s, single node",
            txt + "; one run each; RocksDB ran with its statistics on",
            status("met" if best >= 500_000 else "miss"),
        ]
    )
    if best < 500_000:
        misses.append(
            f"Single-node writes: best {fk(best)}/s against 500k. The WAL write and memtable insert are serialised per commit group; see the README's gaps section."
        )

    rp = [x["read_p99"] for x in wl if x["read_p99"] is not None]
    R.append(
        [
            "Point-read p99 under 1 ms",
            f"this engine's reads' own p99 {min(rp):.0f} to {max(rp):.0f} µs (median of 3 runs, workloads A to D and F)",
            status("met" if max(rp) < 1000 else "miss"),
        ]
    )
    s = min(scans["lsm"]) * 1000
    R.append(
        [
            "1M-row range scan under 500 ms",
            f"{s:.0f} ms best of {len(scans['lsm'])} (RocksDB {min(scans['rocksdb']) * 1000:.0f} ms, with its statistics on)",
            status("met" if s < 500 else "miss"),
        ]
    )

    tl = [load(rel(p)) for p in files("results/tickload/*.json")]
    big = [t for t in tl if t["rows"] >= 1_000_000_000]
    if big:
        t = big[0]
        R.append(
            [
                "1B tick rows ingested, bytes/row and compression reported",
                f"{t['rows'] / 1e9:.0f}B rows at {fk(t['rows_per_sec'])} rows/s, {t['on_disk_bytes_per_row']:.1f} B/row on disk, {t['compression_ratio']:.2f}x with LZ4 (one run)",
                status("met"),
            ]
        )

    sweep = jsonl("results/evidence/raft-sweep.jsonl")
    lin = campaign("linear")
    if lin:
        bad = len(lin["anomalous_chunks"]) + len(lin["failed_chunks"])
        R.append(
            [
                "Linearizable, 0 violations over 10 h of fault injection",
                f"{lin['load_hours']} h of load in {lin['chunks']} chunks at <code>{esc(lin['commit'][:7])}</code>, {faults(lin)}, {bad} bad chunks; "
                "it ran before the snapshot-install fixes",
                status("met" if bad == 0 and lin["load_hours"] >= 10 else "miss"),
            ]
        )
    else:
        R.append(
            [
                "Linearizable, 0 violations over 10 h of fault injection",
                "10 h campaign running on GitHub Actions; not committed yet",
                status("pending"),
            ]
        )
    fo = (load("results/evidence/summary.json") or {}).get("failover")
    if fo:
        R.append(
            [
                "Failover under 2 s",
                f"first write after a leader stop: median {fo['first_write_ms_median']} ms, max {fo['first_write_ms_max']} ms over {fo['runs']} runs (3 nodes, localhost)",
                status("met" if fo["first_write_ms_max"] < 2000 else "miss"),
            ]
        )
    R.append(
        [
            "10-node cluster at 5M writes/s aggregate",
            "needs 10 machines; not run (no paid hardware)",
            status("notrun"),
        ]
    )
    misses.append(
        "The 10-node, 5M writes/s target and the 10B-row target need hardware this project does not pay for; neither has been run."
    )

    worst_w = max(wl, key=lambda x: x["wamp"][0] / x["wamp"][1])
    worst_s = max(wl, key=lambda x: x["samp"][0] / x["samp"][1])
    wr, sr = (
        worst_w["wamp"][0] / worst_w["wamp"][1],
        worst_s["samp"][0] / worst_s["samp"][1],
    )
    ok = wr <= 1.2 and sr <= 1.2
    over = [x["w"] for x in wl if x["wamp"][0] / x["wamp"][1] > 1.2]
    study = compaction_study()
    tuned = ""
    partial = False
    if study:
        a = [c for c in study if c["workload"] == "a"]
        rocks = [c for c in a if c["engine"] == "rocksdb"][0]
        t4 = [c for c in a if c["engine"] == "lsm" and c["threads"] == 4]
        dflt = [c for c in a if c["engine"] == "lsm" and c["threads"] == 1 and c["pick"] == "round-robin"][0]
        t4_ratio = max(c["wa"] for c in t4) / rocks["wa"]
        worst_run = max(t4, key=lambda c: c["wa_max"])
        partial = t4_ratio <= 1.2 and max(c["sa"] for c in t4) / rocks["sa"] <= 1.2
        tuned = (
            f"; Dec 4 study on A: {t4_ratio:.2f}x with 4 compaction threads (median of 3, either picker; "
            f"one {worst_run['pick']} run {worst_run['wa_max'] / rocks['wa']:.2f}x), {dflt['wa'] / rocks['wa']:.2f}x with the defaults; "
            f"{', '.join(w for w in over if w != 'A') or 'no other workload'} not studied"
        )
    R.append(
        [
            "Write and space amplification within 20% of RocksDB",
            f"Dec 3 defaults: worst write amp {worst_w['wamp'][0]:.2f} vs {worst_w['wamp'][1]:.2f} ({wr:.2f}x, {worst_w['w']}), "
            f"worst space amp {sr:.2f}x ({worst_s['w']}){tuned}; RocksDB's bytes were counted with its statistics on, which slowed it; on a Linux runner its bytes were the same with them off (Dec 10)",
            status("met" if ok else "partial" if partial else "miss")
            + (" on A with 4 threads, narrowly; not on the defaults; F not studied" if partial and not ok else ""),
        ]
    )
    if not ok:
        misses.append(
            f"Write amplification is more than 20% above RocksDB's on {', '.join(over)} with the default compaction settings (Dec 3 pass; RocksDB ran with its statistics on, which on a Linux runner did not change its bytes)."
            + (" The Dec 4 study brings A inside the target with 4 compaction threads, narrowly; F was not studied." if partial else "")
        )

    full = campaign("txn-50h")
    first = campaign("txn")
    if full:
        bad = nbad(full)
        history = ""
        if first and nbad(first):
            seed = first["failed_chunks"][0]["seed"] if first["failed_chunks"] else None
            chunks = jsonl("results/evidence/campaigns/txn/chunks.jsonl")
            jobs = len({ch["artifact"] for ch in chunks})
            bad_chunk = next((ch for ch in chunks if seed is not None and ch["seed"] == seed), None)
            replays = [
                (label, r)
                for label, f in (
                    ("on the code it failed on", "txn-591500001"),
                    ("after PR 14's fixes", "txn-591500001-after-pr14"),
                    ("after PR 19 and PR 20", "txn-591500001-after-pr20"),
                )
                for r in [load(f"results/evidence/repro/{f}.json")]
                if r
            ]
            history = (
                f"; the first campaign (run {first['run_id']}) found a stale read"
                + (f" at seed {seed}" if seed else "")
                + (
                    f" in chunk {bad_chunk['chunk'] + 1} of its job, between {bad_chunk['chunk'] * bad_chunk['duration_s'] // 60} and "
                    f"{(bad_chunk['chunk'] + 1) * bad_chunk['duration_s'] // 60} minutes into its job"
                    if bad_chunk
                    else ""
                )
                + f", and was stopped ({first['load_hours']} load-hours summed over {len(chunks)} chunks from {jobs} parallel jobs). "
                "Its suspected source is a snapshot install cut short by a kill; fixes for that landed"
                + (
                    (
                        ", and one stale read in the same area has one possible cause fixed, not shown to be its cause (below)"
                        if apply_errors()
                        else ", and one unexplained stale read in the same area is still open (below)"
                    )
                    if (load("results/evidence/repro/snapshot-crash-stale-read.json") or {}).get("total_fail") == 0
                    else ""
                )
                + (
                    ". Replays of that seed are weak evidence either way: "
                    + ", ".join(
                        f"{len(r['attempts']) - clean_replays(r)} of {len(r['attempts'])}{' replays failed' if i == 0 else ''} {label}"
                        for i, (label, r) in enumerate(replays)
                    )
                    if replays
                    else ""
                )
            )
        R.append(
            [
                "Transactional Jepsen, 50 h, 0 anomalies at SI",
                f"{full['load_hours']:.0f} h in {full['chunks']} chunks at <code>{esc(full['commit'][:7])}</code> (run {full['run_id']}), "
                f"{faults(full)}, {bad} bad chunk{'s' if bad != 1 else ''}{history}",
                status("met" if bad == 0 and full["load_hours"] >= 50 else "miss"),
            ]
        )
        crash = load("results/evidence/repro/snapshot-crash-stale-read.json")
        if crash and crash["total_fail"] == 0:
            a = apply_errors()
            misses.append(
                (
                    f"Not confirmed: one stale read in a crash test ({crash['failing_test']}, CI run {crash['failing_run']}). "
                    f"{crash['total_pass']:,} reruns passed and none reproduced it. "
                    f"A cause of this kind of stale read, a replica that ignored a failed engine write during apply, is reproduced in the simulator "
                    f"({a['nc_stale']} of {a['nc_seeds']} seeds not linearizable) and fixed in PR 56 ({a['fix_ok']} of {a['seeds']} pass); "
                    "the run's logs were lost, so it is not confirmed that this was its cause."
                )
                if a
                else (
                    f"Open: one unexplained stale read in a crash test ({crash['failing_test']}, CI run {crash['failing_run']}). "
                    f"{crash['total_pass']:,} reruns passed and none reproduced it."
                )
            )
    txn = first
    if not full and txn:
        bad = nbad(txn)
        found = [
            r
            for p in files("results/evidence/jepsen-txn/[0-9]*.json")
            for r in [load(rel(p))]
            if r["params"]["seed"] in {c["seed"] for c in txn["failed_chunks"]}
        ]
        what = ""
        if found:
            t = found[0]["txn"]
            flagged = sum(x.startswith("audit") for x in t["problems"])
            what = (
                f"; open anomaly in run {txn['run_id']}, seed {found[0]['params']['seed']}: a stale read; "
                f"final total {t['final_total']} against {t['expected_total']}, consistent with a lost update; {flagged} audits flagged. "
                "These hours ran on code with the bug and do not count; the 50 h restart from zero once the fix lands"
            )
        R.append(
            [
                "Transactional Jepsen, 50 h, 0 anomalies at SI",
                f"{txn['load_hours']} h in {txn['chunks']} chunks, {faults(txn)}, {bad} bad chunk{'s' if bad != 1 else ''}{what}",
                status("met" if bad == 0 and txn["load_hours"] >= 50 else "miss"),
            ]
        )
        if bad:
            misses.append(
                f"Snapshot isolation: the 50 h transactional campaign found an anomaly (run {txn['run_id']}"
                + (f", seed {found[0]['params']['seed']}, final total {found[0]['txn']['final_total']} against {found[0]['txn']['expected_total']}" if found else "")
                + "). It stays open until a full 50 h run on the fixed code is clean."
            )
    elif not full:
        runs = [load(rel(p)) for p in files("results/evidence/jepsen-txn/[0-9]*.json")]
        secs = sum(r["params"]["duration_s"] for r in runs)
        R.append(
            [
                "Transactional Jepsen, 50 h, 0 anomalies at SI",
                f"{secs / 60:.0f} minutes of shorter runs committed; no 50 h campaign result is committed",
                status("pending"),
            ]
        )

    tp = tpcc()
    runner = [r for _, r in tpcc_runner() if r["fsync"] and r["terminals"] == 32]
    if runner:
        v = [t["tpmc_equivalent"] for t in runner]
        viol = sum(len(t["consistency_violations"]) for t in runner)
        unknown = sum(t["unknown_outcomes"] for t in runner)
        ok = med(v) >= 10_000 and viol == 0 and unknown == 0
        R.append(
            [
                "TPC-C-style 10k tpmC-equivalent on 5 nodes",
                f"median {med(v):,.0f} ({min(v):,.0f} to {max(v):,.0f}) over {len(v)} runs with the Raft log fsynced, {viol} consistency violations; all 5 nodes on one 4-vCPU GitHub runner (the laptop, where a sync is a full cache flush, is far slower)",
                status("met" if ok else "miss"),
            ]
        )
        if not ok:
            misses.append(f"TPC-C-style: median {med(v):,.0f} tpmC-equivalent against 10k.")
    elif tp:
        v = [t["tpmc_equivalent"] for t in tp]
        viol = sum(len(t["consistency_violations"]) for t in tp)
        ok = med(v) >= 10_000 and viol == 0
        R.append(
            [
                "TPC-C-style 10k tpmC-equivalent on 5 nodes",
                f"median {med(v):,.0f} ({min(v):,.0f} to {max(v):,.0f}) over {len(v)} runs, {viol} consistency violations; all 5 nodes on one laptop",
                status("met" if ok else "miss"),
            ]
        )
        if not ok:
            misses.append(
                f"TPC-C-style: median {med(v):,.0f} tpmC-equivalent against 10k, with all five nodes sharing one laptop."
            )
    else:
        failed = files("results/tpcc/failed-*")
        R.append(
            [
                "TPC-C-style 10k tpmC-equivalent on 5 nodes",
                "setup failed: a learner added by the rebalance never caught up; node logs committed"
                if failed
                else "no committed run",
                status("notmeasured" if failed else "notrun"),
            ]
        )
        if failed:
            misses.append(
                "TPC-C-style: not measured. The first run hung in cluster setup on a learner that never caught up; "
                "a Raft fix for lost snapshots is being verified before a rerun."
            )

    lsm, duck, _ = columnar()
    if lsm and duck:
        d = {r["query"]: r for r in duck}
        ratios = [
            (r["query"], r["median_ms"] / d[r["query"]]["median_ms"])
            for r in lsm
            if r["query"] in d
        ]
        worst_q = max(ratios, key=lambda x: x[1])
        ok = worst_q[1] <= 1.5
        R.append(
            [
                "Tick aggregates within 1.5x of DuckDB on 1B rows",
                f"worst query {worst_q[0]} at {worst_q[1]:.2f}x DuckDB's time",
                status("met" if ok else "miss"),
            ]
        )
        if not ok:
            slow = [f"{q} {x:.2f}x" for q, x in ratios if x > 1.5]
            misses.append(f"Columnar: slower than 1.5x DuckDB on {', '.join(slow)}.")
    else:
        R.append(
            [
                "Tick aggregates within 1.5x of DuckDB on 1B rows",
                "no committed run",
                status("notrun"),
            ]
        )

    R.append(
        ["10B rows under management", "not run (disk; see above)", status("notrun")]
    )
    R.append(
        [
            "Exchange and search engines run their suites on it, plus a 48 h soak",
            "adapters not built yet",
            status("pending"),
        ]
    )

    bk = backups()
    if bk:
        m = [b["projected_1tib_minutes"]["backup"] for b in bk]
        rm = [b["projected_1tib_minutes"]["restore"] for b in bk]
        gib = bk[0]["backup"]["bytes"] / 2**30
        ok = med(m) < 30 and med(rm) < 30
        R.append(
            [
                "Backup and restore of 1 TB under 30 minutes",
                (
                    f"projected from {len(bk)} runs on {gib:.1f} GiB: backup median {med(m):.0f} min ({min(m):.0f} to {max(m):.0f}), restore median {med(rm):.0f} min"
                    if len(bk) > 2
                    else f"projected from {len(bk)} runs on {gib:.1f} GiB: backup "
                    + " and ".join(f"{x:.0f}" for x in m)
                    + " min, restore "
                    + " and ".join(f"{x:.0f}" for x in rm)
                    + " min"
                )
                + "".join(
                    f"; run excluded: it started far above the quiet gate, and it was the only run to meet the target "
                    f"({x['backup_mib_s']:.0f} MiB/s, {x['projected_1tib_minutes']['backup']:.0f} min projected)"
                    for x in (load(rel(p)) for p in files("results/backup/excluded/*.json"))
                ),
                status("met" if ok else "miss"),
            ]
        )
        if not ok:
            misses.append(
                f"Backup: 1 TiB projects to {med(m):.0f} min backup and {med(rm):.0f} min restore (medians) from a {gib:.1f} GiB measurement; {sum(x < 30 for x in m)} of {len(m)} backup runs projected under 30 minutes. A 1 TB run has not been done."
            )
    head = ["Roadmap target", "Measured", "Status"]
    return table(head, R, left=2), misses


def section_ycsb() -> str:
    rows, wl, loads, scans = ycsb()
    m = rows[0]["machine"]
    body = []
    for x in wl:
        verdict = (
            "within noise"
            if x["overlap"]
            else (
                f"RocksDB {x['ratio']:.2f}x faster"
                if x["ratio"] > 1
                else f"this engine {1 / x['ratio']:.2f}x faster"
            )
        )
        body.append(
            [
                x["w"],
                f"{fk(med(x['lsm']))} ({fk(min(x['lsm']))} to {fk(max(x['lsm']))})",
                f"{fk(med(x['rocks']))} ({fk(min(x['rocks']))} to {fk(max(x['rocks']))})",
                verdict,
                f"{x['p999'][0]:.0f} / {x['p999'][1]:.0f}",
                f"{x['wamp'][0]:.2f} / {x['wamp'][1]:.2f}",
                f"{x['samp'][0]:.2f} / {x['samp'][1]:.2f}",
            ]
        )
    return (
        "<h2>YCSB A to F against RocksDB</h2>"
        "<p><strong>Unverified.</strong> RocksDB ran with its statistics on (<code>enable_statistics()</code>), a cost this engine does not pay. "
        "On a Linux runner that cost made RocksDB several times slower (<code>results/fillbench/2026-12-10-rocksdb-runner/</code>); "
        "on this laptop it is not measured, so the verdicts below do not compare the engines until a statistics-off rerun.</p>"
        f"<p>{esc(m['cpu'])}, {m['ncpu']} cores, {int(m['mem_bytes']) // 2**30} GiB, macOS {esc(m['os'])}. "
        f"{rows[0]['records']:,} records of {rows[0]['value_size']} B, {rows[0]['ops']:,} operations, {rows[0]['threads']} client threads, sync off, both engines in one binary. "
        "Three runs per cell from a fresh load; median shown with the min-to-max range. "
        "A gap is called real only when the two ranges do not overlap.</p>"
        + table(
            [
                "Workload",
                "This engine ops/s",
                "RocksDB ops/s",
                "Verdict",
                "p99.9 µs (this / RocksDB)",
                "Write amp",
                "Space amp",
            ],
            body,
        )
        + f"<p class=meta>The runs were made in a benchmark slot with other work on the laptop paused, but {box_swap()} and the records do not name the commit. "
        f"Run-to-run spreads up to {max(max(spread(x['lsm']), spread(x['rocks'])) for x in wl) * 100:.0f}% mean only "
        f"{', '.join(x['w'] for x in wl if not x['overlap']) or 'no workload'}'s gap is measurable.</p>"
        + src(YCSB)
    )


def section_slot() -> str:
    recs, noisy, foreign = slot_conditions()
    if not recs:
        return ""
    worst = sorted(noisy, key=lambda x: -x[1])[:2]
    f_rows = [[esc(step), when, esc(cmd), cpu, mem] for step, when, cmd, cpu, mem in foreign]
    return (
        "<h2>Benchmark slot of Dec 4: machine conditions</h2>"
        f"<p>Every step of the slot (columnar, backup, compaction, TPC-C) has a record of the machine before and after it. "
        f"<span class=miss>{len(noisy)} of {len(recs)} steps started with the 1-minute load above the 2.5 quiet gate</span>; the worst were "
        + ", ".join(f"{esc(s)} ({l:.2f})" for s, l in worst)
        + ". Foreign processes over 1 GB or 50% CPU recorded:</p>"
        + table(["Step", "When", "Process", "CPU", "Memory"], f_rows, left=3)
        + src("results/slot/")
    )


def backup_trend(excluded, bk) -> str:
    """How backup and restore throughput moved across every run, excluded
    first (the order they ran in), computed rather than written."""
    runs = [load(rel(p)) for p in excluded] + bk
    b = [x["backup_mib_s"] for x in runs]
    r = [x["restore_mib_s"] for x in runs]
    fell = lambda v: all(x > y for x, y in zip(v, v[1:]))  # noqa: E731
    out = "Backup throughput fell from run to run; " if fell(b) else "Backup throughput did not fall from run to run; "
    if fell(r):
        return out + "restore's fell from run to run too." if fell(b) else out + "restore's fell from run to run."
    if r[-1] > r[-2]:
        return out + "restore's did not (it rose between the last two runs)."
    return out + "restore's did not."


def section_backup() -> str:
    bk = backups()
    if not bk:
        return ""
    excluded = files("results/backup/excluded/*.json")
    first = len(excluded)
    rows = [
        [
            f"run {i + 1 + first}",
            f"{b['backup']['bytes'] / 2**30:.1f} GiB, {b['backup']['files']} files",
            f"{b['backup_mib_s']:.0f}",
            f"{b['verify']['bytes'] / b['verify']['secs'] / 2**20:.0f}",
            f"{b['restore_mib_s']:.0f}",
            f"{b['backup']['pause_secs'] * 1000:.0f} ms",
            f"{b['projected_1tib_minutes']['backup']:.0f} / {b['projected_1tib_minutes']['restore']:.0f}",
            quiet_note(f"backup-run{i + 1 + first}") or "quiet",
        ]
        for i, b in enumerate(bk)
    ]
    ex_note = ""
    if excluded:
        rec = slot_record("backup-run1")
        x = load(rel(excluded[0]))
        ex_note = (
            f"<p class=meta>Run 1 is not used: {esc(quiet_note('backup-run1'))}, with "
            f"{int(rec['before']['swap_used_mb']) / 1024:.1f} GiB of swap in use. It was the only run to meet the target "
            f"({x['backup_mib_s']:.0f} MiB/s, {x['projected_1tib_minutes']['backup']:.0f} min projected for 1 TiB), so dropping it moves the result. "
            "Its record is kept in results/backup/excluded/.</p>"
        )
    return (
        "<h2>Backup and restore</h2>"
        "<p>Online backup of a 3B-row engine directory (about twice RAM, so it cannot all stay in the page cache; the key count scans the source just before the backup, and verify and restore read a backup just written, so some of those reads can be served from it) to the same SSD, then verify, restore, open the copy and compare key counts. "
        "The 1 TiB times are projections from measured throughput: the laptop cannot hold 1 TB plus two copies.</p>"
        + table(
            [
                "Run",
                "Data",
                "Backup MiB/s",
                "Verify MiB/s",
                "Restore MiB/s",
                "Writers paused",
                "1 TiB min (backup / restore)",
                "Machine",
            ],
            rows,
        )
        + ex_note
        + f"<p class=meta>{backup_trend(excluded, bk)} Each run writes about {2 * bk[0]['backup']['bytes'] / 1e9:.0f} GB (backup plus restore) to the same SSD; sustained writes slowing the SSD may explain backup's fall, but that has not been measured separately.</p>"
        + src(*[rel(p) for p in files("results/backup/*.json") + excluded])
    )


def load_time(x) -> str:
    """A load time, unless the slot record says the step broke the swap rule."""
    step = "columnar-duckdb-load" if x.get("system") == "duckdb" else "columnar-load"
    rec = slot_record(step)
    if rec and not rec["swap_growth_ok"]:
        return f"not reported (swap grew {rec['swap_growth_mb']:,} MB during the step)"
    return f"{x['load_secs']:.1f}"


def section_compaction() -> str:
    st = compaction_study()
    if not st:
        return ""
    rocks = {c["workload"]: c for c in st if c["engine"] == "rocksdb"}
    rows = []
    for c in st:
        r = rocks[c["workload"]]
        name = "RocksDB" if c["engine"] == "rocksdb" else f"this engine, {c['threads']} thread{'s' if c['threads'] > 1 else ''}, {c['pick']}"
        flag = f" (one run {c['sa_max']:.2f})" if c["sa_max"] > 1.5 * c["sa"] else ""
        rows.append([
            "load" if c["workload"] == "load" else c["workload"].upper(),
            esc(name),
            f"{c['wa']:.2f}",
            f"{c['wa'] / r['wa']:.2f}x" if c["engine"] != "rocksdb" else "reference",
            f"{c['sa']:.2f}{flag}",
            fk(c["tp"]),
            f"{c['p999']:.0f}",
        ])
    return (
        "<h2>Compaction study</h2>"
        "<p>Write and space amplification for each compaction configuration against RocksDB, three runs each, medians. "
        "The target is within 20% of RocksDB's write and space amplification. Both engines ran slower than in the YCSB pass above "
        "(the same SSD had just taken the backup runs), so compare the configurations with each other, not with that pass. "
        "RocksDB ran with its statistics on, which slowed it; on a Linux runner its write and space amplification were the same with them off "
        "(Dec 10, <code>results/compaction/2026-12-10-linux-statsoff/</code>).</p>"
        + table(["Phase", "Configuration", "Write amp", "vs RocksDB", "Space amp", "ops/s", "p99.9 µs"], rows, left=2)
        + src("results/compaction/ycsb.jsonl")
    )


def section_tpcc() -> str:
    tp = tpcc()
    failed = files("results/tpcc/failed-*")
    if not tp and failed:
        return (
            "<h2>TPC-C-style workload</h2>"
            "<p class=miss>Not measured.</p><p>The first run hung during cluster setup: "
            "a learner added by the rebalance never caught up and the admin client gave up. The likely cause is a Raft liveness gap: "
            "a leader that sent a snapshot waited for its acknowledgement with nothing to resend a lost one. "
            "A fix with a test is being verified; TPC-C will be rerun after it lands.</p>"
            + src(*[rel(p) for p in failed])
        )
    if not tp:
        return ""
    rows = [
        [
            f"seed run {i + 1}",
            t["nodes"],
            t["shards"],
            t["warehouses"],
            t["terminals"],
            f"{t['tpmc_equivalent']:,.0f}",
            f"{t['transactions_per_sec']:,.0f}",
            t["unknown_outcomes"],
            len(t["consistency_violations"]),
            "on" if t["fsync"] else "off",
        ]
        for i, t in enumerate(tp)
    ]
    return (
        "<h2>TPC-C-style workload</h2>"
        "<p>New-order, payment, order-status, delivery and stock-level mix over cross-shard transactions, all nodes as local processes on one laptop. "
        "This is a tpmC-equivalent from this harness, not an audited tpmC. After each run the TPC-C consistency conditions are checked.</p>"
        + table(
            [
                "Run",
                "Nodes",
                "Shards",
                "Warehouses",
                "Terminals",
                "tpmC-equiv.",
                "Txn/s",
                "Unknown outcomes",
                "Consistency violations",
                "fsync",
            ],
            rows,
        )
        + src(*[rel(p) for p in files("results/tpcc/*.json")])
        + section_tpcc_runner()
    )


def section_tpcc_runner() -> str:
    runs = tpcc_runner()
    if not runs:
        return ""
    rows = [
        [
            cfg,
            "on" if r["fsync"] else "off",
            r["terminals"],
            f"{r['tpmc_equivalent']:,.0f}",
            f"{r['transactions_per_sec']:,.0f}",
            r["unknown_outcomes"],
            len(r["consistency_violations"]),
        ]
        for cfg, r in runs
    ]
    d = rel(files("results/tpcc/*-runner-fsync/baseline-*")[-1])
    return (
        "<h3>fsync on and off on one GitHub runner</h3>"
        "<p>The same workload (5 nodes, 10 warehouses) on one 4-vCPU runner, fsync on and off alternating. "
        "The runner's disk completes a 4 KiB append and fsync in about a quarter of a millisecond (probe in the source directory); "
        "the laptop above pays a full cache flush per sync.</p>"
        + table(["Run", "fsync", "Terminals", "tpmC-equiv.", "Txn/s", "Unknown outcomes", "Consistency violations"], rows)
        + src(d)
    )


def section_columnar() -> str:
    lsm, duck, loads = columnar()
    if not (lsm and duck):
        return ""
    d = {r["query"]: r for r in duck}
    rows = []
    for r in lsm:
        q = d.get(r["query"])
        if not q:
            continue
        same = norm_result(r["result"]) == norm_result(q["result"])
        rows.append(
            [
                r["query"],
                esc(r.get("what", "")),
                f"{r['median_ms']:.1f}",
                f"{q['median_ms']:.1f}",
                f"<span class=miss>{r['median_ms'] / q['median_ms']:.2f}x (missed)</span>"
                if r["median_ms"] / q["median_ms"] > 1.5
                else f"<span class=met>{r['median_ms'] / q['median_ms']:.2f}x</span>",
                "yes" if same else "<span class=miss>no</span>",
            ]
        )
    lr = [x for x in loads if x and x.get("rows")]
    lt = ""
    if lr:
        lt = table(
            ["System", "Rows", "Load s", "Bytes/row"],
            [
                [
                    x.get("system", "lsm-columnar"),
                    f"{x['rows']:,}",
                    load_time(x),
                    f"{x.get('on_disk_bytes_per_row', x.get('bytes_per_row', 0)):.2f}",
                ]
                for x in lr
            ],
        )
    return (
        "<h2>Columnar tick queries against DuckDB</h2>"
        "<p>The same 1B synthetic tick rows loaded into the engine's columnar chunks and into DuckDB; five aggregate queries, five timed runs each after a warm-up, median shown. Both systems must return the same answer.</p>"
        + table(
            ["Query", "What", "This engine ms", "DuckDB ms", "Ratio", "Same answer"],
            rows,
            left=2,
        )
        + lt
        + "".join(
            f"<p class=meta>{esc(label)}: {esc(n)}.</p>"
            for label, n in (
                ("DuckDB queries", quiet_note("columnar-duckdb")),
                ("This engine's queries with statistics", quiet_note("columnar-lsm-stats")),
                ("This engine's queries without statistics", quiet_note("columnar-lsm-nostats")),
            )
            if n
        )
        + ("<p class=meta>Both systems' queries ran in the same noisy window, so the ratios stand with that caveat.</p>" if quiet_note("columnar-duckdb") else "")
        + src(*[rel(p) for p in files("results/columnar/*")])
    )


def section_correctness() -> str:
    parts = ["<h2>Correctness evidence</h2>"]
    sweep = jsonl("results/evidence/raft-sweep.jsonl")
    if sweep:
        s = sweep[0]
        parts.append(
            f"<p><b>Raft simulation sweep.</b> {s['seeds_3_nodes'] + s['seeds_5_nodes']:,} seeds of {s['steps']:,} steps on 3 and 5 nodes in virtual time: "
            f"{s['violations']} safety or linearizability violations across {s['partitions']:,} partitions, {s['crashes']:,} crashes and {s['elections']:,} elections; "
            f"{s['ops_ok']:,} operations completed and {s['ops_timeout']:,} timed out under faults. The record has no commit hash.</p>"
            + src("results/evidence/raft-sweep.jsonl")
        )
    runs = [(p, load(rel(p))) for p in files("results/evidence/jepsen-txn/[0-9]*.json")]
    if runs:
        rows = [
            [
                f"{r['params']['duration_s']} s",
                r["params"]["seed"],
                len(r.get("nemesis_schedule", [])),
                f"{r['stats']['txn_committed']:,}",
                f"{r['txn']['si_summary']['reads_checked']:,}" if r["txn"]["si_summary"] else "stopped at the first anomaly",
                f"{r['txn']['final_total']} / {r['txn']['expected_total']}",
                "none"
                if r["txn"]["si_violation"] is None and not r["txn"]["problems"]
                else "<span class=miss>found</span>",
            ]
            for _, r in runs
        ]
        parts.append(
            "<h3>Transactional Jepsen runs (real processes, kill / pause / partition / stall)</h3>"
            + table(
                [
                    "Length",
                    "Seed",
                    "Faults",
                    "Committed txns",
                    "Reads checked",
                    "Final total",
                    "SI anomalies",
                ],
                rows,
            )
            + src(*[rel(p) for p, _ in runs])
        )
    negs = [
        (p, load(rel(p))) for p in files("results/evidence/jepsen-txn/negative-*.json")
    ]
    if negs:
        rows = [
            [
                esc(p.stem.removeprefix("negative-")),
                len(r["txn"]["problems"]),
                f"{r['txn']['final_total']} / {r['txn']['expected_total']}",
                "yes"
                if r["txn"]["problems"] or r["txn"]["si_violation"] is not None
                else "<span class=miss>no</span>",
            ]
            for p, r in negs
        ]
        parts.append(
            "<h3>Negative controls: deliberately broken servers</h3><p>The checker must flag a server built to break isolation, or a clean result means nothing.</p>"
            + table(["Break", "Problems flagged", "Final total", "Detected"], rows)
            + src(*[rel(p) for p, _ in negs])
        )
    mut = load("results/evidence/mutants.json")
    if mut:
        rows = [
            [
                esc(m["mutant"]),
                f"<code>{esc(m['file'])}</code>",
                esc(m["must_fail"]),
                "yes" if m["caught"] else "<span class=miss>no</span>",
            ]
            for m in mut
        ]
        parts.append(
            "<h3>Mutation checks</h3>"
            + table(["Mutant", "File", "Test that must fail", "Caught"], rows, left=3)
            + src("results/evidence/mutants.json")
        )
    for mode, label in (
        ("linear", "10 h linearizability campaign"),
        ("linear-skew-10h", "10 h linearizability campaign with clock skew, a reader pinned to every node"),
        ("learner-10h", "10 h learner campaign (a leader isolated together with a learner)"),
        ("split", "6 h linearizability campaign with online splits and merges"),
        ("txn-50h", "50 h transactional campaign"),
        ("txn-skew-10h", "10 h transactional campaign with clock skew"),
        ("txn-10h", "10 h transactional campaign without skew, the comparison at the same commit"),
        ("txn", "First transactional campaign, stopped at its anomaly"),
    ):
        c = campaign(mode)
        if c:
            nc = c.get("negative_control")
            parts.append(
                f"<h3>{label}</h3><p>{c['load_hours']} h of client load under faults in {c['chunks']} chunks with distinct seeds (run {c['run_id']}), {faults(c)}, "
                f"{nbad(c)} bad chunk{'' if nbad(c) == 1 else 's'} (an anomaly or a non-zero exit), {c['unrun_seconds']} s not run. Commit <code>{esc(c['commit'][:10])}</code>."
                + split_actions(c)
                + (control_sentence(c["mode"], nc) if nc else "")
                + (earlier_split_run() if mode == "split" else "")
                + (" <span class=miss>An anomaly was found on this code: these hours do not count toward the target.</span>" if nbad(c) else "")
                + "</p>"
                + src(f"results/evidence/campaigns/{mode}/summary.json")
            )
    return "".join(parts)


def apply_errors() -> dict | None:
    """The simulator's engine-write-failure runs: the fix and the old apply."""
    d = "results/sim/2026-12-07-apply-errors"
    fix, nc = jsonl(f"{d}/cluster.jsonl"), jsonl(f"{d}/cluster-apply-nc.jsonl")
    if not fix or not nc:
        return None
    bad = [r for r in nc if not r["ok"]]
    return {
        "path": d,
        "commit": (ROOT / d / "commit").read_text().strip(),
        "seeds": len(fix),
        "fix_ok": sum(1 for r in fix if r["ok"]),
        "nc_seeds": len(nc),
        "nc_failed": len(bad),
        "nc_stale": sum(1 for r in bad if (r.get("check") or "").startswith("not linearizable")),
        "faults": sum(sum(r["world"]["io_faults"].values()) for r in fix),
        "stops": sum(sum(r["world"]["fail_stops"].values()) for r in fix),
    }


def section_dst() -> str:
    runs = sorted(files("results/sim/*/summary.json"))
    if not runs:
        return ""
    path = rel(runs[-1])
    d = load(path)
    c, cnc, e, enc = d["cluster"], d["cluster_nc"], d["engine"], d["engine_nc"]
    fp = sum(c["failpoint_crashes"].values())
    replays = [r for r in (d.get("cluster_replay"), d.get("engine_nc_replay")) if r]
    parts = [
        "<h2>Deterministic simulation</h2>",
        f"<p>Every thread of three simulated nodes (server, Raft core, engine flush and compaction) and their clients runs under one seeded scheduler, "
        f"on a virtual clock and network, with crashes, restarts, pauses, partitions, clock skew, message loss and duplication. At commit <code>{esc(d['commit'][:7])}</code>:</p>",
        table(
            ["Sweep", "Seeds", "Failed", "Notes"],
            [
                ["cluster", c["seeds"], c["failed"], f"{c['linearizable']} linearizable; {c['crashes']} crashes, {fp} at snapshot-install failpoints"],
                ["cluster, install cut short (negative control)", cnc["seeds"], cnc["failed"], f"first at seed {cnc['first_failing_seed']}"],
                ["engine", e["seeds"], e["failed"], "every write and flush returned"],
                ["engine, lost wakeup (negative control)", enc["seeds"], enc["failed"], f"all deadlocks; first at seed {enc['first_failing_seed']}"],
            ],
        ),
        "<p>CI found the engine's lost wakeup first, as a macOS job that hung until it was cancelled. The simulator was then extended until it could reproduce it: "
        f"with the fix taken out it deadlocks on {enc['failed']} of {enc['seeds']} seeds, first at seed {enc['first_failing_seed']}, and with the fix the same seeds pass. "
        + (
            "A replayed seed gives the same digest in a fresh process ("
            + ", ".join(f"seed {r['seed']}: {'identical' if r['identical'] else '<span class=miss>different</span>'}" for r in replays)
            + "). "
            if replays
            else ""
        )
        + (
            lambda a: (
                f"Engine write failures (single WAL write errors and flush outages) are injected too: with a replica that prints a failed write during apply and goes on, "
                f"as before PR 56, {a['nc_failed']} of {a['nc_seeds']} cluster seeds fail, {a['nc_stale']} of them with a read the linearizability check rejects; "
                f"with the fix, which stops that replica instead, {a['fix_ok']} of {a['seeds']} pass through {a['faults']} injected faults and {a['stops']} stops "
                f"(at <code>{esc(a['commit'][:7])}</code>, in <code>{esc(a['path'])}/</code>). "
                if a
                else ""
            )
        )(apply_errors())
        + "Interleavings are explored only at its seams: a race between two seams is still invisible to it. "
        "A crash here is a process crash, not a power loss, and a seed replays on the same binary only.</p>"
        + src(path),
    ]
    sweeps = [(p, load(rel(p))) for p in sorted(files("results/sim/sweeps/*.json"))]
    if sweeps:
        rows = []
        for _, s in sweeps:
            for j in s["jobs"]:
                w = j["sweep"]
                rows.append(
                    [
                        s["run_id"],
                        f"<code>{esc(s['head_sha'][:7])}</code>",
                        esc(j["name"]),
                        f"{w['start']:,}..{w['end']:,}" if w else "no summary",
                        f"{w['runs']:,}" if w else "",
                        (w["failed"] if not w["failed"] else f"<span class=miss>{w['failed']}</span>") if w else "",
                        f"{w['seeds_per_hour']:,}" if w else "",
                        esc(w.get("stopped", "")) if w else "",
                    ]
                )
        by = {}
        for _, s in sweeps:
            for j in s["jobs"]:
                if j["sweep"]:
                    t = by.setdefault(j["sweep"]["scenario"], [0, 0])
                    t[0] += j["sweep"]["runs"]
                    t[1] += j["sweep"]["failed"]
        totals = "; ".join(f"{sc}: {n:,} seeds, {f} failed" for sc, (n, f) in sorted(by.items()))
        parts.append(
            f"<h3>Seed sweeps on GitHub Actions</h3><p>{len(sweeps)} run{'s' if len(sweeps) != 1 else ''}. {totals}. "
            "An engine seed is far cheaper than a cluster seed, so the two counts do not add up to one figure. "
            "Each job runs fresh seeds until its time budget runs out, and prints any failing seed with its digest and replay command in its log.</p>"
            + table(["Run", "Commit", "Job", "Seeds", "Runs", "Failed", "Seeds/hour", "Stopped"], rows, left=3)
            + src(*[rel(p) for p, _ in sweeps])
        )
    return "".join(parts)


def build(out: Path, commit: str) -> Path:
    global COMMIT
    COMMIT = commit
    card, misses = scorecard()
    miss_html = (
        "<h2>What it misses</h2><ul>"
        + "".join(f"<li>{esc(m)}</li>" for m in misses)
        + "</ul>"
    )
    page = (
        "<!doctype html><html lang=en><head><meta charset=utf-8><title>storage-engine results</title>"
        "<meta name=viewport content='width=device-width,initial-scale=1'>"
        "<meta name=description content='An LSM storage engine with Raft, sharding, cross-shard transactions and SQL, measured against RocksDB and DuckDB.'>"
        f"<style>{STYLE}</style></head><body>"
        "<h1>storage-engine: results</h1>"
        "<p>A storage engine written from scratch in Rust: LSM tree, Raft replication, range sharding, MVCC with cross-shard snapshot-isolation transactions, a SQL subset and a columnar path for tick data. "
        f"Every number below is computed from JSON committed in <a href='{REPO}'>the repository</a> at <code>{esc(commit[:10])}</code>; the sentences around the numbers, such as the suspected cause of a bug, are written by hand and follow the README.</p>"
        "<h2>Roadmap scorecard</h2>"
        + card
        + miss_html
        + section_ycsb()
        + section_columnar()
        + section_tpcc()
        + section_slot()
        + section_backup()
        + section_compaction()
        + section_dst()
        + section_correctness()
        + f"<p class=meta>Generated by <code>scripts/build_site.py</code>. Methodology and limits: <a href='{REPO}#readme'>README</a>, <a href='{REPO}/blob/{esc(commit)}/DESIGN.md'>DESIGN.md</a>.</p>"
        "</body></html>"
    )
    if out.exists():
        shutil.rmtree(out)
    out.mkdir(parents=True)
    (out / "index.html").write_text(page)
    return out / "index.html"


def main() -> None:
    p = argparse.ArgumentParser()
    p.add_argument("--out", type=Path, default=ROOT / "_site")
    p.add_argument("--commit", default=None)
    a = p.parse_args()
    commit = (
        a.commit
        or subprocess.run(
            ["git", "rev-parse", "HEAD"], cwd=ROOT, capture_output=True, text=True
        ).stdout.strip()
        or "main"
    )
    f = build(a.out, commit)
    print(f"wrote {f} ({f.stat().st_size:,} bytes)")


if __name__ == "__main__":
    main()
