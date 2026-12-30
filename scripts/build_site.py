"""Build the results page for saviturswarup.com/storage-engine/ into _site/.

    python3 -I scripts/build_site.py [--out _site] [--commit SHA]

The roadmap table is the README's status table, whose every number CI
checks against committed files (scripts/check_readme_numbers.py). Every
other number on the page is computed here from committed files under
results/. Each section shows the newest result of its kind, by the date the
result was recorded (KINDS; scripts/test_build_site.py fails when a section
shows an older one). Standard library only, so the Pages workflow needs no
Rust.
"""

from __future__ import annotations

import argparse
import glob
import html
import json
import re
import shutil
import statistics
import subprocess
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT / "scripts"))
import nemesis_counts
import report  # noqa: E402
from check_readme_numbers import down, up
from result_kinds import KINDS, kind_files, newest, recorded_date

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
    """A repo-relative path; a relative p is taken from the repo root, not the cwd."""
    p = Path(p)
    return str((p if p.is_absolute() else ROOT / p).resolve().relative_to(ROOT))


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


# ---- result kinds (scripts/result_kinds.py): each section shows the newest ----

SHOWN: dict[str, set[str]] = {}


def shown(kind: str, *paths) -> list[str]:
    """Note the files a section shows for a kind, and return them."""
    out = [rel(ROOT / p) if not Path(p).is_absolute() else rel(p) for p in paths]
    SHOWN.setdefault(kind, set()).update(out)
    return out


def stale_sections(shown_by_kind: dict[str, set[str]] | None = None) -> list[str]:
    """A problem for each kind a page section shows nothing of, or shows a
    file of recorded before the newest of that kind."""
    got = SHOWN if shown_by_kind is None else shown_by_kind
    out = []
    for kind in KINDS:
        fs = kind_files(kind)
        if not fs:
            continue
        top = max(recorded_date(p) for p in fs)
        s = got.get(kind, set())
        if not s:
            out.append(f"{kind}: the page shows none of its results (newest {top})")
        for p in sorted(s):
            if recorded_date(p) < top:
                out.append(f"{kind}: shows {p}, recorded {recorded_date(p)}; the newest of its kind is {top}")
    return out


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



def nbad(c) -> int:
    """Bad chunks of a campaign summary. A chunk can be both anomalous (its
    record) and failed (its exit code); count chunks, not entries."""
    return len(
        {tuple(a.split("/")[1:3]) for a in c["anomalous_chunks"]}
        | {(f["artifact"], str(f["chunk"])) for f in c["failed_chunks"]}
    )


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


# ---- the README's status table ---------------------------------------------------


def md_inline(text: str) -> str:
    """README cell markdown to HTML: links, inline code, bold. A relative link
    points at the file at this commit; an anchor at the README's section."""
    out, pos = [], 0
    for m in re.finditer(r"`([^`]*)`|\[([^\]]*)\]\(([^)]*)\)|\*\*([^*]*)\*\*", text):
        out.append(esc(text[pos : m.start()]))
        if m.group(1) is not None:
            out.append(f"<code>{esc(m.group(1))}</code>")
        elif m.group(2) is not None:
            url = m.group(3)
            href = f"{REPO}{url}" if url.startswith("#") else url if "://" in url else f"{REPO}/blob/{COMMIT}/{url}"
            out.append(f"<a href='{esc(href)}'>{md_inline(m.group(2))}</a>")
        else:
            out.append(f"<b>{esc(m.group(4))}</b>")
        pos = m.end()
    out.append(esc(text[pos:]))
    return "".join(out)


def readme_status() -> tuple[str, list[list[str]]]:
    """The README's roadmap status heading and its rows (item, target,
    measured, status), as markdown."""
    text = (ROOT / "README.md").read_text()
    sec = text.split("\n## Status and limits\n", 1)[1].split("\n## ", 1)[0]
    heading = next(line for line in sec.splitlines() if line.startswith("Roadmap status"))
    rows = []
    for line in sec.splitlines():
        if not line.startswith("| ") or line.startswith(("| Roadmap item", "|---")):
            continue
        cells = [c.strip() for c in line.strip().strip("|").split(" | ")]
        if len(cells) == 4:
            rows.append(cells)
    return heading, rows


def status_class(cell: str) -> str:
    """met, miss or pending, by the status cell's first words."""
    low = cell.lower()
    if low.startswith(("missed", "not met")):
        return "miss"
    if low.startswith(("met", "done", "implemented", "single shard implemented", "row path done", "split, merge")):
        return "met"
    return "pending"


def roadmap_table() -> tuple[str, list[str]]:
    """The README's status table as HTML, and one miss line per row whose
    status is missed, not met or not measured."""
    _, rows = readme_status()
    body, misses = [], []
    for item, target, measured, st in rows:
        cls = status_class(st)
        body.append([md_inline(item), md_inline(target), md_inline(measured), f"<span class={cls}>{md_inline(st)}</span>"])
        if cls == "miss" or st.lower().startswith("not measured"):
            misses.append(f"{item}: {st}")
    return table(["Roadmap item", "Target", "Measured", "Status"], body, left=4), misses


# ---- page ------------------------------------------------------------------------


def scorecard() -> tuple[str, list[str]]:
    """The fault-injection rows, computed from the campaign records, and
    their misses. The roadmap's other rows are the README's (roadmap_table)."""
    misses = []
    R = []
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
    # The raw runs, not summary.json's nearest-rounded figures: latencies round up.
    fo_path = ROOT / "results/evidence/cluster-failover.jsonl"
    fo = [json.loads(x)["first_write_ms"] for x in fo_path.read_text().splitlines()] if fo_path.exists() else []
    if fo:
        R.append(
            [
                "Failover under 2 s",
                f"first write after a leader stop: median {up(statistics.median(fo), '.0f')} ms, max {up(max(fo), '.0f')} ms over {len(fo)} runs (3 nodes, localhost; Dec 3, before PR 191 changed the election seed)",
                status("met" if max(fo) < 2000 else "miss"),
            ]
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

    head = ["Target", "Measured", "Status"]
    return table(head, R, left=2), misses


def ratio_cell(c: dict, how) -> str:
    """A ratio over all rounds and its two order halves, rounded by `how`."""
    return f"{how(c['all'], '.2f')}x ({how(c['num_first'], '.2f')} / {how(c['num_second'], '.2f')})"


def order_verdict(c: dict, faster: str, slower: str, noise: float = 0.10) -> str:
    """The laptop rerun's rule: the two order halves must agree, and a gap
    under `noise` is within the noise even then."""
    a, b = c["num_first"], c["num_second"]
    if (a - 1) * (b - 1) <= 0:
        return "the two orders disagree: no difference claimed"
    if abs(c["all"] - 1) < noise:
        return "within the noise"
    return faster if c["all"] > 1 else slower


def section_ycsb() -> str:
    """The newest laptop YCSB A to F pass (KINDS["ycsb"]). Written for the
    Dec 10 statistics-off rerun's summary; a newer pass in another shape
    fails the build until this is rewritten for it."""
    rows_path = newest("ycsb")[0]
    d = Path(rows_path).parent
    summ = load(f"{d}/summary.json")
    shown("ycsb", rows_path, f"{d}/summary.json")
    c = summ["comparisons"]
    rows = []
    for w in "abcdef":
        t = c["lsm_over_off_throughput"][w]
        p99 = c["lsm_over_off_read_p99"].get(w)
        rows.append([
            w.upper(),
            ratio_cell(t, down),
            order_verdict(t, "this engine faster", "RocksDB faster"),
            ratio_cell(p99, up) if p99 else "no reads timed alone",
            ratio_cell(c["off_over_on_throughput"][w], up),
        ])
    spread = summ["fastest_over_slowest_in_a_cell"]
    out_md = f"{rel(d.parent)}/outcome.md"
    return (
        f"<h2>YCSB A to F against RocksDB, laptop ({recorded_date(rows_path)})</h2>"
        "<p>The newest pass of all six workloads with both engines on the laptop: RocksDB with its statistics off and on, "
        "6 rounds, each pair of engines in both orders. Each ratio is the median over all 6 rounds, with the rounds where the "
        "numerator ran first and second in brackets. A difference counts only when both orders agree, and a gap under 10% "
        f"is within the noise even then: runs of one arm in one cell varied by {down(spread['min'], '.2f')}x to {up(spread['max'], '.2f')}x. "
        "This engine's ratios are rounded against it: its throughput down, its p99 up.</p>"
        + table(
            ["Workload", "This engine / RocksDB, ops/s", "Verdict", "This engine / RocksDB, read p99", "RocksDB statistics off / on, ops/s"],
            rows,
        )
        + f"<p class=meta>Machine and protocol in <a href='{REPO}/blob/{COMMIT}/{esc(out_md)}'><code>{esc(out_md)}</code></a>. "
        "The README's generated table is the earlier Dec 3 pass, with RocksDB's statistics on.</p>"
        + src(rows_path, f"{d}/summary.json")
    )


def section_backup() -> str:
    """The newest scored backup measurement (KINDS["backup"])."""
    f = newest("backup")[0]
    shown("backup", f)
    sc = load(f)
    row = sc["row_1tb"]
    pm = row["projected_minutes"]
    d = Path(f).parent
    rows = [[
        sc["n_rounds"],
        sc["n_runners"],
        down(sc["median_backup_mib_s"], ".0f"),
        down(sc["median_restore_mib_s"], ".0f"),
        f"{up(pm['backup'], '.0f')} / {up(pm['restore'], '.0f')}",
        row["target_minutes"],
        f"<span class=pending>{esc(row['status'])}</span>",
    ]]
    return (
        f"<h2>Backup and restore ({recorded_date(f)})</h2>"
        f"<p>{esc(row['label'][0].upper() + row['label'][1:])}. Rates are rounded down and minutes up.</p>"
        + table(
            ["Rounds", "Runners", "Backup MiB/s, median", "Restore MiB/s, median", "1 TiB min, projected (backup / restore)", "Target min", "Row"],
            rows,
        )
        + "<p>It cannot conclude: " + "; ".join(esc(x) for x in row["cannot_conclude"]) + ".</p>"
        + f"<p class=meta>Prediction, assumptions and verdicts: <a href='{REPO}/blob/{COMMIT}/{esc(rel(d))}/outcome.md'><code>{esc(rel(d))}/outcome.md</code></a>.</p>"
        + src(f)
    )


def section_compaction() -> str:
    """The newest scored amplification study (KINDS["amplification"])."""
    f = newest("amplification")[0]
    shown("amplification", f)
    claims = load(f)["claims"]
    names = {
        "primary": "the row: every configuration's cells within 1.20x",
        "default_configuration": "the default configuration within 1.20x",
        "write_at_1m": "write amplification at 1,000,000 operations within 1.20x",
    }
    rows = []
    for k, c in claims.items():
        failing = "; ".join(
            f"{esc(x['workload'].upper())} {x['size']:,} {esc(x['config'])} {esc(x['figure'])}, largest {up(x['max'], '.3f')}x"
            for x in c["cells"]
        ) or "none"
        rows.append([esc(names.get(k, k)), c["cells_scored"], failing, status("met" if c["met"] else "miss")])
    d = Path(f).parent
    return (
        f"<h2>Write and space amplification against RocksDB ({recorded_date(f)})</h2>"
        "<p>The newest scored study: this engine's write and space amplification over RocksDB's, statistics off, on hosted runners. "
        "Ratios are rounded up.</p>"
        + table(["Claim", "Cells scored", "Failing cells", "Verdict"], rows, left=3)
        + f"<p class=meta>Prediction, jobs and every ratio: <a href='{REPO}/blob/{COMMIT}/{esc(rel(d))}/outcome.md'><code>{esc(rel(d))}/outcome.md</code></a>.</p>"
        + src(f)
    )


def section_tpcc() -> str:
    """The newest TPC-C-style runs on the laptop (KINDS["tpcc-laptop"]),
    then the newest runner baseline."""
    fs = [f for f in newest("tpcc-laptop") if re.search(r"/scored/[^/]+/\d+\.json$", f)]
    shown("tpcc-laptop", *fs)
    rows, by_arm = [], {}
    for f in fs:
        t = load(f)
        run = Path(f).parent.name
        by_arm.setdefault(run.split("-")[0].upper(), []).append(t["tpmc_equivalent"])
        rows.append([
            run,
            t["nodes"],
            t["terminals"],
            f"{t['tpmc_equivalent']:,.0f}",
            f"{t['transactions_per_sec']:,.2f}",
            t["unknown_outcomes"],
            len(t["consistency_violations"]),
            "on" if t["fsync"] else "off",
        ])
    d = Path(fs[0]).parent.parent.parent
    meds = ", ".join(f"{arm} {down(med(v), ',.0f')}" for arm, v in sorted(by_arm.items()))
    return (
        f"<h2>TPC-C-style workload on the laptop ({recorded_date(fs[0])})</h2>"
        "<p>New-order, payment, order-status, delivery and stock-level mix over cross-shard transactions, all nodes as local "
        "processes on one laptop. This is a tpmC-equivalent from this harness, not an audited tpmC; after each run the TPC-C "
        f"consistency conditions are checked. Medians by arm (rounded down): {meds}. "
        f"What each arm is: <a href='{REPO}/blob/{COMMIT}/{esc(rel(d))}/outcome.md'><code>{esc(rel(d))}/outcome.md</code></a>.</p>"
        + table(
            ["Run", "Nodes", "Terminals", "tpmC-equiv.", "Txn/s", "Unknown outcomes", "Consistency violations", "fsync"],
            rows,
        )
        + src(*fs)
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
    recs = [rel(p) for p in files(f"{d}/*/*.json")]
    shown("tpcc-runner", *recs)
    return (
        f"<h3>fsync on and off on one GitHub runner ({max(recorded_date(p) for p in recs)})</h3>"
        "<p>The same workload (5 nodes, 10 warehouses) on one 4-vCPU runner, fsync on and off alternating. "
        "The runner's disk completes a 4 KiB append and fsync in about a quarter of a millisecond (probe in the source directory); "
        "the laptop pays a full cache flush per sync.</p>"
        + table(["Run", "fsync", "Terminals", "tpmC-equiv.", "Txn/s", "Unknown outcomes", "Consistency violations"], rows)
        + src(d)
    )


def section_columnar() -> str:
    """The newest columnar pass (KINDS["columnar"]): every step's query
    medians, one column per step, and q4 against DuckDB."""
    fs = newest("columnar")
    shown("columnar", *fs)
    steps = {}
    for f in fs:
        step = Path(f).parent.name
        steps[step] = {r["query"]: r for r in jsonl(f)}
    order = sorted(steps, key=lambda k: (not k.startswith("L"), not k.startswith("S"), k))
    label = {}
    for k in order:
        r0 = next(iter(steps[k].values()))
        label[k] = "DuckDB" if r0.get("system") == "duckdb" else ("engine, statistics " + ("on" if r0.get("use_stats") else "off"))
    queries = sorted({q for st in steps.values() for q in st})
    eng = [k for k in order if label[k] == "engine, statistics off"]
    duck = [k for k in order if label[k] == "DuckDB"]

    def same(q):
        want = {json.dumps(norm_result(steps[k][q]["result"])) for k in duck if q in steps[k]}
        got = {json.dumps(norm_result(steps[k][q]["result"])) for k in order if k not in duck and q in steps[k]}
        return "yes" if len(want) == 1 and got <= want else "<span class=miss>no</span>"

    rows = [[q] + [f"{steps[k][q]['median_ms']:g}" if q in steps[k] else "" for k in order] + [same(q)] for q in queries]
    q4 = ""
    if eng and duck and all("q4" in steps[k] for k in eng + duck):
        r = max(steps[k]["q4"]["median_ms"] for k in eng) / min(steps[k]["q4"]["median_ms"] for k in duck)
        q4 = (
            f"<p>q4 with statistics off, the slower engine pass over the faster DuckDB pass: {up(r, '.2f')}x "
            f"(target 1.5x, rounded up).</p>"
        )
    d = Path(fs[0]).parent.parent.parent
    return (
        f"<h2>Columnar tick queries against DuckDB ({recorded_date(fs[0])})</h2>"
        "<p>The newest pass over the same 1B synthetic tick rows in the engine's columnar chunks and in DuckDB: median query time "
        "in ms over each step's timed runs, steps in the order of the columns.</p>"
        + table(["Query"] + [f"{k} ({label[k]})" for k in order] + ["Same answer as DuckDB"], rows)
        + q4
        + f"<p class=meta>What each query asks, the steps' machine records and the predictions: "
        f"<a href='{REPO}/blob/{COMMIT}/{esc(rel(d))}/outcome.md'><code>{esc(rel(d))}/outcome.md</code></a>.</p>"
        + src(*fs)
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
                sum(nemesis_counts.kind(e["action"]) == "fault" for e in r.get("nemesis_schedule", [])),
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
            "<p>Faults counts the injected faults (a kill, a pause, a partition, a disk stall, a clock step), not the recoveries that end them.</p>"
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
    SHOWN.clear()
    heading, _ = readme_status()
    road, road_misses = roadmap_table()
    card, misses = scorecard()
    miss_html = (
        "<h2>What it misses</h2><ul>"
        + "".join(f"<li>{md_inline(m)}</li>" for m in road_misses)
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
        f"The roadmap table is the README's at <code>{esc(commit[:10])}</code>, whose every number CI checks against files committed in <a href='{REPO}'>the repository</a>; "
        "every other number below is computed from those files, and each section shows the newest result of its kind, dated in its heading. "
        "The sentences around the numbers, such as the suspected cause of a bug, are written by hand and follow the README.</p>"
        f"<h2>Roadmap status</h2><p class=meta>{md_inline(heading.rstrip(':. '))}.</p>"
        + road
        + "<h2>Fault-injection targets</h2>"
        + card
        + miss_html
        + section_ycsb()
        + section_columnar()
        + section_tpcc()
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
    stale = stale_sections()
    if stale:
        sys.exit("a page section shows an older result than the newest of its kind:\n  " + "\n  ".join(stale))
    print(f"wrote {f} ({f.stat().st_size:,} bytes)")


if __name__ == "__main__":
    main()
