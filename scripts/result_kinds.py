"""Kinds of results, and the date each result file was recorded.

The results page (scripts/build_site.py) shows the newest result of each
kind, and scripts/check_readme_numbers.py fails a README passage that cites
an older result of a kind without naming its date (stale_citations). A
newer result supersedes an older one of its kind by its recorded date, so
there is no superseded-by field to keep by hand; a result outside every kind
here is not covered.
"""

from __future__ import annotations

import glob
import json
import re
from datetime import UTC, datetime
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent


def rel(p) -> str:
    """A repo-relative path; a relative p is taken from the repo root, not the cwd."""
    p = Path(p)
    return str((p if p.is_absolute() else ROOT / p).resolve().relative_to(ROOT))


# Each kind: what it is, and the globs (recursive) of its result files. An
# exploration, an excluded run or a stopped pass is not a result of its kind.
KINDS = {
    "ycsb": (
        "YCSB A to F against RocksDB on the laptop, every workload in one pass",
        ["results/20??-??-??/ycsb.jsonl", "results/*-laptop-*/laptop/ycsb.jsonl"],
    ),
    "columnar": (
        "columnar tick queries against DuckDB on 1B rows",
        ["results/columnar/**/query-*.jsonl"],
    ),
    "tpcc-laptop": (
        "TPC-C-style runs on the laptop",
        ["results/tpcc/[0-9]*.json", "results/tpcc/*-laptop-*/**/*.json"],
    ),
    "tpcc-runner": (
        "TPC-C-style fsync on/off baselines on a GitHub runner",
        ["results/tpcc/*-runner-*/baseline-*/*/*.json"],
    ),
    "backup": (
        "backup and restore, projected to 1 TiB",
        ["results/backup/*.json", "results/backup-runner/*-scored/score.json"],
    ),
    "amplification": (
        "write and space amplification against RocksDB",
        ["results/compaction/ycsb.jsonl", "results/compaction/**/ycsb.jsonl", "results/amp-20/*/summary.json"],
    ),
}
NOT_A_RESULT = re.compile(r"/([^/]*explore|excluded|stopped-pass|agent-mode-ab|laptop-ab-[^/]*)(/|$)")
# Files whose path and records carry no date: the slot records of the step
# that wrote them (results/slot/compaction-*-2026-12-04T*.json) date them.
UNDATED = {"results/compaction/ycsb.jsonl": "2026-12-04"}
def kind_files(kind: str) -> list[str]:
    out = set()
    for g in KINDS[kind][1]:
        for p in glob.glob(str(ROOT / g), recursive=True):
            r = rel(p)
            if Path(p).is_file() and not NOT_A_RESULT.search("/" + r):
                out.add(r)
    return sorted(out)


def recorded_date(path: str) -> str:
    """The UTC date a result was recorded: the 10-digit Unix time the harness
    puts in a record's file name, else the first YYYY-MM-DD in its path
    (result directories are named by date, sometimes by the local day the
    run started), else its first record's `timestamp`."""
    def day(ts):
        return datetime.fromtimestamp(int(ts), UTC).strftime("%Y-%m-%d")

    if path in UNDATED:
        return UNDATED[path]
    m = re.search(r"(?<!\d)(1[7-9]\d{8})(?!\d)", Path(path).name)
    if m:
        return day(m.group(1))
    m = re.search(r"20\d\d-\d\d-\d\d", path)
    if m:
        return m.group(0)
    text = (ROOT / path).read_text()
    first = json.loads(text) if path.endswith(".json") else json.loads(text.splitlines()[0])
    if "timestamp" in first:
        return day(first["timestamp"])
    raise ValueError(f"{path}: no recorded date")


def newest(kind: str) -> list[str]:
    """The files of a kind recorded on its newest date."""
    fs = kind_files(kind)
    if not fs:
        return []
    top = max(recorded_date(p) for p in fs)
    return [p for p in fs if recorded_date(p) == top]




MONTHS = ["Jan", "Feb", "Mar", "Apr", "May", "Jun", "Jul", "Aug", "Sep", "Oct", "Nov", "Dec"]


def date_words(iso: str) -> str:
    """'2026-12-03' -> 'Dec 3', as the README writes dates."""
    _, m, d = iso.split("-")
    return f"{MONTHS[int(m) - 1]} {int(d)}"


def says_date(scope: str, iso: str) -> bool:
    """True if scope names the day: "Dec 3" as whole words (not the start of
    "Dec 30"), or the ISO date."""
    return iso in scope or re.search(rf"(?<![\w]){re.escape(date_words(iso))}(?!\d)", scope) is not None


def passage_scope(readme: str, passage: str) -> str:
    """Where a passage's date may be stated: its own table row if it sits in
    one; otherwise the intro of its `##` section and its own subsection up to
    the passage's end."""
    for line in readme.split("\n"):
        if line.startswith("|") and passage in " ".join(line.split()):
            return " ".join(line.split())
    norm = " ".join(readme.split())
    pos = norm.find(passage)
    if pos < 0:
        return ""
    h2 = max([m.start() for m in re.finditer(r"(?:^| )## ", norm) if m.start() <= pos], default=0)
    hx = max([m.start() for m in re.finditer(r"(?:^| )#{2,4} ", norm) if m.start() <= pos], default=0)
    intro_end = min([m.start() for m in re.finditer(r"(?:^| )#{3,4} ", norm) if m.start() > h2] + [len(norm)])
    return norm[h2 : min(intro_end, pos)] + " " + norm[hx : pos + len(passage)]


def stale_citations(readme: str, claims: list[dict]) -> list[str]:
    """A problem for each README passage whose checks read a result older
    than the newest of its kind, unless the passage also reads the newest
    one or its scope (passage_scope) names the older result's date, as
    "Dec 3" or 2026-12-03."""
    kind_of, top = {}, {}
    for k in KINDS:
        fs = kind_files(k)
        if fs:
            top[k] = max(recorded_date(p) for p in fs)
        for p in fs:
            kind_of[p] = k
    out = []
    for c in claims:
        passage = " ".join(c["text"].split())
        paths = {lit for ch in c["checks"] for lit in re.findall(r"'(results/[^'*?\[]+)'", ch.get("expr", ""))}
        old, fresh = [], set()
        for p in paths:
            for q in (q for q in kind_of if q == p or q.startswith(p.rstrip("/") + "/")):
                k, d = kind_of[q], recorded_date(q)
                if d == top[k]:
                    fresh.add(k)
                else:
                    old.append((k, d, q))
        scope = None
        for k, d, q in sorted(old):
            if k in fresh:
                continue
            scope = passage_scope(readme, passage) if scope is None else scope
            if not says_date(scope, d):
                out.append(
                    f"{passage[:60]!r} reads {q} ({k}, recorded {d}); the newest {k} result is from {top[k]}: "
                    f"say {date_words(d)!r} in the passage's row or section, or cite the newest"
                )
                break
    return out
