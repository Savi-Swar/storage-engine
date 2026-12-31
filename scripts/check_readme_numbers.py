"""Fail if a number in README.md is not backed by committed files.

Every number in README.md must be one of:

1. Inside the generated YCSB block (between the ycsb-table markers). The
   block must equal what scripts/report.py prints for the committed JSONL
   named in the manifest, so it is checked, not trusted.
2. Inside a fenced code block, inline code, a link target or an HTML
   comment: commands, paths and flags, not claims.
3. Inside a passage listed in scripts/readme_numbers.json. Each number in
   a passage needs a check: either `expr`, evaluated against committed
   results or source files, whose string result must equal the README
   text, or `test`, the unittest that asserts it ("scripts/test_x.py::
   Class.test_name", which must exist), or `why`, for a number with no
   check behind it. An `expr` must read a committed file: a constant is a
   `why`. It reads results, code and scripts, by a path written one way
   from the repository root; not the README, a doc or a manifest, which
   hold the claims. Where checks overlap, the one with the longest value
   decides for a number, and of two as long the lower. Every `why`
   carries a `kind` from a closed list: date, target, pr, name and
   definition are not measurements; unsourced is a figure, a count or a
   setting that no committed file vouches for yet. A date or pr `why`
   holds the whole date or reference and no other number ("Dec 8", not
   "8"); any check but an unsourced `why` whose value is a bare number
   names one place in its passage (a number there twice needs a longer
   value at each place); and one value does not carry checks of two kinds.

Unsourced numbers are counted, and each file's count is written down: the
manifest's `unsourced` for README.md, each other file's own `unsourced`,
and for every docs/*.md the `unsourced` of scripts/doc_numbers/<name>.json
(a doc's claims are optional; a number outside them counts as unsourced,
unless it is part of a date or an identifier that its form gives away:
LITERAL_FORMS).

Docs come in two tiers, named in each doc's manifest. Tier 1 is a current
doc: its unsourced numbers are a backlog to source. Tier 2 is a dated
working record (a design note, an incident, a one-off study): it says so
under its title, its numbers are counted but not sourced, and neither the
README, a tier 1 doc nor an expression may cite it.
A count that differs from the file's, either way, fails: sourcing a number
lowers the count in the same change, and a new unsourced number cannot
arrive unseen.

It fails on a number outside all three, a passage that no longer occurs,
a number in a passage with no check, and an expression whose value
differs from the README. Standard library only.

Other files: the manifest's `other_files` lists files with a region
between two marker comments. Every number inside the region must sit in
one of that file's own claims, checked the same way; numbers outside it
are not checked. The skew prediction addendum's scoring section is one.

Usage: python3 -I scripts/check_readme_numbers.py [README.md]
"""

import json
import os
import re
import subprocess
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT / "scripts"))
import report

START = report.START
END = report.END
# A digit run not glued to a preceding letter (L0, LZ4, p99 are names).
NUMBER = re.compile(r"(?<![A-Za-z0-9.,])\d+(?:,\d{3})*(?:\.\d+)?")


# ---- helpers available to manifest expressions ----------------------------


# Paths read while one expression is evaluated: an `expr` that reads
# nothing is a constant, which vouches for nothing.
_READS = []


def note(path):
    """Record `path` as read and return it under ROOT. A path is written
    one way: from the repository root, with no `.`, `..`, doubled slash or
    link in it and in its own case (a Mac's disk opens `readme.md` too), so
    the rules on what may be read see the file's own name."""
    p = str(path)
    if p == "." or p.startswith("/") or os.path.normpath(p) != p or (ROOT / p).resolve() != ROOT.resolve() / p:
        raise ValueError(f"{p!r}: write the path from the repository root, with no '.', '..' or link")
    at = ROOT
    for name in Path(p).parts:
        if name not in os.listdir(at):
            raise ValueError(f"{p!r}: no {name!r} there under that name; case counts")
        at = at / name
    _READS.append(p)
    return ROOT / p


def read(path):
    return note(path).read_text()


def jsonl(path):
    return [json.loads(line) for line in read(path).splitlines() if line.strip()]


def load(path):
    return json.loads(read(path))


def get(obj, dotted):
    for part in dotted.split("."):
        obj = obj[int(part)] if isinstance(obj, list) else obj[part]
    return obj


def sel(rows, **kw):
    out = [r for r in rows if all(r.get(k) == v for k, v in kw.items())]
    if not out:
        raise ValueError(f"no record matches {kw}")
    return out


def cell(rows, engine, workload, field):
    """Values of `field` over the runs of one (engine, workload) cell."""
    return [get(r, field) for r in sel(rows, engine=engine, workload=workload)]


def cellmed(rows, engine, workload, field):
    return report.median(cell(rows, engine, workload, field))


def noise(rows):
    """report.py's noise floor: the largest RocksDB throughput spread."""
    wls = sorted({r["workload"] for r in rows if r["workload"] in "abcdef"})
    return max(report.spread(cell(rows, "rocksdb", w, "run.ops_per_sec")) for w in wls)


def loadavg(rows, i):
    """The i-th load average (0: 1-min, 2: 15-min) of every record."""
    return [float(r["machine"]["loadavg"].strip("{} ").split()[i]) for r in rows]


def grep(path, pattern, group=1):
    m = re.search(pattern, read(path), re.MULTILINE)
    if not m:
        raise ValueError(f"{pattern!r} not found in {path}")
    return m.group(group)


def count(path, needle):
    return read(path).count(needle)


def exist(paths):
    """`paths`, each of which must be a committed file: for a count of runs
    that names its files."""
    for p in paths:
        if not note(p).is_file():
            raise ValueError(f"no file {p}")
    return paths


def quote(path, text):
    """`text`, which must occur in the file (whitespace runs alike): for a
    figure fixed in a prediction or a rule before the result."""
    if " ".join(text.split()) not in " ".join(read(path).split()):
        raise ValueError(f"{text!r} not in {path}")
    return text


def sim_seeds(nodes=None, steps=None):
    """Seeds run by tests/raft_sim.rs loops, filtered by nodes and steps."""
    n = 0
    pat = r"for seed in (\d+)\.\.(=?)(\d+) \{\s*(?:let s = |total\.add\(&)?run_seed\(seed, (\d+), (\d+)\)"
    for a, eq, b, nd, st in re.findall(pat, read("tests/raft_sim.rs")):
        if (nodes is None or int(nd) == nodes) and (steps is None or int(st) == steps):
            n += int(b) - int(a) + (1 if eq else 0)
    return n


def amp_ratios(directory, field, build="head"):
    """Each of our configurations' median of `field` over RocksDB's on the
    same workload, in a paired amp study (scripts/amp_pair_table.py),
    smallest first."""
    import amp_pair_table

    s = amp_pair_table.summarize(note(directory))
    return sorted(
        builds[build][field]["median"] / s[(w, "rocksdb")]["head"][field]["median"]
        for (w, cfg), builds in s.items()
        if cfg != "rocksdb"
    )


def amp_figures(directory, field, build="head", engine="lsm"):
    """Every summary of `field` (median, min, max) in a paired amp study, for
    our configurations or for RocksDB's."""
    import amp_pair_table

    s = amp_pair_table.summarize(note(directory))
    return [
        builds[build][field]
        for (w, cfg), builds in s.items()
        if (cfg == "rocksdb") == (engine == "rocksdb")
    ]


def amp_study_medians(path, field, config, phase="run"):
    """Per workload, the median of `field` ("write" or "space") for one
    configuration of a compaction study's rows (scripts/amp_study_table.py,
    which uses the OS write count when every row has it)."""
    import amp_study_table

    s = amp_study_table.summarize([note(path)], phase)
    return [report.median(configs[config][field]) for configs in s.values()]


def amp_study_ratios(path, field, base="rocksdb, statistics off", phase="run"):
    """Each of our configurations' median of `field` over `base`'s on the
    same workload, in a compaction study's rows, smallest first. `phase`
    "after_settle" reads the figures measured again after a settle."""
    import amp_study_table

    s = amp_study_table.summarize([note(path)], phase)
    return sorted(
        report.median(c[field]) / report.median(configs[base][field])
        for configs in s.values()
        for name, c in configs.items()
        if name.startswith("lsm")
    )


def amp_apart(directory, field):
    """In how many of our configurations the two builds' ranges of `field`
    do not overlap."""
    import amp_pair_table

    s = amp_pair_table.summarize(note(directory))
    return sum(
        amp_pair_table.apart(builds["base"][field], builds["head"][field])
        for (w, cfg), builds in s.items()
        if cfg != "rocksdb"
    )


# Rounding rule (Dec 30): every figure is rounded against this engine,
# never to its favour. f(), k() and round() round to nearest, so a check
# whose f()/k()/round() drops digits fails unless its expression is one of
# the checks audited on Dec 30 (scripts/rounding_audited.json). New checks
# pick a direction with down() or up().
_LOSSY = []


def _lost(x, shown, scale="1"):
    """True if `shown` (a formatted number) is not exactly x * scale."""
    from decimal import Decimal, InvalidOperation

    if isinstance(x, bool) or not isinstance(x, (int, float)):
        return False
    try:
        return Decimal(shown.replace(",", "").rstrip("%")) != Decimal(repr(x)) * Decimal(scale)
    except InvalidOperation:
        return False


def f(x, spec):
    out = format(x, spec)
    if _lost(x, out, "100" if spec.endswith("%") else "1"):
        _LOSSY.append((x, spec, out))
    return out


def k(x):
    out = report.fmt_k(x)
    kilo = out.endswith("k")
    if _lost(x, out[:-1] if kilo else out, "0.001" if kilo else "1"):
        _LOSSY.append((x, "k", out))
    return out


def round_(x, n=None):
    out = round(x, n)
    if out != x:
        _LOSSY.append((x, f"round {n}", out))
    return out


def _directed(x, spec, rounding):
    """format(x, spec) with the last shown digit rounded one way, not to
    the nearest. Fixed-point specs ('.2f', ',.0f', '.1%') only."""
    from decimal import Decimal

    m = re.fullmatch(r"(,?)\.(\d+)([f%])", spec)
    if not m:
        raise ValueError(f"down()/up() take a fixed-point spec, not {spec!r}")
    d = Decimal(repr(float(x)))
    if m.group(3) == "%":
        d *= 100
    q = d.quantize(Decimal(1).scaleb(-int(m.group(2))), rounding=rounding)
    return format(q, m.group(1) + "." + m.group(2) + "f") + ("%" if m.group(3) == "%" else "")


def down(x, spec):
    """x shown to the spec's places, rounded toward minus infinity. The
    README rounds against this engine, never in its favour: down() is for a
    figure where larger favours this engine (its throughput, its rate over
    RocksDB's, a speedup), whether above or below 1."""
    from decimal import ROUND_FLOOR

    return _directed(x, spec, ROUND_FLOOR)


def up(x, spec):
    """x shown to the spec's places, rounded toward plus infinity: for a
    figure where larger is worse for this engine (its latencies, times,
    sizes, costs and amplification, or their ratio over RocksDB's)."""
    from decimal import ROUND_CEILING

    return _directed(x, spec, ROUND_CEILING)


def ticks(rows, field=None):
    """Reports in results/tickload/ for this row count, or one field of each."""
    recs = [json.loads(p.read_text()) for p in sorted(note("results/tickload").glob("*.json"))]
    recs = [r for r in recs if r["rows"] == rows]
    if not recs:
        raise ValueError(f"no tickload report with {rows} rows")
    return [get(r, field) for r in recs] if field else recs


def span(lo, hi, how, spec=".2f", unit="x"):
    """A range "1.21x to 1.42x" with both ends rounded by `how` (down or
    up), or one figure "1.29x" when the rounded ends are equal."""
    a, b = how(lo, spec), how(hi, spec)
    return a + unit if a == b else a + unit + " to " + b + unit


def kdown(x):
    """report.fmt_k (thousands as "123k"), rounded down."""
    return down(x / 1000, ".0f") + "k" if x >= 10_000 else down(x, ".0f")


def kup(x):
    """report.fmt_k, rounded up."""
    return up(x / 1000, ".0f") + "k" if x >= 10_000 else up(x, ".0f")


HELPERS = {
    "jsonl": jsonl,
    "load": load,
    "get": get,
    "sel": sel,
    "cell": cell,
    "cellmed": cellmed,
    "noise": noise,
    "spread": report.spread,
    "loadavg": loadavg,
    "grep": grep,
    "count": count,
    "exist": exist,
    "quote": quote,
    "sim_seeds": sim_seeds,
    "ticks": ticks,
    "amp_ratios": amp_ratios,
    "amp_figures": amp_figures,
    "amp_apart": amp_apart,
    "amp_study_medians": amp_study_medians,
    "amp_study_ratios": amp_study_ratios,
    "median": report.median,
    "round": round_,
    "float": float,
    "k": k,
    "f": f,
    "down": down,
    "up": up,
    "span": span,
    "kdown": kdown,
    "kup": kup,
    "min": min,
    "max": max,
    "len": len,
    "sum": sum,
    "int": int,
    "str": str,
}


# ---- README scanning --------------------------------------------------------


def exempt_spans(text):
    spans = []
    for pat in (
        re.escape(START) + r".*?" + re.escape(END),
        r"```.*?```",
        r"<!--.*?-->",
        r"`[^`\n]*`",
        r"\]\([^)]*\)",
    ):
        spans += [m.span() for m in re.finditer(pat, text, re.DOTALL)]
    return spans


def normalise(text):
    """Collapse whitespace runs; return the new text and new -> old index."""
    out, idx = [], []
    for i, ch in enumerate(text):
        if ch.isspace():
            if out and out[-1] == " ":
                continue
            ch = " "
        out.append(ch)
        idx.append(i)
    return "".join(out), idx


def check_generated_block(text, manifest, errors):
    if START not in text or END not in text:
        errors.append("README has no generated YCSB block")
        return
    block = text.split(START, 1)[1].split(END, 1)[0].strip()
    src = manifest["generated_block_source"]
    got = subprocess.run(
        [sys.executable, "-I", str(ROOT / "scripts/report.py"), str(ROOT / src)],
        capture_output=True,
        text=True,
        check=True,
    ).stdout.strip()
    if got != block:
        errors.append(
            f"generated YCSB block differs from scripts/report.py {src}; "
            f"regenerate with: python3 -I scripts/report.py {src} --readme README.md"
        )


def expr_key(expr):
    """A short hash of a check's expression, for scripts/rounding_audited.json."""
    import hashlib

    return hashlib.sha256(" ".join(expr.split()).encode()).hexdigest()[:16]


def load_audited():
    path = ROOT / "scripts/rounding_audited.json"
    return set(json.loads(path.read_text())["exprs"]) if path.exists() else set()


AUDITED = load_audited()
AUDITED_USED = set()


def stale_audited(audited, used):
    """Entries of scripts/rounding_audited.json that no check needs now."""
    return [
        f"scripts/rounding_audited.json: {key} matches no check that rounds "
        "to the nearest any more; remove it (the list only shrinks)"
        for key in sorted(audited - used)
    ]


def evaluate(expr):
    return str(eval(expr, {"__builtins__": {}, **HELPERS}))


# Kinds of `why`. The first five are not measurements; the last is the
# backlog this check counts.
#   date        a calendar date or a part of one
#   target      a goal, bar, bound or limit fixed before the measurement
#   pr          a pull request number
#   name        an identifier: a run id, a file or folder, a version, a CPU
#               model, the number of a prediction
#   definition  a number inside a term: "p99", "1-minute load average"
#   unsourced   a figure, a count or a setting with no committed source yet
# A setting of a run (threads, rounds, a value size) is not a name: it is
# sourced from the run's script or rows, or it is unsourced.
LITERAL_KINDS = ("date", "target", "pr", "name", "definition", "unsourced")
DOC_MANIFESTS = "scripts/doc_numbers"
# The line a tier 2 doc carries under its title, and no tier 1 doc does.
TIER2_HEADER = re.compile(
    r"^> Dated working record \(written 20\d\d-\d\d-\d\d\), not a current claim\b", re.MULTILINE
)

# Dates and identifiers that can be told by their form. In a doc, a number
# inside one of these is a literal of that kind with no claim (the README
# names each in a claim). The list is closed: a figure must never fit one.
_MONTH = (
    r"(?:Jan(?:uary)?|Feb(?:ruary)?|Mar(?:ch)?|Apr(?:il)?|May|June?|July?|Aug(?:ust)?"
    r"|Sep(?:t(?:ember)?)?|Oct(?:ober)?|Nov(?:ember)?|Dec(?:ember)?)"
)
_DAY = r"(?:[12]\d|3[01]|[1-9])(?!\d)"
# The year after a day: this decade's, so "Dec 3, 2048 keys" keeps its count.
_YEAR = r"(?:, 202\d(?![\d,.]*\d))?"
LITERAL_FORMS = (
    ("date", "an ISO date, with or without a UTC time", r"(?<![\w.-])20\d\d-\d\d-\d\d(?:T\d\d:\d\d(?::\d\d)?Z)?(?![\w-])"),
    ("date", "a month and a day, with or without the year", r"\b" + _MONTH + r"\.? " + _DAY + _YEAR),
    ("date", "a UTC time of day", r"(?<![\w.:])\d{1,2}:\d\d(?::\d\d)?Z(?!\w)"),
    ("name", "a pull request number", r"\bPRs? #?\d+\b"),
    ("name", "an Actions run or job id: 11 or 12 digits, not a round count", r"(?<![\w.,-])(?!10+\b)\d{11,12}(?![\w.,]*\d)\b"),
    ("name", "a commit hash: 7 to 40 hex digits with a letter and a digit, not 7 or more digits and one letter", r"\b(?=[0-9a-f]*[a-f])(?=[0-9a-f]*\d)(?!\d{7,}[a-f]\b)[0-9a-f]{7,40}\b"),
)
# What a `why` of kind date or pr may hold: every number in its value is
# part of one of these, so a bare "8" cannot be a date and vouch for a
# count of 8 elsewhere in the passage.
WHY_FORMS = {
    "date": (
        r"20\d\d-\d\d-\d\d(?:T\d\d:?\d\d(?::\d\d)?Z)?",
        r"\b" + _MONTH + r"\.? " + _DAY + _YEAR,
        r"\b(?:jan|feb|mar|apr|may|jun|jul|aug|sep|oct|nov|dec)-" + _DAY,
        r"(?<![\w.:])\d{1,2}:\d\d(?::\d\d)?Z(?!\w)",
    ),
    "pr": (r"\bPRs? #?\d+\b", r"\bpull/\d+\b"),
}
# "Dec 16 and 17", "Dec 7 to 9": a date only as the whole value.
DAY_LIST = _MONTH + r"\.? " + _DAY + r"(?: (?:and|to) " + _DAY + r")+"


def outside_forms(value, kind):
    """The numbers in `value` that are not part of a date (or a pull
    request reference): none, for a `why` of that kind."""
    if kind == "date" and re.fullmatch(DAY_LIST, value):
        return []
    spans = [m.span() for pat in WHY_FORMS[kind] for m in re.finditer(pat, value)]
    return [
        m.group()
        for m in NUMBER.finditer(value)
        if not any(a <= m.start() and m.end() <= b for a, b in spans)
    ]


def within(path, other):
    """True if `other` is `path` or lies under it."""
    return other == path or other.startswith(path.rstrip("/") + "/")


def not_a_source(path, label, records):
    """Why an expression may not read `path` while checking `label`, or None.
    A checked file and the manifests hold the claims, not their evidence."""
    if any(within(path, record) for record in records):
        return f"reads {path}, a dated working record; read the results it rests on"
    checked = {label, "README.md", "scripts/readme_numbers.json", DOC_MANIFESTS} | set(doc_paths())
    if any(within(path, target) or within(target, path) for target in checked):
        return (
            f"reads {path}, a file whose numbers this check counts or its manifest; "
            "read the results, the code or the script instead"
        )
    return None


def literal_form_spans(text):
    """(start, end, kind) of every date or identifier in LITERAL_FORMS."""
    return [
        (m.start(), m.end(), kind)
        for kind, _what, pattern in LITERAL_FORMS
        for m in re.finditer(pattern, text)
    ]


def check(text, manifest):
    errors = []
    check_generated_block(text, manifest, errors)
    n_checks, n_exprs, unsourced = check_claims(text, manifest["claims"], "README.md", None, errors)
    count_matches("README.md", unsourced, manifest.get("unsourced"), "scripts/readme_numbers.json", errors)
    return errors, n_checks, n_exprs


def count_matches(label, found, stated, where, errors):
    """A file's unsourced count must be the one written down, exactly."""
    if isinstance(stated, bool) or not isinstance(stated, int):
        errors.append(f"{where}: needs `unsourced`, the count of unsourced numbers in {label} (now {found})")
    elif found < stated:
        errors.append(
            f"{label}: {found} unsourced numbers, {where} says {stated}; "
            f"lower `unsourced` to {found} in the same change"
        )
    elif found > stated:
        errors.append(
            f"{label}: {found} unsourced numbers, {where} says {stated}; "
            "source the new numbers (an `expr`, a `test`, or a `why` whose kind is not unsourced)"
        )


def region_of(text, markers, label, errors):
    """The span between a file's two region markers, or None (an error)."""
    start, end = markers
    if text.count(start) != 1 or text.count(end) != 1:
        errors.append(f"{label}: needs exactly one {start!r} and one {end!r}")
        return None
    a = text.index(start) + len(start)
    b = text.index(end)
    if b < a:
        errors.append(f"{label}: {end!r} comes before {start!r}")
        return None
    return a, b


def check_other(path, text, entry, errors):
    """One of manifest["other_files"]: every number between its region
    markers must sit in one of its own claims, checked as README claims are."""
    region = region_of(text, entry["region"], path, errors)
    if region is None:
        return 0, 0
    n_checks, n_exprs, unsourced = check_claims(text, entry["claims"], path, region, errors)
    count_matches(path, unsourced, entry.get("unsourced"), "its entry in scripts/readme_numbers.json", errors)
    return n_checks, n_exprs


def doc_paths():
    return sorted(str(p.relative_to(ROOT)) for p in (ROOT / "docs").glob("*.md"))


def doc_manifest_path(doc):
    return f"{DOC_MANIFESTS}/{Path(doc).stem}.json"


def doc_tiers():
    """{doc path: tier} from the doc manifests (a missing or bad tier: None)."""
    tiers = {}
    for doc in doc_paths():
        where = ROOT / doc_manifest_path(doc)
        tier = json.loads(where.read_text()).get("tier") if where.is_file() else None
        tiers[doc] = tier if tier in (1, 2) and not isinstance(tier, bool) else None
    return tiers


def tier2_docs():
    return {doc for doc, tier in doc_tiers().items() if tier == 2}


def cites(text, doc):
    """True if `text` names the doc: its path, or its file name alone."""
    return bool(re.search(r"(?<![\w-])" + re.escape(Path(doc).name) + r"(?![\w-])", text))


def check_doc(doc, text, entry, errors):
    """One docs/*.md against its scripts/doc_numbers/ file: its claims are
    checked as README claims are, a number outside them is unsourced, and
    the unsourced count must be the file's. A tier 2 doc carries the
    working-record line in its first lines and a tier 1 doc does not.
    Returns (checks, exprs, unsourced)."""
    where = doc_manifest_path(doc)
    if entry.get("path") != doc:
        errors.append(f"{where}: `path` must be {doc!r}")
    tier = entry.get("tier")
    head = "\n".join(text.split("\n")[:6])
    if isinstance(tier, bool) or tier not in (1, 2):
        errors.append(f"{where}: `tier` must be 1 (a current doc) or 2 (a dated working record)")
    elif tier == 2 and not TIER2_HEADER.search(head):
        errors.append(
            f"{doc}: a tier 2 doc says so under its title: "
            '"> Dated working record (written YYYY-MM-DD), not a current claim: ..."'
        )
    elif tier == 1 and TIER2_HEADER.search(text):
        errors.append(f"{doc}: carries the dated-working-record line but {where} says tier 1")
    n_checks, n_exprs, unsourced = check_claims(text, entry.get("claims", []), doc, None, errors, loose=True)
    count_matches(doc, unsourced, entry.get("unsourced"), where, errors)
    return n_checks, n_exprs, unsourced


def check_docs(errors, readme=None):
    """Every docs/*.md has a manifest and every manifest has its doc; each
    doc is in one tier; the README and tier 1 docs do not cite a tier 2 doc.
    Returns (checks, exprs, {tier: unsourced}, {tier: docs})."""
    n_checks = n_exprs = 0
    unsourced, files = {1: 0, 2: 0}, {1: 0, 2: 0}
    docs = doc_paths()
    tiers = doc_tiers()
    texts = {}
    for doc in docs:
        where = ROOT / doc_manifest_path(doc)
        if not where.is_file():
            errors.append(f"{doc}: no {doc_manifest_path(doc)} (a doc's numbers are counted from its first commit)")
            continue
        texts[doc] = read(doc)
        a, b, u = check_doc(doc, texts[doc], json.loads(where.read_text()), errors)
        n_checks, n_exprs = n_checks + a, n_exprs + b
        if tiers[doc]:
            unsourced[tiers[doc]] += u
            files[tiers[doc]] += 1
    wanted = {doc_manifest_path(d) for d in docs}
    for p in sorted((ROOT / DOC_MANIFESTS).glob("*.json")):
        if str(p.relative_to(ROOT)) not in wanted:
            errors.append(f"{p.relative_to(ROOT)}: no such doc in docs/")
    current = {"README.md": read("README.md") if readme is None else readme}
    current.update({d: t for d, t in texts.items() if tiers[d] == 1})
    for record in sorted(d for d in texts if tiers[d] == 2):
        for label, text in current.items():
            if cites(text, record):
                errors.append(
                    f"{label} cites {record}, a dated working record; cite the "
                    "results it rests on, or make it a tier 1 doc and source it"
                )
    return n_checks, n_exprs, unsourced, files


def test_exists(ref):
    """True if "scripts/test_x.py::Class.test_name" names a test method."""
    m = re.fullmatch(r"(scripts/test_\w+\.py)::(\w+)\.(test_\w+)", ref or "")
    if not m or not (ROOT / m.group(1)).is_file():
        return False
    src = (ROOT / m.group(1)).read_text()
    cls = re.search(rf"^class {m.group(2)}\b.*?(?=^class |\Z)", src, re.MULTILINE | re.DOTALL)
    return bool(cls and re.search(rf"^    def {m.group(3)}\(", cls.group(), re.MULTILINE))


# How well a number is vouched for. Across passages the best counts.
NONE, UNSOURCED, LITERAL, SOURCED = 0, 1, 2, 3


def check_claims(text, claims, label, region, errors, loose=False):
    """Check `claims` against `text`. Every number outside exempt spans
    (and inside `region`, if given) must be covered by one of them, unless
    `loose`, where an uncovered number counts as unsourced instead, and
    one inside a date or an identifier (LITERAL_FORMS) as that literal.
    Returns (checks, expressions, unsourced numbers)."""
    spans = exempt_spans(text)
    forms = literal_form_spans(text)
    records = tier2_docs()
    norm, idx = normalise(text)
    state = bytearray(len(text))
    covered = bytearray(len(text))
    n_checks = n_exprs = 0

    for entry in claims:
        passage = " ".join(entry["text"].split())
        hits = [m.start() for m in re.finditer(re.escape(passage), norm)]
        if not hits:
            errors.append(f"manifest passage not in {label}: {passage[:70]!r}")
            continue
        nums = [(m.start(), m.end(), m.group()) for m in NUMBER.finditer(passage)]
        vouched = [NONE] * len(nums)
        width = [0] * len(nums)
        by_value = {}
        for c in entry["checks"]:
            n_checks += 1
            value = c["value"]
            places = [m.start() for m in re.finditer(re.escape(value), passage)]
            if not places:
                errors.append(f"check value {value!r} not in passage {passage[:50]!r}")
                continue
            if sum(k in c for k in ("expr", "test", "why")) != 1:
                errors.append(f"{value!r}: a check needs exactly one of `expr`, `test` and `why`")
                continue
            level = SOURCED
            if "expr" in c:
                n_exprs += 1
                _LOSSY.clear()
                _READS.clear()
                try:
                    got = evaluate(c["expr"])
                except Exception as e:  # noqa: BLE001
                    errors.append(f"{value!r}: {c['expr']} raised {e!r}")
                    continue
                if not _READS:
                    errors.append(
                        f"{value!r}: {c['expr']} reads no committed file; "
                        "a constant is a `why` with a kind"
                    )
                for path in sorted(set(_READS)):
                    refusal = not_a_source(path, label, records)
                    if refusal:
                        errors.append(f"{value!r}: {c['expr']} {refusal}")
                key = expr_key(c["expr"])
                if _LOSSY and key in AUDITED:
                    AUDITED_USED.add(key)
                elif _LOSSY:
                    x, how, shown = _LOSSY[0]
                    errors.append(
                        f"{value!r}: rounds {x!r} to the nearest ({how} -> {shown!r}); "
                        "round against this engine with down() or up()"
                    )
                if got != value:
                    errors.append(
                        f"README says {value!r}, data says {got!r}: {c['expr']}"
                    )
            elif "test" in c:
                if not test_exists(c["test"]):
                    errors.append(
                        f"{value!r}: no test {c['test']!r} "
                        "(scripts/test_x.py::Class.test_name)"
                    )
                    continue
            else:
                if not c["why"]:
                    errors.append(f"{value!r}: an empty `why`")
                    continue
                if c.get("kind") not in LITERAL_KINDS:
                    errors.append(
                        f"{value!r}: a `why` needs a `kind`, one of {', '.join(LITERAL_KINDS)}"
                    )
                    continue
                if c["kind"] in WHY_FORMS and outside_forms(value, c["kind"]):
                    errors.append(
                        f"{value!r}: a `why` of kind {c['kind']} holds only numbers that are "
                        f"part of one, not {', '.join(outside_forms(value, c['kind']))}; "
                        'write the whole of it ("Dec 8", "PR 125") and nothing else'
                    )
                    continue
                level = UNSOURCED if c["kind"] == "unsourced" else LITERAL
            # A bare number says nothing of which place it means: the sum
            # behind "0 violations" would vouch for "0 unknown" beside it.
            same = sum(tok == value for _, _, tok in nums)
            if level != UNSOURCED and same > 1:
                errors.append(
                    f"the number {value!r} is in passage {passage[:50]!r} {same} times; a "
                    "check for a bare number names one place, so give each a longer value"
                )
                continue
            if by_value.setdefault(value, level) != level:
                errors.append(
                    f"{value!r} in passage {passage[:50]!r} has checks of two kinds (a `why` "
                    "and a source, or an unsourced `why` and another); give each a longer "
                    "value, which names its place"
                )
            # The longest value around a number is the check that names it:
            # "4 KiB" decides for its 4, whatever a bare "4" says.
            for p in places:
                for n, (s, e, _) in enumerate(nums):
                    if p <= s and e <= p + len(value):
                        # Of two values as long, the lower level counts.
                        if len(value) > width[n] or (len(value) == width[n] and level < vouched[n]):
                            width[n], vouched[n] = len(value), level
        for n, (_, _, tok) in enumerate(nums):
            if vouched[n] == NONE:
                errors.append(
                    f"number {tok!r} in passage {passage[:50]!r} has no check"
                )
        for h in hits:
            for i in range(idx[h], idx[h + len(passage) - 1] + 1):
                covered[i] = 1
            for n, (s, _, _) in enumerate(nums):
                state[idx[h + s]] = max(state[idx[h + s]], vouched[n])

    unsourced = 0
    for m in NUMBER.finditer(text):
        if region and not region[0] <= m.start() < region[1]:
            continue
        if any(a <= m.start() < b for a, b in spans):
            continue
        if covered[m.start()]:
            unsourced += state[m.start()] == UNSOURCED
            continue
        if loose:
            unsourced += not any(a <= m.start() and m.end() <= b for a, b, _ in forms)
            continue
        line = text.count("\n", 0, m.start()) + 1
        ctx = " ".join(text[max(0, m.start() - 30) : m.end() + 30].split())
        errors.append(f"{label}:{line}: unmapped number {m.group()!r} in ...{ctx}...")
    return n_checks, n_exprs, unsourced


def main():
    readme = Path(sys.argv[1]) if len(sys.argv) > 1 else ROOT / "README.md"
    manifest = json.loads(read("scripts/readme_numbers.json"))
    text = readme.read_text()
    errors, n_checks, n_exprs = check(text, manifest)
    for entry in manifest.get("other_files", []):
        a, b = check_other(entry["path"], read(entry["path"]), entry, errors)
        n_checks += a
        n_exprs += b
    d_checks, d_exprs, d_unsourced, d_files = check_docs(errors, text)
    errors += stale_audited(AUDITED, AUDITED_USED)
    import result_kinds  # here, not at the top: scripts/build_site.py imports this module

    errors += [f"older result cited undated: {e}" for e in result_kinds.stale_citations(text, manifest["claims"])]
    if errors:
        print(f"{len(errors)} README number problem(s):")
        for e in errors:
            print("  " + e)
        sys.exit(1)
    print(
        f"README numbers OK: {n_checks} checks, {n_exprs} evaluated against "
        "committed files; generated YCSB block matches report.py."
    )
    print(
        f"Unsourced numbers: README.md {manifest['unsourced']}; "
        f"current docs (tier 1) {d_unsourced[1]} in {d_files[1]} files; "
        f"dated working records (tier 2, not sourced) {d_unsourced[2]} in {d_files[2]} files "
        f"({d_checks} doc checks, {d_exprs} evaluated)."
    )


if __name__ == "__main__":
    main()
