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
   text, or `why`, for numbers that are not measurements (targets, dates,
   test parameters described in words).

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


def read(path):
    return (ROOT / path).read_text()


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

    s = amp_pair_table.summarize(ROOT / directory)
    return sorted(
        builds[build][field]["median"] / s[(w, "rocksdb")]["head"][field]["median"]
        for (w, cfg), builds in s.items()
        if cfg != "rocksdb"
    )


def amp_figures(directory, field, build="head", engine="lsm"):
    """Every summary of `field` (median, min, max) in a paired amp study, for
    our configurations or for RocksDB's."""
    import amp_pair_table

    s = amp_pair_table.summarize(ROOT / directory)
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

    s = amp_study_table.summarize([ROOT / path], phase)
    return [report.median(configs[config][field]) for configs in s.values()]


def amp_study_ratios(path, field, base="rocksdb, statistics off", phase="run"):
    """Each of our configurations' median of `field` over `base`'s on the
    same workload, in a compaction study's rows, smallest first. `phase`
    "after_settle" reads the figures measured again after a settle."""
    import amp_study_table

    s = amp_study_table.summarize([ROOT / path], phase)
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

    s = amp_pair_table.summarize(ROOT / directory)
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
    recs = [
        json.loads(p.read_text())
        for p in sorted((ROOT / "results/tickload").glob("*.json"))
    ]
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


def check(text, manifest):
    errors = []
    check_generated_block(text, manifest, errors)
    n_checks, n_exprs = check_claims(text, manifest["claims"], "README.md", None, errors)
    return errors, n_checks, n_exprs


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
    return check_claims(text, entry["claims"], path, region, errors)


def check_claims(text, claims, label, region, errors):
    """Check `claims` against `text`; every number outside exempt spans
    (and inside `region`, if given) must be covered by one of them."""
    spans = exempt_spans(text)
    norm, idx = normalise(text)
    covered = bytearray(len(text))
    n_checks = n_exprs = 0

    for entry in claims:
        passage = " ".join(entry["text"].split())
        hits = [m.start() for m in re.finditer(re.escape(passage), norm)]
        if not hits:
            errors.append(f"manifest passage not in {label}: {passage[:70]!r}")
            continue
        nums = [(m.start(), m.end(), m.group()) for m in NUMBER.finditer(passage)]
        vouched = [False] * len(nums)
        for c in entry["checks"]:
            n_checks += 1
            value = c["value"]
            places = [m.start() for m in re.finditer(re.escape(value), passage)]
            if not places:
                errors.append(f"check value {value!r} not in passage {passage[:50]!r}")
                continue
            if "expr" in c:
                n_exprs += 1
                _LOSSY.clear()
                try:
                    got = evaluate(c["expr"])
                except Exception as e:  # noqa: BLE001
                    errors.append(f"{value!r}: {c['expr']} raised {e!r}")
                    continue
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
            elif not c.get("why"):
                errors.append(f"{value!r}: a check needs `expr` or `why`")
                continue
            for p in places:
                for n, (s, e, _) in enumerate(nums):
                    if p <= s and e <= p + len(value):
                        vouched[n] = True
        for n, (_, _, tok) in enumerate(nums):
            if not vouched[n]:
                errors.append(
                    f"number {tok!r} in passage {passage[:50]!r} has no check"
                )
        for h in hits:
            for i in range(idx[h], idx[h + len(passage) - 1] + 1):
                covered[i] = 1

    for m in NUMBER.finditer(text):
        if region and not region[0] <= m.start() < region[1]:
            continue
        if covered[m.start()] or any(a <= m.start() < b for a, b in spans):
            continue
        line = text.count("\n", 0, m.start()) + 1
        ctx = " ".join(text[max(0, m.start() - 30) : m.end() + 30].split())
        errors.append(f"{label}:{line}: unmapped number {m.group()!r} in ...{ctx}...")
    return n_checks, n_exprs


def main():
    readme = Path(sys.argv[1]) if len(sys.argv) > 1 else ROOT / "README.md"
    manifest = json.loads(read("scripts/readme_numbers.json"))
    text = readme.read_text()
    errors, n_checks, n_exprs = check(text, manifest)
    for entry in manifest.get("other_files", []):
        a, b = check_other(entry["path"], read(entry["path"]), entry, errors)
        n_checks += a
        n_exprs += b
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


if __name__ == "__main__":
    main()
