"""Score YCSB A to F against RocksDB at threads = vCPUs, three jobs per
workload, on main 306ff06 (prediction.md in this directory) and write
scored.json next to this file.

It reads only files of this directory: protocol.json (the frozen constants
and the Dec 30 figures the predictions compare with, each pinned to its
committed source by scripts/test_ycsb_h2h_3job_scorer.py), prediction.md and
job.sh (for the frozen digest and the carried command), dispatched.txt
("<workload> <offload run id>") and runner/<run id>/, each offload download
copied whole. Rows are read by the Dec 16-17 summary scripts
(scripts/h2h_reads_table.py for B, C and D, scripts/h2h_aef_table.py for A,
E and F), as on Dec 30.

A void job (prediction.md, "Void jobs") is listed with its reasons and gives
no figure. A workload with fewer than three valid, scored jobs is
incomplete, and a prediction over an incomplete run is never held.

The addendum of Dec 31 (prediction.md, below the first "## Outcome" line)
adds, and this file follows it: a run that ended with no artifact is void by
the note dispatch.sh collect writes (no-artifact.json), and is not replaced
if it was cancelled before the stop bound; the first 18 jobs are three
rounds of A to F, in that order; a W4 cell under the run-phase cut-off is
reported beside its workload's range with, for each bound, whether it lies
outside it; and the outcome prints the margin beside every model statement.

usage: python3 -I -B results/2026-12-30-ycsb-h2h-3job/score.py
       python3 -I -B results/2026-12-30-ycsb-h2h-3job/score.py --dry dry-run/<run id>
       python3 -I -B .../score.py --replace <A-F> [<run dir> [<dispatched.txt>]]
"""

import base64
import datetime
import gzip
import hashlib
import json
import re
import statistics
import sys
from pathlib import Path

FROZEN = Path(__file__).resolve().parent
HERE = FROZEN  # runner/ and dispatched.txt; the tests point it elsewhere
LIST = None  # dispatched.txt, if it is not HERE's (--replace's third argument)
sys.path.insert(0, str(FROZEN.parents[1] / "scripts"))
import h2h_aef_table as ha
import h2h_reads_table as hr
from check_readme_numbers import down, up

P = json.loads((FROZEN / "protocol.json").read_text())
PIN = P["pin"]
ORDERS = hr.ORDERS
WORKLOADS = "ABCDEF"
READS = "BCD"
OPS = P["ops"]
ROWS = P["rows"]
ROUNDS = P["rounds"]
PER_WORKLOAD = P["jobs_per_workload"]
REPLACEMENTS = P["replacements"]
UNSCORED_BELOW = P["unscored_below_secs"]
WITHIN_MIN = 1 / P["within"]
LOWEST_MIN = P["lowest"]
BANDS = P["bands"]
# The addendum's stop bound: a scored run still queued or running this many
# minutes after GitHub created it is cancelled and void. A run cancelled
# sooner is void and is not replaced.
STOP_BOUND = P["addendum"]["stop_bound_min"]["job"]
NOTE = "no-artifact.json"  # written by dispatch.sh collect
ROUND = list(WORKLOADS * PER_WORKLOAD)  # the first jobs: three rounds of A to F
READ_P99_MAX = P["read_p99_max"]
DEC30 = P["dec30"]
COMMAND = re.compile(
    r"^cmd: echo ([A-Za-z0-9+/=]+) \| base64 -d \| gunzip > /tmp/h2h-ext\.sh"
    r" && W=([A-F]) bash /tmp/h2h-ext\.sh$",
    re.MULTILINE,
)
# The dry run: Dec 30's dry script runs W=A, W=B and C with these operation
# counts and 2 rounds (results/2026-12-30-ycsb-h2h-main/dry.sh).
DRY_COMMAND = re.compile(
    r"^cmd: echo ([A-Za-z0-9+/=]+) \| base64 -d \| gunzip > /tmp/h2h-ext\.sh"
    r" && bash /tmp/h2h-ext\.sh$",
    re.MULTILINE,
)
DRY_OPS = {"A": 1_000_000, "B": 2_000_000, "C": 2_000_000}
DRY_ROUNDS = 2


def digest():
    """sha256 of prediction.md above its last "## Outcome" line: the frozen
    text, which is the text as first pushed and every addendum after it."""
    text = (FROZEN / "prediction.md").read_text()
    head, sep, _ = text.rpartition("\n## Outcome\n")
    if not sep:
        raise ValueError("prediction.md has no '## Outcome' line")
    return hashlib.sha256(head.encode()).hexdigest()


def expected_rows(w, rounds=ROUNDS):
    out = set()
    for rd in range(1, rounds + 1):
        first = "o" if rd % 2 else "l"
        out |= {f"r{rd}-{first}-{e}-{w}{n}.json" for e in "ol" for n in "48"}
    return out


def machine(d, key):
    """A machine.txt field, or None for a job that failed before it was written."""
    if not (d / "machine.txt").exists():
        return None
    for line in (d / "machine.txt").read_text().splitlines():
        if line.startswith(key):
            return " ".join(line.split(":", 1)[1].split())
    return None


def log_options(d):
    """As Dec 30: RocksDB's LOG option lines without timestamps, thread ids,
    addresses or the CRC32C line, sorted."""
    out = []
    for line in (d / "rocksdb" / "log-lines.txt").read_text().splitlines():
        line = re.sub(r"^\S+ +\d+ +", "", line)
        line = re.sub(r"0x[0-9a-f]+", "ADDR", line)
        if "Fast CRC32" not in line:
            out.append(line.strip())
    return sorted(out)


def options_file(d):
    (f,) = (d / "rocksdb").glob("OPTIONS-*.txt")
    keep = ("rocksdb_version", "options_file_version", "db_host_id")
    return [
        x
        for x in f.read_text().splitlines()
        if not x.startswith("#") and not x.strip().startswith(keep)
    ]


def crc_line(d):
    m = re.search(
        r"Fast CRC32 supported: (.*)", (d / "rocksdb" / "log-lines.txt").read_text()
    )
    return m.group(1).strip() if m else None


def compilers(d):
    text = (d / "rocksdb" / "compile.txt").read_text()
    rustc = re.search(r"^== rustc\n(.*)$", text, re.MULTILINE).group(1).strip()
    cxx = re.search(r"^== c\+\+\n(.*)$", text, re.MULTILINE).group(1).strip()
    return {"rustc": rustc, "c++": cxx}


def carried(log, w, name="job.sh"):
    """True if the offload command carried this directory's `name` byte for
    byte (gzip + base64) and ran it for workload `w` with nothing else
    (`w` None: the dry run's command, which takes no workload)."""
    m = (DRY_COMMAND if w is None else COMMAND).search(log)
    if not m or (w is not None and m.group(2) != w):
        return False
    try:
        script = gzip.decompress(base64.b64decode(m.group(1), validate=True))
    except (ValueError, OSError, EOFError):
        return False
    return script == (FROZEN / name).read_bytes()


def table(w):
    return hr if w in READS else ha


def checks(d, w, meta, log):
    """Every like-for-like check of one job; each must be True."""
    comp = compilers(d)
    rows = sorted(p.name for p in (d / "rows").glob("*.json"))
    return {
        "commit": meta.get("commit") == PIN,
        "command": carried(log, w),
        "prediction": f"h2h-ycsb-3job pin {PIN} prediction {digest()} W={w}\n" in log,
        "build": (d / "build.txt").read_text().strip() == P["build"],
        "rustc": comp["rustc"].startswith(P["rustc"]),
        "gcc": comp["c++"].endswith(P["gcc"]),
        "crc32c": crc_line(d) == "Supported on x86",
        "log_options": log_options(d) == P["reference"]["log_options"],
        "options_file": options_file(d) == P["reference"]["options_file"],
        "vcpus": machine(d, "CPU(s):") == P["vcpus"],
        "cells": (d / "cells.txt").read_text().split() == [f"{w}4", f"{w}8"],
        "ops": (d / "ops.txt").read_text().strip() == str(OPS[w]),
        "rows": set(rows) == expected_rows(w),
        "rows_commit": bool(rows)
        and all(
            json.loads((d / "rows" / r).read_text()).get("commit") == PIN for r in rows
        ),
    }


def summary(d, w):
    """Per cell, as Dec 30's scorer: floors, verdicts, the per-order ratios
    of every figure, each engine's per-order medians and the run phases."""
    t = table(w)
    data = t.load(d)
    s = t.summarise(data)
    cells = {}
    for n in "48":
        c = f"{w}{n}"
        sc = s["cells"][c]
        figs = list(sc["orders"][ORDERS[0]]["l_over_o"])
        secs = [r["figures"]["run_secs"] for r in data["rows"] if r["cell"] == c]
        cells[c] = {
            "floors": sc["floors"],
            "verdicts": sc["verdicts"],
            "ratios": {
                k: {o: sc["orders"][o]["l_over_o"][k] for o in ORDERS} for k in figs
            },
            "rates": {
                e: {
                    o: sc["orders"][o]["per_engine"]["rate"][e]["median"]
                    for o in ORDERS
                }
                for e in "ol"
            },
            "run_secs": {"min": min(secs), "max": max(secs)},
            "scored": min(secs) >= UNSCORED_BELOW,
        }
    return {
        "rows": len(data["rows"]),
        "failed_runs": len(data["failed"]),
        "summary_matches": (d / "summary.json").exists()
        and json.loads(json.dumps(s)) == json.loads((d / "summary.json").read_text()),
        "cells": cells,
    }


def stamp(text):
    return datetime.datetime.strptime(text, "%Y-%m-%dT%H:%M:%SZ")


def no_artifact(d):
    """The note dispatch.sh collect writes for a run that ended and left no
    command record, or None if the folder has no note that says how this run
    ended. `minutes` is whole minutes from the run's creation to its end."""
    try:
        n = json.loads((d / NOTE).read_text())
        minutes = int((stamp(n["ended_at"]) - stamp(n["created_at"])).total_seconds() // 60)
        ok = (
            n["run"] == d.name
            and n["status"] == "completed"
            and isinstance(n["conclusion"], str)
            and bool(n["conclusion"])
            and minutes >= 0
        )
    except (OSError, ValueError, KeyError, TypeError):
        return None
    if not ok:
        return None
    return {
        "conclusion": n["conclusion"],
        "created_at": n["created_at"],
        "ended_at": n["ended_at"],
        "minutes": minutes,
        "cancelled_before_stop_bound": n["conclusion"] == "cancelled"
        and minutes < STOP_BOUND,
    }


def read_job(d, w):
    """One job's record. `void` lists why it gives no figure (empty: valid)."""
    try:
        meta = json.loads((d / "offload.json").read_text())
        log = (d / "offload.log").read_text()
    except (OSError, ValueError) as e:
        note = no_artifact(d)
        if note is None:
            return {"cpu": None, "job_rc": None, "void": [f"no offload record: {e}"]}
        return {
            "cpu": None,
            "job_rc": None,
            "no_artifact": note,
            "void": [
                f"no artifact: the run ended {note['conclusion']} "
                f"{note['minutes']} minutes after it was created"
            ],
        }
    rec = {
        "cpu": machine(d, "Model name:"),
        "job_rc": meta.get("rc"),
        "commit": meta.get("commit"),
    }
    void = []
    if meta.get("rc") != 0:
        void.append(f"exit code {meta.get('rc')}")
    try:
        rec["checks"] = checks(d, w, meta, log)
        void += [k for k, ok in rec["checks"].items() if not ok]
    except (OSError, ValueError, AttributeError, KeyError) as e:
        void.append(f"unreadable: {type(e).__name__}: {e}")
    try:
        s = summary(d, w)
        if s["failed_runs"]:
            void.append(f"{s['failed_runs']} failed runs")
        if s["rows"] != ROWS:
            void.append(f"{s['rows']} rows, not {ROWS}")
        if not s["summary_matches"]:
            void.append("the job's summary.json is not what its rows give")
        if not void:
            rec.update(s)
    except (OSError, ValueError, KeyError, TypeError) as e:
        void.append(f"summary refused: {type(e).__name__}: {e}")
    rec["void"] = void
    return rec


def dispatched():
    """[(workload, run id)] in dispatch order; a run id listed twice is refused."""
    out = []
    for line in (LIST or HERE / "dispatched.txt").read_text().splitlines():
        if line.strip() and not line.startswith("#"):
            w, j = line.split()
            out.append((w, j))
    ids = [j for _, j in out]
    twice = sorted({j for j in ids if ids.count(j) > 1})
    if twice:
        raise ValueError(f"jobs listed twice in dispatched.txt: {twice}")
    return out


def calls_for(first, void, early=()):
    """The workloads the replacements go to: those of the first void first
    jobs in dispatch order, leaving out a run cancelled before its bound."""
    return [w for w, j in first if j in void and j not in early][:REPLACEMENTS]


def check_stopping(order, void, early=()):
    """prediction.md, "Jobs, replacements and the stopping rule": the first
    18 jobs are three rounds of A to F; every later job is the one
    replacement of a void first job, of its workload; the 4 replacements go
    to the first void jobs in dispatch order; a valid job is never rerun.
    Addendum A1: a run cancelled before its stop bound (`early`) is void
    and is not replaced."""
    problems = []
    n_first = PER_WORKLOAD * len(WORKLOADS)
    first, later = order[:n_first], order[n_first:]
    ws = [w for w, _ in first]
    if sorted(ws) != sorted(WORKLOADS * PER_WORKLOAD):
        counts = {w: ws.count(w) for w in sorted(set(ws))}
        problems.append(
            f"the first {n_first} jobs are {counts}, not {PER_WORKLOAD} of each of A to F"
        )
        return problems
    if ws != ROUND:
        problems.append(
            f"the first {n_first} jobs are {''.join(ws)}, not three rounds of A to F"
        )
        return problems
    expected = calls_for(first, void, early)
    got = [w for w, _ in later]
    if sorted(got) != sorted(expected):
        problems.append(
            f"replacements for workloads {got}; the void first jobs call for {expected}"
        )
    return problems


def replacement(w):
    """Why `dispatch.sh job <w> --replace` must be refused now, or "" if the
    stopping rule calls for a replacement of workload w: it has a void first
    job, not cancelled before the stop bound, among the first void jobs in
    dispatch order the replacements go to, and not yet replaced."""
    if w not in WORKLOADS or len(w) != 1:
        return "workload must be A to F"
    order = dispatched()
    n_first = PER_WORKLOAD * len(WORKLOADS)
    first, later = order[:n_first], order[n_first:]
    if sorted(x for x, _ in first) != sorted(ROUND):
        return f"the first jobs in dispatched.txt are not {PER_WORKLOAD} of each of A to F"
    recs = {}
    for x, j in first:
        if not (HERE / "runner" / j).is_dir():
            return f"job {j} of workload {x} is not collected"
        recs[j] = read_job(HERE / "runner" / j, x)
    void = {j for j, v in recs.items() if v["void"]}
    early = {j for j in void if recs[j].get("no_artifact", {}).get("cancelled_before_stop_bound")}
    mine_void = [j for x, j in first if x == w and j in void]
    if not mine_void:
        return f"workload {w} has no void first job waiting for a replacement"
    if all(j in early for j in mine_void):
        j = mine_void[0]
        return (
            f"workload {w}'s void job {j} was cancelled {recs[j]['no_artifact']['minutes']} "
            f"minutes after it was created, before the stop bound of {STOP_BOUND}: "
            "it is void and is not replaced"
        )
    expected = calls_for(first, void, early)
    calls = expected.count(w)
    have = sum(1 for x, _ in later if x == w)
    if not calls:
        return (
            f"workload {w} has a void first job, but the {REPLACEMENTS} replacements go to "
            f"the first void jobs in dispatch order: {expected}"
        )
    if have >= calls:
        return f"workload {w} already has its {have} replacements"
    return ""


def beyond(high, low, m):
    """The rule for "differs beyond the noise" between two groups of order
    ratios: every ratio of `high` is above every ratio of `low` by more than
    a factor 1 + m."""
    return min(high) > (1 + m) * max(low)


def compare(a, b):
    """Two groups of jobs of one workload: which is higher beyond the noise,
    by the larger W4 rate floor of all their jobs."""
    m = max(x["floor"] for x in a + b)
    ra = [r for x in a for r in x["ratios"]]
    rb = [r for x in b for r in x["ratios"]]
    if beyond(ra, rb, m):
        word = "first higher"
    elif beyond(rb, ra, m):
        word = "second higher"
    else:
        word = "no difference beyond the noise"
    return {"margin": m, "result": word}


def score():
    order = dispatched()
    ids = [j for _, j in order]
    runner = HERE / "runner"
    missing = [j for j in ids if not (runner / j).is_dir()]
    if missing:
        raise ValueError(f"dispatched jobs with no results: {missing}")
    extra = (
        sorted(p.name for p in runner.iterdir() if p.name not in set(ids))
        if runner.is_dir()
        else []
    )
    if extra:
        raise ValueError(f"results of jobs not in dispatched.txt: {extra}")

    jobs = {}
    for w, j in order:
        jobs[j] = {"workload": w, **read_job(runner / j, w)}
    void = {j for j, v in jobs.items() if v["void"]}
    good = {j: v for j, v in jobs.items() if j not in void}
    early = sorted(
        j for j in void if jobs[j].get("no_artifact", {}).get("cancelled_before_stop_bound")
    )
    stopping = check_stopping(order, void, early)

    def w4(v, k="rate"):
        return [v["cells"][f"{v['workload']}4"]["ratios"][k][o] for o in ORDERS]

    def floor4(v):
        return v["cells"][f"{v['workload']}4"]["floors"]["rate"]

    use = {
        j: v for j, v in good.items() if v["cells"][f"{v['workload']}4"]["scored"]
    }
    per = {w: [j for j, v in use.items() if v["workload"] == w] for w in WORKLOADS}
    incomplete = sorted(w for w in WORKLOADS if len(per[w]) != PER_WORKLOAD)
    complete = not incomplete and not stopping

    def held(ok, measured=True):
        """A prediction's result. It is held only on a complete run: with a
        job missing, a prediction that is not missed is "incomplete"."""
        if not measured:
            return {"held": None, "status": "not measured"}
        if not ok:
            return {"held": False, "status": "missed"}
        if not complete:
            return {"held": None, "status": "incomplete"}
        return {"held": True, "status": "held"}

    # The claim per workload: the range over all its jobs' W4 order ratios.
    workloads = {}
    for w in WORKLOADS:
        mine = [
            {"job": j, "cpu": use[j]["cpu"], "ratios": w4(use[j]), "floor": floor4(use[j])}
            for j in per[w]
        ]
        allr = [r for x in mine for r in x["ratios"]]
        groups = {}
        for x in mine:
            groups.setdefault(x["cpu"], []).append(x)
        models = sorted(groups)
        between = [
            {"first": a, "second": b, **compare(groups[a], groups[b])}
            for i, a in enumerate(models)
            for b in models[i + 1 :]
        ]
        within = [
            {"cpu": m, "first": a["job"], "second": b["job"], **compare([a], [b])}
            for m in models
            for i, a in enumerate(groups[m])
            for b in groups[m][i + 1 :]
        ]
        differ = [x for x in between if x["result"] != "no difference beyond the noise"]
        same_differ = [x for x in within if x["result"] != "no difference beyond the noise"]
        if len(models) < 2:
            effect = "one model drawn"
        elif not differ:
            effect = "no difference between models beyond the noise"
        elif same_differ or not within:
            # Jobs differ, but no model repeats without disagreeing with
            # itself: the model cannot be told from the runner.
            effect = (
                "jobs differ beyond the noise; the model is not separated from the runner"
            )
        else:
            effect = "models differ beyond the noise"
        workloads[w] = {
            "jobs": mine,
            "complete": len(mine) == PER_WORKLOAD,
            "range": {"min": min(allr), "max": max(allr)} if allr else None,
            # A spread is rounded outward; quoted as this engine's gain,
            # each end is rounded down.
            "spread": [down(min(allr), ".2f"), up(max(allr), ".2f")] if allr else None,
            "gain": [down(min(allr), ".2f"), down(max(allr), ".2f")] if allr else None,
            "models": {m: [x["job"] for x in groups[m]] for m in models},
            "between_models": between,
            "same_model": within,
            "model_effect": effect,
            "dec30": DEC30[w],
            "unscored": [],
        }

    # Addendum A2: a W4 cell under the run-phase cut-off is in no range and
    # no prediction, so it is reported beside its workload's range with, for
    # each bound, whether it lies outside it. No status changes.
    for j, v in good.items():
        if j in use:
            continue
        w = v["workload"]
        r = w4(v)
        lo, hi = BANDS[w]
        p99 = w4(v, "read_p99") if w in READS else None
        workloads[w]["unscored"].append(
            {
                "job": j,
                "cpu": v["cpu"],
                "ratios": r,
                "run_secs_min": v["cells"][f"{w}4"]["run_secs"]["min"],
                "read_p99": p99,
                "outside": {
                    "Z1": min(r) < WITHIN_MIN,
                    "Z2": min(r) < LOWEST_MIN,
                    "Z3": min(r) < lo or max(r) > hi,
                    "Z6": None if p99 is None else max(p99) > READ_P99_MAX,
                },
            }
        )
    outside = {
        z: sorted(x["job"] for w in WORKLOADS for x in workloads[w]["unscored"] if x["outside"][z])
        for z in ("Z1", "Z2", "Z3", "Z6")
    }

    allr = [(r, j) for j, v in use.items() for r in w4(v)]
    lowest = min(allr) if allr else None
    z3 = {}
    for w in WORKLOADS:
        r = workloads[w]["range"]
        lo, hi = BANDS[w]
        z3[w] = {
            "band": [lo, hi],
            "range": r,
            "inside": None if r is None else lo <= r["min"] and r["max"] <= hi,
        }
    z4 = []
    for j, v in use.items():
        ref = DEC30[v["workload"]]
        if v["cpu"] != ref["cpu"]:
            continue
        m = max(floor4(v), ref["floor"])
        over = [x / ref["median"] for x in w4(v)]
        z4.append(
            {
                "workload": v["workload"],
                "job": j,
                "cpu": v["cpu"],
                "margin": m,
                "over_dec30": over,
                "held": all(abs(x - 1) <= m for x in over),
            }
        )
    z5 = [
        {"workload": w, **x, "held": x["result"] == "no difference beyond the noise"}
        for w in WORKLOADS
        for x in workloads[w]["same_model"]
    ]
    z6 = [
        {
            "workload": v["workload"],
            "job": j,
            "read_p99": w4(v, "read_p99"),
            "held": all(x <= READ_P99_MAX for x in w4(v, "read_p99")),
        }
        for j, v in use.items()
        if v["workload"] in READS
    ]
    with_checks = {j: v["checks"] for j, v in jobs.items() if "checks" in v}
    predictions = {
        "Z1": {
            "unscored_outside": outside["Z1"],
            "min": WITHIN_MIN,
            "lowest": lowest and lowest[0],
            **held(all(r >= WITHIN_MIN for r, _ in allr), bool(allr)),
        },
        "Z2": {
            "unscored_outside": outside["Z2"],
            "min": LOWEST_MIN,
            "lowest": lowest
            and {
                "ratio": lowest[0],
                "job": lowest[1],
                "workload": use[lowest[1]]["workload"],
                "cpu": use[lowest[1]]["cpu"],
            },
            **held(bool(lowest) and lowest[0] >= LOWEST_MIN, bool(allr)),
        },
        "Z3": {
            "unscored_outside": outside["Z3"],
            "workloads": z3,
            **held(all(x["inside"] for x in z3.values() if x["range"]), bool(allr)),
        },
        "Z4": {"jobs": z4, **held(all(x["held"] for x in z4), bool(z4))},
        "Z5": {"pairs": z5, **held(all(x["held"] for x in z5), bool(z5))},
        "Z6": {
            "unscored_outside": outside["Z6"],
            "max": READ_P99_MAX,
            "jobs": z6,
            **held(all(x["held"] for x in z6), bool(z6)),
        },
        "Z7": {
            "jobs": with_checks,
            **held(
                all(all(c.values()) for c in with_checks.values()), bool(with_checks)
            ),
        },
    }
    return {
        "pin": PIN,
        "prediction_sha256": digest(),
        "jobs": jobs,
        "void_jobs": sorted(void),
        "cancelled_before_stop_bound": early,
        "unscored_w4": sorted(j for j in good if j not in use),
        "incomplete_workloads": incomplete,
        "stopping_rule_problems": stopping,
        "complete": complete,
        "workloads": workloads,
        "predictions": predictions,
    }


def outcome(s):
    """The outcome's per-workload lines, from score()'s result: the range,
    the model statement with the margin it was judged by, and every
    unscored W4 cell beside the range with the bounds it lies outside."""
    lines = [
        "| workload | valid scored jobs | W4 range (spread) | models | margin | unscored W4 cells |",
        "|---|---|---|---|---|---|",
    ]
    for w, v in s["workloads"].items():
        spread = " to ".join(v["spread"]) if v["spread"] else "none"
        margins = [x["margin"] for x in v["between_models"] + v["same_model"]]
        margin = f"up to {up(max(margins), '.1%')}" if margins else "no comparison"
        un = []
        for x in v["unscored"]:
            out = [z for z, o in x["outside"].items() if o]
            un.append(
                f"{x['job']} ({x['cpu']}, shortest run phase {down(x['run_secs_min'], '.1f')} s): "
                f"{down(min(x['ratios']), '.2f')} to {up(max(x['ratios']), '.2f')}, "
                + (f"outside {', '.join(out)}" if out else "inside every bound")
            )
        lines.append(
            f"| {w} | {len(v['jobs'])} | {spread} | {v['model_effect']} | {margin} | "
            f"{'; '.join(un) or 'none'} |"
        )
    return lines


def dry(folder):
    """What the dry run proves locally, on its download (dry-run/<run id>/
    with dry-A, dry-B and dry-C): the commit, the carried script, the
    artifact layout, the build checks, and that this scorer's parser reads
    every row. Its figures are not returned: nobody reads a dry run's
    numbers."""
    d = Path(folder)
    meta = json.loads((d / "offload.json").read_text())
    log = (d / "offload.log").read_text()
    out = {
        "commit": meta.get("commit") == PIN,
        "carried": carried(log, None, "dry.sh"),
        "prediction": f"h2h-ycsb-3job dry pin {PIN} prediction {digest()}\n" in log,
        "dry_rc": meta.get("rc") == 0,
    }
    for w, ops in DRY_OPS.items():
        x = d / f"dry-{w}"
        comp = compilers(x)
        names = sorted(p.name for p in (x / "rows").glob("*.json"))
        try:
            s = summary(x, w)
        except (OSError, ValueError, KeyError, TypeError):
            s = None  # rows the summary script cannot read: three checks fail
        one = {
            "result_line": f"RESULT W={w} rc=0 rows=8 runs_failed=0 summary=ok\n"
            in log,
            "build": (x / "build.txt").read_text().strip() == P["build"],
            "rustc": comp["rustc"].startswith(P["rustc"]),
            "gcc": comp["c++"].endswith(P["gcc"]),
            "crc32c": crc_line(x) == "Supported on x86",
            "log_options": log_options(x) == P["reference"]["log_options"],
            "options_file": options_file(x) == P["reference"]["options_file"],
            "vcpus": machine(x, "CPU(s):") == P["vcpus"],
            "cells": (x / "cells.txt").read_text().split() == [f"{w}4", f"{w}8"],
            "ops": (x / "ops.txt").read_text().strip() == str(ops),
            "rows": set(names) == expected_rows(w, DRY_ROUNDS)
            and s is not None
            and s["rows"] == 8,
            "runs": s is not None and s["failed_runs"] == 0,
            "rows_commit": all(
                json.loads((x / "rows" / r).read_text()).get("commit") == PIN
                for r in names
            ),
            "summary": s is not None and s["summary_matches"],
        }
        out.update({f"{w}_{k}": v for k, v in one.items()})
    return out


def main(argv):
    if argv[:1] == ["--dry"] and len(argv) == 2:
        r = dry(argv[1])
        for k, ok in r.items():
            print("ok  " if ok else "FAIL", k)
        return 0 if all(r.values()) else 1
    if argv[:1] == ["--replace"] and 2 <= len(argv) <= 4:
        global HERE, LIST
        if len(argv) > 2:
            HERE = Path(argv[2])
        if len(argv) > 3:
            LIST = Path(argv[3])
        why = replacement(argv[1])
        if why:
            print(why)
        return 1 if why else 0
    if argv:
        print("\n".join(__doc__.strip().splitlines()[-3:]), file=sys.stderr)
        return 2
    s = score()
    if s["stopping_rule_problems"]:
        raise ValueError(f"stopping rule broken: {s['stopping_rule_problems']}")
    (HERE / "scored.json").write_text(json.dumps(s, indent=1, sort_keys=True) + "\n")
    for n, p in s["predictions"].items():
        print(n, p["status"], json.dumps(p)[:200])
    for w, v in s["workloads"].items():
        print(w, len(v["jobs"]), "jobs", v["spread"], v["model_effect"])
    print("void:", s["void_jobs"], "incomplete:", s["incomplete_workloads"])
    print("\n".join(outcome(s)))
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
