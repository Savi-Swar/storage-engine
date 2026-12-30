"""Score the 1000 B fills against RocksDB on main 306ff06 (prediction.md in
this directory) and write scored.json next to this file.

It reads only files of this directory: protocol.json (the frozen constants
and the Dec 16 and Dec 30 figures the predictions compare with, each pinned
to its committed source by scripts/test_rocksdb_h2h_1000b_scorer.py),
prediction.md and job.sh (for the frozen digest and the carried command),
dispatched.txt ("<slot> <offload run id>") and runner/<run id>/, each
offload download copied whole. The rows are read by scripts/h2h_table.py,
as on Dec 16 and Dec 30.

Per job and cell: this engine / RocksDB, the median of each run order's
rounds, with Dec 16's verdict rule on the job's noise floor. A job that is
void (prediction.md, "Void jobs") is listed with its reasons and gives no
figure. A slot with no valid job is missing, and a prediction over a run
with a missing slot is never held.

usage: python3 -I -B results/fillbench/2026-12-30-rocksdb-h2h-1000b/score.py
       python3 -I -B .../score.py --dry <folder>   # parse a dry run, score nothing
"""

import base64
import contextlib
import csv
import gzip
import hashlib
import json
import re
import statistics
import sys
from pathlib import Path

FROZEN = Path(__file__).resolve().parent
HERE = FROZEN  # runner/ and dispatched.txt; the tests point it elsewhere
sys.path.insert(0, str(FROZEN.parents[2] / "scripts"))
import h2h_table as h
from check_readme_numbers import down, up

P = json.loads((FROZEN / "protocol.json").read_text())
PIN = P["pin"]
ORDERS = h.ORDERS
CELLS = tuple(P["cells"])
BIG, SMALL = ("S2", "R2"), ("S1", "R1")
ROUNDS = P["rounds"]
JOBS = P["jobs"]
REPLACEMENTS = P["replacements"]
BANDS = P["bands"]
WA = P["write_amp"]
DEC16 = P["dec16_1000b"]
ANCHOR = P["anchor_dec30"]
FASTER, SLOWER = "this engine faster", "RocksDB faster"
# The dry run's record counts (dry.sh): the scored counts over 100.
DRY_FILLS = {c: (wl, n // 100, vs) for c, (wl, n, vs) in h.FILLS.items()}
COMMAND = re.compile(
    r"^cmd: echo ([A-Za-z0-9+/=]+) \| base64 -d \| gunzip > /tmp/h2h-ext\.sh"
    r" && bash /tmp/h2h-ext\.sh$",
    re.MULTILINE,
)


def digest():
    """sha256 of prediction.md above its "## Outcome" line: the frozen text."""
    text = (FROZEN / "prediction.md").read_text()
    head, sep, _ = text.partition("\n## Outcome\n")
    if not sep:
        raise ValueError("prediction.md has no '## Outcome' line")
    return hashlib.sha256(head.encode()).hexdigest()


def verdict(by_order, floor):
    """Dec 16's rule (../2026-12-16-rocksdb-h2h/score.py verdict)."""
    v = [by_order[o] for o in ORDERS]
    if all(x > 1 + floor for x in v):
        return FASTER
    if all(x < 1 - floor for x in v):
        return SLOWER
    return "no difference beyond the noise"


def expected_rows(rounds=ROUNDS):
    out = set()
    for rd in range(1, rounds + 1):
        first = "o" if rd % 2 else "l"
        out |= {f"r{rd}-{first}-{e}-{c}.json" for e in "ol" for c in CELLS}
    return out


def cpu(d):
    if not (d / "machine.txt").exists():
        return None
    for line in (d / "machine.txt").read_text().splitlines():
        if line.startswith("Model name:"):
            return " ".join(line.split(":", 1)[1].split())
    return None


def vcpus(d):
    for line in (d / "machine.txt").read_text().splitlines():
        if line.startswith("CPU(s):"):
            return line.split(":", 1)[1].strip()
    return None


def log_options(d):
    """As Dec 16's and Dec 30's scorers: RocksDB's LOG option lines without
    timestamps, thread ids, addresses or the CRC32C line, sorted."""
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
        line
        for line in f.read_text().splitlines()
        if not line.startswith("#") and not line.strip().startswith(keep)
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


def carried(log, name="job.sh"):
    """True if the offload command carried this directory's `name` byte for
    byte (gzip + base64) and ran it with nothing else."""
    m = COMMAND.search(log)
    if not m:
        return False
    try:
        script = gzip.decompress(base64.b64decode(m.group(1), validate=True))
    except (ValueError, OSError, EOFError):
        return False
    return script == (FROZEN / name).read_bytes()


def checks(d, meta, log):
    """Every like-for-like check of one job; each must be True."""
    comp = compilers(d)
    rows = sorted(p.name for p in (d / "rows").glob("*.json"))
    with open(d / "runs.tsv") as f:
        runs = list(csv.DictReader(f, delimiter="\t"))
    return {
        "commit": meta.get("commit") == PIN,
        "command": carried(log),
        "prediction": f"h2h-1000b pin {PIN} prediction {digest()}\n" in log,
        "build": (d / "build.txt").read_text().strip() == P["build"],
        "rustc": comp["rustc"].startswith(P["rustc"]),
        "gcc": comp["c++"].endswith(P["gcc"]),
        "crc32c": crc_line(d) == "Supported on x86",
        "log_options": log_options(d) == P["reference"]["log_options"],
        "options_file": options_file(d) == P["reference"]["options_file"],
        "vcpus": vcpus(d) == P["vcpus"],
        "cells": (d / "cells.txt").read_text().split() == list(CELLS),
        "rows": set(rows) == expected_rows(),
        "runs": len(runs) == len(expected_rows()) and all(r["rc"] == "0" for r in runs),
        "rows_commit": bool(rows)
        and all(
            json.loads((d / "rows" / r).read_text()).get("commit") == PIN for r in rows
        ),
    }


def floor_of(s, cells):
    """The widest spread of one engine's rate in one order over `cells`."""
    return max(
        s["cells"][c][o]["per_engine"]["rate"][e]["spread"]
        for c in cells
        for o in ORDERS
        for e in "ol"
    )


def summary(d):
    s = h.summarise(h.load(d))
    cells = {}
    for c in CELLS:
        by = s["cells"][c]
        ratios = {k: {o: by[o]["l_over_o"][k] for o in ORDERS} for k in h.FIGURES[c]}
        cells[c] = {
            "l_over_o": ratios,
            "verdict": verdict(ratios["rate"], s["noise_floor"]),
            "rates": {
                e: {o: by[o]["per_engine"]["rate"][e]["median"] for o in ORDERS}
                for e in "ol"
            },
        }
    return {
        "noise_floor": s["noise_floor"],
        "floor_1000b": floor_of(s, BIG),
        "floor_100b": floor_of(s, SMALL),
        "failed_runs": s["failed_runs"],
        "cells": cells,
    }


def read_job(d):
    """One job's record. `void` lists why it gives no figure (empty: valid)."""
    try:
        meta = json.loads((d / "offload.json").read_text())
        log = (d / "offload.log").read_text()
    except (OSError, ValueError) as e:
        return {"cpu": None, "job_rc": None, "void": [f"no offload record: {e}"]}
    rec = {"cpu": cpu(d), "job_rc": meta.get("rc"), "commit": meta.get("commit")}
    void = []
    if meta.get("rc") != 0:
        void.append(f"exit code {meta.get('rc')}")
    try:
        rec["checks"] = checks(d, meta, log)
        void += [k for k, ok in rec["checks"].items() if not ok]
    except (OSError, ValueError, AttributeError, KeyError) as e:
        void.append(f"unreadable: {type(e).__name__}: {e}")
    if not void:
        try:
            s = summary(d)
            if s["failed_runs"]:
                void.append(f"failed runs: {s['failed_runs']}")
            rec.update(s)
        except (ValueError, KeyError, TypeError) as e:
            void.append(f"summary refused: {type(e).__name__}: {e}")
    else:
        # Say so when the rows are not of the scored shape (a dry run's
        # record counts, a missing order): the summary script refuses them.
        try:
            h.summarise(h.load(d))
        except (OSError, ValueError, KeyError, TypeError) as e:
            void.append(f"summary refused: {type(e).__name__}: {e}")
    rec["void"] = void
    return rec


def dispatched():
    """[(slot, run id)] in dispatch order; a run id listed twice is refused."""
    out = []
    for line in (HERE / "dispatched.txt").read_text().splitlines():
        if line.strip() and not line.startswith("#"):
            slot, j = line.split()
            out.append((int(slot), j))
    ids = [j for _, j in out]
    twice = sorted({j for j in ids if ids.count(j) > 1})
    if twice:
        raise ValueError(f"jobs listed twice in dispatched.txt: {twice}")
    return out


def check_stopping(order, void):
    """prediction.md, "Jobs, replacements and the stopping rule": the first
    6 jobs are slots 1 to 6 once each; every later job is the one
    replacement of a void first job, in its slot; the 2 replacements go to
    the first void jobs in dispatch order; a valid job is never rerun."""
    problems = []
    first, later = order[:JOBS], order[JOBS:]
    slots = [s for s, _ in first]
    if sorted(slots) != list(range(1, JOBS + 1)):
        problems.append(f"the first {JOBS} jobs are slots {slots}, not 1 to {JOBS} once each")
        return problems
    expected = [s for s, j in first if j in void][:REPLACEMENTS]
    got = [s for s, _ in later]
    if sorted(got) != sorted(expected):
        problems.append(
            f"replacements in slots {got}; the void first jobs call for {expected}"
        )
    return problems


def rng(v):
    return {"min": min(v), "max": max(v)} if v else None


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
    for slot, j in order:
        jobs[j] = {"slot": slot, **read_job(runner / j)}
    void = {j for j, v in jobs.items() if v["void"]}
    good = {j: v for j, v in jobs.items() if j not in void}
    stopping = check_stopping(order, void)
    missing_slots = sorted(
        set(range(1, JOBS + 1)) - {v["slot"] for v in good.values()}
    )
    complete = not missing_slots and not stopping

    def ratios(model, c, k="rate"):
        return [
            v["cells"][c]["l_over_o"][k][o]
            for v in good.values()
            if model is None or v["cpu"] == model
            for o in ORDERS
        ]

    def verdicts(model, cells):
        return [
            v["cells"][c]["verdict"]
            for v in good.values()
            if v["cpu"] == model
            for c in cells
        ]

    def held(ok, measured=True):
        """A prediction's result. It is held only on a complete run: with a
        slot missing, a prediction that is not missed is "incomplete"."""
        if not measured:
            return {"held": None, "status": "not measured"}
        if not ok:
            return {"held": False, "status": "missed"}
        if not complete:
            return {"held": None, "status": "incomplete"}
        return {"held": True, "status": "held"}

    predictions = {}
    for b in BANDS:
        model, out, ok = b["cpu"], {}, True
        drawn = any(v["cpu"] == model for v in good.values())
        for c in BIG:
            if c not in b:
                continue
            v = ratios(model, c)
            lo, hi = b[c]
            inside = bool(v) and lo <= min(v) and max(v) <= hi
            out[c] = {"band": [lo, hi], **(rng(v) or {}), "inside": inside if v else None}
            ok = ok and inside
        vs = verdicts(model, BIG)
        out["verdicts"] = vs
        if b.get("never_faster"):
            ok = ok and FASTER not in vs
        if b.get("always_faster"):
            ok = ok and set(vs) == {FASTER}
        predictions[b["id"]] = {"cpu": model, **out, **held(ok, drawn)}

    # F7 and F8: each engine's 1000 B rate against Dec 16's on the same model.
    f7, f8 = [], []
    for model in sorted({v["cpu"] for v in good.values()} & set(DEC16)):
        mine = [v for v in good.values() if v["cpu"] == model]
        m = max([DEC16[model]["floor"], *(v["noise_floor"] for v in mine)])
        for c in BIG:
            for e, key, dst in (("o", "rocksdb", f7), ("l", "this", f8)):
                now = statistics.median(
                    v["cells"][c]["rates"][e][o] for v in mine for o in ORDERS
                )
                change = now / DEC16[model][c][key] - 1
                dst.append(
                    {
                        "cpu": model,
                        "cell": c,
                        "change": change,
                        "margin": m,
                        "held": abs(change) <= m,
                    }
                )
    for n, rows in (("F7", f7), ("F8", f8)):
        predictions[n] = {
            "cells": rows,
            **held(all(x["held"] for x in rows), bool(rows)),
        }

    # F9: the 100 B anchor against Dec 30's range on the same model.
    f9 = []
    for j, v in good.items():
        a = ANCHOR.get(v["cpu"])
        if a is None:
            v["anchor"] = None
            continue
        m = max(a["floor"], v["floor_100b"])
        rec = {"job": j, "cpu": v["cpu"], "margin": m, "cells": {}}
        ok = True
        for c in SMALL:
            x = [v["cells"][c]["l_over_o"]["rate"][o] for o in ORDERS]
            lo, hi = a[c][0] * (1 - m), a[c][1] * (1 + m)
            inside = lo <= min(x) and max(x) <= hi
            rec["cells"][c] = {"ratios": x, "allowed": [lo, hi], "inside": inside}
            ok = ok and inside
        rec["held"] = ok
        v["anchor"] = "held" if ok else "off"
        f9.append(rec)
    predictions["F9"] = {
        "jobs": f9,
        **held(all(x["held"] for x in f9), bool(f9)),
    }

    wa_big = [x for c in BIG for x in ratios(None, c, "write_amp")]
    wa_small = [x for c in SMALL for x in ratios(None, c, "write_amp")]

    def wa_ok(v, band):
        return bool(v) and band[0] <= min(v) and max(v) <= band[1]

    predictions["F10"] = {
        "1000b": {"band": WA["1000b"], **(rng(wa_big) or {})},
        "100b": {"band": WA["100b"], **(rng(wa_small) or {})},
        **held(wa_ok(wa_big, WA["1000b"]) and wa_ok(wa_small, WA["100b"]), bool(good)),
    }
    with_checks = {j: v["checks"] for j, v in jobs.items() if "checks" in v}
    predictions["F11"] = {
        "jobs": with_checks,
        **held(all(all(c.values()) for c in with_checks.values()), bool(with_checks)),
    }

    by_cpu = {}
    for model in sorted({v["cpu"] for v in good.values()}):
        n = sum(1 for v in good.values() if v["cpu"] == model)
        by_cpu[model] = {"jobs": n}
        for c in CELLS:
            v = ratios(model, c)
            by_cpu[model][c] = {
                **rng(v),
                # A spread is rounded outward; quoted as this engine's gain,
                # each end is rounded down.
                "spread": [down(min(v), ".2f"), up(max(v), ".2f")],
                "gain": [down(min(v), ".2f"), down(max(v), ".2f")],
                "write_amp": rng(ratios(model, c, "write_amp")),
                "verdicts": verdicts(model, (c,)),
            }
    return {
        "pin": PIN,
        "prediction_sha256": digest(),
        "jobs": jobs,
        "void_jobs": sorted(void),
        "missing_slots": missing_slots,
        "stopping_rule_problems": stopping,
        "complete": complete,
        "by_cpu": by_cpu,
        "predictions": predictions,
    }


@contextlib.contextmanager
def fills(table):
    """h2h_table's row parser with another table of record counts."""
    old, h.FILLS = h.FILLS, table
    try:
        yield
    finally:
        h.FILLS = old


def dry(folder):
    """What the dry run proves locally: the artifact layout, the build
    checks and that this scorer's parser reads every row. Its figures are
    not returned: a dry run's numbers are read by nobody."""
    d = Path(folder)
    meta = json.loads((d.parent / "offload.json").read_text())
    comp = compilers(d)
    names = sorted(p.name for p in (d / "rows").glob("*.json"))
    with fills(DRY_FILLS):
        data = h.load(d)
    with open(d / "runs.tsv") as f:
        runs = list(csv.DictReader(f, delimiter="\t"))
    log = (d.parent / "offload.log").read_text()
    return {
        "commit": meta.get("commit") == PIN,
        "carried": carried(log, "dry.sh"),
        "result_line": "RESULT rc=1 rows=16 runs_failed=0 summary=refused\n" in log,
        "dry_rc": meta.get("rc") == 0,
        "build": (d / "build.txt").read_text().strip() == P["build"],
        "rustc": comp["rustc"].startswith(P["rustc"]),
        "gcc": comp["c++"].endswith(P["gcc"]),
        "crc32c": crc_line(d) == "Supported on x86",
        "log_options": log_options(d) == P["reference"]["log_options"],
        "options_file": options_file(d) == P["reference"]["options_file"],
        "vcpus": vcpus(d) == P["vcpus"],
        "cells": (d / "cells.txt").read_text().split() == list(CELLS),
        "rows": set(names) == expected_rows(2) and len(data["rows"]) == 16,
        "runs": len(runs) == 16 and not data["failed"],
        "rows_commit": all(
            json.loads((d / "rows" / r).read_text()).get("commit") == PIN for r in names
        ),
        "scored_parser_refuses": _refuses(d),
    }


def _refuses(d):
    try:
        h.load(d)
    except ValueError:
        return True
    return False


def main(argv):
    if argv[:1] == ["--dry"] and len(argv) == 2:
        r = dry(argv[1])
        for k, ok in r.items():
            print("ok  " if ok else "FAIL", k)
        return 0 if all(r.values()) else 1
    if argv:
        print(__doc__.strip().splitlines()[-2], file=sys.stderr)
        return 2
    s = score()
    if s["stopping_rule_problems"]:
        raise ValueError(f"stopping rule broken: {s['stopping_rule_problems']}")
    (HERE / "scored.json").write_text(json.dumps(s, indent=1, sort_keys=True) + "\n")
    for n, p in s["predictions"].items():
        print(n, p["status"], json.dumps(p)[:200])
    for m, v in s["by_cpu"].items():
        print(m, {c: " to ".join(v[c]["spread"]) for c in CELLS})
    print("void jobs:", s["void_jobs"], "missing slots:", s["missing_slots"])
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
