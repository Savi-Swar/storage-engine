"""Score the random fill larger than memory against a tuned RocksDB
(prediction.md in this directory, which has every rule applied here).

    python3 -I -B score.py --choose dry-run/<run id>   the dry run: its checks,
                     the memory stop and the candidates (choice.json)
    python3 -I -B score.py --next    the next job to dispatch, as
                     "<job> <index> <minutes>", or why there is none (exit 3)
    python3 -I -B score.py           the scored jobs: scored.json, scored.md

It reads only this directory: protocol.json, prediction.md and job.sh (for the
frozen digest and the carried script), choice.json, dispatched.txt ("<job>
<index> <run id>" a line) and runner/<run id>/, each download copied whole.
"""

import base64
import gzip
import hashlib
import json
import re
import statistics
import sys
from decimal import ROUND_CEILING, ROUND_FLOOR, Decimal
from pathlib import Path

FROZEN = Path(__file__).resolve().parent
HERE = FROZEN  # the tests point it elsewhere
P = json.loads((FROZEN / "protocol.json").read_text())
MIB = 1 << 20
B64 = r"([A-Za-z0-9+/=]+)"
CARRY = rf"echo {B64} \| base64 -d \| gunzip > /tmp/ltm-job\.sh && "
DRY_TAIL = (
    "PIN={pin} JOB=toy IDX=1 OUT=$OUT/toy bash /tmp/ltm-job.sh && "
    "PIN={pin} JOB=choice IDX=1 OUT=$OUT/choice bash /tmp/ltm-job.sh"
)
JOB_TAIL = (
    "PIN={pin} JOB={job} IDX={idx} OURS={ours} TUNED={tuned} bash /tmp/ltm-job.sh"
)


def _directed(x, places, mode):
    return format(Decimal(repr(x)).quantize(Decimal(1).scaleb(-places), mode), "f")


def down(x, places=2):
    """Toward minus infinity: a ratio where larger favours this engine."""
    return _directed(x, places, ROUND_FLOOR)


def up(x, places=2):
    """Toward plus infinity: a floor, or this engine's memory."""
    return _directed(x, places, ROUND_CEILING)


def digest():
    """sha256 of prediction.md above its last "## Outcome" line."""
    head, sep, _ = (FROZEN / "prediction.md").read_text().rpartition("\n## Outcome\n")
    if not sep:
        raise ValueError("prediction.md has no '## Outcome' line")
    return hashlib.sha256(head.encode()).hexdigest()


def schedule(job, ours="", tuned=""):
    """[(round, arm)] in run order."""
    text = P["jobs"][job]["schedule"].replace("OURS", ours).replace("TUNED", tuned)
    return [
        (rd, arm)
        for rd, arms in enumerate(text.split(), 1)
        for arm in arms.split(",")
    ]


def command(job, idx=1, ours="", tuned=""):
    """The offload command of a job, or of the dry run (job "dry")."""
    script = base64.b64encode(
        gzip.compress((FROZEN / "job.sh").read_bytes(), 9, mtime=0)
    ).decode()
    tail = DRY_TAIL if job == "dry" else JOB_TAIL
    return f"echo {script} | base64 -d | gunzip > /tmp/ltm-job.sh && " + tail.format(
        pin=P["pin"], job=job, idx=idx, ours=ours, tuned=tuned
    )


def carried(log, tail):
    """True if the offload command was job.sh, byte for byte, and `tail`."""
    m = re.search("^cmd: " + CARRY + re.escape(tail) + "$", log, re.MULTILINE)
    try:
        return bool(m) and gzip.decompress(
            base64.b64decode(m.group(1), validate=True)
        ) == (FROZEN / "job.sh").read_bytes()
    except (ValueError, OSError, EOFError):
        return False


def read_json(path):
    """The first JSON line of a file, or None."""
    try:
        return json.loads(path.read_text().splitlines()[0])
    except (OSError, ValueError, IndexError):
        return None


def read_tsv(path):
    if not path.exists():
        return {}
    lines = [x.split("\t") for x in path.read_text().splitlines() if x]
    return {x[0]: dict(zip(lines[0], x)) for x in lines[1:]}


def field(path, key):
    if not path.exists():
        return None
    for line in path.read_text().splitlines():
        if line.startswith(key):
            return " ".join(line.split(":", 1)[1].split())
    return None


def after_header(text, head):
    m = re.search(rf"^== {re.escape(head)}\n(.*)$", text, re.MULTILINE)
    return m.group(1).strip() if m else ""


def options_problems(d):
    """Settings in the OPTIONS files RocksDB wrote that are not plan.md's."""
    bad = []
    for arm, want in P["options"].items():
        f = d / "rocksdb" / f"OPTIONS-{arm}.txt"
        got = {}
        for line in f.read_text().splitlines() if f.exists() else []:
            k, sep, v = line.strip().partition("=")
            if sep:
                got.setdefault(k, []).append(v)
        for k, v in want.items():
            if got.get(k) != [v]:
                bad.append(f"{arm} {k} is {got.get(k)}, not {v}")
        for v in got.get("compression_per_level", []):
            if any(c not in ("", "kNoCompression") for c in v.split(":")):
                bad.append(f"{arm} compresses a level: {v}")
    return bad


def job_problems(d, job, idx, ours, tuned, log):
    """Why a whole job is void (empty: it is not)."""
    bad = []
    j = read_json(d / "job.json") or {}
    limit = P["toy_limit_bytes"] if job == "toy" else P["limit_bytes"]
    want = {
        "job": job,
        "idx": idx,
        "pin": P["pin"],
        "ours": ours,
        "tuned": tuned,
        "prediction": digest(),
        "limit_bytes": limit,
        **P["paths"],
    }
    bad += [f"job.json {k} is {j.get(k)!r}" for k, v in want.items() if j.get(k) != v]
    if j.get("mechanism") not in ("systemd-run", "manual"):
        bad.append("the limit was not proved")
    line = (
        f"{P['name']} pin {P['pin']} prediction {digest()} JOB={job} IDX={idx} "
        f"OURS={ours} TUNED={tuned}"
    )
    if line not in log.splitlines():
        bad.append("the log does not name this job and text")
    if (d / "void").exists():
        bad.append("void: " + (d / "void").read_text().strip())
    build = d / "build.txt"
    if not build.exists() or build.read_text().strip() != P["build"]:
        bad.append("another build")
    c = d / "rocksdb" / "compile.txt"
    text = c.read_text() if c.exists() else ""
    if not after_header(text, "rustc").startswith(P["rustc"]):
        bad.append("another rustc")
    if not after_header(text, "c++").endswith(P["gcc"]):
        bad.append("another C++ compiler")
    if field(d / "machine.txt", "CPU(s):") != P["vcpus"]:
        bad.append(f"not {P['vcpus']} vCPUs")
    for arm in P["options"]:
        f = d / "rocksdb" / f"log-{arm}.txt"
        if not f.exists() or "Fast CRC32 supported: Supported on x86" not in f.read_text():
            bad.append(f"{arm}: no hardware CRC32C")
    return bad + options_problems(d)


def run_problems(d, name, arm, job, j, cg, row):
    """Why one run was not measured under the stated conditions."""
    limit = P["toy_limit_bytes"] if job == "toy" else P["limit_bytes"]
    bad = []

    def need(label, got, want):
        if got != want:
            bad.append(f"{label} is {got!r}, not {want!r}")

    need("memory.max", cg.get("memory_max"), limit)
    need("memory.swap.max", cg.get("memory_swap_max"), 0)
    need("the cache drop", cg.get("drop_caches_rc"), 0)
    need("the boot", cg.get("boot_id"), j.get("boot_id"))
    if cg.get("cgroup_path") in (None, "", "/"):
        bad.append("the root cgroup")
    if cg.get("swap_peak") not in (None, 0):
        bad.append("swap was used")
    peak = cg.get("memory_peak")
    if not isinstance(peak, int) or peak < P["min_peak_fraction"] * limit:
        bad.append(f"memory.peak {peak!r} never neared the limit")
    if row is None:
        return bad
    spec, s = P["jobs"][job], row.get("settings") or {}
    rocks = arm[0] != "l"
    for k, w in {
        "engine": "rocksdb" if rocks else "lsm",
        "workload": "fillrandom",
        "records": spec["records"],
        "value_size": spec["value_size"],
        "threads": P["threads"],
        "seed": P["seed"],
        "sync": False,
        "commit": P["pin"],
        "rocksdb_stats": "off" if rocks else None,
    }.items():
        need(k, row.get(k), w)
    cache = {"l": 256, "m": 256, "t": 512}[arm[0]]
    small = job == "toy"
    for k, w in {
        "memtable_mib": 8 if small else P["memtable_mib"],
        "cache_mib": cache // 16 if small else cache,
        "rocksdb_tuning": {"l": None, "m": "off"}.get(arm[0], arm.rstrip("n")),
        "compaction_threads": None if rocks else int(arm[1:].rstrip("n")),
        "stall_limits": "lifted" if arm.endswith("n") else "default",
        "compression": "none",
        "compaction": "on",
    }.items():
        need(k, s.get(k), w)
    need("rows read back", (row.get("verified") or {}).get("rows"), spec["records"])
    need("the CPU", (row.get("machine") or {}).get("cpu"), field(d / "machine.txt", "Model name:"))
    seen = ((row.get("os") or {}).get("cgroup")) or {}
    need("the row's memory.max", seen.get("memory_max"), limit)
    need("the row's swap limit", seen.get("memory_swap_max"), 0)
    need("the row's cgroup", seen.get("path"), cg.get("cgroup_path"))
    data = row.get("disk_bytes")
    if not isinstance(data, int) or data < P["min_data_over_limit"] * limit:
        bad.append(f"the data set is {data!r} bytes")
    return bad


def own_memory(cg, row):
    """The larger of the sampled anonymous peak and the peak resident memory."""
    xs = [cg.get("anon_peak_sampled")]
    kib = ((row or {}).get("os") or {}).get("ru_maxrss_kib")
    xs.append(kib * 1024 if isinstance(kib, int) else None)
    xs = [x for x in xs if isinstance(x, int)]
    return max(xs) if xs else None


def stalls(row):
    """What a run's own counters say about writers held up: RocksDB's stall
    seconds and its delays and stops by cause; this engine's full stops (it
    does not count its 1 ms slowdowns)."""
    e = row.get("engine_stats") or {}
    if row["engine"] == "lsm":
        if "stall_micros" not in e:
            return None
        n = e["stalls"]
        return {"secs": e["stall_micros"] / 1e6, "counts": {"stops": n} if n else {}}
    t = re.search(r"^Cumulative stall: (\d+):(\d+):([\d.]+) H:M:S", e.get("dbstats", ""), re.M)
    line = re.search(r"^Write Stall \(count\): (cf-.*)$", e.get("cfstats", ""), re.M)
    if not t or not line:
        return None
    # "cf-" counts are parts of the same cause's count; the totals are sums.
    counts = {
        k: int(n)
        for k, n in re.findall(r"([\w-]+): (\d+)", line.group(1))
        if not k.startswith(("cf-", "total-")) and n != "0"
    }
    return {"secs": int(t[1]) * 3600 + int(t[2]) * 60 + float(t[3]), "counts": counts}


def read_runs(d, job, ours="", tuned=""):
    """Every run of a job in order: state ok, killed, failed, void or missing."""
    tsv, j, out, last = read_tsv(d / "runs.tsv"), read_json(d / "job.json") or {}, [], 0
    for rd, arm in schedule(job, ours, tuned):
        name = f"r{rd}-{arm}"
        r = {"run": name, "round": rd, "arm": arm, "state": "missing", "why": []}
        out.append(r)
        line = tsv.get(name)
        cg = read_json(d / "cg" / f"{name}.json")
        row = read_json(d / "rows" / f"{name}.json")
        if line is None or cg is None:
            r["why"] = ["no record of the run"]
            continue
        bad = run_problems(d, name, arm, job, j, cg, row)
        if int(line["n"]) != last + 1:
            bad.append("out of order")
        last = int(line["n"])
        r["own_memory"] = own_memory(cg, row)
        # A killed run may have none, and its kill decides what it counts for.
        if r["own_memory"] is None and row is not None:
            bad.append("no memory reading")
        oom = ((cg.get("events") or {}).get("oom_kill") or 0) > 0
        if bad:
            r.update(state="void", why=bad)
        elif line["rc"] != "0" or row is None:
            # `timeout` ends a run with 124, or 137 if it had to insist.
            late = line["rc"] in ("124", "137") and int(line["secs"]) >= P["run_seconds"]
            r.update(
                state="killed" if oom or late else "failed",
                why=[f"over {P['run_seconds']} s" if late and not oom else f"exit code {line['rc']}"],
            )
        else:
            n, secs, settle = row["records"], row["load"]["secs"], row["settle_secs"]
            r.update(state="ok", rate=n / secs, settled=n / (secs + settle))
            r["stalls"] = stalls(row)
    return out


def read_log(d):
    """(offload.json, offload.log), or None when the run left no download."""
    meta = read_json_whole(d / "offload.json")
    log = d / "offload.log"
    return (meta, log.read_text()) if meta and log.exists() else None


def read_json_whole(path):
    try:
        return json.loads(path.read_text())
    except (OSError, ValueError):
        return None


def minutes(d):
    """Runner minutes of a collected run."""
    for name in ("offload.json", "no-artifact.json"):
        m = read_json_whole(d / name)
        if m:
            return m["seconds"] / 60
    return None


# -- the dry run ---------------------------------------------------------


def choose(d):
    """The dry run's checks, the memory stop and each engine's candidate."""
    out = {"run": d.name, "void": [], "out": {}, "stop": [], "ours": None, "tuned": None}
    got = read_log(d)
    if got is None:
        out["void"].append("no download")
        return out
    meta, log = got
    if meta.get("commit") != P["pin"]:
        out["void"].append("another commit")
    if not carried(log, DRY_TAIL.format(pin=P["pin"])):
        out["void"].append("another command")
    runs = {}
    for job in ("toy", "choice"):
        out["void"] += [f"{job}: {x}" for x in job_problems(d / job, job, 1, "", "", log)]
        runs[job] = read_runs(d / job, job)
        for r in runs[job]:
            fine = ("ok",) if job == "toy" else ("ok", "killed")
            if r["state"] not in fine:
                out["void"].append(f"{job} {r['run']}: {r['state']} {r['why']}")
    out["cpu"] = field(d / "choice" / "machine.txt", "Model name:")
    by_arm = {}
    for r in runs["choice"]:
        by_arm.setdefault(r["arm"], []).append(r)
    out["own_memory_mib"] = {
        a: [x["own_memory"] / MIB if x.get("own_memory") else None for x in rs]
        for a, rs in by_arm.items()
    }
    if out["void"]:
        return out
    stop = P["own_memory_stop_mib"] * MIB
    for a, rs in by_arm.items():
        if any(r["state"] == "killed" for r in rs):
            out["out"][a] = "killed at a limit"
        elif a in P["ours"] and max(r["own_memory"] for r in rs) > stop:
            out["out"][a] = f"own memory over {P['own_memory_stop_mib']} MiB"
    if P["ours"][0] in out["out"]:
        out["stop"].append(f"{P['ours'][0]} is out: {out['out'][P['ours'][0]]}")
    if all(a in out["out"] for a in P["tuned"]):
        out["stop"].append("every RocksDB candidate is out")
    out["mean_rate"] = {
        a: statistics.mean(r["rate"] for r in rs)
        for a, rs in by_arm.items()
        if a not in out["out"]
    }
    if not out["stop"]:
        for side in ("ours", "tuned"):
            left = [a for a in P[side] if a not in out["out"]]
            # max keeps the first of equals, and P lists them in text order.
            out[side] = max(left, key=lambda a: out["mean_rate"][a])
    return out


# -- the scored jobs -----------------------------------------------------


def dispatched():
    f = HERE / "dispatched.txt"
    out = []
    for line in f.read_text().splitlines() if f.exists() else []:
        if line.strip() and not line.startswith("#"):
            job, idx, run = line.split()
            out.append((job, int(idx), run))
    if len({r for _, _, r in out}) != len(out):
        raise ValueError("a run id is listed twice")
    return out


def chosen():
    """choice.json, or None. It must be what the one dry run here gives."""
    c = read_json_whole(HERE / "choice.json")
    if not (c and c.get("ours") and c.get("tuned")):
        return None
    dry = sorted(HERE.glob("dry-run/*"))
    if len(dry) != 1:
        raise SystemExit(f"{len(dry)} dry runs beside choice.json, not 1")
    again = choose(dry[0])
    if again["void"] or [c[k] for k in ("ours", "tuned")] != [again[k] for k in ("ours", "tuned")]:
        raise SystemExit("choice.json is not what the dry run gives")
    return c


def spread(xs):
    return (max(xs) - min(xs)) / statistics.median(xs)


def compare(runs, ours, tuned, key):
    """Each order's ratio and the job's noise floor for one rate."""
    at = {(r["round"], r["arm"]): r[key] for r in runs if r["arm"] in (ours, tuned)}
    rounds = sorted({rd for rd, _ in at})
    first = {rd: next(r["arm"] for r in runs if r["round"] == rd) for rd in rounds}
    ratios = {}
    for label, arm in (("ours_first", ours), ("tuned_first", tuned)):
        mine = [rd for rd in rounds if first[rd] == arm]
        ratios[label] = statistics.mean(at[rd, ours] for rd in mine) / statistics.mean(
            at[rd, tuned] for rd in mine
        )
    floor = max(spread([at[rd, a] for rd in rounds]) for a in (ours, tuned))
    return {
        "ratio": ratios,
        "floor": floor,
        "faster": all(x > 1 + floor for x in ratios.values()),
        "slower": all(x < 1 - floor for x in ratios.values()),
    }


def over_matched(runs, ours):
    """The median of ours' rates over the job's one matched run."""
    m = next(r["rate"] for r in runs if r["arm"] == "m")
    return statistics.median(r["rate"] for r in runs if r["arm"] == ours) / m


def read_job(d, job, idx, c):
    """One scored job: void, or its comparisons and what was killed."""
    ours, tuned = c["ours"], c["tuned"]
    rec = {"job": job, "idx": idx, "run": d.name, "void": [], "killed": [], "cpu": None}
    got = read_log(d)
    if got is None:
        rec["void"] = ["no download"]
        return rec
    meta, log = got
    rec["cpu"] = field(d / "machine.txt", "Model name:")
    if meta.get("commit") != P["pin"]:
        rec["void"].append("another commit")
    tail = JOB_TAIL.format(pin=P["pin"], job=job, idx=idx, ours=ours, tuned=tuned)
    if not carried(log, tail):
        rec["void"].append("another command")
    rec["void"] += job_problems(d, job, idx, ours, tuned, log)
    runs = read_runs(d, job, ours, tuned)
    rec["runs"] = runs
    rec["void"] += [
        f"{r['run']}: {r['state']} {r['why']}"
        for r in runs
        if r["state"] not in ("ok", "killed")
    ]
    if rec["void"]:
        return rec
    mine = [r for r in runs if r["arm"] == ours]
    rec["own_memory_mib"] = max(r["own_memory"] or 0 for r in mine) / MIB
    rec["killed"] = sorted({r["arm"] for r in runs if r["state"] == "killed"})
    if ours not in rec["killed"] and tuned not in rec["killed"]:
        rec["load"] = compare(runs, ours, tuned, "rate")
        rec["settled"] = compare(runs, ours, tuned, "settled")
    m = [r for r in runs if r["arm"] == "m"]
    if m and not {ours, "m"} & set(rec["killed"]):
        rec["over_matched"] = over_matched(runs, ours)
    return rec


def passes(rec, c, ours):
    """True, False, or None when the job gives this claim no figure."""
    if rec["void"]:
        return None
    if ours in rec["killed"]:
        return False
    if c == "M":
        return rec["own_memory_mib"] <= P["own_memory_stop_mib"]
    if c == "S4":
        x = rec.get("over_matched")
        return None if x is None else x >= P["target"]
    if "load" not in rec:
        return None
    if c in ("S1", "S2"):
        return all(x >= P["target"] for x in rec["load"]["ratio"].values())
    return rec["settled" if c == "S3" else "load"]["faster"]


def claims(recs, ours):
    """held, missed, incomplete or not tested, for every claim."""
    f100 = [recs.get(("F100", i)) for j, i in P["order"] if j == "F100"]
    f1000 = [recs.get(("F1000", i)) for j, i in P["order"] if j == "F1000"]
    out = {}
    for c in P["probability"]:
        over = {"S5": f1000, "M": f100 + f1000}.get(c, f100)
        unknown = any(r is None or r["void"] for r in over)
        if c == "S1":
            over = [r for r in over if r and not r["void"] and "EPYC" in (r["cpu"] or "")]
        got = [passes(r, c, ours) if r else None for r in over]
        if False in got:
            out[c] = "missed"
        elif None in got or unknown:
            out[c] = "incomplete"
        else:
            out[c] = "held" if got else "not tested"
    return out


def score():
    c = chosen()
    if c is None:
        raise SystemExit("no choice.json with both candidates")
    recs, void = {}, []
    listed = dispatched()
    jobs = [(j, i) for j, i, _ in listed]
    if len(jobs) - len(set(jobs)) > P["replacements"]:
        raise SystemExit("more jobs were replaced than the rules allow")
    for job, idx, run in listed:
        d = HERE / "runner" / run
        if not d.exists():
            continue
        rec = read_job(d, job, idx, c)
        if rec["void"]:
            void.append(rec)
        # A replacement comes later in the list and takes the void job's place.
        if (job, idx) in recs and not recs[job, idx]["void"]:
            raise SystemExit(f"{job} {idx} was measured and then run again")
        recs[job, idx] = rec
    cpus = [r["cpu"] for (j, _), r in sorted(recs.items()) if j == "F100" and not r["void"]]
    return {
        "ours": c["ours"],
        "tuned": c["tuned"],
        "claims": claims(recs, c["ours"]),
        "coverage": {
            "models": sorted(set(cpus)),
            "under_3_models": len(set(cpus)) < 3,
            "no_xeon": not any("xeon" in x.lower() for x in cpus),
        },
        "jobs": [recs[k] for k in sorted(recs)],
        "void": [{k: r[k] for k in ("job", "idx", "run", "void")} for r in void],
        "runner_minutes": used_minutes(),
    }


def used_minutes():
    """Runner minutes of every collected run, the dry runs included."""
    total = 0.0
    for d in sorted([*HERE.glob("dry-run*/*"), *HERE.glob("runner/*")]):
        m = minutes(d)
        if m is None:
            raise SystemExit(f"{d} has no run time")
        total += m
    return total


def next_job():
    """(job, index, minutes), or a string that says why there is none."""
    c = chosen()
    if c is None:
        return "no candidates are chosen"
    listed = dispatched()
    for _, _, run in listed:
        if minutes(HERE / "runner" / run) is None:
            return f"run {run} is not collected"
    done = [(j, i) for j, i, _ in listed]
    todo = [tuple(x) for x in P["order"] if tuple(x) not in done]
    if not todo and len(done) - len(set(done)) < P["replacements"]:
        todo = [
            (j, i)
            for j, i, run in listed
            if done.count((j, i)) == 1
            and read_job(HERE / "runner" / run, j, i, c)["void"]
        ][:1]
    used = used_minutes()
    for job, idx in todo:
        m = P["jobs"][job]["minutes"]
        if used + m <= P["ceiling_minutes"]:
            return job, idx, m
    return "the ceiling leaves no room" if todo else "every job is done"


def stall_cell(r):
    x = r.get("stalls")
    if x is None:
        return "not recorded"
    return ", ".join([up(x["secs"], 1) + " s", *(f"{k} {n}" for k, n in x["counts"].items())])


def table(s):
    out = [
        f"Ours is `{s['ours']}`, tuned RocksDB is `{s['tuned']}`. Ratios are ours over "
        "RocksDB's, rounded down; floors are rounded up.",
        "",
        "| job | CPU | load, ours first / tuned first | floor | settled | floor | over matched | own memory |",
        "|---|---|---|---|---|---|---|---|",
    ]
    for r in s["jobs"]:
        cells = ["void" if r["void"] else "no ratio", "", "", "", "", ""]
        if "load" in r:
            a, b = r["load"], r["settled"]
            pair = lambda x: " / ".join(down(v) + "x" for v in x["ratio"].values())
            m = r.get("over_matched")
            cells = [
                pair(a),
                up(100 * a["floor"], 1) + "%",
                pair(b),
                up(100 * b["floor"], 1) + "%",
                down(m) + "x" if m else "",
                up(r["own_memory_mib"], 0) + " MiB",
            ]
        out.append(f"| {r['job']} {r['idx']} | {r['cpu']} | " + " | ".join(cells) + " |")
    out += ["", "| claim | probability | result |", "|---|---|---|"]
    out += [f"| {c} | {P['probability'][c]}% | {v} |" for c, v in s["claims"].items()]
    cov = s["coverage"]
    out += ["", f"F100 CPU models: {', '.join(cov['models']) or 'none'}."]
    if cov["under_3_models"]:
        out.append("**The F100 jobs drew fewer than 3 CPU models.**")
    if cov["no_xeon"]:
        out.append("**No F100 job ran on a Xeon.**")
    out += [
        "S4 compares with one matched run a job, which has no noise floor.",
        "",
        "Time writers were held up, by each engine's own counters over the whole run. "
        "This engine counts full stops only, not its 1 ms slowdowns.",
        "",
        "| job | run | held up |",
        "|---|---|---|",
    ]
    for r in s["jobs"]:
        for x in r.get("runs", []):
            if x["state"] == "ok":
                out.append(f"| {r['job']} {r['idx']} | {x['run']} | {stall_cell(x)} |")
    return "\n".join(out) + "\n"


def main(argv):
    if argv[:1] == ["--choose"]:
        c = choose(HERE / argv[1])
        for k in ("void", "stop"):
            for x in c[k]:
                print(f"{k.upper()} {x}")
        print(json.dumps({k: c[k] for k in ("ours", "tuned", "out", "own_memory_mib")}))
        if c["void"]:
            return 1
        (HERE / "choice.json").write_text(json.dumps(c, indent=1) + "\n")
        return 4 if c["stop"] else 0
    if argv[:1] == ["--next"]:
        n = next_job()
        print(n if isinstance(n, str) else " ".join(map(str, n)))
        return 3 if isinstance(n, str) else 0
    s = score()
    (HERE / "scored.json").write_text(json.dumps(s, indent=1) + "\n")
    (HERE / "scored.md").write_text(table(s))
    print(table(s))
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
