"""Score the larger-than-memory, fsync-on head-to-head against RocksDB
(prediction.md in this directory) and write scored.json and scored.md next
to this file.

It reads only files of this directory: protocol.json (the frozen constants,
each pinned to prediction.md or to its committed source by
scripts/test_ltm_fsync_h2h_1536m_scorer.py), prediction.md and job.sh (for the
frozen digest and the carried command), dispatched.txt
("<job type> <index> <offload run id>") and runner/<run id>/, each offload
download copied whole.

A run that was not measured under the stated conditions is void, listed with
its reasons and gives no figure. A run killed at the memory limit is not
void: it is a failed cell of the engine that was killed. A prediction over a
run with a job or a cell missing is never "held".

The fill rows' `settings.wal` text is never read: it says "fsynced" for both
engines, and RocksDB's sync call may be fdatasync. `engine` and `sync` are
read.

A run that ended with no artifact is a note (no-artifact.json, written by
dispatch.sh collect) and its job is void; one cancelled before the stop bound
is void and not replaced.

usage: python3 -I -B results/2027-01-01-ltm-fsync-h2h-1536m/score.py
       python3 -I -B results/2027-01-01-ltm-fsync-h2h-1536m/score.py --dry dry-run/<run id>
       python3 -I -B results/2027-01-01-ltm-fsync-h2h-1536m/score.py --replace <type> <index> [<run dir> [<dispatched.txt>]]
"""

import base64
import datetime
import gzip
import hashlib
import json
import re
import statistics
import sys
from decimal import ROUND_CEILING, ROUND_FLOOR, Decimal
from pathlib import Path

FROZEN = Path(__file__).resolve().parent
HERE = FROZEN  # runner/ and dispatched.txt; the tests point it elsewhere
LIST = None  # dispatched.txt, if it is not HERE's (--replace's last argument)

P = json.loads((FROZEN / "protocol.json").read_text())
NAME = P["name"]
PIN = P["pin"]
LIMIT = P["limit_bytes"]
CELLS = P["cells"]
JOB_TYPES = P["job_types"]
JOBS = list(JOB_TYPES)
PER_TYPE = P["jobs_per_type"]
REPLACEMENTS = P["replacements"]
BANDS = P["bands"]
P99 = P["p99"]
H2_MIN = P["h2_min"]
H3_MIN = P["h3_min"]
MIN_DATA_OVER_LIMIT = P["void"]["min_data_over_limit"]
MIN_PEAK_FRACTION = P["void"]["min_peak_fraction"]
READ_FLOOR_BYTES = P["void"]["read_floor_bytes"]
READ_FLOOR_FRACTION = P["void"]["read_floor_fraction"]
W_SHORT_SECS = P["void"]["w_short_secs"]
STOP_BOUND = P["stop_bound_min"]["job"]
NOTE = "no-artifact.json"  # written by dispatch.sh collect
ENGINES = {"o": "rocksdb", "l": "lsm"}
ORDERS = ("o_first", "l_first")
FASTER = "this engine faster"
SLOWER = "RocksDB faster"
SAME = "no difference beyond the noise"
H6_KEYS = (
    "commit",
    "command",
    "build",
    "rustc",
    "gcc",
    "crc32c",
    "log_options",
    "options_file",
)
B64 = r"([A-Za-z0-9+/=]+)"
COMMAND = re.compile(
    rf"^cmd: echo {B64} \| base64 -d \| gunzip > /tmp/ltm-job\.sh"
    r" && PIN=([0-9a-f]{40}) JOB=([A-Z0-9]+) IDX=([0-9]+) bash /tmp/ltm-job\.sh$",
    re.MULTILINE,
)
DRY_COMMAND = re.compile(
    rf"^cmd: echo {B64} \| base64 -d \| gunzip > /tmp/ltm-job\.sh"
    rf" && echo {B64} \| base64 -d \| gunzip > /tmp/ltm-dry\.sh"
    r" && PIN=([0-9a-f]{40}) JOBSH=/tmp/ltm-job\.sh bash /tmp/ltm-dry\.sh$",
    re.MULTILINE,
)


def _directed(x, places, mode):
    return format(Decimal(repr(x)).quantize(Decimal(1).scaleb(-places), mode), "f")


def down(x, places=2):
    """x to `places` decimals, rounded toward minus infinity: for a figure
    where larger favours this engine (its rate over RocksDB's)."""
    return _directed(x, places, ROUND_FLOOR)


def up(x, places=2):
    """x to `places` decimals, rounded toward plus infinity: for a figure
    where larger is worse for this engine (latency, amplification and
    memory ratios) and for a noise floor."""
    return _directed(x, places, ROUND_CEILING)


def digest():
    """sha256 of prediction.md above its "## Outcome" line: the frozen text."""
    text = (FROZEN / "prediction.md").read_text()
    head, sep, _ = text.partition("\n## Outcome\n")
    if not sep:
        raise ValueError("prediction.md has no '## Outcome' line")
    return hashlib.sha256(head.encode()).hexdigest()


def kind(job):
    """W (synced fills), L (fills at 5x memory) or Y (YCSB on a loaded
    database)."""
    return "W" if job == "W" else job[0]


def first_of(job, idx, rd):
    """The engine that runs first in a round. W and Y: RocksDB in odd
    rounds. L has one round per order: job 1 of the pair starts with
    RocksDB, job 2 with this engine."""
    if kind(job) == "L":
        return "o" if (rd + idx) % 2 == 0 else "l"
    return "o" if rd % 2 else "l"


def cell_order(cells, rd):
    """The cells of a round in run order: reversed in rounds 3 and 4."""
    return list(reversed(cells)) if rd in (3, 4) else list(cells)


def expected_runs(job, idx, cells=None, rounds=None):
    """Every run of a job in run order."""
    cells = JOB_TYPES[job]["cells"] if cells is None else cells
    rounds = JOB_TYPES[job]["rounds"] if rounds is None else rounds
    out = []
    for rd in range(1, rounds + 1):
        first = first_of(job, idx, rd)
        for c in cell_order(cells, rd):
            for e in (first, "l" if first == "o" else "o"):
                out.append(
                    {
                        "name": f"r{rd}-{first}-{e}-{c}",
                        "round": rd,
                        "first": first,
                        "engine": e,
                        "cell": c,
                    }
                )
    return out


def load_order(idx):
    """Y jobs load both databases once: job 1 RocksDB first, job 2 this
    engine first."""
    return ["o", "l"] if idx == 1 else ["l", "o"]


def profile(limit=LIMIT, memtable=None, cache=None, run_secs=None, warmup=None):
    return {
        "limit": limit,
        "memtable_mib": P["memtable_mib"] if memtable is None else memtable,
        "cache_mib": P["cache_mib"] if cache is None else cache,
        "run_secs": P["run_secs"] if run_secs is None else run_secs,
        "warmup_secs": P["warmup_secs"] if warmup is None else warmup,
        "seed": P["seed"],
    }


SCORED = profile()


def machine(d, key):
    """A machine.txt field, or None for a job that failed before it was written."""
    if not (d / "machine.txt").exists():
        return None
    for line in (d / "machine.txt").read_text().splitlines():
        if line.startswith(key):
            return " ".join(line.split(":", 1)[1].split())
    return None


def stamp(text):
    return datetime.datetime.strptime(text, "%Y-%m-%dT%H:%M:%SZ")


def no_artifact(d):
    """The note of a run that ended and left no download, or None if there is
    no note that says how this run ended. `minutes` is whole minutes from the
    run's creation to its end."""
    try:
        n = json.loads((d / NOTE).read_text())
        minutes = int(
            (stamp(n["ended_at"]) - stamp(n["created_at"])).total_seconds() // 60
        )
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
        "minutes": minutes,
        "cancelled_before_stop_bound": n["conclusion"] == "cancelled"
        and minutes < STOP_BOUND,
    }


def storage(d):
    """The mount line and the one-thread fsync probe of storage.txt."""
    out = {"mount": None, "fsync_p50_ms": None}
    f = d / "storage.txt"
    if not f.exists():
        return out
    lines = f.read_text().splitlines()
    for i, line in enumerate(lines):
        if line.startswith("TARGET") and i + 1 < len(lines) and out["mount"] is None:
            out["mount"] = " ".join(lines[i + 1].split())
        m = re.match(r"fsync threads 1: fsyncs/s \d+ p50 ([0-9.]+) ms", line)
        if m and out["fsync_p50_ms"] is None:
            out["fsync_p50_ms"] = float(m.group(1))
    return out


def log_options(d):
    """RocksDB's LOG option lines without timestamps, thread ids, addresses
    or the CRC32C line, sorted (as the Dec 30 scorers read them)."""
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


def _decoded(b64):
    try:
        return gzip.decompress(base64.b64decode(b64, validate=True))
    except (ValueError, OSError, EOFError):
        return None


def carried(log, job, idx):
    """True if the offload command carried this directory's job.sh byte for
    byte (gzip + base64) and ran it at the pin for this job type and index
    with nothing else."""
    m = COMMAND.search(log)
    if not m or (m.group(2), m.group(3), m.group(4)) != (PIN, job, str(idx)):
        return False
    return _decoded(m.group(1)) == (FROZEN / "job.sh").read_bytes()


def carried_dry(log):
    """The dry run's command: job.sh and dry.sh, both whole, at the pin."""
    m = DRY_COMMAND.search(log)
    if not m or m.group(3) != PIN:
        return False
    return (
        _decoded(m.group(1)) == (FROZEN / "job.sh").read_bytes()
        and _decoded(m.group(2)) == (FROZEN / "dry.sh").read_bytes()
    )


def header(job, idx, dry=""):
    """The first line job.sh prints: the pin and the frozen text it ran under."""
    tail = f" DRY={dry}" if dry else ""
    return f"{NAME} pin {PIN} prediction {digest()} JOB={job} IDX={idx}{tail}\n"


def read_json(path):
    """The first JSON line of a file (a row file holds one), or None."""
    try:
        lines = path.read_text().splitlines()
        return json.loads(lines[0]) if lines else None
    except (OSError, ValueError):
        return None


def read_tsv(path):
    """runs.tsv or loads.tsv as dicts by run name; {} if it is not there."""
    if not path.exists():
        return {}
    lines = path.read_text().splitlines()
    if not lines:
        return {}
    head = lines[0].split("\t")
    return {x.split("\t")[0]: dict(zip(head, x.split("\t"))) for x in lines[1:] if x}


def job_checks(d, job, idx, meta, log):
    """Every job-level check; each must be True or the job is void."""
    comp = compilers(d)
    j = read_json(d / "job.json") or {}
    return {
        "commit": meta.get("commit") == PIN,
        "command": carried(log, job, idx),
        "prediction": header(job, idx) in log,
        "job_json": (j.get("job"), j.get("idx"), j.get("pin"), j.get("dry"))
        == (job, idx, PIN, "")
        and j.get("prediction") == digest()
        and j.get("limit_bytes") == LIMIT,
        "real_paths": {k: j.get(k) for k in P["paths"]} == P["paths"],
        "limit_proof": j.get("mechanism") in ("systemd-run", "manual"),
        "build": (d / "build.txt").read_text().strip() == P["build"],
        "rustc": comp["rustc"].startswith(P["rustc"]),
        "gcc": comp["c++"].endswith(P["gcc"]),
        "crc32c": crc_line(d) == "Supported on x86",
        "log_options": log_options(d) == P["reference"]["log_options"],
        "options_file": options_file(d) == P["reference"]["options_file"],
        "vcpus": machine(d, "CPU(s):") == P["vcpus"],
    }


def row_problems(row, c, e, prof, records=None):
    """Why a row is not the run its cell names (empty: it is). The fill
    rows' `settings.wal` text is not read."""
    bad = []

    def need(label, got, want):
        if got != want:
            bad.append(f"row {label} is {got!r}, not {want!r}")

    need("engine", row.get("engine"), ENGINES[e])
    need("workload", row.get("workload"), c["workload"])
    need("records", row.get("records"), c["records"] if records is None else records)
    need("value_size", row.get("value_size"), c["value_size"])
    need("threads", row.get("threads"), c["threads"])
    need("sync", row.get("sync"), c["sync"])
    need("seed", row.get("seed"), prof["seed"])
    need("commit", row.get("commit"), PIN)
    if row.get("rocksdb_stats") != ("off" if e == "o" else None):
        bad.append(
            f"RocksDB's statistics are {row.get('rocksdb_stats')!r}, not off"
            if e == "o"
            else f"row rocksdb_stats is {row.get('rocksdb_stats')!r} for this engine"
        )
    if c["kind"] == "fill":
        s = row.get("settings") or {}
        need("memtable_mib", s.get("memtable_mib"), prof["memtable_mib"])
        need("cache_mib", s.get("cache_mib"), prof["cache_mib"])
        need(
            "verified rows", (row.get("verified") or {}).get("rows"), row.get("records")
        )
    else:
        need("memtable_mib", row.get("memtable_mib"), prof["memtable_mib"])
        need("cache_mib", row.get("cache_mib"), prof["cache_mib"])
        need("existing", row.get("existing"), True)
        need("run_secs", row.get("run_secs"), prof["run_secs"])
        need(
            "warmup_secs",
            (row.get("run") or {}).get("warmup_secs"),
            prof["warmup_secs"],
        )
    return bad


def load_problems(d, job, e, prof, records):
    """Why an engine's load of a Y job is not the stated one (empty: it
    is). The load is not scored; a wrong load voids every run on it."""
    row = read_json(d / "rows" / f"load-{e}.json")
    line = read_tsv(d / "loads.tsv").get(f"load-{e}")
    if row is None or line is None:
        return ["no load row"]
    bad = []
    if line.get("rc") != "0":
        bad.append(f"the load exited {line.get('rc')}")
    v = CELLS[JOB_TYPES[job]["cells"][0]] if job in JOB_TYPES else None
    want = {
        "engine": ENGINES[e],
        "workload": "load",
        "records": records,
        "value_size": v["value_size"] if v else row.get("value_size"),
        "threads": P["load_threads"],
        "sync": False,
        "seed": prof["seed"],
        "commit": PIN,
        "memtable_mib": prof["memtable_mib"],
        "cache_mib": prof["cache_mib"],
        "settle_l0_empty": True,
        "rocksdb_stats": "off" if e == "o" else None,
    }
    for k, w in want.items():
        if row.get(k) != w:
            bad.append(f"load {k} is {row.get(k)!r}, not {w!r}")
    if (row.get("load") or {}).get("order") != "sorted":
        bad.append("the load was not key-ordered")
    return bad


def run_problems(d, run, c, prof, boot, records=None):
    """Why one run is void (empty: it is not), its cgroup record and its
    row. The conditions are prediction.md's "Void runs"."""
    name, e = run["name"], run["engine"]
    limit = prof["limit"]
    cg = read_json(d / "cg" / f"{name}.json")
    row = read_json(d / "rows" / f"{name}.json")
    bad = []
    if cg is None:
        return ["no cgroup record"], None, None
    if cg.get("memory_max") != limit:
        bad.append(f"memory.max is {cg.get('memory_max')!r}, not {limit}")
    if cg.get("memory_swap_max") != P["swap_max"]:
        bad.append(f"swap is not capped at 0 ({cg.get('memory_swap_max')!r})")
    if cg.get("cgroup_path") in (None, "", "/"):
        bad.append("the process ran in the root cgroup")
    if cg.get("drop_caches_rc") != 0:
        bad.append(f"the cache drop failed ({cg.get('drop_caches_rc')!r})")
    if cg.get("swap_peak") not in (None, 0):
        bad.append(f"swap was used ({cg.get('swap_peak')} bytes)")
    if boot is None or cg.get("boot_id") != boot:
        bad.append("not on the job's runner")
    peak = cg.get("memory_peak")
    if c["binds"] and (not isinstance(peak, int) or peak < MIN_PEAK_FRACTION * limit):
        bad.append(f"memory.peak {peak!r} is under 95% of the limit")
    # A killed fill has no row and no final size: it counts as it is. A Y
    # run's database was there before the run, killed or not.
    if c["binds"] and (c["kind"] == "ycsb" or row is not None):
        data = cg.get("db_bytes") if c["kind"] == "ycsb" else row.get("disk_bytes")
        if not isinstance(data, int) or data < MIN_DATA_OVER_LIMIT * limit:
            over = "unknown" if not isinstance(data, int) else down(data / limit)
            bad.append(
                f"the data set is {over}x the limit, under {MIN_DATA_OVER_LIMIT}x"
            )
    if row is None:
        return bad, cg, None
    bad += row_problems(row, c, e, prof, records)
    if (row.get("machine") or {}).get("cpu") != machine(d, "Model name:"):
        bad.append("the row's CPU is not the job's")
    rc = ((row.get("os") or {}).get("cgroup")) or {}
    if rc.get("memory_max") != limit:
        bad.append(f"the row's memory_max is {rc.get('memory_max')!r}, not {limit}")
    if rc.get("memory_swap_max") != P["swap_max"]:
        bad.append(f"the row's swap limit is {rc.get('memory_swap_max')!r}, not 0")
    if rc.get("path") != cg.get("cgroup_path"):
        bad.append("the row's cgroup is not the run's")
    if c["kind"] == "ycsb":
        window = (row.get("os") or {}).get("window") or {}
        reads = (((row.get("run") or {}).get("per_op") or {}).get("read") or {}).get(
            "count"
        )
        got = window.get("read_bytes")
        if (
            window.get("phase") != "run"
            or not isinstance(reads, int)
            or not isinstance(got, int)
            or got < READ_FLOOR_BYTES * READ_FLOOR_FRACTION * reads
        ):
            bad.append(f"storage reads {got!r} are under the floor for {reads!r} reads")
    return bad, cg, row


def figures(row, c):
    """The figures a row gives its cell."""
    os_ = row.get("os") or {}
    if c["kind"] == "fill":
        load = row["load"]
        return {
            "rate": load["writes_per_sec"],
            "secs": load["secs"],
            "p50": load["latency"]["p50_us"],
            "p99": load["latency"]["p99_us"],
            "write_amp": row.get("process_write_amplification"),
            "space_amp": row.get("space_amplification"),
            "maxrss": os_.get("ru_maxrss_kib"),
            "majflt": os_.get("ru_majflt"),
        }
    run = row["run"]
    per = run.get("per_op") or {}
    settled = run.get("after_settle") or {}
    window = os_.get("window") or {}
    return {
        "rate": run["ops_per_sec"],
        "secs": run["secs"],
        "p50": run["latency"]["p50_us"],
        "p99": run["latency"]["p99_us"],
        "read_p99": (per.get("read") or {}).get("p99_us"),
        "update_p99": (per.get("update") or {}).get("p99_us"),
        "write_amp": settled.get("process_write_amplification"),
        "space_amp": settled.get("space_amplification", run.get("space_amplification")),
        "maxrss": os_.get("ru_maxrss_kib"),
        "majflt": window.get("ru_majflt"),
        "read_bytes": window.get("read_bytes"),
    }


def spread(xs):
    """(max - min) / median: the noise floor's unit."""
    return (max(xs) - min(xs)) / statistics.median(xs)


def verdict(by_order, floor):
    """Faster or slower only if every order's ratio lies beyond 1 +/- the
    floor."""
    v = list(by_order.values())
    if all(x > 1 + floor for x in v):
        return FASTER
    if all(x < 1 - floor for x in v):
        return SLOWER
    return SAME


def summarise_cell(job, idx, cell, runs, rounds):
    """One cell of one job from its runs' results."""
    c = CELLS[cell]
    mine = [r for r in runs if r["cell"] == cell]
    by_round = {}
    for r in mine:
        by_round.setdefault(r["round"], {})[r["engine"]] = r
    rec = {"cell": cell, "status": "measured", "why": [], "killed": []}
    killed = set()
    for rd in range(1, rounds + 1):
        pair = by_round.get(rd, {})
        if set(pair) != {"o", "l"}:
            rec["why"].append(f"round {rd} is missing a run")
            continue
        dead = [e for e in "ol" if pair[e]["state"] == "killed"]
        if len(dead) == 2:
            rec["status"] = "not measured"
            rec["why"] = [f"both engines were killed at the limit in round {rd}"]
            return rec
        killed |= set(dead)
        for e in "ol":
            if pair[e]["state"] not in ("ok", "killed"):
                rec["why"].append(
                    f"round {rd} {ENGINES[e]}: " + "; ".join(pair[e]["why"])
                )
        first = pair["o"]["first"]
        second = "l" if first == "o" else "o"
        if not pair[first]["start"] < pair[second]["start"]:
            rec["why"].append(f"round {rd} did not run {ENGINES[first]} first")
    if rec["why"]:
        rec["status"] = "not measured"
        return rec
    if killed:
        rec["status"] = "failed"
        rec["killed"] = sorted(ENGINES[e] for e in killed)
        return rec

    figs = sorted({k for r in mine for k in r["figures"]} - {"secs"})
    order_rounds = {o: [] for o in ORDERS}
    for rd in range(1, rounds + 1):
        order_rounds[f"{by_round[rd]['o']['first']}_first"].append(rd)

    def value(rd, e, k):
        return by_round[rd][e]["figures"].get(k)

    def ratio(rd, k):
        lv, ov = value(rd, "l", k), value(rd, "o", k)
        return lv / ov if lv is not None and ov else None

    ratios, floors = {}, {}
    for k in figs:
        per = {o: [ratio(rd, k) for rd in rds] for o, rds in order_rounds.items()}
        if any(x is None for xs in per.values() for x in xs) or not all(per.values()):
            continue
        ratios[k] = {o: statistics.median(xs) for o, xs in per.items()}
        if kind(job) == "L":
            # One run per order: the wider of the two engines' two-run spreads.
            groups = [[value(rd, e, k) for rd in by_round] for e in "ol"]
        else:
            groups = [
                [value(rd, e, k) for rd in rds]
                for rds in order_rounds.values()
                for e in "ol"
            ]
        floors[k] = (
            max(spread(g) for g in groups) if all(all(g) for g in groups) else None
        )
    secs = [r["figures"]["secs"] for r in mine]
    rec.update(
        {
            "ratios": ratios,
            "floors": floors,
            "verdict": verdict(ratios["rate"], floors["rate"]),
            "rates": {
                ENGINES[e]: {
                    o: statistics.median(value(rd, e, "rate") for rd in rds)
                    for o, rds in order_rounds.items()
                }
                for e in "ol"
            },
            "secs": {"min": min(secs), "max": max(secs)},
            "weak_floor": kind(job) == "L",
        }
    )
    if c["kind"] == "fill" and not c["binds"] and min(secs) < W_SHORT_SECS:
        rec["status"] = "unscored"
        rec["why"] = [f"a run of {down(min(secs))} s is under {W_SHORT_SECS} s"]
    return rec


def read_runs(d, job, idx, prof, expected, records_of):
    """Every expected run's result: state ok, killed, failed, void or
    missing, with the reasons and, for ok, the figures."""
    tsv = read_tsv(d / "runs.tsv")
    j = read_json(d / "job.json") or {}
    loads = {}
    out = []
    for run in expected:
        name, e, c = run["name"], run["engine"], CELLS[run["cell"]]
        line = tsv.get(name)
        res = {
            **run,
            "state": "missing",
            "why": ["the run is not in runs.tsv"],
            "start": (0.0, 0),
        }
        out.append(res)
        if line is None:
            continue
        res["rc"] = line.get("rc")
        # Whole seconds, so the run's sequence number breaks a tie.
        res["start"] = (float(line.get("start") or 0), int(line.get("n") or 0))
        records = records_of(run["cell"])
        why, cg, row = run_problems(d, run, c, prof, j.get("boot_id"), records)
        if line.get("first") != run["first"] or line.get("engine") != e:
            why.append("runs.tsv names another order or engine")
        if c["kind"] == "ycsb":
            if e not in loads:
                loads[e] = load_problems(d, job, e, prof, records)
            why += [f"load: {x}" for x in loads[e]]
        oom = bool(cg) and ((cg.get("events") or {}).get("oom_kill") or 0) > 0
        if res["rc"] != "0":
            if oom and not why:
                res.update(state="killed", why=["killed at the memory limit"])
            elif oom:
                res.update(state="void", why=why)
            else:
                res.update(state="failed", why=[f"exit code {res['rc']}", *why])
            continue
        if row is None:
            why.append("no row")
        if why:
            res.update(state="void", why=why)
            continue
        try:
            res.update(state="ok", why=[], figures=figures(row, c))
        except (KeyError, TypeError) as err:
            res.update(
                state="void", why=[f"unreadable row: {type(err).__name__}: {err}"]
            )
    return out


def read_job(d, job, idx):
    """One job's record. `void` lists why the whole job gives no figure
    (empty: its cells are read one by one)."""
    try:
        meta = json.loads((d / "offload.json").read_text())
        log = (d / "offload.log").read_text()
    except (OSError, ValueError) as e:
        note = no_artifact(d)
        why = (
            f"no offload record: {e}"
            if note is None
            else f"no artifact: the run ended {note['conclusion']} "
            f"{note['minutes']} minutes after it was created"
        )
        return {
            "cpu": None,
            "job_rc": None,
            "no_artifact": note,
            "void": [why],
            "cells": {},
        }
    rec = {
        "cpu": machine(d, "Model name:"),
        "job_rc": meta.get("rc"),
        "commit": meta.get("commit"),
        "seconds": meta.get("seconds"),
        "mechanism": (read_json(d / "job.json") or {}).get("mechanism"),
        "void_marker": (d / "void").read_text().strip()
        if (d / "void").exists()
        else None,
        **storage(d),
    }
    void = []
    try:
        rec["checks"] = job_checks(d, job, idx, meta, log)
        void += [k for k, ok in rec["checks"].items() if not ok]
    except (OSError, ValueError, AttributeError, KeyError) as e:
        void.append(f"unreadable: {type(e).__name__}: {e}")
    rec["void"] = void
    rounds = JOB_TYPES[job]["rounds"]
    runs = read_runs(
        d, job, idx, SCORED, expected_runs(job, idx), lambda c: CELLS[c]["records"]
    )
    rec["runs"] = {
        r["name"]: {k: r[k] for k in ("state", "why") if r[k] or k == "state"}
        for r in runs
    }
    rec["void_runs"] = sorted(r["name"] for r in runs if r["state"] == "void")
    rec["cells"] = (
        {}
        if void
        else {
            c: summarise_cell(job, idx, c, runs, rounds)
            for c in JOB_TYPES[job]["cells"]
        }
    )
    return rec


def failed(rec):
    """A failed job is replaced once: it is void, or no cell of it has a
    result (a result is a measured cell, a short W cell, or a cell where an
    engine was killed at the limit)."""
    return bool(rec["void"]) or not any(
        c["status"] in ("measured", "unscored", "failed") for c in rec["cells"].values()
    )


def dispatched():
    """[(job type, index, run id)] in dispatch order; a run id listed twice
    is refused."""
    out = []
    for line in (LIST or HERE / "dispatched.txt").read_text().splitlines():
        if line.strip() and not line.startswith("#"):
            job, idx, j = line.split()
            if job not in JOB_TYPES or idx not in ("1", "2"):
                raise ValueError(f"dispatched.txt names no job of this run: {line!r}")
            out.append((job, int(idx), j))
    ids = [j for _, _, j in out]
    twice = sorted({j for j in ids if ids.count(j) > 1})
    if twice:
        raise ValueError(f"jobs listed twice in dispatched.txt: {twice}")
    return out


FIRST = [(job, idx) for idx in range(1, PER_TYPE + 1) for job in JOBS]


def early(rec):
    """Cancelled before the stop bound: void, and not replaced."""
    return bool((rec.get("no_artifact") or {}).get("cancelled_before_stop_bound"))


def calls_for(first, bad, never):
    """The (type, index) places the replacements go to: the first failed
    first jobs in dispatch order, those in `never` left out."""
    places = [(job, idx) for job, idx, j in first if j in bad and j not in never]
    return places[:REPLACEMENTS]


def check_stopping(order, bad, never=frozenset()):
    """prediction.md, "Jobs, replacements and the stop rule": the first 14
    jobs are job 1 of each type and then job 2 of each; every later job is
    the one replacement of a failed first job, with its type and index; the 4
    replacements go to the first failed jobs in dispatch order; no job is
    added for any other reason."""
    problems = []
    first, later = order[: len(FIRST)], order[len(FIRST) :]
    if [(job, idx) for job, idx, _ in first] != FIRST:
        problems.append(
            f"the first {len(FIRST)} jobs are not job 1 and then job 2 of each of {', '.join(JOBS)}"
        )
        return problems
    expected = calls_for(first, bad, never)
    got = [(job, idx) for job, idx, _ in later]
    if sorted(got) != sorted(expected):
        problems.append(
            f"replacements for {got}; the failed first jobs call for {expected}"
        )
    return problems


def replacement(job, idx):
    """Why `dispatch.sh job <type> <index> --replace` must be refused now, or
    "" if the stop rule calls for it."""
    place = (job, int(idx) if idx in ("1", "2") else idx)
    if place not in FIRST:
        return "no such job"
    order = dispatched()
    first, later = order[: len(FIRST)], order[len(FIRST) :]
    if [(x, i) for x, i, _ in first] != FIRST:
        return "the first jobs in dispatched.txt are not all there in order"
    recs = {}
    for x, i, j in first:
        if not (HERE / "runner" / j).is_dir():
            return f"job {j} ({x} {i}) is not collected"
        recs[j] = read_job(HERE / "runner" / j, x, i)
    bad = {j for j, r in recs.items() if failed(r)}
    never = {j for j in bad if early(recs[j])}
    if place in [(x, i) for x, i, _ in later]:
        return f"{job} {idx} is replaced already"
    if place not in calls_for(first, bad, never):
        return (
            f"the replacements go to {calls_for(first, bad, never)}; "
            f"cancelled before the stop bound and not replaced: {sorted(never)}"
        )
    return ""


def inside(x, band):
    return band[0] <= x <= band[1]


def score():
    order = dispatched()
    ids = [j for _, _, j in order]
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
    for job, idx, j in order:
        jobs[j] = {"job": job, "idx": idx, **read_job(runner / j, job, idx)}
    bad = {j for j, v in jobs.items() if failed(v)}
    stopping = check_stopping(order, bad, {j for j in bad if early(jobs[j])})

    # The job that speaks for each (type, index): the first one, or its
    # replacement when the first one failed. A failed replacement leaves
    # the place empty.
    slot = {}
    for job, idx, j in order:
        if (job, idx) not in slot or slot[(job, idx)] in bad:
            slot[(job, idx)] = j
    slot = {k: j for k, j in slot.items() if j not in bad}

    def cell_of(job, idx, cell):
        j = slot.get((job, idx))
        return (j, jobs[j]["cells"][cell]) if j else (None, None)

    home = {c: job for job, t in JOB_TYPES.items() for c in t["cells"]}
    cells = {}
    for cell, job in home.items():
        per = []
        for idx in range(1, PER_TYPE + 1):
            j, c = cell_of(job, idx, cell)
            per.append(
                {
                    "idx": idx,
                    "job": j,
                    "cpu": jobs[j]["cpu"] if j else None,
                    "fsync_p50_ms": jobs[j]["fsync_p50_ms"] if j else None,
                    "mount": jobs[j]["mount"] if j else None,
                    **(
                        c
                        or {
                            "status": "not measured",
                            "why": ["no job of this place gave a result"],
                            "killed": [],
                        }
                    ),
                }
            )
        scored = [x for x in per if x["status"] == "measured"]
        verdicts = [x["verdict"] for x in scored]
        cells[cell] = {
            "job_type": job,
            "jobs": per,
            "complete": len(scored) == PER_TYPE,
            # A cell's claim needs the same verdict in both jobs.
            "claim": verdicts[0]
            if len(scored) == PER_TYPE and len(set(verdicts)) == 1
            else None,
        }
    complete = not stopping and all(c["complete"] for c in cells.values())

    def held(ok, measured, whole):
        """A prediction's result. It is held only when every figure it is
        about was measured: with one missing, a prediction that is not
        missed is "incomplete". With none, it is void."""
        if not ok:
            return {"held": False, "status": "missed"}
        if not measured:
            return {"held": None, "status": "void"}
        if not whole or stopping:
            return {"held": None, "status": "incomplete"}
        return {"held": True, "status": "held"}

    def rate_figures(names):
        """(ratio, cell, job, order) of every scored figure of the cells; a
        cell where this engine was killed counts as a ratio of 0, one where
        only RocksDB was killed as no figure."""
        out = []
        for c in names:
            for x in cells[c]["jobs"]:
                if x["status"] == "measured":
                    out += [(x["ratios"]["rate"][o], c, x["job"], o) for o in ORDERS]
                elif x["status"] == "failed" and "lsm" in x["killed"]:
                    out.append((0.0, c, x["job"], "killed"))
        return out

    def whole(names):
        return all(cells[c]["complete"] for c in names)

    predictions = {}
    for b, spec in BANDS.items():
        figs = rate_figures(spec["cells"])
        dead = [
            (c, x["job"], x["killed"])
            for c in spec["cells"]
            for x in cells[c]["jobs"]
            if x["status"] == "failed"
        ]
        out = [f for f in figs if not inside(f[0], spec["band"])]
        predictions[b] = {
            "cells": spec["cells"],
            "band": spec["band"],
            "figures": figs,
            "outside": out,
            "killed": dead,
            **held(not out and not dead, bool(figs), whole(spec["cells"])),
        }

    p99 = []
    for c, ops in P99["cells"].items():
        for x in cells[c]["jobs"]:
            if x["status"] != "measured":
                continue
            for op in ops:
                r = x["ratios"].get(f"{op}_p99")
                if r is not None:
                    p99 += [(r[o], c, op, x["job"], o) for o in ORDERS]
    p99_out = [f for f in p99 if not inside(f[0], P99["band"])]
    predictions[P99["id"]] = {
        "band": P99["band"],
        "figures": p99,
        "outside": p99_out,
        **held(not p99_out, bool(p99), whole(P99["cells"])),
    }

    h1 = {
        c: [x.get("verdict") for x in cells[c]["jobs"] if x["status"] == "measured"]
        for c in P["h1_cells"]
    }
    h1_faster = sorted(
        c for c, v in h1.items() if len(v) == PER_TYPE and all(x == FASTER for x in v)
    )
    predictions["H1"] = {
        "verdicts": h1,
        "faster_in_both_jobs": h1_faster,
        **held(not h1_faster, any(h1.values()), whole(P["h1_cells"])),
    }

    h2 = rate_figures(P["h2_cells"])
    low = min(h2) if h2 else None
    predictions["H2"] = {
        "min": H2_MIN,
        "under": [f for f in h2 if f[0] < H2_MIN],
        **held(all(f[0] >= H2_MIN for f in h2), bool(h2), whole(P["h2_cells"])),
    }
    predictions["H3"] = {
        "min": H3_MIN,
        "lowest": low
        and {
            "ratio": low[0],
            "cell": low[1],
            "job": low[2],
            "order": low[3],
            "cpu": jobs[low[2]]["cpu"],
        },
        **held(low is None or low[0] >= H3_MIN, bool(h2), whole(P["h2_cells"])),
    }

    h4 = []
    for x in cells[P["h4_cell"]]["jobs"]:
        if x["status"] == "measured":
            h4.append((x["job"], x["verdict"]))
        elif x["status"] == "failed":
            h4.append(
                (x["job"], SLOWER if x["killed"] == ["lsm"] else "RocksDB killed")
            )
    predictions["H4"] = {
        "verdicts": h4,
        **held(
            all(v == SLOWER for _, v in h4),
            bool(h4),
            len(h4) == PER_TYPE,
        ),
    }

    h5 = []
    for x in cells[P["h5_cell"]]["jobs"]:
        ref = P["h5_in_memory"].get(x["cpu"])
        if x["status"] != "measured" or ref is None:
            continue
        r = [x["ratios"]["rate"][o] for o in ORDERS]
        h5.append(
            {
                "job": x["job"],
                "cpu": x["cpu"],
                "in_memory": ref["lowest"],
                "ratios": r,
                "held": all(v < ref["lowest"] for v in r),
            }
        )
    predictions["H5"] = {
        "jobs": h5,
        **held(all(x["held"] for x in h5), bool(h5), len(h5) == PER_TYPE),
    }

    with_checks = {j: v["checks"] for j, v in jobs.items() if "checks" in v}
    h6_ok = all(all(c[k] for k in H6_KEYS) for c in with_checks.values())
    predictions["H6"] = {
        "jobs": {j: {k: c[k] for k in H6_KEYS} for j, c in with_checks.items()},
        **held(h6_ok, bool(with_checks), len(slot) == len(FIRST)),
    }

    return {
        "pin": PIN,
        "prediction_sha256": digest(),
        "jobs": jobs,
        "failed_jobs": sorted(bad),
        "void_runs": {j: v["void_runs"] for j, v in jobs.items() if v.get("void_runs")},
        "stopping_rule_problems": stopping,
        "complete": complete,
        "cells": cells,
        "predictions": predictions,
    }


RATIOS = (
    ("p99", "p99"),
    ("read_p99", "read p99"),
    ("update_p99", "update p99"),
    ("write_amp", "write amplification"),
    ("space_amp", "space amplification"),
    ("maxrss", "peak RSS"),
)


def table(s):
    """The outcome as markdown: one line per cell and job, then one per
    prediction. Rate ratios round down, latency ratios and floors up."""
    out = [
        "| cell | job | CPU | fsync p50, ms | RocksDB first | this engine first | floor | verdict |",
        "|---|---|---|---|---|---|---|---|",
    ]
    for cell, c in s["cells"].items():
        for x in c["jobs"]:
            head = f"| {cell} | {x['job'] or 'none'} | {x['cpu'] or ''} | "
            head += f"{'' if x['fsync_p50_ms'] is None else x['fsync_p50_ms']} | "
            if x["status"] in ("measured", "unscored"):
                r = x["ratios"]["rate"]
                word = (
                    x["verdict"]
                    if x["status"] == "measured"
                    else "not scored: " + "; ".join(x["why"])
                )
                if x.get("weak_floor"):
                    word += " (two-run floor)"
                out.append(
                    head
                    + f"{down(r['o_first'])} | {down(r['l_first'])} | "
                    + f"{up(100 * x['floors']['rate'], 1)}% | {word} |"
                )
            elif x["status"] == "failed":
                out.append(
                    head
                    + f"| | | {' and '.join(x['killed'])} killed at the memory limit |"
                )
            else:
                out.append(head + f"| | | not measured: {'; '.join(x['why'])} |")
    out += [
        "",
        "Ratios of this engine over RocksDB (RocksDB first / this engine first), rounded up:",
        "",
        "| cell | job | " + " | ".join(name for _, name in RATIOS) + " |",
        "|---|---|" + "---|" * len(RATIOS),
    ]
    for cell, c in s["cells"].items():
        for x in c["jobs"]:
            if x["status"] not in ("measured", "unscored"):
                continue
            got = [x["ratios"].get(k) for k, _ in RATIOS]
            out.append(
                f"| {cell} | {x['job']} | "
                + " | ".join(
                    "" if r is None else f"{up(r['o_first'])} / {up(r['l_first'])}"
                    for r in got
                )
                + " |"
            )
    out += ["", "| prediction | result |", "|---|---|"]
    out += [f"| {k} | {v['status']} |" for k, v in s["predictions"].items()]
    return "\n".join(out) + "\n"


def own_memory_ok(d, runs):
    """The dry run's stop rule: in every run, the engine's own memory (the
    larger of the highest 2 s sample of its anonymous memory and its peak
    resident memory) is known and at most the bound."""
    for r in runs:
        cg = read_json(d / "cg" / f"{r['name']}.json") or {}
        row = read_json(d / "rows" / f"{r['name']}.json") or {}
        anon, rss = (
            cg.get("anon_peak_sampled"),
            (row.get("os") or {}).get("ru_maxrss_kib"),
        )
        if not isinstance(anon, int) or not isinstance(rss, int):
            return False
        if max(anon, rss * 1024) > P["dry"]["max_own_memory_bytes"]:
            return False
    return bool(runs)


def dry(folder):
    """What the dry run proves, on its download (dry-run/<run id>/ with one
    folder per part): plumbing only. Its figures are not returned and not
    printed: nobody reads a dry run's numbers for direction."""
    d = Path(folder)
    meta = json.loads((d / "offload.json").read_text())
    log = (d / "offload.log").read_text()
    out = {
        "commit": meta.get("commit") == PIN,
        "carried": carried_dry(log),
        "dry_rc": meta.get("rc") == 0,
    }
    for mode in ("toy", "timing"):
        spec = P["dry"][mode]
        prof = profile(
            spec.get("limit_bytes", LIMIT),
            spec.get("memtable_mib"),
            spec.get("cache_mib"),
            spec["run_secs"],
            spec["warmup_secs"],
        )
        for job in spec["jobs"]:
            x = d / f"{mode}-{job}"
            tag = f"{mode}-{job}"
            base = "YW100" if job == "T100" else job
            cells = spec.get(job, JOB_TYPES[base]["cells"])
            rounds = spec["rounds"][kind(base)]

            k = base if kind(base) in "WL" else "Y" + base[2:]

            fixed = spec.get("records", {}).get(k)

            def records(c, n=fixed):
                return n or CELLS[c]["records"]

            j = read_json(x / "job.json") or {}
            runs = read_runs(
                x, base, 1, prof, expected_runs(base, 1, cells, rounds), records
            )
            comp = compilers(x) if (x / "rocksdb" / "compile.txt").exists() else None
            one = {
                "header": header(job, 1, mode) in log,
                "job_json": (
                    j.get("job"),
                    j.get("dry"),
                    j.get("pin"),
                    j.get("limit_bytes"),
                )
                == (job, mode, PIN, prof["limit"]),
                "real_paths": {k: j.get(k) for k in P["paths"]} == P["paths"],
                "limit_proof": j.get("mechanism") in ("systemd-run", "manual")
                and f"RESULT {tag} limit ok" in log
                and f"RESULT {tag} fileread ok" in log,
                "build": comp is not None
                and (x / "build.txt").read_text().strip() == P["build"]
                and comp["rustc"].startswith(P["rustc"])
                and comp["c++"].endswith(P["gcc"])
                and crc_line(x) == "Supported on x86",
                "options": comp is not None
                and log_options(x) == P["reference"]["log_options"]
                and options_file(x) == P["reference"]["options_file"],
                "vcpus": machine(x, "CPU(s):") == P["vcpus"],
                "runs": bool(runs) and all(r["state"] == "ok" for r in runs),
                "order": all(
                    a["start"] < b["start"]
                    for a, b in zip(runs[::2], runs[1::2])
                    if a["state"] == b["state"] == "ok"
                ),
                "no_void_marker": not (x / "void").exists(),
            }
            if mode == "timing":
                one["own_memory"] = own_memory_ok(x, runs)
            out.update({f"{tag}_{k}": v for k, v in one.items()})
            for r in runs:
                if r["state"] != "ok":
                    out[f"{tag}_{r['name']}"] = False
    return out


def main(argv):
    if argv[:1] == ["--dry"] and len(argv) == 2:
        r = dry(argv[1])
        for k, ok in r.items():
            print("ok  " if ok else "FAIL", k)
        return 0 if all(r.values()) else 1
    if argv[:1] == ["--replace"] and 3 <= len(argv) <= 5:
        global HERE, LIST
        if len(argv) > 3:
            HERE = Path(argv[3])
        if len(argv) > 4:
            LIST = Path(argv[4])
        why = replacement(argv[1], argv[2])
        if why:
            print(why)
        return 1 if why else 0
    if argv:
        print("\n".join(__doc__.strip().splitlines()[-3:]), file=sys.stderr)
        return 2
    s = score()
    if s["stopping_rule_problems"]:
        raise ValueError(f"stop rule broken: {s['stopping_rule_problems']}")
    (HERE / "scored.json").write_text(json.dumps(s, indent=1, sort_keys=True) + "\n")
    (HERE / "scored.md").write_text(table(s))
    for n, p in s["predictions"].items():
        print(n, p["status"])
    print("failed jobs:", s["failed_jobs"], "complete:", s["complete"])
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
