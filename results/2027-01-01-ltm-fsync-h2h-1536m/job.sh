#!/bin/bash
# One job of the larger-than-memory, fsync-on head-to-head against RocksDB
# (prediction.md in this directory).
#
#   PIN=<commit> JOB=<type> IDX=<1|2> OUT=<folder> bash job.sh
#
# JOB is W (synced fills), L100 or L1000 (random fills at 5x the memory
# limit), YR100 or YR1000 (YCSB C and synced B on a loaded database) or
# YW100 or YW1000 (YCSB A, synced and not). IDX is the job's place in its
# pair: it decides which engine goes first where a pair of jobs alternates.
#
# This file is not at the commit under test, so dispatch.sh carries it in
# the offload command (gzip + base64) and the runner runs it from /tmp at a
# checkout of that commit. It refuses any other commit.
#
# Every measured run starts the bench inside a cgroup with memory.max at the
# limit and memory.swap.max at 0, after sync and a page cache drop. A
# launcher inside the cgroup reads the two limits back before it starts the
# bench and refuses (96) if they are not in force; after the bench it reads
# memory.peak and memory.events. The job stops with a `void` file and a
# nonzero exit rather than keep a row measured under other conditions: no
# limit, a data set that fits in the limit, swap in use, RocksDB's
# statistics on, no database for --existing.
#
# Raw output per run, as it ends: rows/<run>.json (the bench's row),
# logs/<run>.log, cg/<run>.json (the cgroup's readings), cg/<run>.tsv (the
# cgroup every 2 s), one line of runs.tsv and one RAW line on stdout, so a
# job killed at its time limit keeps every finished run.
#
# Exit codes: 96 launcher refusal, 97 refused commit, 98 no toolchain,
# 100 build, 101 the bench's tests, 102 unknown job, 104 probe, 105 RocksDB
# without hardware CRC32C, 106 not 4 vCPUs, 107 disk, 108 the limit could
# not be put in force, 109 a loaded database fits in the limit, 110 a run
# under the wrong conditions, 111 no database for --existing, 112 a failed
# load; otherwise the number of failed runs.
set -u
NAME=ltm-fsync-h2h-1536m
# sha256 of prediction.md above its "## Outcome" line, printed into the
# offload log so the log shows which frozen text the job ran under
# (scripts/test_ltm_fsync_h2h_1536m_scorer.py pins it to the file).
PREDICTION=43ccc0d8754653876fa071ff3940e37997dc7dbf2b1d6fc915d64a1281f22453
PIN=${PIN:?the commit under test}
JOB=${JOB:?W, L100, L1000, YR100, YR1000, YW100 or YW1000}
IDX=${IDX:?1 or 2}
DRY=${DRY:-}
OUT=${OUT:?the folder to keep results in}
# Where the kernel's files are. Only the tests point these elsewhere; the
# scorer voids a job whose job.json names other paths.
CGFS=${LTM_CGFS:-/sys/fs/cgroup}
PROC_CG=${LTM_PROC_CG:-/proc/self/cgroup}
DROP=${LTM_DROP:-/proc/sys/vm/drop_caches}
BOOT=${LTM_BOOT:-/proc/sys/kernel/random/boot_id}
PROBE_SECS=${LTM_PROBE_SECS:-5}
PROBE_MIB=${LTM_PROBE_MIB:-1024}
# Free disk, in GiB: at the start, both databases of the largest job (29 GiB
# of records) and one more copy of one of them to compact into; before each
# run, that one copy.
MIN_FREE_GB=50 MIN_FREE_RUN_GB=16
# The data set must be this many times the limit, on disk.
MIN_OVER=4.5
echo "$NAME pin $PIN prediction $PREDICTION JOB=$JOB IDX=$IDX${DRY:+ DRY=$DRY}"
head=$(git rev-parse HEAD) || { echo "refused: not a git checkout"; exit 97; }
[ "$head" = "$PIN" ] || { echo "refused: HEAD is $head, not $PIN"; exit 97; }
git diff --quiet HEAD -- || { echo "refused: tracked files differ from $PIN"; exit 97; }

# Sizes. The scored ones are prediction.md's; DRY=toy and DRY=timing are
# the dry run's (dry.sh) and give rows the scorer voids.
LIMIT=1610612736 LIMIT_ARG=1536M MEMT=64 CACHE=256 RUN=40 WARM=15
N_W=300000 N_L100=72000000 N_L1000=8400000 N_Y100=72000000 N_Y1000=15000000
R_W=4 R_L=2 R_Y=4
case $DRY in
  "") ;;
  toy)
    LIMIT=201326592 LIMIT_ARG=192M MEMT=8 CACHE=16 RUN=5 WARM=2
    N_W=20000 N_L100=8400000 N_L1000=1000000 N_Y100=8400000 N_Y1000=1000000
    R_W=2 R_Y=2 ;;
  timing) RUN=10 R_L=1 R_Y=2 ;;
  *) echo "DRY must be toy or timing"; exit 102 ;;
esac
V=0 N_Y=0 LOAD_TMO=0
case $JOB in
  W) K=W CELLS="FS100s FR100s FS1000s FR1000s" ROUNDS=$R_W TMO=300 ;;
  L100) K=L CELLS=FR100L ROUNDS=$R_L TMO=3000 ;;
  L1000) K=L CELLS=FR1000L ROUNDS=$R_L TMO=2400 ;;
  YR100) K=Y V=100 N_Y=$N_Y100 CELLS="C100 Bs100" ROUNDS=$R_Y TMO=300 LOAD_TMO=1800 ;;
  YR1000) K=Y V=1000 N_Y=$N_Y1000 CELLS="C1000 Bs1000" ROUNDS=$R_Y TMO=300 LOAD_TMO=1800 ;;
  YW100) K=Y V=100 N_Y=$N_Y100 CELLS="As100 An100" ROUNDS=$R_Y TMO=600 LOAD_TMO=1800 ;;
  YW1000) K=Y V=1000 N_Y=$N_Y1000 CELLS="As1000 An1000" ROUNDS=$R_Y TMO=600 LOAD_TMO=1800 ;;
  T100)
    [ "$DRY" = timing ] || { echo "T100 is the dry run's timing job"; exit 102; }
    K=Y V=100 N_Y=$N_Y100 CELLS="C100 An100" ROUNDS=$R_Y TMO=600 LOAD_TMO=1800 ;;
  *) echo "JOB must be W, L100, L1000, YR100, YR1000, YW100 or YW1000"; exit 102 ;;
esac
case $IDX in 1 | 2) ;; *) echo "IDX must be 1 or 2"; exit 102 ;; esac
TAG=${DRY:+$DRY-}$JOB

rustup toolchain install 1.100.1 --profile minimal > /dev/null 2>&1 \
  || { echo "rustc 1.100.1 did not install"; exit 98; }
export RUSTUP_TOOLCHAIN=1.100.1
BUILD=hwcrc
mkdir -p "$OUT/rows" "$OUT/logs" "$OUT/rocksdb" "$OUT/cg"
rm -f "$OUT/void"
export RUSTFLAGS="-C target-cpu=x86-64-v3 -C target-feature=+pclmulqdq"
echo "$BUILD ${RUSTFLAGS:-}" > "$OUT/build.txt"
export CC_ENABLE_DEBUG_OUTPUT=1
DATA=$PWD/ltm-data
WORK=$(mktemp -d)
rm -rf "$DATA"; mkdir -p "$DATA"
failed=0
finish() {
  rm -rf "$DATA" "$WORK" p
  echo "failed runs: $failed"
  exit "$1"
}
# void <exit code> <reason>: nothing measured under the wrong conditions is
# kept as a result; the reason goes into $OUT/void and the job stops.
void() {
  echo "$2" >> "$OUT/void"
  echo "VOID $TAG: $2"
  finish "$1"
}

# The helper: probes, the allocation of the limit proof, and the check of
# each run's readings and row.
cat > "$WORK/ltm.py" << 'PY'
import json
import os
import random
import shutil
import sys
import threading
import time


def probe(label, threads, secs, op):
    lat = [[] for _ in range(threads)]

    def work(i):
        end = time.monotonic() + secs
        while time.monotonic() < end:
            t = time.perf_counter_ns()
            op(i)
            lat[i].append(time.perf_counter_ns() - t)

    ts = [threading.Thread(target=work, args=(i,)) for i in range(threads)]
    for t in ts:
        t.start()
    for t in ts:
        t.join()
    xs = sorted(x for one in lat for x in one) or [0]
    at = lambda p: xs[min(len(xs) - 1, int(p * len(xs)))] / 1e6
    print(
        f"{label} threads {threads}: {label}s/s {len(xs) // secs} "
        f"p50 {at(0.5):.2f} ms p99 {at(0.99):.2f} ms"
    )


def fsync(d, threads, secs):
    """4 KiB append + fsync, one file per thread."""
    fds = [
        os.open(os.path.join(d, f"fsync-probe-{i}"), os.O_WRONLY | os.O_CREAT | os.O_APPEND, 0o600)
        for i in range(threads)
    ]
    buf = b"x" * 4096

    def op(i):
        os.write(fds[i], buf)
        os.fsync(fds[i])

    probe("fsync", threads, secs, op)
    for i, fd in enumerate(fds):
        os.close(fd)
        os.unlink(os.path.join(d, f"fsync-probe-{i}"))


def randread(path, threads, secs):
    """4 KiB reads at random block offsets of a file whose cache was dropped."""
    fd = os.open(path, os.O_RDONLY)
    if hasattr(os, "posix_fadvise"):
        os.posix_fadvise(fd, 0, 0, os.POSIX_FADV_RANDOM)
    blocks = os.fstat(fd).st_size // 4096
    rngs = [random.Random(i) for i in range(threads)]
    probe("read", threads, secs, lambda i: os.pread(fd, 4096, 4096 * rngs[i].randrange(blocks)))
    os.close(fd)


def alloc(n):
    b = bytearray(n)
    for i in range(0, n, 4096):
        b[i] = 1
    print("allocated", n)


def dirbytes(d):
    total = 0
    for root, _, files in os.walk(d):
        for f in files:
            try:
                total += os.stat(os.path.join(root, f)).st_size
            except OSError:
                pass
    return total


def inside(path):
    out = {}
    try:
        for line in open(path):
            k, _, v = line.strip().partition(" ")
            out[k] = int(v) if v.isdigit() else v
    except OSError:
        pass
    return out


def limit_problems(ins, limit):
    bad = []
    if ins.get("memory_max") != limit:
        bad.append(f"memory.max is {ins.get('memory_max')!r}, not {limit}")
    if ins.get("memory_swap_max") != 0:
        bad.append(f"memory.swap.max is {ins.get('memory_swap_max')!r}, not 0")
    if ins.get("path") in (None, "", "/"):
        bad.append("the process is in the root cgroup")
    return bad


def proof(a):
    """The limit proof: an allocation of 1.5 times the limit must be killed
    inside a cgroup whose own files show the limit."""
    ins, limit = inside(a["inside"]), int(a["limit"])
    bad = limit_problems(ins, limit)
    if a["what"] == "alloc":
        if int(a["rc"]) == 0 or not ins.get("events_oom_kill"):
            bad.append(f"the allocation was not killed (rc {a['rc']}, oom_kill {ins.get('events_oom_kill')})")
    else:
        peak = ins.get("memory_peak")
        if int(a["rc"]) != 0 or not isinstance(peak, int) or peak > limit or not ins.get("events_max"):
            bad.append(f"the file read did not stay under the limit (rc {a['rc']}, peak {peak}, max events {ins.get('events_max')})")
    facts = " ".join(
        f"{k}={ins.get(k)}"
        for k in ("path", "memory_max", "memory_swap_max", "memory_peak", "events_max", "events_oom_kill")
    )
    print(f"{'FAILED: ' + '; '.join(bad) if bad else 'ok'} mechanism={a['mech']} rc={a['rc']} {facts}")
    return 1 if bad else 0


def after(a):
    """One run's cgroup record and the check of its row. Exit 3: the run
    was not measured under the stated conditions; its row is moved away."""
    out, name, limit = a["out"], a["name"], int(a["limit"])
    ins = inside(f"{out}/cg/{name}.inside")
    cg = {
        "run": name,
        "rc": int(a["rc"]),
        "start": int(a["start"]),
        "secs": int(a["secs"]),
        "drop_caches_rc": int(a["drop"]),
        "limit_bytes": limit,
        "mechanism": a["mech"],
        "boot_id": ins.get("boot_id"),
        "cgroup_path": ins.get("path"),
        "memory_max": ins.get("memory_max"),
        "memory_swap_max": ins.get("memory_swap_max"),
        "memory_peak": ins.get("memory_peak"),
        "swap_peak": ins.get("swap_peak") if isinstance(ins.get("swap_peak"), int) else None,
        "events": {k[7:]: v for k, v in ins.items() if k.startswith("events_")},
        "stat": {k[5:]: v for k, v in ins.items() if k.startswith("stat_")},
        "db_bytes": int(a["db"]) if a.get("db") else None,
    }
    anon, t95 = [], None
    try:
        for line in open(f"{out}/cg/{name}.tsv").read().splitlines()[1:]:
            t, cur, an = line.split("\t")[:3]
            if an.isdigit():
                anon.append(int(an))
            if t95 is None and cur.isdigit() and int(cur) >= 0.95 * limit:
                t95 = int(t) - cg["start"]
    except OSError:
        pass
    cg["anon_peak_sampled"] = max(anon) if anon else None
    cg["secs_to_95pct"] = t95
    void = limit_problems(ins, limit)
    if cg["drop_caches_rc"] != 0:
        void.append(f"the cache drop failed ({cg['drop_caches_rc']})")
    if cg["swap_peak"]:
        void.append(f"swap was used ({cg['swap_peak']} bytes)")
    row, data = None, cg["db_bytes"]
    path = f"{out}/rows/{name}.json"
    if os.path.exists(path):
        text = open(path).readline()
        row = json.loads(text) if text.strip() else None
    if row is not None:
        want = {
            "engine": a["engine"],
            "workload": a["workload"],
            "records": int(a["records"]),
            "value_size": int(a["value"]),
            "threads": int(a["threads"]),
            "sync": a["sync"] == "1",
            "commit": a["commit"],
        }
        for k, w in want.items():
            if row.get(k) != w:
                void.append(f"row {k} is {row.get(k)!r}, not {w!r}")
        if row.get("rocksdb_stats") != ("off" if a["engine"] == "rocksdb" else None):
            void.append(f"RocksDB's statistics are {row.get('rocksdb_stats')!r}, not off")
        rcg = (row.get("os") or {}).get("cgroup") or {}
        if (rcg.get("memory_max"), rcg.get("memory_swap_max"), rcg.get("path")) != (limit, 0, ins.get("path")):
            void.append(f"the row's own cgroup reading is {rcg!r}")
        if a["kind"] == "fill":
            data = row.get("disk_bytes")
    if a["binds"] == "1" and isinstance(data, int):
        cg["data_bytes"] = data
        cg["data_over_limit"] = data / limit
        if data < float(a["over"]) * limit:
            void.append(f"the data set fits: {data / limit:.2f}x the limit, under {a['over']}x")
    cg["void"] = void
    with open(f"{out}/cg/{name}.json", "w") as f:
        f.write(json.dumps(cg) + "\n")
    fig = {}
    if row is not None:
        ph = row.get("run") or row.get("load") or {}
        fig = {
            "rate": ph.get("ops_per_sec", ph.get("writes_per_sec")),
            "p50_us": (ph.get("latency") or {}).get("p50_us"),
            "p99_us": (ph.get("latency") or {}).get("p99_us"),
            "read_bytes": ((row.get("os") or {}).get("window") or {}).get("read_bytes"),
        }
    print(
        f"RAW {a['tag']} {name} rc={cg['rc']} secs={cg['secs']} "
        + " ".join(f"{k}={v}" for k, v in fig.items())
        + f" peak={cg['memory_peak']} anon_peak={cg['anon_peak_sampled']} t95={t95}"
        f" oom_kill={cg['events'].get('oom_kill')} data_over_limit={cg.get('data_over_limit')}"
    )
    if void:
        if row is not None:
            os.makedirs(f"{out}/voided", exist_ok=True)
            shutil.move(path, f"{out}/voided/{name}.json")
        with open(f"{out}/void", "a") as f:
            f.write(f"{name}: " + "; ".join(void) + "\n")
        print(f"VOID {a['tag']} {name}: " + "; ".join(void))
        return 3
    return 0


def loadrow(a):
    """The check of a Y job's load row."""
    row = json.loads(open(a["row"]).readline())
    want = {
        "engine": a["engine"],
        "workload": "load",
        "records": int(a["records"]),
        "value_size": int(a["value"]),
        "sync": False,
        "commit": a["commit"],
        "rocksdb_stats": "off" if a["engine"] == "rocksdb" else None,
    }
    bad = [f"load {k} is {row.get(k)!r}, not {w!r}" for k, w in want.items() if row.get(k) != w]
    if (row.get("load") or {}).get("order") != "sorted":
        bad.append("the load was not key-ordered")
    print("; ".join(bad))
    return 1 if bad else 0


def main(v):
    cmd, args = v[0], v[1:]
    kv = dict(x.split("=", 1) for x in args if "=" in x)
    if cmd == "fsync":
        fsync(args[0], int(args[1]), int(args[2]))
    elif cmd == "randread":
        randread(args[0], int(args[1]), int(args[2]))
    elif cmd == "alloc":
        alloc(int(args[0]))
    elif cmd == "dirbytes":
        print(dirbytes(args[0]))
    elif cmd == "over":
        return 0 if int(args[0]) >= float(args[2]) * int(args[1]) else 1
    elif cmd == "proof":
        return proof(kv)
    elif cmd == "after":
        return after(kv)
    elif cmd == "loadrow":
        return loadrow(kv)
    else:
        return 2
    return 0


sys.exit(main(sys.argv[1:]))
PY
py() { python3 -I "$WORK/ltm.py" "$@"; }

# The launcher that runs inside the cgroup: it reads the limits back from
# the cgroup's own files, refuses unless they are in force, runs the command
# under its time limit, and reads the cgroup's peak and events afterwards.
cat > "$WORK/inside.sh" << 'SH'
#!/bin/bash
name=$1 limit=$2 cgfs=$3 proc=$4 cg=$5 boot=$6 tmo=$7
shift 7
line=$(grep -m1 '^0::' "$proc" 2> /dev/null)
path=${line#0::}
d=$cgfs$path
max=$(cat "$d/memory.max" 2> /dev/null)
swap=$(cat "$d/memory.swap.max" 2> /dev/null)
{
  echo "path $path"
  echo "memory_max $max"
  echo "memory_swap_max $swap"
  echo "boot_id $(cat "$boot" 2> /dev/null)"
} > "$cg/$name.inside"
if [ -z "$path" ] || [ "$path" = / ] || [ "$max" != "$limit" ] || [ "$swap" != 0 ]; then
  echo "refused: cgroup '$path' has memory.max '$max' and memory.swap.max '$swap', not $limit and 0" >&2
  exit 96
fi
timeout --kill-after=30 "$tmo" "$@"
rc=$?
{
  echo "memory_peak $(cat "$d/memory.peak" 2> /dev/null)"
  echo "swap_peak $(cat "$d/memory.swap.peak" 2> /dev/null)"
  sed 's/^/events_/' "$d/memory.events" 2> /dev/null
  grep -E '^(anon|file) ' "$d/memory.stat" 2> /dev/null | sed 's/^/stat_/'
} >> "$cg/$name.inside"
exit "$rc"
SH

# cg_run <name> <seconds> <command...>: the command inside a cgroup with
# memory.max at the limit and memory.swap.max at 0, as the calling user.
MECH=none
cg_run() {
  local name=$1 tmo=$2 g rc
  shift 2
  rm -f "$OUT/cg/$name.inside"
  case $MECH in
    systemd-run)
      sudo -n systemd-run --scope --quiet --collect --unit "ltm-$$-$name" \
        -p "MemoryMax=$LIMIT_ARG" -p MemorySwapMax=0 --uid "$(id -un)" --gid "$(id -gn)" -- \
        bash "$WORK/inside.sh" "$name" "$LIMIT" "$CGFS" "$PROC_CG" "$OUT/cg" "$BOOT" "$tmo" "$@"
      ;;
    manual)
      g=$CGFS/ltm-$$-$name
      sudo -n mkdir "$g" && echo "$LIMIT" | sudo -n tee "$g/memory.max" > /dev/null \
        && echo 0 | sudo -n tee "$g/memory.swap.max" > /dev/null || return 95
      # shellcheck disable=SC2016
      sudo -n bash -c 'echo $$ > "$1/cgroup.procs" && exec setpriv --reuid "$2" --regid "$3" --init-groups "${@:4}"' \
        _ "$g" "$(id -u)" "$(id -g)" \
        bash "$WORK/inside.sh" "$name" "$LIMIT" "$CGFS" "$PROC_CG" "$OUT/cg" "$BOOT" "$tmo" "$@"
      rc=$?
      sudo -n rmdir "$g" 2> /dev/null
      return "$rc"
      ;;
    *) return 95 ;;
  esac
}
drop() {
  sync
  echo 3 | sudo -n tee "$DROP" > /dev/null 2>&1
}
free_gb() { df -Pk . | awk 'NR == 2 { print int($4 / 1048576) }'; }

{
  echo "== lscpu"; lscpu
  echo "== uname"; uname -a
  echo "== nproc"; nproc
  echo "== memory"; free -m
  echo "== meminfo"; grep -E '^(MemTotal|SwapTotal|SwapFree):' /proc/meminfo
  echo "== swap"; swapon --show
  echo "== disk"; df -h . | tail -n 1
  echo "== cgroup controllers"; cat "$CGFS/cgroup.controllers"
} > "$OUT/machine.txt" 2>&1
grep -E 'Model name|^CPU\(s\)|Hypervisor' "$OUT/machine.txt"
[ "$(nproc)" = 4 ] || { echo "nproc is $(nproc), not 4"; exit 106; }
echo "free disk $(free_gb) GB"
[ "$(free_gb)" -ge "$MIN_FREE_GB" ] || { echo "only $(free_gb) GB of disk free, under $MIN_FREE_GB"; exit 107; }

export BENCH_COMMIT=$PIN
T=$PWD/../tgt
CARGO_TARGET_DIR=$T cargo build --release --features rocksdb-bench --bin ycsb > "$OUT/logs/build.log" 2>&1 \
  || { echo "build failed"; tail -n 30 "$OUT/logs/build.log"; exit 100; }
{
  echo "== c++"; c++ --version | head -n 1
  echo "== rustc"; rustc --version
  echo "== RUSTFLAGS"; echo "${RUSTFLAGS:-}"
  echo "== crc32c.cc"; grep -h -m1 'util/crc32c.cc' "$T"/release/build/librocksdb-sys-*/output
} > "$OUT/rocksdb/compile.txt" 2>&1
# The bench's own tests, RocksDB's side included (CI does not build it);
# once per checkout and commit, so the dry run's parts do not repeat them.
if [ ! -e "$T/ltm-tests-ok-$PIN" ]; then
  CARGO_TARGET_DIR=$T cargo test --release --features rocksdb-bench --bin ycsb > "$OUT/logs/bench-tests.log" 2>&1 \
    || { echo "the bench's tests failed"; tail -n 40 "$OUT/logs/bench-tests.log"; exit 101; }
  grep -E '^test result' "$OUT/logs/bench-tests.log"
  : > "$T/ltm-tests-ok-$PIN"
fi
Y=$T/release/ycsb

# What RocksDB says about this build and its options, from one small kept
# database (not a measurement), as the Dec 16, 17 and 30 jobs read it.
rm -rf p
"$Y" --engine rocksdb --rocksdb-stats off --workload fillseq --records 10000 \
  --value-size 100 --threads 1 --seed 1 --dir p --keep --json "$OUT/rocksdb/probe-row.json" \
  > "$OUT/logs/probe.log" 2>&1 || { echo "probe failed"; tail -n 20 "$OUT/logs/probe.log"; exit 104; }
grep -E 'RocksDB version|Fast CRC32|Compression algorithms|Options\.(compression|bottommost_compression|max_background_jobs|use_fsync|manual_wal_flush|wal_bytes_per_sync|bytes_per_sync|paranoid_checks|verify_sst_unique_id_in_manifest)|checksum:|block_cache:|filter_policy:|block_size:|whole_key_filtering:' \
  p/rocksdb-fillseq/LOG > "$OUT/rocksdb/log-lines.txt"
grep -q 'Fast CRC32 supported: Supported on x86' "$OUT/rocksdb/log-lines.txt" \
  || { echo "RocksDB's LOG does not report hardware CRC32C"; exit 105; }
cp p/rocksdb-fillseq/OPTIONS-* "$OUT/rocksdb/" 2> /dev/null
for f in "$OUT"/rocksdb/OPTIONS-*; do [ -e "$f" ] && mv "$f" "$f.txt"; done
rm -rf p

# The disk: its mount, fsync and cold random reads on the work directory.
{
  echo "== findmnt"; findmnt -T .
  echo "== lsblk"; lsblk
  echo "== fsync probe: 4 KiB append + fsync, $PROBE_SECS s"
  py fsync "$DATA" 1 "$PROBE_SECS"
  py fsync "$DATA" 8 "$PROBE_SECS"
  echo "== cold read probe: random 4 KiB reads of a $PROBE_MIB MiB file, $PROBE_SECS s"
  head -c $((PROBE_MIB * 1048576)) /dev/urandom > "$DATA/probe.bin"
  drop; echo "drop_caches rc $?"
  py randread "$DATA/probe.bin" 1 "$PROBE_SECS"
  drop
  py randread "$DATA/probe.bin" 4 "$PROBE_SECS"
  rm -f "$DATA/probe.bin"
} > "$OUT/storage.txt" 2>&1
grep -E '^(fsync|read) threads|^/|drop_caches' "$OUT/storage.txt"

# The limit, proved on this runner before anything is measured: inside the
# wrapper an allocation of 1.5 times the limit must be killed, in a cgroup
# whose own files show memory.max at the limit and swap at 0.
: > "$OUT/limit.txt"
for m in systemd-run manual; do
  MECH=$m
  cg_run "proof-$m" 120 python3 -I "$WORK/ltm.py" alloc $((LIMIT + LIMIT / 2)) > "$OUT/logs/proof-$m.log" 2>&1
  rc=$?
  line=$(py proof what=alloc mech="$m" "inside=$OUT/cg/proof-$m.inside" "limit=$LIMIT" "rc=$rc") && break
  echo "limit $line" >> "$OUT/limit.txt"
  MECH=none
done
[ "$MECH" != none ] || { cat "$OUT/limit.txt"; void 108 "the memory limit could not be put in force"; }
echo "limit $line" >> "$OUT/limit.txt"
echo "RESULT $TAG limit $line"
if [ -n "$DRY" ]; then
  # The dry run also reads a file of 3 times the limit end to end: the
  # cgroup must stay at or under the limit and count the times it hit it.
  dd if=/dev/zero of="$DATA/big" bs=1048576 count=$((3 * LIMIT / 1048576)) 2> /dev/null
  drop
  cg_run proof-read 600 cat "$DATA/big" > /dev/null 2> "$OUT/logs/proof-read.log"
  rc=$?
  line=$(py proof what=read mech="$MECH" "inside=$OUT/cg/proof-read.inside" "limit=$LIMIT" "rc=$rc")
  echo "fileread $line" >> "$OUT/limit.txt"
  echo "RESULT $TAG fileread $line"
  rm -f "$DATA/big"
fi
printf '{"job": "%s", "idx": %s, "pin": "%s", "dry": "%s", "prediction": "%s", "limit_bytes": %s, "mechanism": "%s", "boot_id": "%s", "cgfs": "%s", "proc_cgroup": "%s", "drop": "%s", "boot": "%s"}\n' \
  "$JOB" "$IDX" "$PIN" "$DRY" "$PREDICTION" "$LIMIT" "$MECH" "$(cat "$BOOT" 2> /dev/null)" "$CGFS" "$PROC_CG" "$DROP" "$BOOT" > "$OUT/job.json"

ename() { case $1 in o) echo rocksdb ;; l) echo lsm ;; esac; }
marker() { case $1 in o) echo CURRENT ;; l) echo MANIFEST ;; esac; }
# RocksDB's statistics default to on in the bench: every RocksDB run names
# them off.
engine() { case $1 in o) echo "--engine rocksdb --rocksdb-stats off" ;; l) echo "--engine lsm" ;; esac; }
ycsb() { echo "--existing --keep --records $N_Y --value-size $V --threads 4 --run-secs $RUN --warmup-secs $WARM"; }
cell() {
  case $1 in
    FS100s) echo "--workload fillseq --sync --records $N_W --value-size 100 --threads 8" ;;
    FR100s) echo "--workload fillrandom --sync --records $N_W --value-size 100 --threads 8" ;;
    FS1000s) echo "--workload fillseq --sync --records $N_W --value-size 1000 --threads 8" ;;
    FR1000s) echo "--workload fillrandom --sync --records $N_W --value-size 1000 --threads 8" ;;
    FR100L) echo "--workload fillrandom --records $N_L100 --value-size 100 --threads 8" ;;
    FR1000L) echo "--workload fillrandom --records $N_L1000 --value-size 1000 --threads 8" ;;
    C100 | C1000) echo "--workload c $(ycsb)" ;;
    Bs100 | Bs1000) echo "--workload b --sync --settle-after-run $(ycsb)" ;;
    As100 | As1000) echo "--workload a --sync --settle-after-run $(ycsb)" ;;
    An100 | An1000) echo "--workload a --settle-after-run $(ycsb)" ;;
  esac
}
# What the row of a cell must say: workload, records, value size, threads, sync.
facts() {
  case $1 in
    FS100s) echo "fillseq $N_W 100 8 1" ;;
    FR100s) echo "fillrandom $N_W 100 8 1" ;;
    FS1000s) echo "fillseq $N_W 1000 8 1" ;;
    FR1000s) echo "fillrandom $N_W 1000 8 1" ;;
    FR100L) echo "fillrandom $N_L100 100 8 0" ;;
    FR1000L) echo "fillrandom $N_L1000 1000 8 0" ;;
    C100 | C1000) echo "c $N_Y $V 4 0" ;;
    Bs100 | Bs1000) echo "b $N_Y $V 4 1" ;;
    As100 | As1000) echo "a $N_Y $V 4 1" ;;
    An100 | An1000) echo "a $N_Y $V 4 0" ;;
  esac
}
# The run's cgroup every 2 s: memory.current, anonymous and file bytes, and
# the count of times the limit was hit.
sampler() {
  local f=$OUT/cg/$1.inside d
  printf 'epoch\tcurrent\tanon\tfile\tmax_events\n' > "$OUT/cg/$1.tsv"
  while :; do
    d=$CGFS$(sed -n 's/^path //p' "$f" 2> /dev/null)
    if [ -s "$f" ] && [ -r "$d/memory.current" ]; then
      printf '%s\t%s\t%s\t%s\t%s\n' "$(date +%s)" "$(cat "$d/memory.current" 2> /dev/null)" \
        "$(awk '$1 == "anon" { print $2 }' "$d/memory.stat" 2> /dev/null)" \
        "$(awk '$1 == "file" { print $2 }' "$d/memory.stat" 2> /dev/null)" \
        "$(awk '$1 == "max" { print $2 }' "$d/memory.events" 2> /dev/null)" >> "$OUT/cg/$1.tsv"
    fi
    sleep 2
  done
}

n=0
printf 'run\tround\tfirst\tengine\tcell\trc\tstart\tsecs\tn\tload_before\tfree_gb_before\n' > "$OUT/runs.tsv"
run_one() {  # run_one <name> <round> <first> <o|l> <cell>
  local name=$1 rd=$2 first=$3 e=$4 c=$5 rc drc t0 secs db="" wl records value threads sync free load sp binds=1 kind=ycsb
  read -r wl records value threads sync <<< "$(facts "$c")"
  [ "$K" = W ] && binds=0
  [ "$K" = Y ] || kind=fill
  free=$(free_gb)
  load=$(cut -d' ' -f1-3 /proc/loadavg 2> /dev/null || echo na)
  n=$((n + 1))
  if [ "$free" -lt "$MIN_FREE_RUN_GB" ]; then
    echo "not run: $free GB of disk free, under $MIN_FREE_RUN_GB" > "$OUT/logs/$name.log"
    failed=$((failed + 1))
    printf '%s\t%s\t%s\t%s\t%s\t107\t%s\t0\t%s\t%s\t%s\n' "$name" "$rd" "$first" "$e" "$c" "$(date +%s)" "$n" "$load" "$free" >> "$OUT/runs.tsv"
    return
  fi
  if [ "$K" = Y ]; then
    # The bench looks for <dir>/<engine>-<workload>: the one database of
    # the engine is moved there for the run and back after it.
    [ -e "$DATA/$(ename "$e")-db/$(marker "$e")" ] || void 111 "$name: no loaded database for --existing"
    mv "$DATA/$(ename "$e")-db" "$DATA/$(ename "$e")-$wl"
    db=$(py dirbytes "$DATA/$(ename "$e")-$wl")
  fi
  drop
  drc=$?
  t0=$(date +%s)
  sampler "$name" &
  sp=$!
  # shellcheck disable=SC2046
  cg_run "$name" "$TMO" env "BENCH_COMMIT=$PIN" "$Y" $(engine "$e") $(cell "$c") --seed 1 \
    --memtable-mib "$MEMT" --cache-mib "$CACHE" --dir "$DATA" --json "$OUT/rows/$name.json" \
    > "$OUT/logs/$name.log" 2>&1
  rc=$?
  kill "$sp" 2> /dev/null
  wait "$sp" 2> /dev/null
  secs=$(($(date +%s) - t0))
  [ "$K" = Y ] && mv "$DATA/$(ename "$e")-$wl" "$DATA/$(ename "$e")-db"
  [ "$rc" -eq 0 ] || failed=$((failed + 1))
  printf '%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\n' "$name" "$rd" "$first" "$e" "$c" "$rc" "$t0" "$secs" "$n" "$load" "$free" >> "$OUT/runs.tsv"
  py after "out=$OUT" "name=$name" "tag=$TAG" "kind=$kind" "engine=$(ename "$e")" "rc=$rc" "start=$t0" "secs=$secs" \
    "drop=$drc" "limit=$LIMIT" "mech=$MECH" "db=$db" "binds=$binds" "over=$MIN_OVER" "workload=$wl" "records=$records" \
    "value=$value" "threads=$threads" "sync=$sync" "commit=$PIN" \
    || void 110 "$name was not measured under the stated conditions"
}

if [ "$K" = Y ]; then
  # Both databases are loaded once: key-ordered, not synced, not under the
  # limit, not scored. Job 1 of a pair loads RocksDB first, job 2 this
  # engine. Then flush, compact, empty L0.
  printf 'run\tengine\trc\tstart\tsecs\tdb_bytes\n' > "$OUT/loads.tsv"
  if [ "$IDX" = 1 ]; then lorder="o l"; else lorder="l o"; fi
  for e in $lorder; do
    t0=$(date +%s)
    # shellcheck disable=SC2046
    timeout --kill-after=30 "$LOAD_TMO" env "BENCH_COMMIT=$PIN" "$Y" $(engine "$e") --workload load \
      --load-order sorted --settle-l0-empty --keep --records "$N_Y" --value-size "$V" --threads 8 --seed 1 \
      --memtable-mib "$MEMT" --cache-mib "$CACHE" --dir "$DATA" --json "$OUT/rows/load-$e.json" \
      > "$OUT/logs/load-$e.log" 2>&1
    rc=$?
    db=$(py dirbytes "$DATA/$(ename "$e")-load")
    printf 'load-%s\t%s\t%s\t%s\t%s\t%s\n' "$e" "$e" "$rc" "$t0" "$(($(date +%s) - t0))" "$db" >> "$OUT/loads.tsv"
    echo "LOAD $TAG $(ename "$e") rc=$rc secs=$(($(date +%s) - t0)) db_bytes=$db free_gb=$(free_gb)"
    [ "$rc" -eq 0 ] || void 112 "load-$e: the load exited $rc"
    why=$(py loadrow "row=$OUT/rows/load-$e.json" "engine=$(ename "$e")" "records=$N_Y" "value=$V" "commit=$PIN") \
      || void 110 "load-$e: $why"
    py over "$db" "$LIMIT" "$MIN_OVER" \
      || void 109 "load-$e: the database is $db bytes on disk, under $MIN_OVER times the limit of $LIMIT"
    mv "$DATA/$(ename "$e")-load" "$DATA/$(ename "$e")-db"
  done
fi

for rd in $(seq 1 "$ROUNDS"); do
  # W and Y: odd rounds run RocksDB first. L has one round per order: job 1
  # of the pair starts with RocksDB, job 2 with this engine.
  if [ "$K" = L ]; then
    if [ $(((rd + IDX) % 2)) -eq 0 ]; then first=o; else first=l; fi
  else
    if [ $((rd % 2)) -eq 1 ]; then first=o; else first=l; fi
  fi
  if [ "$first" = o ]; then order="o l"; else order="l o"; fi
  cells=$CELLS
  case $rd in
    3 | 4)
      cells=""
      for c in $CELLS; do cells="$c $cells"; done
      ;;
  esac
  for c in $cells; do
    for e in $order; do
      run_one "r$rd-$first-$e-$c" "$rd" "$first" "$e" "$c"
    done
  done
  echo "round $rd ($order; $cells) done, failed so far $failed, free disk $(free_gb) GB"
done
finish "$failed"
