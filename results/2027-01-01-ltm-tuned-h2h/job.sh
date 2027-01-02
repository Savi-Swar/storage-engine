#!/bin/bash
# One job of the random fill larger than memory against a tuned RocksDB
# (prediction.md in this directory).
#
#   PIN=<commit> JOB=<toy|choice|F100|F1000> IDX=<n> OUT=<folder> \
#     [OURS=<l1|l2|l4|l1n> TUNED=<t1|t2|t3|t1n>] bash job.sh
#
# toy     every arm once at a size of seconds, to prove the checks
# choice  the dry run: the eight candidates twice at the scored size, the
#         second time in reverse
# F100    a scored job: OURS and TUNED four times on the 100 B fill, ours
#         first in rounds 1 and 5, and the matched RocksDB (m) as round 3
# F1000   the same on the 1000 B fill, without the matched arm
#
# An arm is an engine and its setup: l1, l2 and l4 are this engine with 1, 2
# and 4 compaction threads; t1, t2 and t3 are the bench's --rocksdb-tuning
# setups; l1n and t1n are l1 and t1 with --lift-stall-limits; m is RocksDB in
# the setup of the earlier comparisons.
#
# This file is carried in the offload command (gzip + base64) and run from
# /tmp at a checkout of PIN. It refuses any other commit. The limit proof, the
# launcher inside the cgroup, the sampler and the checks of each run are those
# of ../2027-01-01-ltm-fsync-h2h-1536m/job.sh.
#
# Raw output per run, as it ends: rows/<run>.json (the bench's row),
# logs/<run>.log, cg/<run>.json (the cgroup's readings), cg/<run>.tsv (the
# cgroup every 2 s), one line of runs.tsv and one RAW line on stdout.
#
# Exit codes: 96 launcher refusal, 97 refused commit, 98 no toolchain,
# 100 build, 101 the bench's tests, 102 unknown job or arm, 104 probe,
# 105 RocksDB without hardware CRC32C, 106 not 4 vCPUs, 107 disk, 108 the
# limit could not be put in force, 110 a run under the wrong conditions;
# otherwise the number of failed runs.
set -u
NAME=ltm-tuned-h2h
# sha256 of prediction.md above its "## Outcome" line.
PREDICTION=f7adbc21bb693ffb9804408b9149edc023c9d46164f3c6e5a8e9c6f36c1b40ac
PIN=${PIN:?the commit under test}
JOB=${JOB:?toy, choice, F100 or F1000}
IDX=${IDX:?the job number}
OUT=${OUT:?the folder to keep results in}
OURS=${OURS:-} TUNED=${TUNED:-}
# Where the kernel's files are. Only the tests point these elsewhere; the
# scorer voids a job whose job.json names other paths.
CGFS=${LTM_CGFS:-/sys/fs/cgroup}
PROC_CG=${LTM_PROC_CG:-/proc/self/cgroup}
DROP=${LTM_DROP:-/proc/sys/vm/drop_caches}
BOOT=${LTM_BOOT:-/proc/sys/kernel/random/boot_id}
PROBE_SECS=${LTM_PROBE_SECS:-5}
PROBE_MIB=${LTM_PROBE_MIB:-1024}
# Free disk, in GiB, at the start and before each run: a fill is 9 GiB, and
# universal compaction may hold three copies of it for a while.
MIN_FREE_GB=50 MIN_FREE_RUN_GB=30
# The data set must be this many times the limit, on disk.
MIN_OVER=4.5
case $JOB in
  toy | choice) ;;
  F100 | F1000)
    case $OURS in l1 | l2 | l4 | l1n) ;; *) echo "OURS must be l1, l2, l4 or l1n"; exit 102 ;; esac
    case $TUNED in t1 | t2 | t3 | t1n) ;; *) echo "TUNED must be t1, t2, t3 or t1n"; exit 102 ;; esac
    ;;
  *) echo "JOB must be toy, choice, F100 or F1000"; exit 102 ;;
esac
echo "$NAME pin $PIN prediction $PREDICTION JOB=$JOB IDX=$IDX OURS=$OURS TUNED=$TUNED"
head=$(git rev-parse HEAD) || { echo "refused: not a git checkout"; exit 97; }
[ "$head" = "$PIN" ] || { echo "refused: HEAD is $head, not $PIN"; exit 97; }
git diff --quiet HEAD -- || { echo "refused: tracked files differ from $PIN"; exit 97; }

LIMIT=1610612736 LIMIT_ARG=1536M MEMT=64 CACHE=256 CACHE_T=512 TMO=3000
RECORDS=72000000 VALUE=100
# The schedule: one word per round, its arms in run order.
case $JOB in
  toy)
    LIMIT=201326592 LIMIT_ARG=192M MEMT=8 CACHE=16 CACHE_T=32 TMO=600 RECORDS=8400000
    SCHEDULE="m,t1,t2,t3,t1n,l1,l2,l4,l1n" ;;
  choice) SCHEDULE="t1,l1,t2,l2,t3,l4,t1n,l1n l1n,t1n,l4,t3,l2,t2,l1,t1" ;;
  F100) SCHEDULE="$OURS,$TUNED $TUNED,$OURS m $TUNED,$OURS $OURS,$TUNED" ;;
  F1000)
    RECORDS=8400000 VALUE=1000
    SCHEDULE="$OURS,$TUNED $TUNED,$OURS $TUNED,$OURS $OURS,$TUNED" ;;
esac
TAG=$JOB-$IDX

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
        st = row.get("settings") or {}
        none = lambda v: None if v == "none" else v
        for k, w in (
            ("memtable_mib", int(a["memt"])),
            ("cache_mib", int(a["cache"])),
            ("rocksdb_tuning", none(a["tuning"])),
            ("compaction_threads", None if a["cthreads"] == "none" else int(a["cthreads"])),
            ("stall_limits", a["lim"]),
        ):
            if st.get(k) != w:
                void.append(f"settings {k} is {st.get(k)!r}, not {w!r}")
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


def main(v):
    cmd, args = v[0], v[1:]
    kv = dict(x.split("=", 1) for x in args if "=" in x)
    if cmd == "fsync":
        fsync(args[0], int(args[1]), int(args[2]))
    elif cmd == "randread":
        randread(args[0], int(args[1]), int(args[2]))
    elif cmd == "alloc":
        alloc(int(args[0]))
    elif cmd == "proof":
        return proof(kv)
    elif cmd == "after":
        return after(kv)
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

# arm <name>: the bench's arguments for it; RocksDB's statistics default to
# on, so every RocksDB arm names them off.
arm() {
  local a=${1%n} lift=
  [ "$a" = "$1" ] || lift=" --lift-stall-limits"
  case $a in
    l1 | l2 | l4) echo "--engine lsm --compaction-threads ${a#l} --cache-mib $CACHE$lift" ;;
    t1 | t2 | t3) echo "--engine rocksdb --rocksdb-stats off --rocksdb-tuning $a --cache-mib $CACHE_T$lift" ;;
    m) echo "--engine rocksdb --rocksdb-stats off --cache-mib $CACHE" ;;
  esac
}
# What the arm's row must say: engine, cache, tuning, compaction threads,
# stall limits.
facts() {
  local a=${1%n} lim=default
  [ "$a" = "$1" ] || lim=lifted
  case $a in
    l1 | l2 | l4) echo "lsm $CACHE none ${a#l} $lim" ;;
    t1 | t2 | t3) echo "rocksdb $CACHE_T $a none $lim" ;;
    m) echo "rocksdb $CACHE off none $lim" ;;
  esac
}
# What RocksDB says about this build and about each setup, from small kept
# databases (not measurements).
for a in m t1 t2 t3 t1n; do
  rm -rf p
  # shellcheck disable=SC2046
  "$Y" $(CACHE=256 CACHE_T=512 arm "$a") --memtable-mib 64 --workload fillseq --records 10000 \
    --value-size 100 --threads 1 --seed 1 --dir p --keep > "$OUT/logs/probe-$a.log" 2>&1 \
    || { echo "probe failed"; tail -n 20 "$OUT/logs/probe-$a.log"; exit 104; }
  grep -q 'Fast CRC32 supported: Supported on x86' p/rocksdb-fillseq/LOG \
    || { echo "RocksDB's LOG does not report hardware CRC32C"; exit 105; }
  f=$(find p/rocksdb-fillseq -name 'OPTIONS-*' | sort | tail -n 1)
  cp "$f" "$OUT/rocksdb/OPTIONS-$a.txt"
  grep -E 'RocksDB version|Fast CRC32' p/rocksdb-fillseq/LOG > "$OUT/rocksdb/log-$a.txt"
done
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
if [ "$JOB" = toy ]; then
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
printf '{"job": "%s", "idx": %s, "pin": "%s", "ours": "%s", "tuned": "%s", "prediction": "%s", "limit_bytes": %s, "mechanism": "%s", "boot_id": "%s", "cgfs": "%s", "proc_cgroup": "%s", "drop": "%s", "boot": "%s"}\n' \
  "$JOB" "$IDX" "$PIN" "$OURS" "$TUNED" "$PREDICTION" "$LIMIT" "$MECH" "$(cat "$BOOT" 2> /dev/null)" "$CGFS" "$PROC_CG" "$DROP" "$BOOT" > "$OUT/job.json"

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
printf 'run\tround\tarm\trc\tstart\tsecs\tn\tload_before\tfree_gb_before\n' > "$OUT/runs.tsv"
run_one() {  # run_one <round> <arm>
  local rd=$1 a=$2 name=r$1-$2 rc drc t0 secs eng cache tuning cthreads lim free load sp
  read -r eng cache tuning cthreads lim <<< "$(facts "$a")"
  # A killed run leaves its database behind.
  rm -rf "${DATA:?}"/*
  free=$(free_gb)
  load=$(cut -d' ' -f1-3 /proc/loadavg 2> /dev/null || echo na)
  n=$((n + 1))
  [ "$free" -ge "$MIN_FREE_RUN_GB" ] || void 107 "$name: $free GB of disk free, under $MIN_FREE_RUN_GB"
  drop
  drc=$?
  t0=$(date +%s)
  sampler "$name" &
  sp=$!
  # shellcheck disable=SC2046
  cg_run "$name" "$TMO" env "BENCH_COMMIT=$PIN" "$Y" $(arm "$a") --workload fillrandom --records "$RECORDS" \
    --value-size "$VALUE" --threads 8 --seed 1 --memtable-mib "$MEMT" --dir "$DATA" --json "$OUT/rows/$name.json" \
    > "$OUT/logs/$name.log" 2>&1
  rc=$?
  kill "$sp" 2> /dev/null
  wait "$sp" 2> /dev/null
  secs=$(($(date +%s) - t0))
  [ "$rc" -eq 0 ] || failed=$((failed + 1))
  printf '%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\n' "$name" "$rd" "$a" "$rc" "$t0" "$secs" "$n" "$load" "$free" >> "$OUT/runs.tsv"
  py after "out=$OUT" "name=$name" "tag=$TAG" kind=fill "engine=$eng" "rc=$rc" "start=$t0" "secs=$secs" \
    "drop=$drc" "limit=$LIMIT" "mech=$MECH" db= binds=1 "over=$MIN_OVER" workload=fillrandom "records=$RECORDS" \
    "value=$VALUE" threads=8 sync=0 "commit=$PIN" "memt=$MEMT" "cache=$cache" "tuning=$tuning" "cthreads=$cthreads" "lim=$lim" \
    || void 110 "$name was not measured under the stated conditions"
}

rd=0
for round in $SCHEDULE; do
  rd=$((rd + 1))
  for a in ${round//,/ }; do run_one "$rd" "$a"; done
  echo "round $rd ($round) done, failed so far $failed, free disk $(free_gb) GB"
done
finish "$failed"
