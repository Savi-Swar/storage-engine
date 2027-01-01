#!/bin/bash
# The unscored dry run before the scored jobs (prediction.md in this
# directory, "The dry run"), and a local mode with stub binaries.
#
#   PIN=<commit> JOBSH=/tmp/ltm-job.sh OUT=<folder> bash dry.sh
#       On a runner, carried in the offload command with job.sh. It runs
#       job.sh itself, the same path as a scored job, in two profiles:
#       DRY=toy     W, L1000, YR1000 and YW1000 at sizes of seconds, under a
#                   192 MiB limit with 8 MiB memtables and a 16 MiB cache, so
#                   the data is still several times the limit;
#       DRY=timing  T100 (both 100 B key-ordered loads at the scored size,
#                   then two rounds of C and unsynced A with a 10 s window)
#                   and one fill per engine of L1000 and of L100, under the
#                   scored limit.
#       Each part prints one line,
#         RESULT <profile>-<job> rc=0 rows=<n> runs_failed=0 void=no
#       and the dry run passes when every part does. Its numbers are read
#       for the knobs prediction.md lists and for nothing else.
#
#   bash dry.sh local <dir>
#       No runner, no cargo, no cgroup: stub tools on PATH and a stub bench
#       stand in, so the scripts' own logic runs anywhere in seconds.
#
#   bash dry.sh stubs <dir>
#       Writes the stub tools to <dir>/bin and prints the environment a
#       caller needs (the tests use it to run job.sh on its own).
set -u
NAME=ltm-fsync-h2h-1536m
PREDICTION=9794658ac8dcbaa6094ce3415ddeb322b886c1dd235ff89a8ec82bf2c6067b77
HERE=$(cd "$(dirname "$0")" && pwd)
JOBSH=${JOBSH:-$HERE/job.sh}
TOY="W L1000 YR1000 YW1000"
TIMING="T100 L1000 L100"

# part <profile> <job>: one run of job.sh, and its one RESULT line.
all=0
part() {
  local d=$OUT/$1-$2 rc rows bad v=no
  DRY=$1 JOB=$2 IDX=1 PIN=$PIN OUT=$d bash "$JOBSH"
  rc=$?
  rows=$(find "$d/rows" -name 'r*.json' 2> /dev/null | wc -l | tr -d ' ')
  bad=$(awk -F'\t' 'NR > 1 && $6 != 0' "$d/runs.tsv" 2> /dev/null | wc -l | tr -d ' ')
  [ -e "$d/void" ] && v=yes
  echo "RESULT $1-$2 rc=$rc rows=$rows runs_failed=$bad void=$v"
  [ "$rc" = 0 ] && [ "$bad" = 0 ] && [ "$v" = no ] && [ "$rows" -gt 0 ] || all=1
}

write_stubs() {
  local d=$1 b=$1/bin
  mkdir -p "$b" "$d/cgfs" "$d/proc"
  echo stub-boot-id > "$d/proc/boot_id"
  : > "$d/proc/drop_caches"
  stub() {
    { echo '#!/bin/bash'; cat; } > "$b/$1"
    chmod +x "$b/$1"
  }
  stub git << 'S'
case $1 in rev-parse) echo "${STUB_HEAD:?}" ;; diff) exit "${STUB_DIRTY:-0}" ;; *) exit 9 ;; esac
S
  stub rustup << 'S'
exit "${STUB_RUSTUP_RC:-0}"
S
  stub rustc << 'S'
echo "${STUB_RUSTC:-rustc 1.100.1 (stub)}"
S
  stub c++ << 'S'
echo "${STUB_CXX:-c++ (Ubuntu 13.3.0-6ubuntu2~24.04.1) 13.3.0}"
S
  stub cargo << 'S'
case $1 in
  build)
    [ "${STUB_BUILD_RC:-0}" = 0 ] || exit "$STUB_BUILD_RC"
    mkdir -p "$CARGO_TARGET_DIR/release/build/librocksdb-sys-stub"
    cp "$STUB_DIR/bin/ycsb-stub" "$CARGO_TARGET_DIR/release/ycsb"
    echo "running: c++ -o util/crc32c.o -c rocksdb/util/crc32c.cc" > "$CARGO_TARGET_DIR/release/build/librocksdb-sys-stub/output"
    ;;
  test) echo "test result: ok. 1 passed; 0 failed"; exit "${STUB_TEST_RC:-0}" ;;
esac
S
  stub nproc << 'S'
echo "${STUB_NPROC:-4}"
S
  stub lscpu << 'S'
printf 'CPU(s):                                  4\nModel name:                              %s\n' "${STUB_CPU:-Stub CPU}"
S
  stub findmnt << 'S'
printf 'TARGET SOURCE    FSTYPE OPTIONS\n/      /dev/stub ext4   rw,relatime\n'
S
  for t in free lsblk swapon sync; do
    stub "$t" << 'S'
exit 0
S
  done
  stub df << 'S'
printf 'Filesystem 1024-blocks Used Available Capacity Mounted on\n/dev/stub 152000000 1 %s 1%% /\n' "${STUB_FREE_KB:-104857600}"
S
  stub sudo << 'S'
[ "$1" = -n ] && shift
[ "${STUB_SUDO_RC:-0}" = 0 ] || exit "$STUB_SUDO_RC"
exec "$@"
S
  command -v timeout > /dev/null 2>&1 || stub timeout << 'S'
while case $1 in -*) true ;; *) false ;; esac; do shift; done
shift
exec "$@"
S
  # A cgroup made of plain files. $1: its path under the fake root; the
  # rest: the command the wrapper runs (bash inside.sh and seven arguments,
  # then the command itself).
  cat > "$b/fake-cgroup.sh" << 'S'
g=$1
shift
max=${STUB_MEMORY_MAX:-$(cat "$LTM_CGFS$g/memory.max")}
echo "$max" > "$LTM_CGFS$g/memory.max"
echo "${STUB_SWAP_MAX:-$(cat "$LTM_CGFS$g/memory.swap.max")}" > "$LTM_CGFS$g/memory.swap.max"
peak=${STUB_PEAK:-$((max / 100 * 97))}
echo "$peak" > "$LTM_CGFS$g/memory.peak"
echo "$peak" > "$LTM_CGFS$g/memory.current"
echo "${STUB_SWAP_PEAK:-0}" > "$LTM_CGFS$g/memory.swap.peak"
printf 'anon 1000\nfile 2000\n' > "$LTM_CGFS$g/memory.stat"
echo "0::${STUB_CGROUP_PATH:-$g}" > "$LTM_PROC_CG"
oom=0
# A real kernel kills the allocation of the limit proof; so does this.
case " $* " in *" alloc "*) oom=${STUB_ALLOC_KILLED:-1} ;; esac
[ -n "${STUB_OOM:-}" ] && case " $* " in *"$STUB_OOM"*) oom=1 ;; esac
printf 'low 0\nhigh 0\nmax %s\noom %s\noom_kill %s\n' "${STUB_MAX_EVENTS:-12}" "$oom" "$oom" > "$LTM_CGFS$g/memory.events"
if [ "$oom" = 1 ]; then
  # shellcheck disable=SC2016
  set -- "${@:1:9}" bash -c 'kill -9 $$'
elif case " $* " in *" alloc "*) true ;; *) false ;; esac; then
  set -- "${@:1:9}" true
fi
exec "$@"
S
  stub systemd-run << 'S'
unit="" max="" swap=""
while [ $# -gt 0 ]; do
  case $1 in
    --scope | --quiet | --collect) shift ;;
    --unit) unit=$2; shift 2 ;;
    --uid | --gid) shift 2 ;;
    -p)
      case $2 in MemoryMax=*) max=${2#MemoryMax=} ;; MemorySwapMax=*) swap=${2#MemorySwapMax=} ;; esac
      shift 2
      ;;
    --) shift; break ;;
    *) break ;;
  esac
done
[ "${STUB_SYSTEMD_RC:-0}" = 0 ] || exit "$STUB_SYSTEMD_RC"
case $max in *G) max=$((${max%G} << 30)) ;; *M) max=$((${max%M} << 20)) ;; esac
g=/ltm.slice/$unit.scope
mkdir -p "$LTM_CGFS$g"
echo "$max" > "$LTM_CGFS$g/memory.max"
echo "$swap" > "$LTM_CGFS$g/memory.swap.max"
exec bash "$STUB_DIR/bin/fake-cgroup.sh" "$g" "$@"
S
  # The hand-made cgroup: the wrapper wrote this shell's pid into the
  # group's cgroup.procs before it ran setpriv.
  stub setpriv << 'S'
while case ${1:-} in --*) true ;; *) false ;; esac; do
  case $1 in --init-groups) shift ;; *) shift 2 ;; esac
done
[ "${STUB_SETPRIV_RC:-0}" = 0 ] || exit "$STUB_SETPRIV_RC"
g=$(grep -lx "$$" "$LTM_CGFS"/*/cgroup.procs 2> /dev/null | head -n 1)
g=${g%/cgroup.procs}
exec bash "$STUB_DIR/bin/fake-cgroup.sh" "${g#"$LTM_CGFS"}" "$@"
S
  cat > "$b/ycsb-stub" << 'S'
#!/usr/bin/env python3
"""A stand-in for the bench: the same flags, a row of the same shape, no
engine. Environment STUB_* bends it for the tests."""
import json
import os
import shutil
import sys
import zlib

a = sys.argv[1:]
env = os.environ


def opt(name, default=None):
    return a[a.index(name) + 1] if name in a else default


engine, wl = opt("--engine", "lsm"), opt("--workload", "a")
records, value = int(opt("--records", "1000000")), int(opt("--value-size", "1000"))
threads, d, out = int(opt("--threads", "8")), opt("--dir", "bench-data"), opt("--json")
path = os.path.join(d, f"{engine}-{wl}")
marker = "MANIFEST" if engine == "lsm" else "CURRENT"
existing, sync = "--existing" in a, "--sync" in a
if existing and not os.path.exists(os.path.join(path, marker)):
    print(f"--existing: no loaded database at {path}", file=sys.stderr)
    sys.exit(2)
fail = env.get("STUB_FAIL", "")
if fail and fail in (out or ""):
    sys.exit(int(env.get("STUB_FAIL_RC", "1")))
stats = None
if engine == "rocksdb":
    stats = env.get("STUB_STATS") or opt("--rocksdb-stats", "on")
user = records * (20 + value)
disk = int(env.get("STUB_DB_BYTES") or user)
cg = {"path": None, "memory_max": None, "memory_swap_max": None}
try:
    line = next(x for x in open(env["LTM_PROC_CG"]) if x.startswith("0::"))
    cg["path"] = line.strip()[3:]
    for k, f in (("memory_max", "memory.max"), ("memory_swap_max", "memory.swap.max")):
        t = open(env["LTM_CGFS"] + cg["path"] + "/" + f).read().strip()
        cg[k] = "max" if t == "max" else int(t)
except (OSError, KeyError, StopIteration, ValueError):
    pass
rate = float(env.get("STUB_RATE_" + engine.upper(), "1000"))
rate *= 1 + 0.01 * (zlib.crc32((out or "").encode()) % 3)
lat = {"count": records, "p50_us": 100.0, "p99_us": float(env.get("STUB_P99_" + engine.upper(), "900"))}
reads = 20000
row = {
    "engine": engine,
    "workload": wl,
    "run_index": 0,
    "records": records,
    "threads": threads,
    "value_size": value,
    "key_size": 20,
    "seed": int(opt("--seed", "1")),
    "commit": env.get("BENCH_COMMIT"),
    "machine": {"cpu": env.get("STUB_CPU", "Stub CPU"), "ncpu": "4"},
    "rocksdb_stats": stats,
    "sync": sync,
    "os": {
        "platform": "stub",
        "supported": True,
        "cgroup": cg,
        "window": {
            "phase": "load" if wl.startswith("fill") or wl == "load" else "run",
            "read_bytes": int(env.get("STUB_READ_BYTES") or 4096 * reads),
            "write_bytes": user,
            "ru_majflt": 7,
            "ru_minflt": 70,
        },
        "io_total": {"read_bytes": 4096 * reads, "write_bytes": user},
        "ru_maxrss_kib": 400000,
        "ru_majflt": 9,
        "ru_minflt": 90,
    },
}
mem = {"memtable_mib": int(opt("--memtable-mib", "64")), "cache_mib": int(opt("--cache-mib", "256"))}
if wl.startswith("fill"):
    row.update(
        settings={**mem, "wal": "on, written with write(2) and fsynced once per write group"},
        user_bytes=user,
        load={"secs": float(env.get("STUB_SECS", "12.5")), "writes_per_sec": rate, "latency": lat},
        process_write_amplification=2.0,
        disk_bytes=disk,
        space_amplification=disk / user,
        verified={"rows": records, "point_reads": min(records, 1000)},
    )
    if "--keep" in a:
        # The probe: RocksDB's LOG and OPTIONS file, as the reference job's.
        os.makedirs(path, exist_ok=True)
        ref = env.get("STUB_REF")
        if ref and engine == "rocksdb":
            shutil.copy(os.path.join(ref, "log-lines.txt"), os.path.join(path, "LOG"))
            for f in os.listdir(ref):
                if f.startswith("OPTIONS-"):
                    shutil.copy(os.path.join(ref, f), os.path.join(path, f[: -len(".txt")]))
elif wl == "load":
    os.makedirs(path, exist_ok=True)
    open(os.path.join(path, marker), "w").close()
    with open(os.path.join(path, "000001.sst"), "wb") as f:
        f.truncate(disk)
    row.update(
        **mem,
        settle_l0_empty="--settle-l0-empty" in a,
        load={"order": opt("--load-order", "random"), "secs": 30.0, "ops_per_sec": rate, "latency": lat},
    )
else:
    secs = int(opt("--run-secs", "0"))
    per = {"read": {**lat, "count": reads}}
    if wl != "c":
        per["update"] = {**lat, "count": reads}
    row.update(
        **mem,
        existing=existing,
        run_secs=secs,
        load=None,
        run={
            "secs": secs + 0.01,
            "ops": int(rate * secs),
            "ops_per_sec": rate,
            "warmup_secs": int(opt("--warmup-secs", "0")),
            "warmup_ops": 100,
            "latency": lat,
            "per_op": per,
            "disk_bytes": disk,
            "space_amplification": 1.1,
            "process_write_amplification": 3.0,
        },
    )
    if "--settle-after-run" in a:
        row["run"]["after_settle"] = {
            "disk_bytes": disk,
            "space_amplification": 1.05,
            "process_write_amplification": 4.0,
        }
if out:
    os.makedirs(os.path.dirname(out) or ".", exist_ok=True)
    with open(out, "a") as f:
        f.write(json.dumps(row) + "\n")
S
  chmod +x "$b/ycsb-stub"
  cat << E
STUB_DIR=$d
LTM_CGFS=$d/cgfs
LTM_PROC_CG=$d/proc/cgroup
LTM_DROP=$d/proc/drop_caches
LTM_BOOT=$d/proc/boot_id
LTM_PROBE_SECS=1
LTM_PROBE_MIB=1
E
}

case ${1:-} in
  stubs)
    write_stubs "${2:?a folder for the stubs}"
    exit 0
    ;;
  local)
    d=${2:?a folder for the local dry run}
    mkdir -p "$d/work"
    while IFS='=' read -r k v; do export "$k=$v"; done < <(write_stubs "$d/stub")
    export PATH=$d/stub/bin:$PATH
    export STUB_HEAD=${PIN:-0123456789abcdef0123456789abcdef01234567}
    # The reference job's RocksDB files, for the stub's probe.
    export STUB_REF=${STUB_REF:-$HERE/../2026-12-16-bd-at-vcpus/runner/49898032217/rocksdb}
    PIN=$STUB_HEAD
    OUT=$d/out
    cd "$d/work" || exit 2
    ;;
  "") ;;
  *)
    sed -n '5,25p' "$0" >&2
    exit 2
    ;;
esac
PIN=${PIN:?the commit under test}
OUT=${OUT:?the folder to keep results in}
echo "$NAME dry pin $PIN prediction $PREDICTION"
for j in $TOY; do part toy "$j"; done
for j in $TIMING; do part timing "$j"; done
exit "$all"
