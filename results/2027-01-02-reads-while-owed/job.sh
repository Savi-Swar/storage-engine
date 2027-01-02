#!/bin/bash
# Exploratory probe 2, not scored: what bigger level-0 batches do to the
# settle, and reads while compaction is still owed, at a 1.5 GiB limit.
# usage: probe2.sh <samp.py> <output folder> <patch>, from a checkout of the repo
set -u
SAMP=$1
O=$2
ROOT=$PWD
D=$ROOT/../pdata
LIMIT=1610612736
mkdir -p "$D" "$O"
git apply "$3" || exit 99
lscpu > "$O/machine.txt"
grep -E 'Model name|^CPU\(s\)' "$O/machine.txt"
uname -r
df -h "$D" | tail -n 1
echo 1 | sudo tee /proc/sys/kernel/task_delayacct > /dev/null

export RUSTFLAGS="-C target-cpu=x86-64-v3 -C target-feature=+pclmulqdq"
cargo build --release --features rocksdb-bench --bin ycsb > "$O/build.log" 2>&1 || { tail -n 20 "$O/build.log"; exit 100; }
Y=$ROOT/target/release/ycsb

dropcache() { sync; echo 3 | sudo tee /proc/sys/vm/drop_caches > /dev/null; }
put4g() { dd if=/dev/zero of="$D/$1" bs=64K count=65536 conv=fdatasync 2>&1 | tail -n 1; }
get4g() { dd if="$D/$1" of=/dev/null bs=64K 2>&1 | tail -n 1; }

echo "== disk alone, no memory limit: 4 GiB streams"
echo "write: $(put4g a)"
dropcache
echo "read: $(get4g a)"
dropcache
put4g b > "$O/both-w.txt" &
pw=$!
get4g a > "$O/both-r.txt"
wait "$pw"
echo "together, read: $(cat "$O/both-r.txt")"
echo "together, write: $(cat "$O/both-w.txt")"
dropcache
get4g a > "$O/two-1.txt" &
pr=$!
get4g b > "$O/two-2.txt"
wait "$pr"
echo "two reads: $(cat "$O/two-1.txt") | $(cat "$O/two-2.txt")"
rm -f "$D/a" "$D/b"

limited() { # limited <name> <command...>: run it in a fresh cgroup
  local n=$1 g=/sys/fs/cgroup/probe-$1 rc sp
  shift
  sudo mkdir -p "$g"
  echo "$LIMIT" | sudo tee "$g/memory.max" > /dev/null
  echo 0 | sudo tee "$g/memory.swap.max" > /dev/null
  sudo python3 -I "$SAMP" "$O/$n.jsonl" "$g" "$D" &
  sp=$!
  # shellcheck disable=SC2016
  sudo bash -c 'echo $$ > "$1/cgroup.procs" && exec setpriv --reuid "$2" --regid "$3" --init-groups "${@:4}"' \
    _ "$g" "$(id -u)" "$(id -g)" timeout 1500 "$@" > "$O/$n.log" 2>&1
  rc=$?
  sudo kill "$sp"
  wait "$sp" 2> /dev/null
  echo "RUN $n rc $rc peak $(cat "$g/memory.peak") oom_kill $(awk '$1 == "oom_kill" { print $2 }' "$g/memory.events")"
  sudo rmdir "$g"
}

one() { # one <name> <trigger> <workload args> -- <engine args>
  local n=$1 t=$2
  shift 2
  rm -rf "${D:?}"/*
  dropcache
  limited "$n" env "PROBE_TRIG=$t" "$Y" --value-size 100 --seed 1 --records 72000000 --threads 8 --memtable-mib 64 \
    --dir "$D" --json "$O/$n.json" "$@"
  python3 -I - "$n" "$O/$n.json" << 'P' 2>&1 | tail -n 1
import json, sys
d = json.load(open(sys.argv[2])); l = d["load"]; r = d.get("run")
if r: print("READ", sys.argv[1], "%.0f ops/s" % r["ops_per_sec"], r.get("latency"))
else: print("ROW %s load %.0f settle %.0f settled %.0f/s disk written %.1f GB" % (sys.argv[1], l["secs"], d["settle_secs"],
      d["records"] / (l["secs"] + d["settle_secs"]), d["os"]["io_total"]["write_bytes"] / 1e9), l["cpu"]["background_by_thread"])
P
}
L="--engine lsm --compaction-threads 1 --cache-mib 256 --lift-stall-limits"
T3="--engine rocksdb --rocksdb-stats off --rocksdb-tuning t3 --cache-mib 512"
# shellcheck disable=SC2086
{
  one f4 4 --workload fillrandom $L
  one fnever 1000000 --workload fillrandom $L
  one f48 48 --workload fillrandom $L
  one f16 16 --workload fillrandom $L
  one f4t4c8 4 --workload fillrandom --engine lsm --compaction-threads 4 --cache-mib 8 --lift-stall-limits
  one ft3 4 --workload fillrandom $T3
  one c4owed 4 --workload c --no-settle --run-secs 60 $L
  one cneverowed 1000000 --workload c --no-settle --run-secs 60 $L
  one c48owed 48 --workload c --no-settle --run-secs 60 $L
  one c4settled 4 --workload c --run-secs 60 $L
  one ct3owed 4 --workload c --no-settle --run-secs 60 $T3
}
rm -rf "${D:?}"/*
gzip "$O"/*.jsonl
echo finished
