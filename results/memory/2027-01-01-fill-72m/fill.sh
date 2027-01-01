#!/bin/bash
# plan.md's job. OUT=<folder> HEAD_SHA=<commit> bash fill.sh, at that commit.
T0=$(date +%s)
# shellcheck source=../2027-01-01-table-handle-fix/common.sh
. "$(dirname "$0")/../2027-01-01-table-handle-fix/common.sh"
[ "$SIZE" = full ] || { echo "void: there is no small size"; exit 97; }
[ "$(df --output=avail -B1G . | tail -1)" -ge 78 ] || { echo "void: under 78 GiB of disk free"; exit 107; }
DB=/tmp/fill-db
BIG=8589934592
SMALL=1610612736
run() { # <name> <build> <limit> <records> [load: stop when the last record is written]
  local n=$1 b=$2 limit=$3 records=$4 until=${5:-end} g=/sys/fs/cgroup/fill-$1 rc pid stopped=0
  rm -rf "$DB"; mkdir -p "$DB"; drop
  sudo -n mkdir "$g" && echo "$limit" | sudo -n tee "$g/memory.max" > /dev/null \
    && echo 0 | sudo -n tee "$g/memory.swap.max" > /dev/null || { echo "void: no cgroup"; exit 108; }
  # shellcheck disable=SC2016,SC2024
  sudo -n bash -c 'echo $$ > "$1/cgroup.procs" && exec setpriv --reuid "$2" --regid "$3" --init-groups "${@:4}"' \
    _ "$g" "$(id -u)" "$(id -g)" timeout 1500 \
    "/tmp/target-$b/release/examples/memgrowth" "$DB/db" "$records" 100 1000 \
    > "$OUT/rows/$n.tsv" 2> "$OUT/rows/$n.err" &
  pid=$!
  # Not `kill -0`: the child is a root sudo, which this user may not signal.
  while [ "$until" = load ] && [ -n "$(jobs -pr)" ]; do
    # Two samples, so the first is a whole line.
    if [ "$(grep -c '^settle' "$OUT/rows/$n.tsv")" -ge 2 ]; then
      stopped=1
      echo 1 | sudo -n tee "$g/cgroup.kill" > /dev/null
      break
    fi
    sleep 1
  done
  wait "$pid"
  rc=$?
  {
    echo "rc $rc"
    echo "build $b"
    echo "stopped_after_load $stopped"
    echo "memory_max $(cat "$g/memory.max")"
    echo "swap_max $(cat "$g/memory.swap.max")"
    echo "memory_peak $(cat "$g/memory.peak")"
    cat "$g/memory.events"
  } > "$OUT/rows/$n.cgroup"
  echo "== $n rc $rc at $(($(date +%s) - T0)) s"; tail -1 "$OUT/rows/$n.tsv"
  sleep 1
  sudo -n rmdir "$g"
  [ "$stopped" = 1 ] || return "$rc"
}
for b in base head; do
  run "try-$b" "$b" "$BIG" 1000000 || { echo "void: the try-out failed"; exit 109; }
done
run try-stop head "$SMALL" 8000000 load
grep -qx "stopped_after_load 1" "$OUT/rows/try-stop.cgroup" || { echo "void: the stop after the load failed"; exit 109; }
fail=0 k=0
for b in base head head base base head; do
  k=$((k + 1))
  run "$k-$b" "$b" "$BIG" 72000000 || fail=$((fail + 1))
done
k=0
for p in "base head" "head base" "base head"; do
  [ $(($(date +%s) - T0)) -lt 5820 ] || { echo "no time for another pair at 1.5 GiB"; break; }
  for b in $p; do
    k=$((k + 1))
    run "small-$k-$b" "$b" "$SMALL" 72000000 load || echo "small-$k-$b failed"
  done
done
rm -rf "$DB"
exit "$fail"
