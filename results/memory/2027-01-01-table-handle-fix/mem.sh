#!/bin/bash
# Part 2 of plan.md. HEAD_SHA=<fix> bash mem.sh, at a checkout of the fix.
. "$(dirname "$0")/common.sh"
LIMIT=1610612736
DB=/tmp/mem-db
RECORDS=72000000
[ "$SIZE" = full ] || RECORDS=8000000
run() { # <name> <build> [VAR=value]
  local n=$1 b=$2 g=/sys/fs/cgroup/mem-$1 rc
  shift 2
  rm -rf "$DB"; mkdir -p "$DB"; drop
  sudo -n mkdir "$g" && echo "$LIMIT" | sudo -n tee "$g/memory.max" > /dev/null \
    && echo 0 | sudo -n tee "$g/memory.swap.max" > /dev/null || { echo "void: no cgroup"; exit 108; }
  # shellcheck disable=SC2016
  sudo -n bash -c 'echo $$ > "$1/cgroup.procs" && exec setpriv --reuid "$2" --regid "$3" --init-groups "${@:4}"' \
    _ "$g" "$(id -u)" "$(id -g)" env "$@" timeout 2400 \
    "/tmp/target-$b/release/examples/memgrowth" "$DB/db" "$RECORDS" 100 1000 \
    > "$OUT/rows/$n.tsv" 2> "$OUT/logs/$n.err"
  rc=$?
  {
    echo "rc $rc"
    echo "memory_max $(cat "$g/memory.max")"
    echo "swap_max $(cat "$g/memory.swap.max")"
    echo "memory_peak $(cat "$g/memory.peak")"
    cat "$g/memory.events"
  } > "$OUT/rows/$n.cgroup"
  echo "== $n rc $rc"; cat "$OUT/rows/$n.cgroup"; tail -2 "$OUT/rows/$n.tsv"
  sudo -n rmdir "$g"
}
run head head
run base base
run head-one-arena head MALLOC_ARENA_MAX=1
rm -rf "$DB"
