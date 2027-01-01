#!/bin/bash
# Part 1 of plan.md. HEAD_SHA=<fix> bash ab.sh, at a checkout of the fix.
. "$(dirname "$0")/common.sh"
DB=/tmp/ab-db
fail=0
one() { # <round> <first> <build> <workload>
  local n=r$1-$3-$4 pid rc dead=0 x
  local a=(--engine lsm --dir "$DB" --json "$OUT/rows/$n.json")
  case $4 in
    f100) a+=(--workload fillrandom --records 8000000 --value-size 100 --threads 8) ;;
    f1000) a+=(--workload fillrandom --records 1500000 --value-size 1000 --threads 8) ;;
    heavy) a+=(--workload fillrandom --records 16000000 --value-size 100 --threads 8 --memtable-mib 16) ;;
    read) a+=(--workload b --records 1000000 --value-size 1000 --threads 4 --warmup-secs 5 --run-secs 30) ;;
  esac
  rm -rf "$DB"; mkdir -p "$DB"; drop
  "/tmp/target-$3/release/ycsb" "${a[@]}" > "$OUT/logs/$n.log" 2>&1 &
  pid=$!
  while kill -0 "$pid" 2> /dev/null; do
    x=$(find "/proc/$pid/fd" -lname '*.sst (deleted)' 2> /dev/null | wc -l)
    [ "$x" -gt "$dead" ] && dead=$x
    sleep 2
  done
  wait "$pid"; rc=$?
  [ "$rc" = 0 ] || fail=$((fail + 1))
  printf '%s\t%s\t%s\t%s\t%s\t%s\n' "$1" "$2" "$3" "$4" "$rc" "$dead" | tee -a "$OUT/runs.tsv"
}
for r in 1 2 3 4 5 6; do
  if [ $((r % 2)) = 1 ]; then order="base head"; else order="head base"; fi
  for w in f100 f1000 heavy read; do
    for b in $order; do one "$r" "${order%% *}" "$b" "$w"; done
  done
done
rm -rf "$DB"
echo "failed runs: $fail"
exit "$fail"
