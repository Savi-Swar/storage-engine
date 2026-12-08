#!/bin/bash
# Paired A/B of two ycsb builds (a = new, b = old) on the write path, plus
# optional profiles. Not a timing slot: run it under ~/Projects/bin/guarded
# (GUARDED_NO_BG=1 keeps it off the E-cores when no lock is held). Every run
# records the machine's state before and after it (state.jsonl), so runs
# with foreign CPU or a high start load are flagged by the summary scripts.
#
# usage: A_SHA=<full sha> B_SHA=<full sha> scripts/fillprofile.sh <ycsb a> <ycsb b> <out dir> <data dir> [rounds] [profile reps] [ycsb rounds]
#   (each ycsb built with --features rocksdb-bench at the commit named)
#   rounds        A/B rounds of fillseq and fillrandom, 100 B, 8M records:
#                 b and a lsm in alternating order, then RocksDB (build a)
#                 as the drift control (default 6)
#   profile reps  `sample`d fillseq 100 B runs per build and engine (default 0)
#   ycsb rounds   rounds of YCSB A-F, 1M x 1000 B, a and b alternating (default 0)
#   R0=<n>        number rounds from n+1, to add rounds to an earlier run's OUT
#   C=<ycsb> C_SHA=<sha>  a third build, `c`, run in every A/B and YCSB round
#                 (this engine only), with a, b and c in rotating order
# Output: ab.jsonl, prof.jsonl, y<round>-<build>-lsm.ycsb.jsonl, state.jsonl,
# run.log, *.sample.txt.
# Summaries: scripts/fillprofile_ab.py, scripts/fillprofile_ycsb.py,
# scripts/sample_stacks.py + scripts/fillprofile_breakdown.py.
set -u
A=$1 B=$2 OUT=$3 D=$4 ROUNDS=${5:-6} PREPS=${6:-0} YROUNDS=${7:-0} R0=${R0:-0}
mkdir -p "$OUT"
exec > >(tee -a "$OUT/run.log") 2>&1
C=${C:-}
bin() { case $1 in a) echo "$A" ;; c) echo "$C" ;; *) echo "$B" ;; esac; }
: "${A_SHA:?set A_SHA}" "${B_SHA:?set B_SHA}"
[ -z "$C" ] || : "${C_SHA:?set C_SHA with C}"
sha() { case $1 in a) echo "$A_SHA" ;; c) echo "$C_SHA" ;; *) echo "$B_SHA" ;; esac; }
state() { # $1 tag $2 phase
  python3 -I - "$1" "$2" >> "$OUT/state.jsonl" <<'PY'
import json, subprocess, sys, time
sh = lambda c: subprocess.run(c, shell=True, capture_output=True, text=True).stdout.strip()
pg = int(sh("sysctl -n hw.pagesize"))
comp = sh("vm_stat | awk '/occupied by compressor/ {gsub(\"\\\\.\",\"\",$5); print $5}'")
print(json.dumps({"tag": sys.argv[1], "phase": sys.argv[2], "t": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
  "load1": float(sh("sysctl -n vm.loadavg").strip("{} ").split()[0]),
  "compressor_mb": int(comp) * pg // 2**20 if comp.isdigit() else None,
  "free_pct": sh("memory_pressure | awk -F': ' '/free percentage/ {print $2}'"),
  "swap": sh("sysctl -n vm.swapusage"),
  "on_ac": "AC Power" in sh("pmset -g batt | head -1"),
  "waketime": sh("sysctl -n kern.waketime"),
  "busy": [l for l in sh("ps -A -o %cpu=,rss=,comm= -r | head -8").splitlines() if float(l.split()[0]) > 50 or int(l.split()[1]) > 1048576]}))
PY
}
cool() { for _ in $(seq 1 18); do l=$(sysctl -n vm.loadavg | awk '{print $2}'); awk -v l="$l" 'BEGIN{exit !(l<=3.0)}' && return; sleep 5; done; }
run() { # $1 build $2 engine $3 workload $4 profiled $5 tag
  local b=$1 eng=$2 wl=$3 prof=$4 tag=$5 js=$OUT/ab.jsonl args
  rm -rf "$D"; mkdir -p "$D"; cool; state "$tag" before
  echo "== $(date -u +%H:%M:%SZ) $tag ($b $(sha $b | cut -c1-7) $eng $wl profiled=$prof)"
  case $wl in
    ycsb) js=$OUT/$tag.ycsb.jsonl; args="--workload all --records 1000000 --ops 1000000 --value-size 1000" ;;
    *) [ "$prof" = 1 ] && js=$OUT/prof.jsonl; args="--workload $wl --records 8000000 --value-size 100" ;;
  esac
  BENCH_COMMIT=$(sha $b) "$(bin $b)" --engine "$eng" $args --threads 8 --seed 1 --dir "$D" --json "$js" > "$OUT/$tag.log" 2>&1 &
  local pid=$!
  if [ "$prof" = 1 ]; then sleep 3; sample $pid 12 1 -mayDie -file "$OUT/$tag.sample.txt" > /dev/null 2>&1; fi
  wait $pid; local rc=$?
  state "$tag" after
  echo "   rc=$rc $(grep -h 'writes/s' "$OUT/$tag.log" | head -1)"
  [ $rc = 0 ] || exit 4
}
echo "== start $(date -u +%H:%M:%SZ)"
for ((r = 1; r <= PREPS; r++)); do  # not seq: BSD `seq 1 0` prints 1 and 0
  if [ $((r % 2)) = 1 ]; then order="b-lsm a-lsm a-rocksdb b-rocksdb"; else order="b-rocksdb a-rocksdb a-lsm b-lsm"; fi
  for x in $order; do run "${x%%-*}" "${x#*-}" fillseq 1 "p$r-$x"; done
done
# With a third build: b, a and c rotate one place each round; RocksDB comes
# first in even rounds and last in odd ones.
rot() { # $1 round: "b a c" rotated by round mod 3
  local x=(b a c) k=$(($1 % 3))
  echo "${x[@]:k} ${x[@]:0:k}"
}
for ((r = R0 + 1; r <= R0 + ROUNDS; r++)); do  # not seq: BSD `seq 1 0` prints 1 and 0
  for wl in fillseq fillrandom; do
    if [ -n "$C" ]; then
      [ $((r % 2)) = 0 ] && run a rocksdb $wl 0 "ab$r-$wl-a-rocksdb"
      for x in $(rot $r); do run $x lsm $wl 0 "ab$r-$wl-$x-lsm"; done
      [ $((r % 2)) = 1 ] && run a rocksdb $wl 0 "ab$r-$wl-a-rocksdb"
    elif [ $((r % 2)) = 1 ]; then
      run b lsm $wl 0 "ab$r-$wl-b-lsm"; run a lsm $wl 0 "ab$r-$wl-a-lsm"; run a rocksdb $wl 0 "ab$r-$wl-a-rocksdb"
    else
      run a rocksdb $wl 0 "ab$r-$wl-a-rocksdb"; run a lsm $wl 0 "ab$r-$wl-a-lsm"; run b lsm $wl 0 "ab$r-$wl-b-lsm"
    fi
  done
done
for ((r = R0 + 1; r <= R0 + YROUNDS; r++)); do  # not seq: BSD `seq 1 0` prints 1 and 0
  if [ -n "$C" ]; then order=$(rot $r); elif [ $((r % 2)) = 1 ]; then order="b a"; else order="a b"; fi
  for x in $order; do run "$x" lsm ycsb 0 "y$r-$x-lsm"; done
done
rm -rf "$D"
echo "== done $(date -u +%H:%M:%SZ)"
