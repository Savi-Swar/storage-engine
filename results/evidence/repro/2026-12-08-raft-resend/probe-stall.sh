#!/usr/bin/env bash
# Throwaway probe: does a node's memory grow while its log syncs are stalled?
# Runs the soak with only the stall fault and samples each node once a second.
set -u
S=/tmp/probe-state; rm -rf $S; mkdir -p try-logs/probe
python3 -I scripts/rkv_soak.py --state $S --out try-logs/probe --minutes 3 --seed 11 --segment 0 \
  --keys 2000 --faults stall --quiet-lo 6 --quiet-hi 10 > try-logs/probe/soak.out 2>&1 &
soak=$!
t0=$(date +%s)
while kill -0 $soak 2>/dev/null; do
  line="t $(( $(date +%s) - t0 ))"
  for n in 1 2 3; do
    pid=$(cat $S/cluster/n$n.pid 2>/dev/null || true)
    if [ -n "$pid" ] && [ -r /proc/$pid/status ]; then
      rss=$(awk '/VmRSS/{print $2}' /proc/$pid/status)
      thr=$(awk '/Threads/{print $2}' /proc/$pid/status)
      fds=$(ls /proc/$pid/fd 2>/dev/null | wc -l)
      line="$line | n$n rss_mb $(( ${rss:-0} / 1024 )) thr ${thr:-?} fd $fds"
    fi
  done
  echo "$line"
  sleep 1
done
wait $soak; echo "soak exit $?"
echo "== faults"; cat try-logs/probe/faults.jsonl
echo "== soak output"; tail -n 8 try-logs/probe/soak.out
cp $S/cluster/n*.log try-logs/probe/ 2>/dev/null || true
