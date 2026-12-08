#!/usr/bin/env bash
# Samples a campaign runner's resources every INTERVAL seconds (default 60)
# into out/resources.log until killed: disk (df -h on / and the work disk),
# memory (free -m), and one line per running rkv node:
#   rss <epoch> <node id> <VmHWM kB> <VmRSS kB>
# VmHWM is the node's peak RSS so far, so a spike between samples counts.
set -u
INTERVAL=${INTERVAL:-60}
work=$(cat out/state/work)
while :; do
  now=$(date +%s)
  {
    echo "== $now $(date -u +%FT%TZ)"
    df -h / "$work" | sed 's/^/df /'
    free -m | sed 's/^/free /'
    for p in $(pgrep -f 'rkv server' || true); do
      id=$(tr '\0' ' ' <"/proc/$p/cmdline" 2>/dev/null | sed -n 's/.*--id \([0-9]*\).*/\1/p')
      hwm=$(awk '/^VmHWM/ {print $2}' "/proc/$p/status" 2>/dev/null)
      rss=$(awk '/^VmRSS/ {print $2}' "/proc/$p/status" 2>/dev/null)
      [ -n "$id" ] && [ -n "$hwm" ] && echo "rss $now n$id $hwm ${rss:-0}"
    done
  } >>out/resources.log
  sleep "$INTERVAL"
done
