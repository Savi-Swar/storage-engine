#!/bin/bash
# Driver for the amp-20 retry's scored jobs (prediction.md, "Runners and
# jobs"): the 12 jobs at one commit, in the order A1, F1, ... A6, F6, up to
# WIDTH in flight, then one second attempt for each job that did not finish
# all 10 runs. Collects each job's folder as the runner left it, plus
# job_rc.txt (offload's exit code) and offload_run.txt (the Actions job's
# labels and runner, from the API).
#
# usage: dispatch.sh <full commit SHA> <scored dir>
set -u
SHA=${1:?full commit SHA}; OUT=${2:?scored dir}; WIDTH=${WIDTH:-4}
OFFLOAD=~/Projects/bin/offload
mkdir -p "$OUT"
log() { echo "$(date -u +%H:%M:%SZ) $*" >> "$OUT/dispatch.log"; }

one() {
  local name=$1 wl=$2 idx=$3 d="$OUT/$1" id rc lines label
  mkdir -p "$d"
  log "dispatch $name (wl $wl index $idx) at $SHA"
  OFFLOAD_CAP_WAIT=300 "$OFFLOAD" -t 45 -n Savi-Swar/storage-engine "$SHA" \
    "WL=$wl JOB=$idx bash results/amp-20/2026-12-24-retry/job.sh" > "$d/dispatch.txt" 2>&1
  rc=$?
  id=$(grep -o 'runs/[0-9]*' "$d/dispatch.txt" | head -n 1 | cut -d/ -f2)
  if [ "$rc" != 0 ] || [ -z "$id" ]; then
    log "$name: not dispatched, offload rc $rc: $(tail -n 1 "$d/dispatch.txt")"
    echo "not dispatched ($rc)" > "$d/job_rc.txt"
    return
  fi
  log "$name: run $id"
  "$OFFLOAD" wait "$id" > "$d/wait.txt" 2>&1
  rc=$?
  echo "$rc" > "$d/job_rc.txt"
  if ! cp -R ~/Projects/.offload/"$id"/offload-*/. "$d/" 2>> "$d/wait.txt"; then
    log "$name: no result folder for run $id"
  fi
  {
    echo "offload run $id https://github.com/Savi-Swar/offload/actions/runs/$id"
    timeout 60 gh api "repos/Savi-Swar/offload/actions/runs/$id/jobs" --jq \
      '.jobs[] | "job \(.id) labels \(.labels | join(",")) runner \(.runner_name) started \(.started_at) completed \(.completed_at)"'
  } > "$d/offload_run.txt" 2>> "$d/wait.txt"
  lines=$(wc -l < "$d/runs.tsv" 2>/dev/null | tr -d ' ')
  label=$(grep -o 'labels [^ ]*' "$d/offload_run.txt" | head -n 1 | cut -d' ' -f2)
  log "$name: offload rc $rc, run $id, ${lines:-no} lines in runs.tsv, ${label:-label unread}"
}

finished() { [ "$(cat "$OUT/$1/job_rc.txt" 2>/dev/null)" = 0 ] && [ "$(wc -l < "$OUT/$1/runs.tsv" 2>/dev/null | tr -d ' ')" = 11 ]; }

batch() {
  # stdin: lines "name wl idx"; at most WIDTH running at once, started in order.
  local name wl idx
  while read -r name wl idx; do
    while [ "$(jobs -rp | wc -l | tr -d ' ')" -ge "$WIDTH" ]; do sleep 20; done
    one "$name" "$wl" "$idx" < /dev/null &
    sleep 25
  done
  wait
}

log "start: 12 jobs at $SHA, up to $WIDTH in flight"
for i in 1 2 3 4 5 6; do echo "a-$i a $i"; echo "f-$i f $i"; done | batch
again=""
for i in 1 2 3 4 5 6; do
  for wl in a f; do
    finished "$wl-$i" || { log "$wl-$i did not finish all 10 runs: second attempt"; again="$again$wl-$i-2 $wl $i
"; }
  done
done
[ -n "$again" ] && printf '%s' "$again" | batch
log "done"
