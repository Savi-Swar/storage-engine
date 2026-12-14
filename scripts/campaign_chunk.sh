#!/usr/bin/env bash
# One chunk of a fault campaign (.github/workflows/campaign.yml runs this
# once per chunk step, and uploads out/<chunk>/ right after it, so a job
# that dies keeps every chunk it finished).
#
# Inputs (env): CHUNK (index), JOB (matrix index), MODE (linear|txn|learner|
# linear-skew|txn-skew|linear-split; learner is register mode under the learner nemesis
# alone, with Raft check-quorum off, the setting under which the nemesis is
# shown to catch a learner confirming a read: docs/jepsen.md; the -skew
# modes add the clock-skew nemesis to the default four, and linear-skew a
# reader pinned to each node, so followers serve reads too; linear-split
# adds the split nemesis to the default four: it splits shard 0 and merges
# it back, with stale clients and a reader pinned to each node),
# CHUNK_SECS, BUDGET_MIN (the job's wall-clock limit), GITHUB_RUN_ID, and
# optionally SEED_BASE, TRACE_MB (each shard replica's trace ring, default
# 128; a node hosts two shards, so twice that per node),
# JEPSEN (the binary) and GITHUB_OUTPUT. State lives
# in out/state/: left (seconds of load still to run), start (epoch seconds
# the job started), work (the directory that holds node data), bad (present
# once a chunk failed).
#
# Outputs: ran=true if the chunk ran; go=true if the next chunk should run.
# The script itself exits 0 so the next upload step still runs; the job's
# last step fails the job if out/state/bad exists.
set -u
: "${GITHUB_OUTPUT:=/dev/null}"
JEPSEN=${JEPSEN:-target/release/jepsen}
TRACE_MB=${TRACE_MB:-128}
# Distinct seeds across campaigns, jobs and chunks: run id, job, chunk.
SEED_BASE=${SEED_BASE:-$(((GITHUB_RUN_ID % 100000) * 100000 + JOB * 1000))}
st=out/state
left=$(cat "$st/left")
elapsed=$(($(date +%s) - $(cat "$st/start")))
# Stop starting chunks when one more could run past the job limit. The
# clock starts after the build; allow 25 min for the build, a chunk's
# start-up and checking, and the uploads.
budget=$((BUDGET_MIN * 60 - 25 * 60 - CHUNK_SECS))
if [ "$left" -le 0 ] || [ -e "$st/bad" ]; then
  echo "go=false" >>"$GITHUB_OUTPUT"
  exit 0
fi
if [ "$elapsed" -gt "$budget" ]; then
  echo "::warning::wall-clock budget reached with $left s of load left"
  echo "go=false" >>"$GITHUB_OUTPUT"
  exit 0
fi

d=$((left < CHUNK_SECS ? left : CHUNK_SECS))
seed=$((SEED_BASE + CHUNK))
c="out/$CHUNK"
w="$(cat "$st/work")/$CHUNK"
mkdir -p "$c" "$w"
echo "ran=true" >>"$GITHUB_OUTPUT"
case "$MODE" in
  txn) flag="--txn" ;;
  learner) flag="--nemesis learner --no-check-quorum" ;;
  linear-skew) flag="--nemesis kill,pause,partition,stall,skew --pinned-readers" ;;
  txn-skew) flag="--txn --nemesis kill,pause,partition,stall,skew" ;;
  linear-split) flag="--nemesis split,kill,pause,partition,stall" ;;
  *) flag="" ;;
esac
mon_from=$(wc -l <out/resources.log 2>/dev/null || echo 0)

# Memory samples in the step's own log every 30 s (the log streams live,
# so it survives a runner that goes down), and a guard: if available memory
# falls under GUARD_MB (default 1024), kill jepsen and its nodes, so the
# chunk fails with its evidence uploaded instead of taking the runner down.
guard() {
  [ -r /proc/meminfo ] || return 0
  local n=0 avail
  while :; do
    avail=$(awk '/MemAvailable/ {print int($2 / 1024)}' /proc/meminfo)
    if [ "$avail" -lt "${GUARD_MB:-1024}" ]; then
      echo "oom-guard: MemAvailable ${avail} MB, killing jepsen and its nodes"
      ps -eo pid,rss,args --sort=-rss | head -8 | cut -c1-160
      echo "MemAvailable ${avail} MB" >"$c/oom_guard"
      pkill -9 -f "$JEPSEN"
      pkill -9 -f 'rkv server'
      return 0
    fi
    if [ $((n % 6)) -eq 0 ]; then
      echo "mem $(date -u +%T) available ${avail} MB; top: $(ps -eo rss=,comm= --sort=-rss | head -3 | awk '{printf "%s %d MB, ", $2, $1 / 1024}')"
    fi
    n=$((n + 1))
    sleep 5
  done
}
guard &
guard_pid=$!

t0=$(date +%s)
# shellcheck disable=SC2086
timeout $((d + 900)) "$JEPSEN" $flag --duration "$d" --seed "$seed" \
  --trace-mb "$TRACE_MB" --save-history --dir "$w" --out "$c" >"$c/log.txt" 2>&1
rc=$?
wall=$(($(date +%s) - t0))
kill "$guard_pid" 2>/dev/null
wait "$guard_pid" 2>/dev/null

# This chunk's resource samples, and each node's peak RSS (VmHWM, the
# kernel's high-water mark, so peaks between samples count too).
tail -n +"$((mon_from + 1))" out/resources.log >"$c/resources.log" 2>/dev/null || true
peak=$(awk '$1 == "rss" { if ($4 > m[$3]) m[$3] = $4 }
  END { s = ""; for (n in m) s = s sprintf("%s\"%s\": %d", (s == "" ? "" : ", "), n, m[n] / 1024); printf "{%s}", s }' "$c/resources.log")

# Written here, where the node check below reads it; printed at the end.
printf '{"chunk": %d, "seed": %d, "duration_s": %d, "exit_code": %d, "wall_s": %d, "peak_rss_mb": %s}\n' \
  "$CHUNK" "$seed" "$d" "$rc" "$wall" "$peak" >"$c/chunk.json"

# Keep node files matching the given find(1) name tests, gzipped.
keep_nodes() {
  mkdir -p "$c/nodes"
  find "$w" -type f \( "$@" \) | while read -r f; do
    rel=${f#"$w"/}
    gzip -6 -c "$f" >"$c/nodes/$(printf '%s' "$rel" | tr / _).gz"
  done
}

if [ "$rc" -eq 0 ] && ! python3 -I "$(dirname "$0")/campaign_node_check.py" --chunk "$c"; then
  # The chunk passed, but a resource sample has a node missing outside
  # the nemesis's kill windows (the summary will list the chunk as
  # invalid). Keep every node's own log: it says whether the node died,
  # and the node data is deleted below.
  keep_nodes -name 'node*.log'
fi
if [ "$rc" -ne 0 ]; then
  # The checker flagged something (or the run failed): keep every node's
  # log and trace ring, the last TRACE_MB MiB of each shard replica's request
  # handling. A run cannot be replayed (the seed fixes the order of the
  # faults, not their timing), so these are what explains it.
  keep_nodes -name 'node*.log' -o -name 'trace.*'
  tail -30 "$c/log.txt"
  if [ "$rc" -eq 4 ]; then
    # Invalid, not failed: a node was down without the nemesis killing it
    # (it never started, or died). Its load does not count; run it again
    # as the next chunk, but stop the job after MAX_INVALID of them.
    n=$(( $(cat "$st/invalid" 2>/dev/null || echo 0) + 1 ))
    echo "$n" >"$st/invalid"
    [ "$n" -ge "${MAX_INVALID:-3}" ] && touch "$st/bad"
  else
    touch "$st/bad"
  fi
fi
gzip -9 "$c/log.txt"
# The client history (register modes; `jepsen --recheck` reads it): kept
# with a chunk that did not pass, dropped with one that did.
for h in "$c"/*.history; do
  [ -e "$h" ] || continue
  if [ "$rc" -ne 0 ]; then gzip -6 "$h"; else rm -f "$h"; fi
done
rm -rf "$w"

# This chunk's nemesis actions, one line in the job log, so they can be
# counted from `gh run view --log` (nemesis_counts.py --log) without
# downloading the artifacts.
python3 -I scripts/nemesis_counts.py --chunk "$c" "$JOB" "$CHUNK" || true
cat "$c/chunk.json"
[ "$rc" -ne 4 ] && left=$((left - d))
echo "$left" >"$st/left"
if { [ "$rc" -eq 0 ] || { [ "$rc" -eq 4 ] && [ ! -e "$st/bad" ]; }; } && [ "$left" -gt 0 ]; then
  echo "go=true" >>"$GITHUB_OUTPUT"
else
  echo "go=false" >>"$GITHUB_OUTPUT"
fi
exit 0
