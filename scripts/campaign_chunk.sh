#!/usr/bin/env bash
# One chunk of a fault campaign (.github/workflows/campaign.yml runs this
# once per chunk step, and uploads out/<chunk>/ right after it, so a job
# that dies keeps every chunk it finished).
#
# Inputs (env): CHUNK (index), JOB (matrix index), MODE (linear|txn),
# CHUNK_SECS, BUDGET_MIN (the job's wall-clock limit), GITHUB_RUN_ID, and
# optionally SEED_BASE, TRACE_MB (each replica's trace ring, default 128),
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
flag=""
[ "$MODE" = txn ] && flag="--txn"
mon_from=$(wc -l <out/resources.log 2>/dev/null || echo 0)

t0=$(date +%s)
# shellcheck disable=SC2086
timeout $((d + 900)) "$JEPSEN" $flag --duration "$d" --seed "$seed" \
  --trace-mb "$TRACE_MB" --dir "$w" --out "$c" >"$c/log.txt" 2>&1
rc=$?
wall=$(($(date +%s) - t0))

# This chunk's resource samples, and each node's peak RSS (VmHWM, the
# kernel's high-water mark, so peaks between samples count too).
tail -n +"$((mon_from + 1))" out/resources.log >"$c/resources.log" 2>/dev/null || true
peak=$(awk '$1 == "rss" { if ($4 > m[$3]) m[$3] = $4 }
  END { s = ""; for (n in m) s = s sprintf("%s\"%s\": %d", (s == "" ? "" : ", "), n, m[n] / 1024); printf "{%s}", s }' "$c/resources.log")

if [ "$rc" -ne 0 ]; then
  # The checker flagged something (or the run failed): keep every node's
  # log and trace ring, the last TRACE_MB MiB of each replica's request
  # handling. A run cannot be replayed (the seed fixes the order of the
  # faults, not their timing), so these are what explains it.
  mkdir -p "$c/nodes"
  find "$w" -type f \( -name 'node*.log' -o -name 'trace.*' \) | while read -r f; do
    rel=${f#"$w"/}
    gzip -6 -c "$f" >"$c/nodes/$(printf '%s' "$rel" | tr / _).gz"
  done
  tail -30 "$c/log.txt"
  touch "$st/bad"
fi
gzip -9 "$c/log.txt"
rm -rf "$w"

printf '{"chunk": %d, "seed": %d, "duration_s": %d, "exit_code": %d, "wall_s": %d, "peak_rss_mb": %s}\n' \
  "$CHUNK" "$seed" "$d" "$rc" "$wall" "$peak" | tee "$c/chunk.json"
left=$((left - d))
echo "$left" >"$st/left"
if [ "$rc" -eq 0 ] && [ "$left" -gt 0 ]; then
  echo "go=true" >>"$GITHUB_OUTPUT"
else
  echo "go=false" >>"$GITHUB_OUTPUT"
fi
exit 0
