# One run of the 2,500-seed Raft simulator sweep for the 2026-12-30 campaign rerun
# (prediction.md beside this file). scripts/campaign_rerun.py fills the upper-case fields between double underscores and
# sends the result, gzipped and base64-encoded, as the command of one offload job.
# tests/raft_sim.rs writes its own record line (it has no commit or time); this wrapper
# writes job.json with the commit, the UTC time and the runner next to it.
# Exit code: the test's, 124 if it ran past its limit, 90 if the build failed.
set -u
JOB=__JOB__; D=__DIR__
commit=$(git rev-parse HEAD)
cpu=$(grep -m1 'model name' /proc/cpuinfo | cut -d: -f2 | sed 's/^ *//')
utc0=$(date -u +%FT%TZ); epoch0=$(date +%s)
load0=$(cut -d' ' -f1-3 /proc/loadavg)
mem0=$(awk '/MemAvailable/ {print int($2 / 1024)}' /proc/meminfo)
rustc=$(rustc -V 2>/dev/null)
echo "=====HOST sweep job=$JOB run=${GITHUB_RUN_ID:-} commit=$commit utc=$utc0 kernel=$(uname -r) nproc=$(nproc) cpu=$cpu loadavg=$load0 memavail_mb=$mem0 rustc=$rustc image=${ImageOS:-}/${ImageVersion:-}"
mkdir -p "$OUT/$D"
cargo test --release --test raft_sim --no-run > "$OUT/build.log" 2>&1 || { tail -n 30 "$OUT/build.log"; exit 90; }
build_s=$(( $(date +%s) - epoch0 ))
echo "=====BUILD seconds=$build_s $(tail -n 1 "$OUT/build.log")"
printf '{"github_run_id": "%s", "commit": "%s", "utc_start": "%s", "epoch_start": %d, "kernel": "%s", "nproc": %d, "cpu": "%s", "loadavg_start": "%s", "memavail_mb_start": %d, "rustc": "%s", "image": "%s", "build_seconds": %d}\n' \
  "${GITHUB_RUN_ID:-}" "$commit" "$utc0" "$epoch0" "$(uname -r)" "$(nproc)" "$cpu" "$load0" "$mem0" "$rustc" "${ImageOS:-}/${ImageVersion:-}" "$build_s" > "$OUT/job.json"
echo "=====LOAD utc=$(date -u +%FT%TZ)"
LSM_EVIDENCE_DIR="$OUT/$D" timeout __TIMEOUT__ cargo test --release --test raft_sim -- --ignored --exact thousands_of_seeds --nocapture > "$OUT/sweep.log" 2>&1
rc=$?
tail -n 25 "$OUT/sweep.log"
echo "=====BEGIN raft-sweep.jsonl $D"; cat "$OUT/$D/raft-sweep.jsonl" 2>/dev/null; echo "=====END raft-sweep.jsonl"
echo "=====DONE rc=$rc utc=$(date -u +%FT%TZ) loadavg=$(cut -d' ' -f1-3 /proc/loadavg)"
exit "$rc"
