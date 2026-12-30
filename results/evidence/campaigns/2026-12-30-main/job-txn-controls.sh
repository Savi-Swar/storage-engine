# The plain-txn negative controls for the 2026-12-30 campaign rerun (prediction.md beside
# this file): scripts/negative-controls.sh unchanged, as one offload job.
# scripts/campaign_rerun.py fills the upper-case fields between double underscores and sends the result, gzipped and
# base64-encoded, as the job's command. Exit code: the script's.
set -u
JOB=__JOB__; SECS=__SECS__; D=__DIR__
commit=$(git rev-parse HEAD)
cpu=$(grep -m1 'model name' /proc/cpuinfo | cut -d: -f2 | sed 's/^ *//')
utc0=$(date -u +%FT%TZ); epoch0=$(date +%s)
load0=$(cut -d' ' -f1-3 /proc/loadavg)
mem0=$(awk '/MemAvailable/ {print int($2 / 1024)}' /proc/meminfo)
rustc=$(rustc -V 2>/dev/null)
echo "=====HOST txn-controls job=$JOB run=${GITHUB_RUN_ID:-} commit=$commit utc=$utc0 kernel=$(uname -r) nproc=$(nproc) cpu=$cpu loadavg=$load0 memavail_mb=$mem0 rustc=$rustc image=${ImageOS:-}/${ImageVersion:-}"
mkdir -p "$OUT/$D"
printf '{"github_run_id": "%s", "commit": "%s", "utc_start": "%s", "epoch_start": %d, "kernel": "%s", "nproc": %d, "cpu": "%s", "loadavg_start": "%s", "memavail_mb_start": %d, "rustc": "%s", "image": "%s", "build_seconds": %d}\n' \
  "${GITHUB_RUN_ID:-}" "$commit" "$utc0" "$epoch0" "$(uname -r)" "$(nproc)" "$cpu" "$load0" "$mem0" "$rustc" "${ImageOS:-}/${ImageVersion:-}" 0 > "$OUT/job.json"
files="results/evidence/jepsen-txn/negative-ignore-locks.json results/evidence/jepsen-txn/negative-no-first-committer-wins.json results/evidence/jepsen/negative-learner-read-quorum.json"
# The copies committed from an earlier run must not stand in for this run's.
# shellcheck disable=SC2086
rm -f $files
echo "=====LOAD utc=$(date -u +%FT%TZ)"
bash scripts/negative-controls.sh "$SECS" > "$OUT/negative-controls.log" 2>&1
rc=$?
tail -n 40 "$OUT/negative-controls.log"
for f in $files; do
  [ -f "$f" ] || continue
  cp "$f" "$OUT/$D/"
  echo "=====BEGIN report $D/$(basename "$f") sha256=$(sha256sum "$f" | cut -d' ' -f1)"; cat "$f"; echo; echo "=====END report"
done
echo "=====DONE rc=$rc utc=$(date -u +%FT%TZ) loadavg=$(cut -d' ' -f1-3 /proc/loadavg)"
exit "$rc"
