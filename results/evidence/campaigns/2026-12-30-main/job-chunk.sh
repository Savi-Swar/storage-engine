# One chunk of the 2026-12-30 campaign rerun (prediction.md beside this file).
# scripts/campaign_rerun.py fills the upper-case fields between double underscores and sends the result, gzipped and
# base64-encoded, as the command of one offload job. It builds the release binaries,
# runs scripts/campaign_chunk.sh unchanged, and copies the chunk's directory to offload's $OUT.
# Exit code: jepsen's (a control: that of scripts/campaign_summary.py --negative-control),
# 90 if the build failed, 97 if the chunk script wrote no chunk.json.
set -u
MODE=__MODE__; JOB=__JOB__; CHUNK=0; SECS=__SECS__; FEATURES="__FEATURES__"; D=__DIR__
export MODE JOB CHUNK SEED_BASE=__SEED__ CHUNK_SECS=$SECS BUDGET_MIN=300 GITHUB_OUTPUT=/dev/null
commit=$(git rev-parse HEAD)
cpu=$(grep -m1 'model name' /proc/cpuinfo | cut -d: -f2 | sed 's/^ *//')
utc0=$(date -u +%FT%TZ); epoch0=$(date +%s)
load0=$(cut -d' ' -f1-3 /proc/loadavg)
mem0=$(awk '/MemAvailable/ {print int($2 / 1024)}' /proc/meminfo)
rustc=$(rustc -V 2>/dev/null)
echo "=====HOST mode=$MODE job=$JOB run=${GITHUB_RUN_ID:-} commit=$commit utc=$utc0 kernel=$(uname -r) nproc=$(nproc) cpu=$cpu loadavg=$load0 memavail_mb=$mem0 rustc=$rustc image=${ImageOS:-}/${ImageVersion:-}"
mkdir -p "$OUT/$D"
# shellcheck disable=SC2086
cargo build --release $FEATURES --bin rkv --bin jepsen > "$OUT/build.log" 2>&1 || { tail -n 30 "$OUT/build.log"; exit 90; }
build_s=$(( $(date +%s) - epoch0 ))
echo "=====BUILD seconds=$build_s $(tail -n 1 "$OUT/build.log")"
printf '{"github_run_id": "%s", "commit": "%s", "utc_start": "%s", "epoch_start": %d, "kernel": "%s", "nproc": %d, "cpu": "%s", "loadavg_start": "%s", "memavail_mb_start": %d, "rustc": "%s", "image": "%s", "build_seconds": %d}\n' \
  "${GITHUB_RUN_ID:-}" "$commit" "$utc0" "$epoch0" "$(uname -r)" "$(nproc)" "$cpu" "$load0" "$mem0" "$rustc" "${ImageOS:-}/${ImageVersion:-}" "$build_s" > "$OUT/job.json"
# State, work disk and monitor, as the set-up step of .github/workflows/campaign.yml:
# node data goes on whichever of / and /mnt has more free space.
mkdir -p out/state "$HOME/campaign"
echo "$SECS" > out/state/left
date +%s > out/state/start
sudo mkdir -p /mnt/campaign && sudo chown "$(id -un)" /mnt/campaign
free_root=$(df --output=avail -k "$HOME/campaign" | tail -n 1)
free_mnt=$(df --output=avail -k /mnt/campaign | tail -n 1)
if [ "${free_mnt:-0}" -gt "${free_root:-0}" ]; then echo /mnt/campaign; else echo "$HOME/campaign"; fi > out/state/work
bash scripts/campaign_monitor.sh > /dev/null 2>&1 &
mon=$!
# The monitor's first sample is taken before the chunk reads where its own samples begin.
sleep 2
__EXPORT_BREAK__
echo "=====LOAD utc=$(date -u +%FT%TZ) work=$(cat out/state/work)"
bash scripts/campaign_chunk.sh
kill "$mon" 2>/dev/null
c=out/$CHUNK
if [ -f "$c/chunk.json" ]; then
  cp -R "$c/." "$OUT/$D/"
  echo "=====BEGIN chunk.json $D"; cat "$c/chunk.json"; echo "=====END chunk.json"
  for f in "$c"/[0-9]*.json; do
    [ -e "$f" ] || continue
    echo "=====BEGIN report $D/$(basename "$f") sha256=$(sha256sum "$f" | cut -d' ' -f1)"; cat "$f"; echo; echo "=====END report"
  done
  echo "=====BEGIN resources.log $D"; cat "$c/resources.log"; echo "=====END resources.log"
  rc=$(sed -n -E 's/.*"exit_code": (-?[0-9]+).*/\1/p' "$c/chunk.json")
else
  echo "=====NO chunk.json: the chunk script wrote no verdict"
  rc=97
fi
__AFTER__
echo "=====DONE rc=${rc:-97} utc=$(date -u +%FT%TZ) left_s=$(cat out/state/left 2>/dev/null) loadavg=$(cut -d' ' -f1-3 /proc/loadavg)"
exit "${rc:-97}"
