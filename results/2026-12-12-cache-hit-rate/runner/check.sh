#!/bin/bash
# arm, w0, w1 and WIN are read by the sourced report snippets.
# shellcheck disable=SC2034
# Gate run before every smoke dispatch and after every edit of hit.sh:
# bash -n, shellcheck with no warnings, and both report snippets run on
# made-up inputs (one passing case each, and a run shorter than its
# window, which must stop the script).
set -euo pipefail
here=$(cd "$(dirname "$0")" && pwd)
f=$here/hit.sh
bash -n "$f"
shellcheck -s bash -S warning "$f"
t=$(mktemp -d); trap 'rm -rf "$t"' EXIT
cd "$t"; mkdir out
# The syscall report: the python3 -c block that starts with "import json, re, sys".
awk '/^  python3 -I -c "$/{buf=$0; inb=1; next} inb==1{ if ($0 ~ /^import json, re, sys$/) {print buf; inb=2} else {inb=0} } inb==2{print} inb==2 && /^" \$arm \$w0 \$w1 \$WIN$/{exit}' "$f" > sc.sh
[ "$(wc -l < sc.sh)" -gt 5 ] || { echo "check: syscall report not found"; exit 1; }
printf 'SYSCALL                   COUNT\nfutex                    123456\nsched_yield              654321\n' > out/sc-base.counts
echo '{"run":{"ops_per_sec":1200000,"secs":25.0,"per_op":{"read":{"p99_us":90.1}}}}' > out/sc-base.jsonl
# 3 s to compile and attach before the 10-second trace: ops count the trace only.
out=$(arm=base WIN=10 w1=$(date +%s.%N); w0=$(python3 -c "print($w1 - 13)"); source ./sc.sh)
[[ $out == "SYSCALLS arm=base window_s=10.0 attach_s=3.0 ops_in_window=12000000 futex_per_kop=10.29 sched_yield_per_kop=54.53 "* ]] || { echo "check: syscall report gave: $out"; exit 1; }
echo '{"run":{"ops_per_sec":1200000,"secs":14.0,"per_op":{"read":{"p99_us":90.1}}}}' > out/sc-base.jsonl
if (arm=base WIN=10 w1=$(date +%s.%N); w0=$(python3 -c "print($w1 - 13)"); source ./sc.sh) > short.log 2>&1; then echo "check: a short run passed the window check"; exit 1; fi
grep -q "PIPELINE FAILED: run phase 14.0 s shorter than the window" short.log
# The hit report: the hitline function.
sed -n '/^hitline() {$/,/^}$/p' "$f" > hit.sh
echo '{"workload":"c","seed":1,"load":{"engine_stats_after_settle":{"block_cache_hits":10,"block_cache_misses":5}},"engine_stats":{"block_cache_hits":810,"block_cache_misses":205},"run":{"per_op":{"read":{"count":1000,"p99_us":99.5}}}}' > one.jsonl
out=$(source ./hit.sh; hitline one.jsonl)
[[ $out == "HIT wl=c seed=1 hits=800 misses=200 hit_rate=0.8000 lookups_per_read=1.00 misses_per_read=0.200 p99_read=99.5" ]] || { echo "check: hit report gave: $out"; exit 1; }
echo "check OK: bash -n, shellcheck, syscall report (pass and short-run stop), hit report"
