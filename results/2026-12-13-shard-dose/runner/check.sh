#!/bin/bash
# p99, orders and the commit variables are read through eval.
# shellcheck disable=SC2034,SC2154
# Gate run before every smoke dispatch and after every edit of dose.sh:
# bash -n, shellcheck with no warnings, the six SHAs filled in, the class
# gate on made-up rows, the order's balance over six arms, the arm-to-
# commit and arm-to-shards lookups, the probe syntax (lock waits, switch-
# outs, wake-to-run), the E pass's flags, and the shared profile helpers'
# own tests.
set -euo pipefail
tmp=$(mktemp -d); trap 'rm -rf "$tmp"' EXIT
here=$(cd "$(dirname "$0")" && pwd)
root=$(cd "$here/../../.." && pwd)
f=$here/dose.sh
bash -n "$f"
(cd "$root" && shellcheck -s bash -S warning -x "$f")
for v in BASE S16 S32 S48 S64 ROCKS; do
  grep -q "^$v=[0-9a-f]\{40\}$" "$f" || { echo "check: $v SHA not filled in"; exit 1; }
  if grep -q "^$v=0\{40\}$" "$f"; then echo "check: $v SHA is the placeholder"; exit 1; fi
done
[ "$(grep -E '^(BASE|S16|S32|S48|S64|ROCKS)=' "$f" | cut -d= -f2 | sort -u | wc -l | tr -d ' ')" = 6 ] || { echo "check: two arms share a SHA"; exit 1; }
# Class gate: the two python3 one-liners from the script, on made-up rows.
gate=$(grep -o 'python3 -I -c "import sys; p=float.*" "\$p99"' "$f")
row=$(grep -o "python3 -I -c \"import json,sys; d=json.loads.*\")" "$f" | sed 's/)$//')
for want in "130.5 tail" "20.1 notail" "60 neither" "80 tail" "40 neither"; do
  set -- $want
  echo "{\"workload\":\"c\",\"threads\":8,\"run\":{\"per_op\":{\"read\":{\"p99_us\":$1}}}}" > "$tmp/row"
  p99=$(eval "$row" < "$tmp/row")
  got=$(eval "$gate")
  [ "$got" = "$2" ] || { echo "check: p99 $1 gave class $got, not $2"; exit 1; }
done
echo '{"workload":"e","threads":8,"run":{"per_op":{"read":{"p99_us":1}}}}' > "$tmp/row"
if (eval "$row" < "$tmp/row") 2>/dev/null; then echo "check: a non-C row passed"; exit 1; fi
# C runs first in each round, so the gate reads main's round-1 C row.
grep -q '^conds=(c ' "$f" || { echo "check: C is not first in conds"; exit 1; }
# bpftrace needs a space between a probe and its /filter/ (smoke 49007136686).
if grep -nE '\{(pl|sd)\}/' "$f"; then echo "check: a probe runs into its filter"; exit 1; fi
# A preempted task reports TASK_REPORT_MAX (0x100), not 0: mask the sleep bits.
grep -qF '(args.prev_state & 0xff) == 0' "$f" || { echo "check: the preemption filter does not mask prev_state"; exit 1; }
# A switch-out inside sched_yield is a yield, not a preemption.
for p in 'tracepoint:syscalls:sys_enter_sched_yield /pid == $pid/ { @iy[tid] = 1; }' 'tracepoint:syscalls:sys_exit_sched_yield /pid == $pid/ { delete(@iy[tid]); }' '@ky[args.prev_pid] = @iy[args.prev_pid];'; do
  grep -qF "$p" "$f" || { echo "check: yield probe missing: $p"; exit 1; }
done
# Order: main first in round 1 (the gate); every round a permutation of
# the six arms; each arm before each other arm in exactly 4 of 8 rounds.
eval "$(grep -E '^orders=' "$f")"
eval "$(grep -E '^ARMS=' "$f")"
eval "$(grep -E '^LSM_ARMS=' "$f")"
[ "$ARMS" = "$LSM_ARMS rocks" ] || { echo "check: LSM_ARMS is not ARMS without rocks"; exit 1; }
[ "${#orders[@]}" = 9 ] || { echo "check: ${#orders[@]} entries in orders"; exit 1; }
[ "${orders[1]%% *}" = base ] || { echo "check: main is not first in round 1"; exit 1; }
python3 -I -c '
import itertools, sys
arms = sys.argv[1].split()
seqs = [s.split() for s in sys.argv[2:]]
assert len(seqs) == 8, seqs
assert all(sorted(s) == sorted(arms) for s in seqs), seqs
for a, b in itertools.permutations(arms, 2):
    n = sum(s.index(a) < s.index(b) for s in seqs)
    assert n == 4, (a, b, n)
' "$ARMS" "${orders[@]:1}" || { echo "check: order balance"; exit 1; }
# Arm name to commit and to block-cache shards, as the script looks them up.
eval "$(sed -n '/^commit_of() {$/,/^}$/p' "$f")"
eval "$(sed -n '/^shards_of() {$/,/^}$/p' "$f")"
eval "$(sed -n '/^engine_of() {$/,/^}$/p' "$f")"
BASE=b S16=s S32=t S48=u S64=v ROCKS=w
[ "$(for arm in $ARMS; do commit_of "$arm"; done | tr -d '\n')" = bstuvw ] || { echo "check: commit_of is wrong"; exit 1; }
[ "$(for arm in $LSM_ARMS; do shards_of "$arm"; done | tr '\n' ' ')" = "16 16 32 48 64 " ] || { echo "check: shards_of is wrong"; exit 1; }
if commit_of xyz 2>/dev/null; then echo "check: commit_of accepted an unknown arm"; exit 1; fi
if shards_of rocks 2>/dev/null; then echo "check: shards_of gave the RocksDB arm a shard count"; exit 1; fi
if engine_of xyz 2>/dev/null; then echo "check: engine_of accepted an unknown arm"; exit 1; fi
[ "$(engine_of rocks)" = "--engine rocksdb --rocksdb-stats off" ] || { echo "check: the RocksDB arm's engine flags"; exit 1; }
for arm in $LSM_ARMS; do [ "$(engine_of "$arm")" = "--engine lsm" ] || { echo "check: engine_of $arm"; exit 1; }; done
# Six arms, six distinct binaries.
grep -qF "| sort -u | wc -l)\" = 6 ] || { echo \"PIPELINE FAILED: two arms built the same binary\"" "$f" || { echo "check: the distinct-binary count is not 6"; exit 1; }
# Each row must record an emptied L0, RocksDB's included.
grep -qF 'assert d['"'"'settle_l0_empty'"'"'] is True' "$f" || { echo "check: no L0 check after each run"; exit 1; }
grep -qF '"bin/ycsb-$arm" $e --settle-l0-empty' "$f" || { echo "check: a timed run does not use its arm's engine flags"; exit 1; }
"$root/scripts/profile/check.sh" | tail -n 1 | grep -q '^profile check OK: .*wake.py' || { echo "check: scripts/profile/check.sh"; exit 1; }
# Wake-to-run: the write-path marker, the harness's threads, the wake-up
# and the switch-in; and a stop if the write-path probe is not found.
for p in '${wr} /pid == $pid/ { @inw[tid] = 1; @wo = count(); }' \
  '${wr/uprobe:/uretprobe:} /pid == $pid/ { delete(@inw[tid]); }' \
  'tracepoint:sched:sched_switch /pid == $pid/ { @mine[tid] = 1; }' \
  'tracepoint:sched:sched_wakeup /@mine[args.pid]/ { @wk[args.pid] = nsecs; @kw[args.pid] = @inw[args.pid]; }' \
  'tracepoint:sched:sched_switch /@wk[args.next_pid]/' \
  '[ -n "$wr" ] || { echo "PIPELINE FAILED: no <LsmStore as Store>::put in $arm"; exit 1; }' \
  'wr=$(sudo "$BT" -l "uprobe:$bin:*8LsmStore*5Store3put" | head -n 1)'; do
  grep -qF "$p" "$f" || { echo "check: wake probe missing: $p"; exit 1; }
done
# E writes: its pass gives the writes flags to runphase.py, waits.py and
# wake.py; C's pass gives none. The two passes are as the prediction says.
for p in 'if [[ $wl != c ]]; then wflag=--writes-ok; kflag=--writes; fi' \
  '"out/waits-$lab.out" $wflag > "out/ops-$lab.txt"' \
  'scripts/profile/waits.py "$lab" "out/waits-$lab.out" "$ops" $wflag' \
  'scripts/profile/wake.py "$lab" "out/waits-$lab.out" "$ops" $kflag' \
  'for arm in $LSM_ARMS; do' \
  '  prof "$arm" c 30000000 10 "$arm"' \
  '  prof "$arm" e 1000000 "$WINE" "${arm}_e"'; do
  grep -qF -- "$p" "$f" || { echo "check: E pass line missing: $p"; exit 1; }
done
echo "check OK: bash -n, shellcheck, six SHAs, class gate, order balance, arm lookups, probes, wake probes, E flags, profile helpers"
