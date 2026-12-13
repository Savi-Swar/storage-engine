#!/bin/bash
# p99, orders and the commit variables are read through eval.
# shellcheck disable=SC2034,SC2154
# Gate run before every smoke dispatch and after every edit of bcs.sh:
# bash -n, shellcheck with no warnings, the three SHAs filled in, the class
# gate on made-up rows, the order's balance over three arms, the arm-to-
# commit and arm-to-shards lookups, the probe syntax, and the shared
# profile helpers' own tests.
set -euo pipefail
tmp=$(mktemp -d); trap 'rm -rf "$tmp"' EXIT
here=$(cd "$(dirname "$0")" && pwd)
root=$(cd "$here/../../.." && pwd)
f=$here/bcs.sh
bash -n "$f"
(cd "$root" && shellcheck -s bash -S warning -x "$f")
for v in BASE S64 S256; do
  grep -q "^$v=[0-9a-f]\{40\}$" "$f" || { echo "check: $v SHA not filled in"; exit 1; }
  if grep -q "^$v=0\{40\}$" "$f"; then echo "check: $v SHA is the placeholder"; exit 1; fi
done
[ "$(grep -E '^(BASE|S64|S256)=' "$f" | cut -d= -f2 | sort -u | wc -l | tr -d ' ')" = 3 ] || { echo "check: two arms share a SHA"; exit 1; }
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
# the three arms; each arm before each other arm in exactly 4 of 8 rounds.
eval "$(grep -E '^orders=' "$f")"
eval "$(grep -E '^ARMS=' "$f")"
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
BASE=b S64=s S256=t
[ "$(for arm in $ARMS; do commit_of "$arm"; done | tr -d '\n')" = bst ] || { echo "check: commit_of is wrong"; exit 1; }
[ "$(for arm in $ARMS; do shards_of "$arm"; done | tr '\n' ' ')" = "16 64 256 " ] || { echo "check: shards_of is wrong"; exit 1; }
if commit_of rocks 2>/dev/null; then echo "check: commit_of accepted an unknown arm"; exit 1; fi
if shards_of rocks 2>/dev/null; then echo "check: shards_of accepted an unknown arm"; exit 1; fi
"$root/scripts/profile/check.sh" | tail -n 1 | grep -q '^profile check OK' || { echo "check: scripts/profile/check.sh"; exit 1; }
echo "check OK: bash -n, shellcheck, three SHAs, class gate, order balance, arm lookups, probes, profile helpers"
