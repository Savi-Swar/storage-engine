#!/bin/bash
# p99, orders and the commit variables are read through eval.
# shellcheck disable=SC2034,SC2154
# Gate run before every smoke dispatch and after every edit of tcs.sh:
# bash -n, shellcheck with no warnings, the candidate SHA filled in, the
# class gate on made-up rows, the ABBA order's balance, the arm-to-commit
# lookup, the probe syntax, and the shared profile helpers' own tests.
set -euo pipefail
tmp=$(mktemp -d); trap 'rm -rf "$tmp"' EXIT
here=$(cd "$(dirname "$0")" && pwd)
root=$(cd "$here/../../.." && pwd)
f=$here/tcs.sh
bash -n "$f"
(cd "$root" && shellcheck -s bash -S warning -x "$f")
grep -q '^CAND=[0-9a-f]\{40\}$' "$f" || { echo "check: candidate SHA not filled in"; exit 1; }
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
# Order: main first in round 1 (the gate), each order in 4 of the 8 rounds.
eval "$(grep -E '^orders=' "$f")"
[ "${#orders[@]}" = 9 ] || { echo "check: ${#orders[@]} entries in orders"; exit 1; }
[ "${orders[1]}" = "base cand" ] || { echo "check: main is not first in round 1"; exit 1; }
python3 -I -c '
import sys
seqs = [s.split() for s in sys.argv[1:]]
assert all(sorted(s) == ["base", "cand"] for s in seqs), seqs
assert sum(s[0] == "base" for s in seqs) == 4, seqs
' "${orders[@]:1}"
# Arm name to commit, as the script looks it up.
eval "$(sed -n '/^commit_of() {$/,/^}$/p' "$f")"
BASE=b CAND=c
[ "$(for arm in base cand; do commit_of "$arm"; done | tr -d '\n')" = bc ] || { echo "check: commit_of is wrong"; exit 1; }
if commit_of rocks 2>/dev/null; then echo "check: commit_of accepted an unknown arm"; exit 1; fi
"$root/scripts/profile/check.sh" | tail -n 1 | grep -q '^profile check OK' || { echo "check: scripts/profile/check.sh"; exit 1; }
echo "check OK: bash -n, shellcheck, candidate SHA, class gate, order balance, arm lookup, probes, profile helpers"
