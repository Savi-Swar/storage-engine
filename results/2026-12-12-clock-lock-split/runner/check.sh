#!/bin/bash
# p99, perms and the commit variables are read through eval.
# shellcheck disable=SC2034,SC2154
# Gate run before every smoke dispatch and after every edit of csa.sh:
# bash -n, shellcheck with no warnings, the class gate on made-up rows, the
# order design's balance, and the arm-to-commit lookup.
set -euo pipefail
tmp=$(mktemp -d); trap 'rm -rf "$tmp"' EXIT
here=$(cd "$(dirname "$0")" && pwd)
f=$here/csa.sh
bash -n "$f"
shellcheck -s bash -S warning "$f"
grep -q '^CTC=[0-9a-f]\{40\}$' "$f" && grep -q '^CBOTH=[0-9a-f]\{40\}$' "$f" || { echo "check: arm SHAs not filled in"; exit 1; }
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
# bpftrace needs a space between a probe and its /filter/ (smoke 49007136686).
if grep -nE '\{(pl|sd)\}/' "$f"; then echo "check: a probe runs into its filter"; exit 1; fi
# Order design: every pair of the four CLOCK variants in each order in 4 of 8 rounds.
eval "$(grep -E '^perms(\+)?=' "$f")"
[ "${#perms[@]}" = 9 ] || { echo "check: ${#perms[@]} entries in perms"; exit 1; }
python3 -I -c '
import itertools, sys
seqs = [s.split() for s in sys.argv[1:]]
assert all(sorted(s) == ["cboth", "clock", "csm", "ctc"] for s in seqs), seqs
for a, b in itertools.combinations(["clock", "csm", "ctc", "cboth"], 2):
    n = sum(s.index(a) < s.index(b) for s in seqs)
    assert n == 4, (a, b, n)
' "${perms[@]:1}"
# Arm name to commit, as the script looks it up.
eval "$(sed -n '/^commit_of() {$/,/^}$/p' "$f")"
BASE=b CLOCK=k CSM=s CTC=t CBOTH=o
[ "$(for arm in base clock csm ctc cboth; do commit_of "$arm"; done | tr -d '\n')" = bksto ] || { echo "check: commit_of is wrong"; exit 1; }
if commit_of rocks 2>/dev/null; then echo "check: commit_of accepted an unknown arm"; exit 1; fi
# waits.py on made-up bpftrace output, in bpftrace's own format (a space after a
# histogram's colon; one caller under two keys): two table-cache callers, a ring caller.
cat > "$tmp/w.out" <<'BT'
Attaching 5 probes...


@n[pl, _RNvMs_NtCsX_3lsm2db6Opener10open_table]: 300
@n[pl, _RNvMs0_NtCsX_3lsm5cacheINtB5_10ClockCacheTyyENtNtB7_7sstable5BlockE6insert]: 10
@n[std, _RNvXs_NtCsX_3lsm5cacheINtB4_10ShardedLruyNtNtB6_7sstable5TableE3get]: 60
@n[std, _RNvXs_NtCsX_3lsm5cacheINtB4_10ShardedLruyNtNtB6_7sstable5TableE3get]: 40
@s[pl, _RNvMs_NtCsX_3lsm2db6Opener10open_table]: 30000
@s[pl, _RNvMs0_NtCsX_3lsm5cacheINtB5_10ClockCacheTyyENtNtB7_7sstable5BlockE6insert]: 50
@s[std, _RNvXs_NtCsX_3lsm5cacheINtB4_10ShardedLruyNtNtB6_7sstable5TableE3get]: 250
@s[std, _RNvXs_NtCsX_3lsm5cacheINtB4_10ShardedLruyNtNtB6_7sstable5TableE3get]: 150
@w[pl, _RNvMs_NtCsX_3lsm2db6Opener10open_table]: 
[1]                    3 |@                                                   |
[64, 128)            197 |@@@@@@@@@@@@@@@@@@@@@@@@@@@@@@@@@@@@@@@@@@@@@@@@@@@@|
[128, 256)           100 |@@@@@@@@@@@@@@@@@@@@@@@@@@                          |

@w[pl, _RNvMs0_NtCsX_3lsm5cacheINtB5_10ClockCacheTyyENtNtB7_7sstable5BlockE6insert]:
[4, 8)                10 |@@@@@@@@@@@@@@@@@@@@@@@@@@@@@@@@@@@@@@@@@@@@@@@@@@@@|

@w[std, _RNvXs_NtCsX_3lsm5cacheINtB4_10ShardedLruyNtNtB6_7sstable5TableE3get]: 
[2, 4)                58 |@@@@@@@@@@@@@@@@@@@@@@@@@@@@@@@@@@@@@@@@@@@@@@@@@@@@|
[1K, 2K)               2 |@                                                   |

@w[std, _RNvXs_NtCsX_3lsm5cacheINtB4_10ShardedLruyNtNtB6_7sstable5TableE3get]: 
[2, 4)                40 |@@@@@@@@@@@@@@@@@@@@@@@@@@@@@@@@@@@@@@@@@@@@@@@@@@@@|
BT
python3 -I "$here/waits.py" x "$tmp/w.out" 100000 > "$tmp/w.txt"
grep -qx 'WAITS arm=x site=ring kind=pl waits=10 waits_per_kop=0.100 mean_us=5.0 p50_le_us=8 p99_le_us=8 wait_us_per_kop=0.5' "$tmp/w.txt" || { echo "check: waits.py ring line"; cat "$tmp/w.txt"; exit 1; }
grep -qx 'WAITS arm=x site=table kind=pl waits=300 waits_per_kop=3.000 mean_us=100.0 p50_le_us=128 p99_le_us=256 wait_us_per_kop=300.0' "$tmp/w.txt" || { echo "check: waits.py table pl line"; cat "$tmp/w.txt"; exit 1; }
grep -qx 'WAITS arm=x site=table kind=std waits=100 waits_per_kop=1.000 mean_us=4.0 p50_le_us=4 p99_le_us=2048 wait_us_per_kop=4.0' "$tmp/w.txt" || { echo "check: waits.py table std line"; cat "$tmp/w.txt"; exit 1; }
printf 'Attaching 2 probes...\n\n' > "$tmp/empty.out"
if python3 -I "$here/waits.py" x "$tmp/empty.out" 1000 > /dev/null 2>&1; then echo "check: waits.py accepted an empty profile"; exit 1; fi
# main's block cache is a sharded LRU of Blocks: its own site, not the table cache's.
python3 -I -c "import sys; sys.path.insert(0, sys.argv[1]); import waits; assert waits.site('_RNvMs_NtCsX_3lsm5cacheINtB4_10ShardedLruTyyENtNtNtB6_7sstable5block5BlockE3getB6_') == 'block'; assert waits.site('_RNvMs_NtCsX_3lsm5cacheINtB4_10ShardedLruyNtNtNtB6_7sstable6reader5TableE3getB6_') == 'table'" "$here" || { echo "check: waits.site"; exit 1; }
# A histogram a few waits ahead of its count passes; one far off fails.
sed 's/@n\[pl, _RNvMs_NtCsX_3lsm2db6Opener10open_table\]: 300/@n[pl, _RNvMs_NtCsX_3lsm2db6Opener10open_table]: 299/' "$tmp/w.out" > "$tmp/w1.out"
python3 -I "$here/waits.py" x "$tmp/w1.out" 100000 > /dev/null || { echo "check: waits.py failed on a count one behind its histogram"; exit 1; }
sed 's/@n\[pl, _RNvMs_NtCsX_3lsm2db6Opener10open_table\]: 300/@n[pl, _RNvMs_NtCsX_3lsm2db6Opener10open_table]: 250/' "$tmp/w.out" > "$tmp/w2.out"
if python3 -I "$here/waits.py" x "$tmp/w2.out" 100000 > /dev/null 2>&1; then echo "check: waits.py passed a histogram 50 waits off its count"; exit 1; fi
# A window that caught the load (waits on the write path's lock) must stop the script.
{ cat "$tmp/w.out"; printf '\n@n[pl, _RINvNtCsX_3lsm2rt4lockNtNtB4_2db6WriterEB4_]: 50\n@s[pl, _RINvNtCsX_3lsm2rt4lockNtNtB4_2db6WriterEB4_]: 900\n@w[pl, _RINvNtCsX_3lsm2rt4lockNtNtB4_2db6WriterEB4_]: \n[16, 32)              50 |@@@@|\n'; } > "$tmp/wl.out"
if python3 -I "$here/waits.py" x "$tmp/wl.out" 100000 > "$tmp/wl.txt" 2>&1; then echo "check: a load-phase window passed"; exit 1; fi
grep -q "not in C's run phase" "$tmp/wl.txt" || { echo "check: load-phase window failed for another reason"; cat "$tmp/wl.txt"; exit 1; }
# runphase.sh lints clean; runphase.py places a window from the harness's
# times (load marker at 1000.0, settle 5 s, run 30 s: run phase 1005 to 1035).
bash -n "$here/runphase.sh"
shellcheck -s bash -S warning "$here/runphase.sh"
echo '{"load":{"settle_secs":5.0},"run":{"secs":30.0,"ops_per_sec":1000000}}' > "$tmp/rp.jsonl"
rp() { printf 'Attaching 9 probes...\nTRACE_START %s\n%s\nTRACE_END %s\n' "$1" "$3" "$2" > "$tmp/rp.out"; python3 -I "$here/runphase.py" x "$tmp/rp.jsonl" 1000.0 "$tmp/rp.out" 2> "$tmp/rp.err"; }
[ "$(rp 1008.0 1018.0 '@rp_write: 12')" = 10000000 ] || { echo "check: runphase.py rejected a good window"; cat "$tmp/rp.err"; exit 1; }
grep -q 'window=\[+3.00, +13.00\] s from run start' "$tmp/rp.err" || { echo "check: RUNPHASE line"; cat "$tmp/rp.err"; exit 1; }
for bad in "1003.0 1013.0 x|starts" "1026.0 1035.0 x|too late" "1008.0 1018.0 @rp_fsync: 1|fsyncs" "1008.0 1018.0 @rp_write: 201|writes" ; do
  set -- ${bad%%|*}; why=${bad##*|}
  if rp "$1" "$2" "${*:3}" > /dev/null; then echo "check: runphase.py passed a window that should fail on: $why"; exit 1; fi
  grep -q "PIPELINE FAILED.*$why" "$tmp/rp.err" || { echo "check: runphase.py failed for another reason than $why"; cat "$tmp/rp.err"; exit 1; }
done
printf 'Attaching 9 probes...\n' > "$tmp/rp.out"
if python3 -I "$here/runphase.py" x "$tmp/rp.jsonl" 1000.0 "$tmp/rp.out" > /dev/null 2>&1; then echo "check: runphase.py passed with no window lines"; exit 1; fi
echo "check OK: bash -n, shellcheck, class gate, order balance, arm lookup, waits.py, runphase"
