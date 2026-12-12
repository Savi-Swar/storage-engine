#!/bin/bash
# Tests for the shared profile helpers (runphase.sh, runphase.py, waits.py)
# on made-up input. Every runner that sources them runs this in its own
# gate before each smoke dispatch.
set -euo pipefail
tmp=$(mktemp -d); trap 'rm -rf "$tmp"' EXIT
here=$(cd "$(dirname "$0")" && pwd)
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
# The long-wait rate counts every wait of 32 us or more, whatever the site:
# 2 (std, 1K-2K) + 197 + 100 (pl, 64-256) = 299 of 410 waits, per 100,000 ops.
grep -qx 'LONGWAITS arm=x ge_us=32 waits=299 per_kop=2.99 share=0.7293' "$tmp/w.txt" || { echo "check: LONGWAITS 32 line"; grep LONGWAITS "$tmp/w.txt"; exit 1; }
grep -qx 'LONGWAITS arm=x ge_us=512 waits=2 per_kop=0.02 share=0.0049' "$tmp/w.txt" || { echo "check: LONGWAITS 512 line"; grep LONGWAITS "$tmp/w.txt"; exit 1; }
echo "profile check OK: waits.py, runphase"
