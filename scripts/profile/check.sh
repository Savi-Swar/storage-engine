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
# With --writes-ok (E writes) the same waits pass and are their own site.
python3 -I "$here/waits.py" x "$tmp/wl.out" 100000 --writes-ok > "$tmp/wlok.txt" || { echo "check: waits.py --writes-ok failed on write-path waits"; exit 1; }
grep -qx 'WAITS arm=x site=write kind=pl waits=50 waits_per_kop=0.500 mean_us=18.0 p50_le_us=32 p99_le_us=32 wait_us_per_kop=9.0' "$tmp/wlok.txt" || { echo "check: waits.py write line"; cat "$tmp/wlok.txt"; exit 1; }
if python3 -I "$here/waits.py" x "$tmp/wl.out" 100000 --writes > /dev/null 2>&1; then echo "check: waits.py accepted an unknown flag"; exit 1; fi
# runphase.sh lints clean; runphase.py places a window from the harness's
# times (load marker at 1000.0, settle 5 s, run 30 s: run phase 1005 to 1035).
bash -n "$here/runphase.sh"
shellcheck -s bash -S warning "$here/runphase.sh"
# rp_wait_start returns only once the run-start line is out, and fails if
# the harness exits before printing it.
( sleep 0.3; echo '[lsm c] load: 1.0s' >> "$tmp/h.txt"; sleep 0.3; echo '[lsm c] settle: 0.3s, l0_empty true' >> "$tmp/h.txt"; sleep 0.3; echo '[lsm c] run: start, 10 ops on 2 threads' >> "$tmp/h.txt" ) &
sleep 5 & hp=$!
(. "$here/runphase.sh"; rp_wait_start $hp "$tmp/h.txt"; [ -n "$RP_TLOAD" ] && [ -n "$RP_TCUE" ]) || { echo "check: rp_wait_start failed on a good run"; exit 1; }
grep -q 'run: start' "$tmp/h.txt" || { echo "check: rp_wait_start returned before the run-start line"; exit 1; }
{ kill $hp; wait $hp; } 2>/dev/null || true
# A harness that exits before its run-start line is a zombie until waited
# for: rp_wait_start must still fail rather than spin (rp_alive).
echo '[lsm c] load: 1.0s' > "$tmp/h2.txt"
sleep 0.2 & dp=$!
sleep 0.5
rc=0; timeout 10 bash -c ". '$here/runphase.sh'; rp_wait_start $dp '$tmp/h2.txt'" 2>/dev/null || rc=$?
wait $dp || true
[ $rc != 0 ] || { echo "check: rp_wait_start returned though the harness exited without a run-start line"; exit 1; }
[ $rc != 124 ] || { echo "check: rp_wait_start spun on an exited (zombie) harness until the timeout"; exit 1; }
echo '{"load":{"settle_secs":5.0},"run":{"secs":30.0,"ops_per_sec":1000000}}' > "$tmp/rp.jsonl"
rp() { printf 'Attaching 9 probes...\nTRACE_START %s\n%s\nTRACE_END %s\n' "$1" "$3" "$2" > "$tmp/rp.out"; python3 -I "$here/runphase.py" x "$tmp/rp.jsonl" 1000.0 "$tmp/rp.out" 2> "$tmp/rp.err"; }
[ "$(rp 1008.0 1018.0 '@rp_write: 12')" = 10000000 ] || { echo "check: runphase.py rejected a good window"; cat "$tmp/rp.err"; exit 1; }
grep -q 'window=\[+3.00, +13.00\] s from run start' "$tmp/rp.err" || { echo "check: RUNPHASE line"; cat "$tmp/rp.err"; exit 1; }
for bad in "1003.0 1013.0 x|starts" "1026.0 1035.0 x|too late" "1008.0 1018.0 @rp_fsync: 1|fsyncs" "1008.0 1018.0 @rp_write: 201|writes" ; do
  set -- ${bad%%|*}; why=${bad##*|}
  if rp "$1" "$2" "${*:3}" > /dev/null; then echo "check: runphase.py passed a window that should fail on: $why"; exit 1; fi
  grep -q "PIPELINE FAILED.*$why" "$tmp/rp.err" || { echo "check: runphase.py failed for another reason than $why"; cat "$tmp/rp.err"; exit 1; }
done
# --writes-ok (E): writes are not capped, but an fsync still stops the script.
rpw() { printf 'Attaching 9 probes...\nTRACE_START %s\n%s\nTRACE_END %s\n' "$1" "$3" "$2" > "$tmp/rp.out"; python3 -I "$here/runphase.py" x "$tmp/rp.jsonl" 1000.0 "$tmp/rp.out" --writes-ok 2> "$tmp/rp.err"; }
[ "$(rpw 1008.0 1018.0 '@rp_write: 40000')" = 10000000 ] || { echo "check: runphase.py --writes-ok rejected E's writes"; cat "$tmp/rp.err"; exit 1; }
grep -q 'write=40000' "$tmp/rp.err" || { echo "check: runphase.py --writes-ok did not print the writes"; cat "$tmp/rp.err"; exit 1; }
if rpw 1008.0 1018.0 '@rp_fsync: 1' > /dev/null; then echo "check: runphase.py --writes-ok passed an fsync"; exit 1; fi
if rpw 1003.0 1013.0 x > /dev/null; then echo "check: runphase.py --writes-ok passed a window before the run phase"; exit 1; fi
printf 'Attaching 9 probes...\n' > "$tmp/rp.out"
if python3 -I "$here/runphase.py" x "$tmp/rp.jsonl" 1000.0 "$tmp/rp.out" > /dev/null 2>&1; then echo "check: runphase.py passed with no window lines"; exit 1; fi
# The long-wait rate counts every wait of 32 us or more, whatever the site:
# 2 (std, 1K-2K) + 197 + 100 (pl, 64-256) = 299 of 410 waits, per 100,000 ops.
grep -qx 'LONGWAITS arm=x ge_us=32 waits=299 per_kop=2.99 share=0.7293' "$tmp/w.txt" || { echo "check: LONGWAITS 32 line"; grep LONGWAITS "$tmp/w.txt"; exit 1; }
grep -qx 'LONGWAITS arm=x ge_us=512 waits=2 per_kop=0.02 share=0.0049' "$tmp/w.txt" || { echo "check: LONGWAITS 512 line"; grep LONGWAITS "$tmp/w.txt"; exit 1; }
# shards.py: long waits per lock address (one lock per shard), a lock's
# callers added up; 2 contended block locks of 4 shards, 1 table lock of 16.
BG=_RNvMs_NtCsX_3lsm5cacheINtB4_10ShardedLruTyyENtNtNtB6_7sstable5block5BlockE3getB6_
BI=_RNvMs_NtCsX_3lsm5cacheINtB4_10ShardedLruTyyENtNtNtB6_7sstable5block5BlockE6insertB6_
TG=_RNvMs_NtCsX_3lsm5cacheINtB4_10ShardedLruyNtNtNtB6_7sstable6reader5TableE3getB6_
cat > "$tmp/s.out" <<BT
Attaching 9 probes...
@c[pl, $BG, 1000]: 50
@c[pl, $BI, 1000]: 10
@c[pl, $BG, 2000]: 20
@c[std, $TG, 3000]: 7
@g32[pl, $BG, 1000]: 6
@g32[pl, $BI, 1000]: 2
@g32[pl, $BG, 2000]: 2
@g32[std, $TG, 3000]: 1
@g512[pl, $BG, 1000]: 1
BT
python3 -I "$here/shards.py" x "$tmp/s.out" 100000 4 16 > "$tmp/s.txt"
grep -qx 'SHARDS arm=x site=block shards=4 locks_contended=2 g32=10 g32_per_kop=0.1 g32_hot=8 g32_hot_share=0.8 g32_median=1.0 g512=1 g512_per_kop=0.01 g512_hot=1 g512_hot_share=1.0 g512_median=0.0' "$tmp/s.txt" || { echo "check: shards.py block line"; cat "$tmp/s.txt"; exit 1; }
grep -qx 'SHARDS arm=x site=table shards=16 locks_contended=1 g32=1 g32_per_kop=0.01 g32_hot=1 g32_hot_share=1.0 g32_median=0.0 g512=0 g512_per_kop=0.0 g512_hot=0 g512_hot_share=0.0 g512_median=0.0' "$tmp/s.txt" || { echo "check: shards.py table line"; cat "$tmp/s.txt"; exit 1; }
# More contended locks than the arm's shards: the arm is not what the runner says.
if python3 -I "$here/shards.py" x "$tmp/s.out" 100000 1 16 > "$tmp/s1.txt" 2>&1; then echo "check: shards.py passed 2 block locks for 1 shard"; exit 1; fi
grep -q 'PIPELINE FAILED: 2 contended block-cache locks, but 1 shards' "$tmp/s1.txt" || { echo "check: shards.py failed for another reason"; cat "$tmp/s1.txt"; exit 1; }
printf 'Attaching 9 probes...\n' > "$tmp/s0.out"
if python3 -I "$here/shards.py" x "$tmp/s0.out" 100000 4 16 > /dev/null 2>&1; then echo "check: shards.py passed with no per-lock waits"; exit 1; fi
# offcpu.py: yields and preemptions and their off-CPU time, per thousand operations.
printf 'Attaching 9 probes...\n@p32: 4\n@p512: 1\n@pn: 50\n@y32: 40\n@y512: 3\n@yn: 500\n' > "$tmp/o.out"
python3 -I "$here/offcpu.py" x "$tmp/o.out" 100000 8 4 > "$tmp/o.txt"
grep -qx 'OFFCPU arm=x yield=500 yield_per_kop=5.00 yield_ge32=40 yield_ge32_per_kop=0.40 yield_ge512=3 yield_ge512_per_kop=0.03 preempt=50 preempt_per_kop=0.50 preempt_ge32=4 preempt_ge32_per_kop=0.04 preempt_ge512=1 preempt_ge512_per_kop=0.01' "$tmp/o.txt" || { echo "check: offcpu.py line"; cat "$tmp/o.txt"; exit 1; }
# No switch-out with 8 threads on 4 CPUs: the probes are wrong. On 8 CPUs it may be real.
printf 'Attaching 9 probes...\n' > "$tmp/o0.out"
if python3 -I "$here/offcpu.py" x "$tmp/o0.out" 100000 8 4 > /dev/null 2>&1; then echo "check: offcpu.py passed no switch-outs with 8 threads on 4 CPUs"; exit 1; fi
python3 -I "$here/offcpu.py" x "$tmp/o0.out" 100000 8 8 > /dev/null || { echo "check: offcpu.py failed no switch-outs with 8 threads on 8 CPUs"; exit 1; }
# wake.py: wake-to-run delays, write path and the rest, per thousand operations.
printf 'Attaching 9 probes...\n@wo: 2000\n@ww32: 30\n@ww512: 2\n@wwn: 400\n@wwt: 12000\n@wx32: 50\n@wx512: 0\n@wxn: 1000\n@wxt: 9000\n' > "$tmp/k.out"
python3 -I "$here/wake.py" x "$tmp/k.out" 100000 --writes > "$tmp/k.txt"
grep -qx 'WAKE arm=x write_calls=2000 write=400 write_per_kop=4.00 write_mean_us=30.0 write_ge32=30 write_ge32_per_kop=0.300 write_ge512=2 write_ge512_per_kop=0.020 other=1000 other_per_kop=10.00 other_mean_us=9.0 other_ge32=50 other_ge32_per_kop=0.500 other_ge512=0 other_ge512_per_kop=0.000 write_ge32_per_kwrite=15.00' "$tmp/k.txt" || { echo "check: wake.py line"; cat "$tmp/k.txt"; exit 1; }
# No wake-up at all: the probes are wrong. In E, no write-path call: its probe did not attach.
printf 'Attaching 9 probes...\n' > "$tmp/k0.out"
if python3 -I "$here/wake.py" x "$tmp/k0.out" 100000 > /dev/null 2>&1; then echo "check: wake.py passed no wake-ups"; exit 1; fi
printf 'Attaching 9 probes...\n@wxn: 10\n@wxt: 50\n' > "$tmp/k1.out"
python3 -I "$here/wake.py" x "$tmp/k1.out" 100000 > /dev/null || { echo "check: wake.py failed C's profile (no write calls, none expected)"; exit 1; }
if python3 -I "$here/wake.py" x "$tmp/k1.out" 100000 --writes > /dev/null 2>&1; then echo "check: wake.py --writes passed no write-path calls"; exit 1; fi
echo "profile check OK: waits.py, runphase, rp_wait_start, shards.py, offcpu.py, wake.py"
