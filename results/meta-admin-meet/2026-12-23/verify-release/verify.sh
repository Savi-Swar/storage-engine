set -u
T=a_rebalance_and_a_tick_at_once_stop_at_a_balanced_map_then_merge_small_merges
nproc; lscpu | grep "Model name"; git rev-parse HEAD; uptime
PIDS=""
burn() { for i in $(seq 1 $1); do ( while :; do :; done ) & PIDS="$PIDS $!"; done; }
unburn() { kill $PIDS 2>/dev/null; PIDS=""; }
cargo test $PROFILE --test meta_admin --no-run > nr.log 2>&1 || { tail -30 nr.log; exit 4; }
BIN=$(grep -o 'Executable tests/meta_admin.rs ([^)]*)' nr.log | sed 's/.*(//; s/)$//'); echo "bin $BIN profile=${PROFILE:-debug}"; [ -x "$BIN" ] || { echo "no test binary"; exit 3; }
loop() { # label seconds full|single
  local label=$1 secs=$2 kind=$3 n=0 pass=0 fail=0 nevermet=0 t0=$(date +%s)
  while [ $(( $(date +%s) - t0 )) -lt $secs ]; do
    n=$((n+1)); s=$(date +%s.%N)
    if [ $kind = full ]; then timeout 900 $BIN --test-threads 13 > one.log 2>&1; rc=$?
    else timeout 300 $BIN --exact $T --test-threads 1 > one.log 2>&1; rc=$?; fi
    e=$(date +%s.%N)
    if grep -q "^test $T \.\.\. ok$" one.log; then pass=$((pass+1)); v=ok; else fail=$((fail+1)); v=FAIL; fi
    nm=$(grep -c "the two admins never met" one.log); [ $nm -gt 0 ] && nevermet=$((nevermet+1))
    printf 'RUN %s i=%d rc=%d %s secs=%.1f nevermet=%s others_failed=%s\n' $label $n $rc $v $(echo "$e - $s" | bc) $nm "$(grep '\.\.\. FAILED' one.log | grep -vc "$T")"
    [ $v = FAIL ] && grep -A8 "^---- $T" one.log | head -10
    grep '\.\.\. FAILED' one.log | grep -v "$T" | head -3
  done
  echo "LOOP $label runs=$n pass=$pass fail=$fail nevermet=$nevermet"
}
burn 16; sleep 2; uptime
loop ${TAG}-single-load16 270 single
unburn; burn 4; sleep 2; uptime
loop ${TAG}-full-load4 330 full
unburn; uptime; echo VERIFY_DONE
