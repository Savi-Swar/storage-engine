set -u
# The three meet tests: both admins at once, the rebalance admin 1 s late, the tick admin 1 s late.
F=rebalance_
TESTS="a_rebalance_and_a_tick_at_once_stop_at_a_balanced_map_then_merge_small_merges a_tick_that_claims_first_holds_its_claim_until_the_rebalance_admin_waits a_rebalance_that_claims_first_holds_its_claim_until_the_tick_admin_waits"
nproc; lscpu | grep "Model name"; git rev-parse HEAD; uptime; echo "PROFILE=${PROFILE:-debug} TAG=$TAG"
PIDS=""
burn() { for i in $(seq 1 $1); do ( while :; do :; done ) & PIDS="$PIDS $!"; done; }
unburn() { kill $PIDS 2>/dev/null; PIDS=""; }
cargo test $PROFILE --test meta_admin --no-run > nr.log 2>&1 || { tail -30 nr.log; exit 4; }
BIN=$(grep -o 'Executable tests/meta_admin.rs ([^)]*)' nr.log | sed 's/.*(//; s/)$//'); echo "bin $BIN"; [ -x "$BIN" ] || { echo "no test binary"; exit 3; }
$BIN --list 2>/dev/null | grep -c ': test$' | sed 's/^/TESTS_IN_BINARY /'
loop() { # label seconds full|three
  local label=$1 secs=$2 kind=$3 n=0 pass=0 fail=0 t0=$(date +%s)
  while [ $(( $(date +%s) - t0 )) -lt $secs ]; do
    n=$((n+1)); s=$(date +%s.%N)
    if [ $kind = full ]; then timeout 900 $BIN --test-threads 15 --nocapture > one.log 2>&1; rc=$?
    else timeout 600 $BIN $F --test-threads 1 --nocapture > one.log 2>&1; rc=$?; fi
    e=$(date +%s.%N)
    # A meet test failed if its thread panicked; in a run of the three alone, any nonzero exit is a failure too.
    bad=0; for t in $TESTS; do grep -q "thread '$t' .*panicked at" one.log && bad=$((bad+1)); done
    [ $kind = three ] && [ $rc -ne 0 ] && [ $bad -eq 0 ] && bad=99
    others=$(grep "panicked at" one.log | grep -vc -e ${TESTS// / -e })
    if [ $bad -eq 0 ]; then pass=$((pass+1)); v=ok; else fail=$((fail+1)); v=FAIL; fi
    printf 'RUN %s i=%d rc=%d %s secs=%.1f meet_failed=%d others_panicked=%s\n' $label $n $rc $v $(echo "$e - $s" | bc) $bad "$others"
    # Full output of every run, kept, so any one failure can be read.
    sed "s/^/  | $label i=$n | /" one.log
  done
  echo "LOOP $label runs=$n pass=$pass fail=$fail"
}
burn 16; sleep 2; uptime
loop ${TAG}-three-load16 270 three
unburn; burn 4; sleep 2; uptime
loop ${TAG}-full-load4 330 full
unburn; uptime; echo VERIFY2_DONE
