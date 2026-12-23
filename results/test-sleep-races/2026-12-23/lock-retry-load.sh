set -u
cargo test --release --test lock_retry --no-run > /tmp/build.txt 2>&1 || { cat /tmp/build.txt; exit 2; }
BIN=$(sed -n 's/.*Executable .*(\(.*\))$/\1/p' /tmp/build.txt | head -1)
[ -x "$BIN" ] || { echo "no test binary"; cat /tmp/build.txt; exit 3; }
$BIN a_lock_released_within_the_bound_is_taken --exact || { echo "fails unloaded"; exit 4; }
echo "bin $BIN nproc $(nproc)"; uptime
pids=""
for i in $(seq $(( $(nproc) * 2 ))); do ( while :; do :; done ) & pids="$pids $!"; done
sleep 2; uptime
pass=0; fail=0; t0=$(date +%s)
for i in $(seq 400); do
  if timeout 60 $BIN a_lock_released_within_the_bound_is_taken --exact > /tmp/o.txt 2>&1; then pass=$((pass+1)); else fail=$((fail+1)); echo "--- run $i failed"; cat /tmp/o.txt; fi
done
uptime
echo "under $(( $(nproc) * 2 )) burners: pass=$pass fail=$fail in $(( $(date +%s) - t0 )) s"
kill $pids
