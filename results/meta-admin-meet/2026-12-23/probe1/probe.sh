set -u
T=a_rebalance_and_a_tick_at_once_stop_at_a_balanced_map_then_merge_small_merges
nproc; lscpu | grep "Model name"; git rev-parse HEAD; uptime
PIDS=""
burn() { for i in $(seq 1 $(nproc)); do ( while :; do :; done ) & PIDS="$PIDS $!"; done; }
build() { cargo test --release --test meta_admin --no-run > nr.log 2>&1 || { tail -30 nr.log; exit 4; }
  grep -o 'Executable tests/meta_admin.rs ([^)]*)' nr.log | sed 's/.*(//; s/)$//'; }
loop() { # label seconds
  local label=$1 secs=$2 n=0 pass=0 fail=0 t0=$(date +%s)
  while [ $(( $(date +%s) - t0 )) -lt $secs ]; do
    n=$((n+1)); s=$(date +%s.%N)
    timeout 300 $BIN --exact $T --nocapture --test-threads 1 > one.log 2>&1; rc=$?
    e=$(date +%s.%N)
    if grep -q "test result: ok. 1 passed" one.log; then pass=$((pass+1)); v=ok; else fail=$((fail+1)); v=FAIL; fi
    printf 'RUN %s i=%d rc=%d %s secs=%.1f %s\n' $label $n $rc $v $(echo "$e - $s" | bc) "$(grep -o 'never met\|panicked at [^ ]*' one.log | head -1)"
    grep -o 'PROBE.*' one.log | sed "s/^/  $label i=$n /"
  done
  echo "LOOP $label runs=$n pass=$pass fail=$fail"
}
BIN=$(build); echo "bin $BIN"; [ -x "$BIN" ] || { echo "no test binary"; exit 3; }
burn; sleep 2; uptime
loop plain-load 300
# Instrumented copy: timestamps of claims, waits, conflicts, moves and tick's prelude.
python3 - <<'PY'
p="src/replicated/meta_admin.rs"; t=open(p).read()
def ms(): return 'std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).unwrap().as_millis()'
def tid(): return 'format!("{:?}", std::thread::current().id())'
reps=[
("                    self.waits += 1;\n", "                    self.waits += 1;\n                    eprintln!(\"PROBE {} t={} wait {:?}\", %s, %s, p);\n"%(tid(),ms())),
("                Ok(()) => return Ok(Some((n, op))),\n", "                Ok(()) => { eprintln!(\"PROBE {} t={} claim {:?}\", %s, %s, op); return Ok(Some((n, op))) }\n"%(tid(),ms())),
("            let Some(op) = plan(&m)? else {\n                return Ok(None);\n", "            let Some(op) = plan(&m)? else {\n                eprintln!(\"PROBE {} t={} plan_none\", %s, %s);\n                return Ok(None);\n"%(tid(),ms())),
("        let splits = self.split_large(max_bytes)?;\n", "        eprintln!(\"PROBE {} t={} tick_start\", %s, %s);\n        let splits = self.split_large(max_bytes)?;\n"%(tid(),ms())),
("        let moves = self.rebalance()?;\n        Ok(TickReport {", "        eprintln!(\"PROBE {} t={} tick_prelude_done\", %s, %s);\n        let moves = self.rebalance()?;\n        Ok(TickReport {"%(tid(),ms())),
("            self.carry_out(claimed, op)?;\n            done.push(Move { shard, from, to });\n", "            self.carry_out(claimed, op)?;\n            eprintln!(\"PROBE {} t={} moved {} {}->{}\", %s, %s, shard, from, to);\n            done.push(Move { shard, from, to });\n"%(tid(),ms())),
]
for a,b in reps:
    assert t.count(a)==1, a; t=t.replace(a,b)
n=t.count("Err(CasError::Conflict { .. }) => self.conflicts += 1,"); assert n==2, n
t=t.replace("Err(CasError::Conflict { .. }) => self.conflicts += 1,", "Err(CasError::Conflict { .. }) => { self.conflicts += 1; eprintln!(\"PROBE {} t={} conflict\", %s, %s); }"%(tid(),ms()))
open(p,"w").write(t)
PY
BIN=$(build); echo "probe bin $BIN"; [ -x "$BIN" ] || { echo "no probe binary"; exit 3; }
loop probe-load 300
kill $PIDS 2>/dev/null; uptime
echo PROBE_DONE
