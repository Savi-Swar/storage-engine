set -u
T=a_rebalance_and_a_tick_at_once_stop_at_a_balanced_map_then_merge_small_merges
nproc; lscpu | grep "Model name"; git rev-parse HEAD; uptime; echo "MODE=$MODE"
PIDS=""
burn() { for i in $(seq 1 $1); do ( while :; do :; done ) & PIDS="$PIDS $!"; done; }
unburn() { kill $PIDS 2>/dev/null; PIDS=""; }
build() { cargo test --release --test meta_admin --no-run > nr.log 2>&1 || { tail -30 nr.log; exit 4; }
  grep -o 'Executable tests/meta_admin.rs ([^)]*)' nr.log | sed 's/.*(//; s/)$//'; }
loop() { # label seconds full|single
  local label=$1 secs=$2 kind=$3 n=0 pass=0 fail=0 t0=$(date +%s)
  while [ $(( $(date +%s) - t0 )) -lt $secs ]; do
    n=$((n+1)); s=$(date +%s.%N)
    if [ $kind = full ]; then timeout 600 $BIN --test-threads 13 --nocapture > one.log 2>&1; rc=$?
    else timeout 300 $BIN --exact $T --nocapture --test-threads 1 > one.log 2>&1; rc=$?; fi
    e=$(date +%s.%N)
    if grep -q "^test $T \.\.\. ok" one.log; then pass=$((pass+1)); v=ok; else fail=$((fail+1)); v=FAIL; fi
    printf 'RUN %s i=%d rc=%d %s secs=%.1f others_failed=%s %s\n' $label $n $rc $v $(echo "$e - $s" | bc) "$(grep -c '\.\.\. FAILED' one.log)" "$(grep -o 'never met\|admins never met' one.log | head -1)"
    grep '\.\.\. FAILED' one.log | head -3
    [ $v = FAIL ] && grep -A12 "^---- $T" one.log | head -14
    grep -o 'PROBE.*' one.log | sed "s/^/  $label i=$n /"
  done
  echo "LOOP $label runs=$n pass=$pass fail=$fail"
}
instrument() {
python3 - <<'PY'
p="src/replicated/meta_admin.rs"; t=open(p).read()
ms='std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).unwrap().as_millis()'
tid='format!("{:?}", std::thread::current().id())'
reps=[
("                    self.waits += 1;\n", "                    self.waits += 1;\n                    eprintln!(\"PROBE {} t={} wait {:?}\", %s, %s, p);\n"%(tid,ms)),
("                Ok(()) => return Ok(Some((n, op))),\n", "                Ok(()) => { eprintln!(\"PROBE {} t={} claim {:?}\", %s, %s, op); return Ok(Some((n, op))) }\n"%(tid,ms)),
("            let Some(op) = plan(&m)? else {\n                return Ok(None);\n", "            let Some(op) = plan(&m)? else {\n                eprintln!(\"PROBE {} t={} plan_none\", %s, %s);\n                return Ok(None);\n"%(tid,ms)),
("        let splits = self.split_large(max_bytes)?;\n", "        eprintln!(\"PROBE {} t={} tick_start\", %s, %s);\n        let splits = self.split_large(max_bytes)?;\n"%(tid,ms)),
("        let moves = self.rebalance()?;\n        Ok(TickReport {", "        eprintln!(\"PROBE {} t={} tick_prelude_done\", %s, %s);\n        let moves = self.rebalance()?;\n        Ok(TickReport {"%(tid,ms)),
("        let mut done: Vec<Move> = Vec::new();\n", "        eprintln!(\"PROBE {} t={} rebalance_start\", %s, %s);\n        let mut done: Vec<Move> = Vec::new();\n"%(tid,ms)),
("            self.carry_out(claimed, op)?;\n            done.push(Move { shard, from, to });\n", "            self.carry_out(claimed, op)?;\n            eprintln!(\"PROBE {} t={} moved {} {}->{}\", %s, %s, shard, from, to);\n            done.push(Move { shard, from, to });\n"%(tid,ms)),
]
for a,b in reps:
    assert t.count(a)==1, a; t=t.replace(a,b)
assert t.count("Err(CasError::Conflict { .. }) => self.conflicts += 1,")==2
t=t.replace("Err(CasError::Conflict { .. }) => self.conflicts += 1,", "Err(CasError::Conflict { .. }) => { self.conflicts += 1; eprintln!(\"PROBE {} t={} conflict\", %s, %s); }"%(tid,ms))
open(p,"w").write(t)
PY
}
if [ "$MODE" = rate ]; then
  BIN=$(build); [ -x "$BIN" ] || { echo "no test binary"; exit 3; }
  burn 4; sleep 2; uptime
  loop full-load4 540 full
else
  instrument; BIN=$(build); [ -x "$BIN" ] || { echo "no probe binary"; exit 3; }
  burn 16; sleep 2; uptime
  loop single-load16 240 single
  unburn; burn 4; sleep 2; uptime
  loop full-load4-probe 300 full
fi
unburn; uptime; echo PROBE2_DONE
