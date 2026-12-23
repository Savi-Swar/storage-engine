set -u
nproc; lscpu | grep "Model name"; git rev-parse HEAD
cargo clippy --all-targets --features rocksdb-bench -- -D warnings > clippy.log 2>&1; echo "clippy rc=$?"; tail -5 clippy.log
cargo test --release --features rocksdb-bench --bin ycsb > tests.log 2>&1; echo "harness tests rc=$?"; grep -E '^test result|FAILED|panicked' tests.log | head
cp src/bin/ycsb.rs /tmp/ycsb.rs.orig
# Probe build: the branch's test, printing its counts before its asserts on the off fill.
python3 - <<'PY'
p="src/bin/ycsb.rs"; t=open(p).read()
a='''        let flush_jobs = l0_flush_jobs(&off);
'''
assert t.count(a)==1
t=t.replace(a,a+'''        {
            let cf = off["engine_stats"]["cfstats"].as_str().unwrap();
            let stops = cf.split("memtable-limit-stops: ").nth(1).and_then(|s| s.split(',').next()).unwrap_or("?");
            eprintln!("L0PROBE records={} on_l0={} on_deeper={} off_l0={} off_deeper={} off_flush_jobs={} memtable_stops={}",
                records, files(&on)[0], files(&on)[1..].iter().sum::<u64>(), files(&off)[0], files(&off)[1..].iter().sum::<u64>(), flush_jobs, stops);
        }
''')
open(p,"w").write(t)
PY
cargo test --release --features rocksdb-bench --bin ycsb --no-run > nr.log 2>&1 || { tail -30 nr.log; exit 4; }
BIN=$(grep -o 'Executable unittests src/bin/ycsb.rs ([^)]*)' nr.log | sed 's/.*(//; s/)$//'); echo "bin $BIN"
[ -x "$BIN" ] || { echo "no test binary"; exit 3; }
pass=0; fail=0
for i in $(seq 1 150); do
  if timeout 180 $BIN --exact tests::no_compaction_leaves_rocksdb_with_its_flushes_in_l0 --nocapture --test-threads 1 > one.log 2>&1; then pass=$((pass+1)); r=0; else fail=$((fail+1)); r=1; grep -m2 "panicked\|assert" one.log; fi
  echo "$(grep -o 'L0PROBE.*' one.log | head -1) rc=$r i=$i"
done
echo "REPEAT pass=$pass fail=$fail"
cp /tmp/ycsb.rs.orig src/bin/ycsb.rs
# Mutant M1: --no-compaction no longer disables auto compactions.
python3 - <<'PY'
p="src/bin/ycsb.rs"; t=open(p).read(); a="            opts.set_disable_auto_compactions(true);\n"
assert t.count(a)==1; open(p,"w").write(t.replace(a,""))
PY
cargo test --release --features rocksdb-bench --bin ycsb --no-run > m1build.log 2>&1 || { echo "M1 build failed"; tail -20 m1build.log; }
MB=$(grep -o 'Executable unittests src/bin/ycsb.rs ([^)]*)' m1build.log | sed 's/.*(//; s/)$//')
k=0; for i in 1 2 3 4 5; do timeout 180 $MB --exact tests::no_compaction_leaves_rocksdb_with_its_flushes_in_l0 --test-threads 1 > m1.log 2>&1 || k=$((k+1)); done
echo "M1 (flag ignored): failed $k of 5"; grep -m1 "panicked at" m1.log
cp /tmp/ycsb.rs.orig src/bin/ycsb.rs; cmp src/bin/ycsb.rs /tmp/ycsb.rs.orig && echo restored
echo VERIFY_DONE
