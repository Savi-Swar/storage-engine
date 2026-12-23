set -u
nproc; lscpu | grep "Model name"; git rev-parse HEAD
echo "clippy: done in offload run 51284122599 (rc=0)"
cargo test --release --features rocksdb-bench --bin ycsb > tests.log 2>&1; echo "harness tests rc=$?"; grep -E '^test result|FAILED|panicked' tests.log | head
cargo test --release --features rocksdb-bench --bin ycsb --no-run > nr.log 2>&1
BIN=$(grep -o 'Executable unittests src/bin/ycsb.rs ([^)]*)' nr.log | sed 's/.*(//; s/)$//'); echo "bin $BIN"
[ -x "$BIN" ] || { echo "no test binary"; exit 3; }
pass=0; fail=0
for i in $(seq 1 100); do
  if timeout 120 $BIN --exact tests::no_compaction_leaves_rocksdb_with_its_flushes_in_l0 --test-threads 1 > one.log 2>&1; then pass=$((pass+1)); else fail=$((fail+1)); grep -m2 "panicked\|assert" one.log; fi
done
echo "REPEAT pass=$pass fail=$fail"
# Mutant M1: --no-compaction no longer disables auto compactions.
cp src/bin/ycsb.rs /tmp/ycsb.rs.orig
python3 - <<'PY'
p="src/bin/ycsb.rs"; t=open(p).read(); a="            opts.set_disable_auto_compactions(true);\n"
assert t.count(a)==1; open(p,"w").write(t.replace(a,""))
PY
cargo test --release --features rocksdb-bench --bin ycsb --no-run > m1build.log 2>&1 || { echo "M1 build failed"; tail -20 m1build.log; }
MB=$(grep -o 'Executable unittests src/bin/ycsb.rs ([^)]*)' m1build.log | sed 's/.*(//; s/)$//')
k=0; for i in 1 2 3 4 5; do timeout 120 $MB --exact tests::no_compaction_leaves_rocksdb_with_its_flushes_in_l0 --test-threads 1 > m1.log 2>&1 || k=$((k+1)); done
echo "M1 (flag ignored): failed $k of 5"; grep -m1 "panicked at" m1.log
cp /tmp/ycsb.rs.orig src/bin/ycsb.rs; cmp src/bin/ycsb.rs /tmp/ycsb.rs.orig && echo restored
echo VERIFY_DONE
