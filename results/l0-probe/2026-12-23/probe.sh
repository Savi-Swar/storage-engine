set -u
python3 - <<'PY'
p="src/bin/ycsb.rs"; t=open(p).read()
a='''            "--records",
            "40000",'''
assert t.count(a)==1
t=t.replace(a,'''            "--records",
            Box::leak(std::env::var("PROBE_RECORDS").unwrap_or("40000".into()).into_boxed_str()),''')
b='''        let off = fill_row("rocksdb", &["--no-compaction"]);
        assert!(files(&off)[0] > 4, "{off}");'''
assert t.count(b)==1
t=t.replace(b,'''        let off = fill_row("rocksdb", &["--no-compaction"]);
        {
            let cf = off["engine_stats"]["cfstats"].as_str().unwrap();
            let l0 = cf.lines().find(|l| l.trim_start().starts_with("L0 ")).unwrap_or("");
            let cnt = l0.split_whitespace().nth(16).unwrap_or("?");
            let stops = cf.split("memtable-limit-stops: ").nth(1).and_then(|s| s.split(',').next()).unwrap_or("?");
            eprintln!("L0PROBE records={} on_l0={} on_deeper={} off_l0={} off_deeper={} off_flush_jobs={} memtable_stops={}",
                std::env::var("PROBE_RECORDS").unwrap_or("40000".into()), files(&on)[0], files(&on)[1..].iter().sum::<u64>(),
                files(&off)[0], files(&off)[1..].iter().sum::<u64>(), cnt, stops);
        }
        assert!(files(&off)[0] > 4, "{off}");''')
open(p,"w").write(t)
PY
nproc; lscpu | grep "Model name"
cargo test --release --features rocksdb-bench --bin ycsb --no-run > build.log 2>&1 || { tail -40 build.log; exit 2; }
grep -n "Executable" build.log
BIN=$(grep -o 'Executable unittests src/bin/ycsb.rs ([^)]*)' build.log | sed 's/.*(//; s/)$//'); echo "bin $BIN"
[ -x "$BIN" ] || { echo "no test binary"; tail -20 build.log; exit 3; }
for R in 40000 100000; do
  for i in $(seq 1 150); do
    PROBE_RECORDS=$R timeout 120 $BIN --exact tests::no_compaction_leaves_rocksdb_with_its_flushes_in_l0 --nocapture --test-threads 1 > one.log 2>&1; rc=$?
    echo "$(grep -o 'L0PROBE.*' one.log | head -1) rc=$rc i=$i"
  done
done
echo PROBE_DONE
