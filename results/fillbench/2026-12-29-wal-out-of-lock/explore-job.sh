#!/bin/bash
# Unscored exploration, attempt 4: B = main c199890, C = the WAL-out-of-lock commit (this checkout).
# fillrandom 8M x 100 B, 8 threads, seed 1 (Dec 22 R cell), 3 rounds alternating order; 1 timed R per arm;
# fillseq 8M x 100 B once per arm; then a same-file pwrite microbench at 1/4/8 threads.
set -u
OUT=${OUT:?}; mkdir -p "$OUT"
lscpu | grep -E 'Model name' | tee "$OUT/cpu.txt"; nproc | tee -a "$OUT/cpu.txt"; df -T . | tee -a "$OUT/cpu.txt"
git worktree add -q ../b c19989029f72379abc1d6c8e3787c72a88c223b8 || exit 101
(cd ../b && CARGO_TARGET_DIR=$PWD/../tb cargo build --release --bin ycsb) > "$OUT/build-b.log" 2>&1 || { tail -30 "$OUT/build-b.log"; exit 100; }
CARGO_TARGET_DIR=$PWD/../tc cargo build --release --bin ycsb > "$OUT/build-c.log" 2>&1 || { tail -30 "$OUT/build-c.log"; exit 100; }
bin() { case $1 in b) echo "$PWD/../tb/release/ycsb" ;; c) echo "$PWD/../tc/release/ycsb" ;; esac; }
run() { # name arm workload extra
  rm -rf d; timeout 600 $(bin $2) --engine lsm --workload $3 --records 8000000 --value-size 100 --threads 8 --seed 1 --dir d $4 --json "$OUT/$1.json" > "$OUT/$1.log" 2>&1
  echo "$1 rc=$? $(grep -m1 -o '[0-9.]* writes/s' "$OUT/$1.log")" | tee -a "$OUT/summary.txt"
}
for r in 1 2 3; do
  if [ $((r % 2)) = 1 ]; then o="b c"; else o="c b"; fi
  for a in $o; do run "r$r-$a" $a fillrandom ""; done
done
for a in b c; do run "t-$a" $a fillrandom "--time-write-path"; done
for a in c b; do run "s-$a" $a fillseq ""; done
rm -rf d
cat > pw.py <<'PY'
import os, time, threading, sys, itertools
N=200000; rec=b'x'*130
for T in (1,4,8):
    path='pw.log'; fd=os.open(path, os.O_CREAT|os.O_WRONLY|os.O_TRUNC)
    ctr=itertools.count(); lock=threading.Lock()
    def run():
        for _ in range(N//T):
            with lock: off=next(ctr)*len(rec)
            os.pwrite(fd, rec, off)
    t=time.perf_counter(); ths=[threading.Thread(target=run) for _ in range(T)]
    [x.start() for x in ths]; [x.join() for x in ths]
    print(T, 'threads wall us/op', round((time.perf_counter()-t)/N*1e6, 3)); os.close(fd); os.remove(path)
PY
python3 -I pw.py | tee "$OUT/pwrite.txt"
cat "$OUT/summary.txt"
