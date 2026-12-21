set -u
# Arms: P = e02e64c (before read batching), M = main (read batching, no admission control), H = this head.
# The readflood bench is this head's for every arm (it resends Overloaded gets; P and M never send one).
MAIN=c9e5494edba1e8dc2b93c751a32d8147a515d4a8
PRE=e02e64ca6b2f1e62963a4890fef41735491775a9
echo "host nproc=$(nproc) $(uname -r) mem_avail_kib=$(awk '/MemAvailable/ {print $2}' /proc/meminfo) load=$(cut -d' ' -f1-3 /proc/loadavg)"
echo "cpu $(grep -m1 'model name' /proc/cpuinfo | cut -d: -f2) mhz=$(grep -m1 'cpu MHz' /proc/cpuinfo | cut -d: -f2)"
cargo build --release --bins > /tmp/bH.log 2>&1 || { echo head build failed; tail -20 /tmp/bH.log; exit 9; }
mkdir -p /tmp/arm-H /tmp/arm-M /tmp/arm-P
cp target/release/rkv target/release/readflood /tmp/arm-H/
cp target/release/readflood /tmp/arm-M/; cp target/release/readflood /tmp/arm-P/
git fetch -q origin "$MAIN" && git worktree add -q /tmp/main "$MAIN" || { echo main fetch failed; exit 9; }
( cd /tmp/main && CARGO_TARGET_DIR=/tmp/t-M cargo build --release --bin rkv > /tmp/bM.log 2>&1 ) || { echo main build failed; tail -20 /tmp/bM.log; exit 9; }
cp /tmp/t-M/release/rkv /tmp/arm-M/
git fetch -q origin "$PRE" && git worktree add -q /tmp/pre "$PRE" || { echo pre checkout failed; exit 9; }
( cd /tmp/pre && CARGO_TARGET_DIR=/tmp/t-P cargo build --release --bin rkv > /tmp/bP.log 2>&1 ) || { echo pre build failed; tail -20 /tmp/bP.log; exit 9; }
cp /tmp/t-P/release/rkv /tmp/arm-P/
echo "head $(git rev-parse HEAD) main $(git -C /tmp/main rev-parse HEAD) pre $(git -C /tmp/pre rev-parse HEAD)"
for a in H M P; do echo "arm $a rkv $(sha256sum /tmp/arm-$a/rkv | cut -c1-12) readflood $(sha256sum /tmp/arm-$a/readflood | cut -c1-12)"; done
r=0
for arm in $ORDER; do
  r=$((r+1))
  echo "round $r arm $arm start $(date -u +%T) load=$(cut -d' ' -f1-3 /proc/loadavg) mem_avail_kib=$(awk '/MemAvailable/ {print $2}' /proc/meminfo)"
  d=$(mktemp -d /tmp/rf-XXXX)
  timeout 300 /tmp/arm-$arm/readflood --rounds 1 --label "$arm-$JOB-r$r" --base-port $((20000 + 1000 * r)) --dir "$d" > /tmp/row.txt 2> /tmp/err.txt
  rc=$?
  echo "round $r arm $arm rc=$rc end $(date -u +%T)"
  grep '^{' /tmp/row.txt | sed 's/^/ROW /'
  [ $rc -ne 0 ] && tail -20 /tmp/err.txt
  rm -rf -- "$d"
done
echo done
