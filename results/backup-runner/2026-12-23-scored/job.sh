#!/usr/bin/env bash
# Backup runner measurement, scored job (prediction.md beside this file).
# On one hosted runner: clean up, record the machine, check the engine source
# tree and the free space, build, run tests/backup.rs, generate a D_GIB GiB
# tickload source, then ROUNDS rounds of
# `backup bench --ceiling --drop-caches`, each writing its own JSON record
# before the next round starts.
# Exit: 101 tests failed, 102 build or source generation failed, 103 wrong
# source tree or too little free space, else the number of failed rounds.
set -u
OUT=${OUT:?}; D_GIB=${D_GIB:-8}; ROUNDS=${ROUNDS:-3}; IDX=${IDX:-0}
SRC_TREE=75e37de428861a7c59aa55a43a261090e406e04a
mkdir -p "$OUT/bench" "$OUT/tickload"
printf '%s\nIDX=%s\n' "$(git rev-parse HEAD)" "$IDX" > "$OUT/commit.txt"
[ "$(git rev-parse HEAD:src)" = "$SRC_TREE" ] || { echo "src tree $(git rev-parse HEAD:src) is not $SRC_TREE"; exit 103; }
snap() {
  { date -u +%FT%TZ; lscpu | grep -E 'Model name|^CPU\(s\)'; grep -E 'MemTotal|MemAvailable' /proc/meminfo; cat /proc/loadavg
    df -B1 -T . 2>&1; lsblk -o NAME,SIZE,TYPE,MOUNTPOINT,ROTA,FSTYPE 2>&1; findmnt -T . 2>&1; } > "$OUT/$1" 2>&1
}
t0=$(date +%s)
sudo -n rm -rf /usr/local/lib/android /usr/share/dotnet /opt/ghc /usr/local/.ghcup /opt/hostedtoolcache/CodeQL /usr/local/share/boost /usr/share/swift 2>/dev/null
sudo -n docker image prune -af > /dev/null 2>&1
echo "cleanup_secs $(( $(date +%s) - t0 ))" > "$OUT/job.txt"
snap machine.txt
free=$(df -B1 --output=avail . | tail -1 | tr -d ' ')
need=$(( 3 * D_GIB * 1073741824 + 5000000000 ))
echo "free_bytes $free need_bytes $need" >> "$OUT/job.txt"
[ "$free" -ge "$need" ] || { echo "free $free < need $need"; exit 103; }
cargo build --release --bin backup --bin tickload > "$OUT/build.txt" 2>&1 || { tail -30 "$OUT/build.txt"; exit 102; }
cargo test --release --test backup > "$OUT/tests.txt" 2>&1 || { tail -30 "$OUT/tests.txt"; exit 101; }
grep -E "^test result" "$OUT/tests.txt"
B=target/release
# 53.13 bytes per row, from the exploratory calibration (1,062,568,411 bytes for 20,000,000 rows).
rows=$(( D_GIB * 1073741824 * 20000000 / 1062568411 ))
t0=$(date +%s)
$B/tickload --rows $rows --dir ../src-db --keep --out "$OUT/tickload" > "$OUT/tickload.txt" 2>&1 || { tail -20 "$OUT/tickload.txt"; exit 102; }
echo "source_rows $rows source_bytes $(du -sb ../src-db | cut -f1) source_tables $(ls ../src-db/*.sst | wc -l) source_secs $(( $(date +%s) - t0 ))" | tee -a "$OUT/job.txt"
snap machine-with-source.txt
failed=0
for r in $(seq 1 "$ROUNDS"); do
  mkdir -p "$OUT/bench/round$r"
  $B/backup bench --db ../src-db --work ../bench-work --json "$OUT/bench/round$r" --ceiling --drop-caches > "$OUT/bench/round$r.txt" 2>&1
  rc=$?; echo "round $r rc $rc load $(cut -d' ' -f1-3 /proc/loadavg)" | tee -a "$OUT/job.txt"
  if [ $rc != 0 ]; then failed=$((failed + 1)); tail -20 "$OUT/bench/round$r.txt"; rm -rf ../bench-work; fi
done
snap machine-end.txt
echo "failed rounds: $failed"; exit $failed
