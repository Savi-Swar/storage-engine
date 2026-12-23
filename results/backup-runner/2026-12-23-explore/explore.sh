#!/usr/bin/env bash
# Backup runner measurement, exploratory (unscored): what a free hosted
# runner offers (space after cleanup, a second volume, filesystem, sudo,
# drop_caches) and what an 8 GiB source costs to make, back up and restore,
# with and without the page cache dropped before each step (bench --drop-caches). Nothing here is
# a scored figure; it sizes the frozen prediction and its power statement.
set -u
OUT=${OUT:?}; GIB=${GIB:-8}
mkdir -p "$OUT/bench-warm" "$OUT/bench-mnt" "$OUT/tickload"
git rev-parse HEAD > "$OUT/commit.txt"
snap() {
  { date -u +%FT%TZ; lscpu | grep -E 'Model name|^CPU\(s\)'; free -m; cat /proc/loadavg
    df -B1 -T / /mnt . 2>&1; lsblk -o NAME,SIZE,TYPE,MOUNTPOINT,ROTA,FSTYPE 2>&1
    findmnt -T . 2>&1; findmnt -T /mnt 2>&1; } > "$OUT/$1" 2>&1
}
snap machine-before.txt
drop() { sync; echo 3 | sudo -n tee /proc/sys/vm/drop_caches > /dev/null; echo $?; }
echo "sudo -n: $(sudo -n true 2>&1 && echo ok)" > "$OUT/caps.txt"
echo "drop_caches rc: $(drop)" >> "$OUT/caps.txt"
t0=$(date +%s)
sudo -n rm -rf /usr/local/lib/android /usr/share/dotnet /opt/ghc /usr/local/.ghcup /opt/hostedtoolcache/CodeQL /usr/local/share/boost /usr/share/swift 2>>"$OUT/caps.txt"
sudo -n docker image prune -af > /dev/null 2>&1
echo "cleanup secs: $(( $(date +%s) - t0 ))" >> "$OUT/caps.txt"
snap machine-after-cleanup.txt
MNT=""
if sudo -n mkdir -p /mnt/bk 2>>"$OUT/caps.txt" && sudo -n chown "$(id -u):$(id -g)" /mnt/bk && touch /mnt/bk/t; then
  MNT=/mnt/bk; rm -f /mnt/bk/t
  [ "$(stat -c %d /mnt/bk)" = "$(stat -c %d .)" ] && echo "/mnt is the same device as the work dir" >> "$OUT/caps.txt" || echo "/mnt is a separate device" >> "$OUT/caps.txt"
fi
echo "mnt: ${MNT:-none}" >> "$OUT/caps.txt"
cat "$OUT/caps.txt"
t0=$(date +%s)
cargo build --release --bin backup --bin tickload > "$OUT/build.txt" 2>&1 || { tail -30 "$OUT/build.txt"; exit 100; }
echo "build secs: $(( $(date +%s) - t0 ))" | tee -a "$OUT/caps.txt"
B=target/release
# calibrate bytes per row, then make the source
t0=$(date +%s)
$B/tickload --rows 20000000 --dir ../ts-cal --keep --out "$OUT/tickload" > "$OUT/tickload-cal.txt" 2>&1
cal_secs=$(( $(date +%s) - t0 )); cal_bytes=$(du -sb ../ts-cal | cut -f1); rm -rf ../ts-cal
[ -n "$cal_bytes" ] && [ "$cal_bytes" -gt 0 ] || { cat "$OUT/tickload-cal.txt"; exit 102; }
rows=$(python3 -c "print(int(20000000 * $GIB * 2**30 / $cal_bytes))")
echo "calibration: 20000000 rows, $cal_bytes bytes, $cal_secs s; source rows $rows" | tee -a "$OUT/caps.txt"
t0=$(date +%s)
$B/tickload --rows $rows --dir ../ts-src --keep --out "$OUT/tickload" > "$OUT/tickload-src.txt" 2>&1 || { tail -20 "$OUT/tickload-src.txt"; exit 101; }
echo "source: $(du -sb ../ts-src | cut -f1) bytes, $(ls ../ts-src/*.sst | wc -l) tables, $(( $(date +%s) - t0 )) s" | tee -a "$OUT/caps.txt"
snap machine-with-source.txt
# 1. current bench, warm, same volume
$B/backup bench --db ../ts-src --work ../bw --json "$OUT/bench-warm" --ceiling > "$OUT/bench-warm.txt" 2>&1; echo "bench warm rc $?" | tee -a "$OUT/caps.txt"
# 2. the same bench with the page cache dropped before every timed step
mkdir -p "$OUT/bench-cold"
$B/backup bench --db ../ts-src --work ../bc --json "$OUT/bench-cold" --ceiling --drop-caches > "$OUT/bench-cold.txt" 2>&1; echo "bench cold rc $?" | tee -a "$OUT/caps.txt"
# 3. bench with the work dir on /mnt, if writable
if [ -n "$MNT" ]; then
  $B/backup bench --db ../ts-src --work $MNT/w --json "$OUT/bench-mnt" --ceiling > "$OUT/bench-mnt.txt" 2>&1; echo "bench mnt rc $?" | tee -a "$OUT/caps.txt"
fi
snap machine-end.txt
cat "$OUT/caps.txt"; grep -h "MiB/s\|dropped" "$OUT"/bench-*.txt | head -60
