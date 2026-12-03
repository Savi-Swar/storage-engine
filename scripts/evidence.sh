#!/usr/bin/env bash
# Short correctness evidence behind the README's replication and ingest
# figures (about two minutes, safe on a shared machine). Writes committed
# files; the README cites results/evidence/summary.json, and
# scripts/check_readme_numbers.py checks the README against it.
#
#   scripts/evidence.sh [LOBSTER message csv]
set -euo pipefail
cd "$(dirname "$0")/.."
SRC=${1:-$HOME/Projects/exchange-engine/data/lobster/AMZN_2012-06-21_34200000_57600000_message_10.csv}
D=results/evidence
rm -rf "$D" && mkdir -p "$D"
uptime >"$D/uptime-before.txt"
cargo build --release --bins --tests -q

# Leader failover on three in-process TCP nodes, 10 runs.
for _ in $(seq 10); do
  LSM_EVIDENCE_DIR=$D cargo test -q --release --test cluster leader_failover >/dev/null 2>&1
done

# Real-process fault injection, the same 12 s run CI does.
rm -rf "$D/jepsen" && mkdir -p "$D/jepsen"
target/release/jepsen --duration 12 --clients 2 --keys 3 --seed 1 --out "$D/jepsen" 2>"$D/jepsen/stderr.txt"

# Tick ingest smoke: 200k rows of the real LOBSTER day with LZ4.
mkdir -p "$D/tickload"
if [ -f "$SRC" ]; then
  target/release/tickload --source "$SRC" --rows 200000 --symbols 4 --compression lz4 --out "$D/tickload" >/dev/null 2>"$D/tickload/stderr.txt"
else
  target/release/tickload --rows 200000 --symbols 4 --compression lz4 --out "$D/tickload" >/dev/null 2>"$D/tickload/stderr.txt"
fi
uptime >"$D/uptime-after.txt"
python3 -I scripts/evidence_summary.py "$D"
