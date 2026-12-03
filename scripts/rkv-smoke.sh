#!/usr/bin/env bash
# Real-process smoke of the rkv admin CLI: three founding nodes plus one
# that joins later. Puts, split, delete, add-node, rebalance, status (every
# replica of a shard must agree on its voters), merge, and reads after.
# Usage: scripts/rkv-smoke.sh [path/to/rkv]   (default target/release/rkv)
set -euo pipefail
RKV=${1:-target/release/rkv}
BASE=${RKV_SMOKE_PORT:-23100}
W=$(mktemp -d)
pids=()
cleanup() {
  kill "${pids[@]}" 2>/dev/null || true
  wait 2>/dev/null || true
  rm -rf "$W"
}
trap cleanup EXIT
fail() {
  echo "FAIL: $*"
  for f in "$W"/n*.log; do echo "--- $f"; tail -20 "$f"; done
  exit 1
}
addr() { echo "127.0.0.1:$((BASE + ($1 - 1) * 100))"; }
FOUNDERS=(--peer "1=$(addr 1)" --peer "2=$(addr 2)" --peer "3=$(addr 3)")
for i in 1 2 3; do
  "$RKV" server --id "$i" --dir "$W/n$i" "${FOUNDERS[@]}" --no-sync >"$W/n$i.log" 2>&1 &
  pids+=($!)
done
"$RKV" server --id 4 --dir "$W/n4" --join "${FOUNDERS[@]}" --peer "4=$(addr 4)" --no-sync >"$W/n4.log" 2>&1 &
pids+=($!)
sleep 1
M=$W/shards.json
"$RKV" init-map --node "1=$(addr 1)" --node "2=$(addr 2)" --node "3=$(addr 3)" --out "$M" >/dev/null
for k in a b c d e f g h i j k l m n o p q r s t u v w x y z; do
  "$RKV" put --map "$M" "key-$k" "val-$k" >/dev/null || fail "put $k"
done
"$RKV" split --map "$M" key-m || fail split
"$RKV" del --map "$M" key-p >/dev/null || fail del
"$RKV" add-node --map "$M" "4=$(addr 4)" || fail add-node
"$RKV" rebalance --map "$M" || fail rebalance
# Membership agreement, compared only once every replica of a shard has
# applied the same log prefix (a status taken mid-replication may catch one
# replica an entry behind). Disagreement at equal applied index is a bug.
settled=0
for _ in $(seq 40); do
  "$RKV" status --map "$M" >"$W/status.txt" || fail status
  if ! grep -q unreachable "$W/status.txt" &&
    awk '/^shard/ { s = $2 }
         /applied/ { match($0, /applied [0-9]+/); a = substr($0, RSTART, RLENGTH)
                     if (s in first) { if (first[s] != a) bad = 1 } else first[s] = a }
         END { exit bad }' "$W/status.txt"; then
    settled=1
    break
  fi
  sleep 0.25
done
cat "$W/status.txt"
[ "$settled" = 1 ] || fail "replicas did not converge on an applied index"
awk '/^shard/ { s = $2 }
     /voters/ { match($0, /voters \[[^]]*\]/); v[s] = v[s] "|" substr($0, RSTART, RLENGTH) }
     END { for (k in v) { n = split(v[k], a, "|"); for (i = 3; i <= n; i++) if (a[i] != a[2]) { print "disagree " k v[k]; exit 1 } } }' \
  "$W/status.txt" || fail "replicas disagree on membership at the same applied index"
n=$("$RKV" scan --map "$M" --limit 100 | wc -l | tr -d ' ')
[ "$n" = 25 ] || fail "scan before merge: $n rows"
"$RKV" merge --map "$M" 0 || fail merge
"$RKV" show-map --map "$M"
n=$("$RKV" scan --map "$M" --limit 100 | wc -l | tr -d ' ')
[ "$n" = 25 ] || fail "scan after merge: $n rows"
[ "$("$RKV" get --map "$M" key-p)" = "(nil)" ] || fail "deleted key-p came back"
[ "$("$RKV" get --map "$M" key-q)" = "val-q" ] || fail "key-q"
echo "rkv smoke OK"
