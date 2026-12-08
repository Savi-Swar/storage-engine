#!/usr/bin/env bash
# Smoke of scripts/rkv-cluster.sh, the cluster other projects' CI starts:
# up, write and read, crash one node and keep writing on the other two,
# restart it, read everything back through each node, down.
# Usage: RKV=target/release/rkv scripts/rkv-cluster-smoke.sh
set -euo pipefail
here=$(dirname "$0")
export RKV_CLUSTER_DIR=${RKV_CLUSTER_DIR:-$(mktemp -d)/c}
export RKV_CLUSTER_PORT=${RKV_CLUSTER_PORT:-24500}
RKV=${RKV:-target/release/rkv}
C="$here/rkv-cluster.sh"
trap '"$C" down' EXIT
fail() {
  echo "FAIL: $*"
  for f in "$RKV_CLUSTER_DIR"/n*.log; do echo "--- $f"; tail -20 "$f"; done
  exit 1
}
addrs=$("$C" up 3) || fail up
[ "$(echo "$addrs" | tr , '\n' | wc -l | tr -d ' ')" = 3 ] || fail "addrs: $addrs"
M=$RKV_CLUSTER_DIR/shards.json
"$RKV" put --map "$M" k1 v1 >/dev/null || fail "put k1"
[ "$("$RKV" get --map "$M" k1)" = v1 ] || fail "get k1"
"$C" kill 1
"$RKV" put --map "$M" k2 v2 >/dev/null || fail "put k2 with node 1 down"
"$C" restart 1
# Every node, node 1 included, serves both keys (reads go through the leader,
# so this checks the cluster, and that node 1 came back and is reachable).
for i in 1 2 3; do
  one=$RKV_CLUSTER_DIR/one-$i.json
  "$RKV" init-map --node "$i=$(echo "$addrs" | cut -d, -f"$i")" --out "$one" >/dev/null
  for kv in k1=v1 k2=v2; do
    ok=0
    for _ in $(seq 50); do
      if [ "$("$RKV" get --map "$one" "${kv%=*}" 2>/dev/null)" = "${kv#*=}" ]; then ok=1; break; fi
      sleep 0.1
    done
    [ "$ok" = 1 ] || fail "node $i: ${kv%=*}"
  done
done
"$C" status >/dev/null || fail status
echo "rkv-cluster smoke: ok"
