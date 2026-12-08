#!/usr/bin/env bash
# A local rkv cluster for other projects' tests and soaks (docs/protocol.md).
#
#   scripts/rkv-cluster.sh up [nodes]     start nodes (default 3), wait for a leader,
#                                         print the client addresses, comma-separated
#   scripts/rkv-cluster.sh addrs          print them again
#   scripts/rkv-cluster.sh kill <n>       SIGKILL node n (a crash: no shutdown)
#   scripts/rkv-cluster.sh restart <n>    start node n again on its data directory
#   scripts/rkv-cluster.sh status         `rkv status` of every shard
#   scripts/rkv-cluster.sh down           stop every node and delete the cluster
#
# Environment: RKV (binary, default target/release/rkv), RKV_CLUSTER_DIR (state,
# default $TMPDIR/rkv-cluster), RKV_CLUSTER_PORT (first port, default 24100; node i
# listens on port + (i-1)*100), RKV_CLUSTER_SYNC=1 to fsync (off by default: tests).
#
# There is deliberately no "wipe": a founding node restarted on an empty
# directory would forget its Raft term and vote. A lost disk is a membership
# change (`rkv move-replica`, `rkv add-node`), not a restart.
set -euo pipefail
RKV=${RKV:-target/release/rkv}
D=${RKV_CLUSTER_DIR:-${TMPDIR:-/tmp}/rkv-cluster}
BASE=${RKV_CLUSTER_PORT:-24100}

addr() { echo "127.0.0.1:$((BASE + ($1 - 1) * 100))"; }
nodes() { cat "$D/nodes"; }
peers() {
  local i
  for i in $(seq 1 "$(nodes)"); do printf -- '--peer %s=%s ' "$i" "$(addr "$i")"; done
}
addrs() {
  local i out=()
  for i in $(seq 1 "$(nodes)"); do out+=("$(addr "$i")"); done
  (IFS=,; echo "${out[*]}")
}
alive() { [ -f "$D/n$1.pid" ] && kill -0 "$(cat "$D/n$1.pid")" 2>/dev/null; }
start() {
  local sync=--no-sync
  [ "${RKV_CLUSTER_SYNC:-0}" = 1 ] && sync=
  # shellcheck disable=SC2046
  "$RKV" server --id "$1" --dir "$D/n$1" $(peers) $sync >>"$D/n$1.log" 2>&1 &
  echo $! >"$D/n$1.pid"
}
stop() {
  if alive "$1"; then
    kill -9 "$(cat "$D/n$1.pid")" 2>/dev/null || true
    while alive "$1"; do sleep 0.05; done
  fi
  rm -f "$D/n$1.pid"
}
map() {
  local i args=()
  for i in $(seq 1 "$(nodes)"); do args+=(--node "$i=$(addr "$i")"); done
  "$RKV" init-map "${args[@]}" --out "$D/shards.json" >/dev/null
}

case ${1:-} in
  up)
    n=${2:-3}
    [ -e "$D/nodes" ] && { echo "a cluster is already up in $D (run down first)" >&2; exit 1; }
    mkdir -p "$D"
    echo "$n" >"$D/nodes"
    for i in $(seq 1 "$n"); do start "$i"; done
    map
    # Ready when a write goes through (a leader is elected and a quorum is up).
    for _ in $(seq 100); do
      if "$RKV" put --map "$D/shards.json" rkv-cluster/ready 1 >/dev/null 2>&1; then
        addrs
        exit 0
      fi
      sleep 0.1
    done
    echo "no leader after 10 s; logs in $D" >&2
    exit 1
    ;;
  addrs) addrs ;;
  kill) stop "$2" ;;
  restart)
    alive "$2" && { echo "node $2 is running" >&2; exit 1; }
    start "$2"
    ;;
  status) "$RKV" status --map "$D/shards.json" ;;
  down)
    [ -e "$D/nodes" ] || exit 0
    for i in $(seq 1 "$(nodes)"); do stop "$i"; done
    rm -rf "$D"
    ;;
  *)
    sed -n '2,18p' "$0"
    exit 2
    ;;
esac
