#!/usr/bin/env bash
# A local rkv cluster for other projects' tests and soaks (docs/protocol.md).
#
#   scripts/rkv-cluster.sh up [nodes]     start nodes (default 3), wait for a leader,
#                                         print the client addresses, comma-separated
#   scripts/rkv-cluster.sh addrs          print them again
#   scripts/rkv-cluster.sh kill <n>       SIGKILL node n (a crash: no shutdown)
#   scripts/rkv-cluster.sh restart <n>    start node n again on its data directory
#   scripts/rkv-cluster.sh pause <n>      SIGSTOP node n; `cont <n>` lets it run again
#   scripts/rkv-cluster.sh status         `rkv status` of every shard
#   scripts/rkv-cluster.sh halt           kill every node and keep the cluster's data
#   scripts/rkv-cluster.sh resume         start every node of a halted cluster again
#   scripts/rkv-cluster.sh down           stop every node and delete the cluster
#
# Environment: RKV (binary, default target/release/rkv), RKV_CLUSTER_DIR (state,
# default $TMPDIR/rkv-cluster), RKV_CLUSTER_PORT (first port, default 24100; node i
# listens on port + (i-1)*100), RKV_CLUSTER_SYNC=1 to fsync (off by default: tests),
# RKV_CLUSTER_CHAOS=1 to let nodes take fault-injection requests (soaks only),
# RKV_CLUSTER_READY_S (how long up and resume wait for a leader, default 10).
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
  local sync=--no-sync chaos=
  [ "${RKV_CLUSTER_SYNC:-0}" = 1 ] && sync=
  [ "${RKV_CLUSTER_CHAOS:-0}" = 1 ] && chaos=--chaos
  # shellcheck disable=SC2046,SC2086
  "$RKV" server --id "$1" --dir "$D/n$1" $(peers) $sync $chaos >>"$D/n$1.log" 2>&1 &
  echo $! >"$D/n$1.pid"
}
# Ready when a write goes through (a leader is elected and a quorum is up).
ready() {
  local tries=$((${RKV_CLUSTER_READY_S:-10} * 10))
  for _ in $(seq "$tries"); do
    if "$RKV" put --map "$D/shards.json" rkv-cluster/ready 1 >/dev/null 2>&1; then
      addrs
      return 0
    fi
    sleep 0.1
  done
  echo "no leader after ${RKV_CLUSTER_READY_S:-10} s; logs in $D" >&2
  return 1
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
    ready
    ;;
  resume)
    [ -e "$D/nodes" ] || { echo "no cluster in $D" >&2; exit 1; }
    for i in $(seq 1 "$(nodes)"); do
      alive "$i" && { echo "node $i is running" >&2; exit 1; }
    done
    for i in $(seq 1 "$(nodes)"); do start "$i"; done
    ready
    ;;
  halt)
    [ -e "$D/nodes" ] || exit 0
    for i in $(seq 1 "$(nodes)"); do stop "$i"; done
    ;;
  pause)
    alive "$2" || { echo "node $2 is not running" >&2; exit 1; }
    kill -STOP "$(cat "$D/n$2.pid")"
    ;;
  cont)
    alive "$2" || { echo "node $2 is not running" >&2; exit 1; }
    kill -CONT "$(cat "$D/n$2.pid")"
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
    sed -n '2,23p' "$0"
    exit 2
    ;;
esac
