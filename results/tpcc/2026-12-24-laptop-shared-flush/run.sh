#!/bin/bash
# The scored A/B for the TPC-C laptop retry (prediction.md in this
# directory). Run on the laptop, on AC power with the lid open, in a slot
# with no other session's work running.
#
#   run.sh <B bin dir> <C bin dir> <scratch dir> <out dir> <B full SHA> <C full SHA>
#
# B is main's build (tpcc and rkv from `cargo build --release` at the B
# commit named in prediction.md), C this branch's. Each bin dir holds tpcc
# and rkv. The workload is the Dec 4 slot's: 5 rkv processes, 10
# warehouses, 32 terminals, 10 s warmup, 60 s measured, the Raft log
# fsynced, seeds 1, 2 and 3. C adds only --shared-flush. Seeds 1 and 3
# run B first, seed 2 runs C first.
#
# Before each run it waits, for at most 3 minutes, until
# ~/Projects/bin/cpubusy reads 1.5 busy cores or fewer (the machine's
# gate since Dec 8; see the addendum in prediction.md), then runs whatever
# it reads and records the reading and whether the gate was met. It stops
# if the laptop is on battery. It records uptime, the power source and
# the top 10 processes by CPU before and after every run. A run's exit
# code and times go to <out>/steps.tsv whatever happened; nothing is
# retried.
set -u
B=${1:?B bin dir}; C=${2:?C bin dir}; S=${3:?scratch dir}; OUT=${4:?out dir}
B_SHA=${5:?the full SHA B was built at}; C_SHA=${6:?the full SHA C was built at}
mkdir -p "$OUT" "$S"
printf 'run\tbuild\tseed\trc\tstart\tsecs\tload_before\tload_after\twaited_secs\tbusy_before\tquiet_gate_met\n' > "$OUT/steps.tsv"
quiet() { # prints "<seconds waited> <busy cores> <true|false>"
  local t0 b; t0=$(date +%s)
  while :; do
    b=$("$HOME/Projects/bin/cpubusy")
    if awk -v b="$b" 'BEGIN{exit !(b <= 1.5)}'; then echo "$(($(date +%s) - t0)) $b true"; return; fi
    [ $(($(date +%s) - t0)) -ge 180 ] && { echo "$(($(date +%s) - t0)) $b false"; return; }
    sleep 5
  done
}
one() { # build seed
  local b=$1 seed=$2 bin flags="" name waited busy met rc t0 lb
  name="$b-seed$seed"
  case $b in b) bin=$B ;; c) bin=$C; flags="--shared-flush" ;; esac
  pmset -g batt | head -1 | grep -q "AC Power" || { echo "on battery: stopping"; exit 90; }
  read -r waited busy met <<< "$(quiet)"
  { echo "== before $(date -u +%H:%M:%SZ)"; uptime; pmset -g batt | head -1; ps -Ao pcpu,rss,comm -r | head -11; } > "$OUT/$name.host.txt" 2>&1
  rm -rf "${S:?}/work"
  lb=$(sysctl -n vm.loadavg); t0=$(date +%s)
  # shellcheck disable=SC2086
  timeout 900 "$bin/tpcc" --nodes 5 --warehouses 10 --terminals 32 --warmup 10 --duration 60 --seed "$seed" \
    --dir "$S/work" --out "$OUT/$name" $flags > "$OUT/$name.log" 2>&1
  rc=$?
  { echo "== after $(date -u +%H:%M:%SZ)"; uptime; pmset -g batt | head -1; ps -Ao pcpu,rss,comm -r | head -11; } >> "$OUT/$name.host.txt" 2>&1
  printf '%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\n' "$name" "$b" "$seed" "$rc" "$t0" "$(($(date +%s) - t0))" "$lb" "$(sysctl -n vm.loadavg)" "$waited" "$busy" "$met" >> "$OUT/steps.tsv"
  echo "$name rc=$rc waited=${waited}s busy=$busy gate_met=$met"
}
printf 'B %s\nC %s\n' "$B_SHA" "$C_SHA" > "$OUT/builds.txt"
shasum -a 256 "$B/tpcc" "$B/rkv" "$C/tpcc" "$C/rkv" > "$OUT/binaries.txt" 2>&1
one b 1; one c 1
one c 2; one b 2
one b 3; one c 3
rm -rf "${S:?}/work"
