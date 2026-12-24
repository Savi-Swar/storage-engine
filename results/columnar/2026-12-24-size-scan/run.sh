#!/bin/bash
# The scored run for the q4 scan retry (prediction.md in this directory).
# Run on the laptop, on AC power with the lid open, in a slot with no
# other session's work running, from the repository root at commit C.
#
#   run.sh <tsbench of C> <store dir loaded at C> <ticks.duckdb> <out dir> <C full SHA> [<build record>]
#
# The build record, if given, is a file written when tsbench was built
# (commit, `git status --porcelain`, the binary's sha256); it is copied to
# <out>/build-record.txt beside the sha256 taken here.
#
# Five steps, in this order: the engine's queries with statistics off
# (L1), DuckDB's (D1), DuckDB's again (D2), the engine's with statistics
# off again (L2), then the engine's with statistics (S, reported, not part
# of the bar). Each step is the five queries, five runs each after one
# warm-up, as on Dec 8.
#
# Before each step it waits, for at most 3 minutes, until
# ~/Projects/bin/cpubusy reads 1.5 busy cores or fewer (the machine's
# gate), then runs whatever it reads and records the reading and whether
# the gate was met. It stops if the laptop is on battery. It records
# uptime, the power source and the top 10 processes by CPU before and
# after every step. A step's exit code and times go to <out>/steps.tsv
# whatever happened; nothing is retried.
set -u
T=${1:?tsbench binary}; STORE=${2:?store dir}; DUCK=${3:?duckdb file}; OUT=${4:?out dir}
C_SHA=${5:?the full SHA tsbench was built at}
mkdir -p "$OUT"
printf 'step\trc\tstart\tsecs\tload_before\tload_after\twaited_secs\tbusy_before\tquiet_gate_met\n' > "$OUT/steps.tsv"
quiet() { # prints "<seconds waited> <busy cores> <true|false>"
  local t0 b; t0=$(date +%s)
  while :; do
    b=$("$HOME/Projects/bin/cpubusy")
    # A reading that is not a number is a gate that was not read: not met.
    if awk -v b="$b" 'BEGIN{exit !(b ~ /^[0-9]+(\.[0-9]+)?$/ && b + 0 <= 1.5)}'; then echo "$(($(date +%s) - t0)) $b true"; return; fi
    [ $(($(date +%s) - t0)) -ge 180 ] && { echo "$(($(date +%s) - t0)) ${b:-unread} false"; return; }
    sleep 5
  done
}
step() { # name command...
  local name=$1 waited busy met rc t0 lb; shift
  pmset -g batt | head -1 | grep -q "AC Power" || { echo "on battery: stopping"; exit 90; }
  read -r waited busy met <<< "$(quiet)"
  { echo "== before $(date -u +%H:%M:%SZ)"; uptime; pmset -g batt | head -1; ps -Ao pcpu,rss,comm -r | head -11; } > "$OUT/$name.host.txt" 2>&1
  mkdir -p "$OUT/$name"
  lb=$(sysctl -n vm.loadavg); t0=$(date +%s)
  timeout 900 "$@" --out "$OUT/$name" > "$OUT/$name.txt" 2>&1
  rc=$?
  { echo "== after $(date -u +%H:%M:%SZ)"; uptime; pmset -g batt | head -1; ps -Ao pcpu,rss,comm -r | head -11; } >> "$OUT/$name.host.txt" 2>&1
  printf '%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\n' "$name" "$rc" "$t0" "$(($(date +%s) - t0))" "$lb" "$(sysctl -n vm.loadavg)" "$waited" "$busy" "$met" >> "$OUT/steps.tsv"
  echo "$name rc=$rc waited=${waited}s busy=$busy gate_met=$met"
}
printf 'C %s\n' "$C_SHA" > "$OUT/builds.txt"
{ shasum -a 256 "$T"; env -u AI_AGENT duckdb -version | tail -1; ls -l "$DUCK"; du -sk "$STORE"; } > "$OUT/inputs.txt" 2>&1
[ -n "${6:-}" ] && cp "$6" "$OUT/build-record.txt"
lsm() { "$T" query --dir "$STORE" --symbols 64 --runs 5 "$@"; }
duck() { env -u AI_AGENT python3 -I scripts/duckdb_ticks.py query --db "$DUCK" --runs 5 "$@"; }
export -f lsm duck; export T STORE DUCK
step L1 bash -c 'lsm --no-stats "$@"' _
step D1 bash -c 'duck "$@"' _
step D2 bash -c 'duck "$@"' _
step L2 bash -c 'lsm --no-stats "$@"' _
step S bash -c 'lsm "$@"' _
