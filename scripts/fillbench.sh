#!/usr/bin/env bash
# Write-path comparison against RocksDB on this machine: fillseq and
# fillrandom, 100 B and 1000 B values, about 1 GB of user data per run,
# 8 writer threads, REPS runs of each, the two engines in alternating order.
# Each run is one timed step under the bench protocol (~/Projects/BENCH-PROTOCOL.md):
#   gate      memory_pressure free >= 20%, compressor <= 4 GB, no foreign
#             process over 50% CPU, on AC power with the battery >= MIN_BATTERY
#             (default 40: on AC the Mac runs at full speed whatever the charge);
#             gives up after 30 min and releases the lock;
#   lock      HARD in ~/Projects/.bench-lock, held across steps;
#   cooldown  1-minute load <= 2.5, at most 180 s (the wait, the start load
#             and whether the gate was met are recorded);
#   record    top 10 processes by CPU, power, battery, charging, thermal and
#             performance warning levels and swap before and after, in a
#             sidecar JSON per step; a step whose power source or thermal
#             state changed is marked (fillbench_summary.py keeps it out of
#             the medians).
# The lock is removed when the last step ends, or on exit.
#
# For a window the other sessions have agreed to keep clear (they wait on
# the lock), set HOLD_LOCK=1: the lock is taken once and kept while a gate
# waits, a gate that is not met within GATE_WAIT_S (default 120) runs the
# step anyway and marks it `gate_met: false` with what was busy, and no step's
# gate starts after CAP_S (default 2700) from the first lock; a step whose
# gate starts just inside the cap can begin up to GATE_WAIT_S plus its
# cooldown later. A slot that stops at
# the cap says so in `slot.json` (`partial: true`). Another session's lock
# is never overridden: the gate waits for it, up to 30 minutes.
#
# usage: scripts/fillbench.sh <ycsb built with --features rocksdb-bench> <out dir> <data dir> [reps]
set -uo pipefail
BIN=$1
OUT=$2
DATA=$3
REPS=${4:-3}
MIN_BATTERY=${MIN_BATTERY:-40}
HOLD_LOCK=${HOLD_LOCK:-0}
GATE_WAIT_S=${GATE_WAIT_S:-120}
CAP_S=${CAP_S:-2700}
LOCK=$HOME/Projects/.bench-lock
OWNER=${GUARDED_OWNER:-storage-engine}
SHA=$(git rev-parse HEAD)
WHAT="fillseq/fillrandom x 100/1000 B x lsm/rocksdb x $REPS"
if [ -s "$OUT/fill.jsonl" ]; then
  echo "$OUT/fill.jsonl already has runs; give a fresh out dir" >&2
  exit 2
fi
mkdir -p "$OUT/slot" "$DATA"
echo "$SHA" > "$OUT/commit"
{ sysctl -n machdep.cpu.brand_string hw.ncpu hw.memsize; sw_vers -productVersion; rustc --version; } > "$OUT/machine.txt"
# Only ever remove our own lock line.
release() { if grep -q "^$OWNER " "$LOCK" 2>/dev/null; then rm -f "$LOCK"; fi; }
trap release EXIT
# An empty lock file names no holder and no mode (guarded reads it as no
# HARD lock too), so it does not count as someone else's.
others_lock() { [ -s "$LOCK" ] && ! grep -q "^$OWNER " "$LOCK"; }

# Rewrite our own line; otherwise create the file only if it does not exist,
# so a peer that wrote its line since the gate's check is never clobbered.
lock() {
  local line
  line="$OWNER $(date -u +%Y-%m-%dT%H:%M:%SZ) $1 $2"
  if grep -q "^$OWNER " "$LOCK" 2>/dev/null; then echo "$line" > "$LOCK"; return 0; fi
  if [ -f "$LOCK" ] && [ ! -s "$LOCK" ]; then echo "$line" > "$LOCK"; return 0; fi
  ( set -o noclobber; echo "$line" > "$LOCK" ) 2>/dev/null
}
lock_mode() { if grep -q "^$OWNER " "$LOCK" 2>/dev/null; then awk '{print $3}' "$LOCK"; else echo lost; fi; }
load1() { sysctl -n vm.loadavg | awk '{print $2}'; }
swap_mb() { sysctl -n vm.swapusage | sed -E 's/.*used = ([0-9.]+)M.*/\1/' | cut -d. -f1; }
free_pct() { memory_pressure | sed -nE 's/.*free percentage: ([0-9]+)%.*/\1/p'; }
compressor_mb() { top -l 1 | sed -nE 's/.*\(.*, ([0-9]+)([MG]) compressor\).*/\1 \2/p' | awk '{print ($2=="G") ? $1*1024 : $1}'; }
on_ac() { grep -q "AC Power" <<< "$(pmset -g batt | head -1)"; }
battery() { pmset -g batt | grep -Eo '[0-9]+%' | head -1 | tr -d %; }
charging() { if grep -Eq '; (charging|charged|finishing charge);' <<< "$(pmset -g batt | sed -n 2p)"; then echo true; else echo false; fi; }
top10() { ps -Ao pcpu,rss,comm -r | head -11; }
state() {
  python3 -I -c 'import json,sys; print(json.dumps(dict(zip(["uptime","load1","free_pct","compressor_mb","swap_used_mb","power","on_ac","battery_pct","charging","therm","top10"], sys.argv[1:]))))' \
    "$(uptime)" "$(load1)" "$(free_pct)" "$(compressor_mb)" "$(swap_mb)" "$(pmset -g batt | tr '\n' ' ')" "$(on_ac && echo true || echo false)" "$(battery)" "$(charging)" "$(pmset -g therm 2>/dev/null | tr '\n' ' ')" "$(top10)"
}
gate() { # sets GATE_MET and GATE_BUSY
  local t0=$SECONDS f c b busy
  GATE_MET=true; GATE_BUSY=""
  while :; do
    f=$(free_pct); c=$(compressor_mb); b=$(battery)
    # Only the Claude app and CLI are exempt; a build or bench run from a
    # Claude session's scratch directory counts as busy.
    busy=$(ps -Ao pid,pcpu,comm -r | awk 'NR>1 && $2>50 && $0 !~ /\/Claude\.app\/|\/claude$/ {sub(/^ *[0-9]+ +[0-9.]+ +/, ""); print}' | head -3)
    if ! others_lock && [ "${f:-0}" -ge 20 ] && [ "${c:-0}" -le 4096 ] && on_ac && [ "${b:-0}" -ge "$MIN_BATTERY" ] && [ -z "$busy" ]; then return 0; fi
    echo "gate not met: free ${f}%, compressor ${c} MB, battery ${b}% $(on_ac && echo AC || echo 'not on AC'); busy: ${busy:-none}; lock: $(cat "$LOCK" 2>/dev/null || echo none)"
    if [ "$HOLD_LOCK" = 1 ]; then
      # Power and the battery still stop the slot; contention only marks it.
      on_ac && [ "${b:-0}" -ge "$MIN_BATTERY" ] || return 1
      # Another session's lock is never overridden; wait for it at most
      # as long as the default gate does.
      if others_lock && [ $((SECONDS - t0)) -ge 1800 ]; then return 1; fi
      if ! others_lock && [ $((SECONDS - t0)) -ge "$GATE_WAIT_S" ]; then
        GATE_MET=false; GATE_BUSY="free ${f}%, compressor ${c} MB; busy: ${busy:-none}"
        return 0
      fi
      sleep 10; continue
    fi
    if [ $((SECONDS - t0)) -ge 1800 ]; then return 1; fi
    release; sleep 30
  done
}
cooldown() { # sets WAIT_S, START_LOAD, QUIET
  local t0=$SECONDS
  while awk -v l="$(load1)" 'BEGIN{exit !(l > 2.5)}' && [ $((SECONDS - t0)) -lt 180 ]; do sleep 5; done
  WAIT_S=$((SECONDS - t0)); START_LOAD=$(load1)
  if awk -v l="$START_LOAD" 'BEGIN{exit !(l <= 2.5)}'; then QUIET=true; else QUIET=false; fi
}
run_step() { # name order cmd...
  local name=$1 order=$2; shift 2
  if [ "$HOLD_LOCK" = 1 ] && [ -n "${FIRST_LOCK_S:-}" ] && [ $((SECONDS - FIRST_LOCK_S)) -ge "$CAP_S" ]; then
    echo "== cap of ${CAP_S}s reached before $name; stopping (partial slot)"
    PARTIAL=true
    return 4
  fi
  while :; do
    gate || { echo "GATE FAILED for $name (30 min without the gate, or off AC power or below the battery minimum)"; return 2; }
    lock HARD "timing: $name ($WHAT)" && { FIRST_LOCK_S=${FIRST_LOCK_S:-$SECONDS}; break; }
    echo "another session took the lock first; back to the gate"
  done
  cooldown
  local before t0 t1 rc bg mode after
  before=$(state)
  t0=$(date -u +%Y-%m-%dT%H:%M:%SZ)
  echo "== $t0 HARD $name (cooldown ${WAIT_S}s, load $START_LOAD, quiet $QUIET, gate met $GATE_MET${GATE_BUSY:+: $GATE_BUSY})"
  "$@"; rc=$?
  t1=$(date -u +%Y-%m-%dT%H:%M:%SZ)
  bg=false; grep -q "^$OWNER .* HARD " "$LOCK" || bg=true
  mode=$(lock_mode)
  after=$(state)
  python3 -I -c 'import json,sys
n,o,s,t0,t1,rc,bg,mode,b,a,w,l,q,out,gm,gb=sys.argv[1:]; b=json.loads(b); a=json.loads(a)
g=int(a["swap_used_mb"])-int(b["swap_used_mb"])
tc=b["therm"]!=a["therm"]; lost=not (b["on_ac"]=="true" and a["on_ac"]=="true")
json.dump({"step":n,"order":int(o),"commit":s,"start":t0,"end":t1,"exit_code":int(rc),"bg_work":bg=="true","lock_mode_at_end":mode,
 "gate_met":gm=="true","gate_busy":gb,"cooldown_wait_s":int(w),"start_load1":float(l),"quiet_gate_load1_max":2.5,"quiet_gate_met":q=="true",
 "swap_growth_mb":g,"swap_growth_ok":g<=1024,"therm_changed":tc,"ac_lost":lost,
 "battery_pct":[int(b["battery_pct"] or 0),int(a["battery_pct"] or 0)],"charging":[b["charging"]=="true",a["charging"]=="true"],"before":b,"after":a}, open(f"{out}/slot/{n}-{t0}.json","w"), indent=2)' \
    "$name" "$order" "$SHA" "$t0" "$t1" "$rc" "$bg" "$mode" "$before" "$after" "$WAIT_S" "$START_LOAD" "$QUIET" "$OUT" "$GATE_MET" "${GATE_BUSY:-}"
  echo "== $t1 done $name rc=$rc bg_work=$bg"
  return $rc
}

rc=0
order=0
cell=0
for rep in $(seq 1 "$REPS"); do
  for wl in fillseq fillrandom; do
    for vs in 100 1000; do
      if [ "$vs" = 100 ]; then records=8000000; else records=1000000; fi
      if [ $(((rep + cell) % 2)) -eq 0 ]; then engines="lsm rocksdb"; else engines="rocksdb lsm"; fi
      cell=$((cell + 1))
      for engine in $engines; do
        order=$((order + 1))
        run_step "$wl-$vs-$engine-r$rep" "$order" env BENCH_COMMIT="$SHA" "$BIN" --engine "$engine" \
          --workload "$wl" --records "$records" --value-size "$vs" --threads 8 --seed "$rep" \
          --dir "$DATA" --json "$OUT/fill.jsonl" || { rc=$?; break 4; }
      done
    done
  done
done
release; rm -rf "$DATA"
python3 -I -c 'import json,sys; json.dump({"partial":sys.argv[1]=="true","hold_lock":sys.argv[2]=="1","cap_s":int(sys.argv[3]),"exit_code":int(sys.argv[4])}, open(sys.argv[5]+"/slot.json","w"), indent=2)' \
  "${PARTIAL:-false}" "$HOLD_LOCK" "$CAP_S" "$rc" "$OUT"
echo "== slot done $(date -u +%H:%M:%SZ) rc=$rc; lock released"
exit $rc
