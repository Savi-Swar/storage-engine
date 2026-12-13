#!/bin/bash
# Validation of the linearizability checker on recorded histories.
#
#   validate.sh record  WORK NEW OLD NEG   record the histories into WORK
#   validate.sh recheck WORK NEW OUT       re-check them, reports into OUT
#
# NEW, OLD and NEG are directories that each hold a `jepsen` built from
# this tree and an `rkv` beside it (jepsen starts the `rkv` next to itself):
#   NEW  rkv from this tree
#   OLD  rkv built from c4133f6, main before PR 125
#   NEG  rkv from this tree with --features negative-controls
# Two recordings run side by side on separate port ranges.
set -u
NEMESIS=split,kill,pause,partition,stall

rec() { # label, bin dir, seed, seconds, base port, env assignment
  local out=$WORK/$1-seed$3
  rm -rf "$out"; mkdir -p "$out"
  env "$6" timeout $(($4 + 900)) "$2/jepsen" --duration "$4" --nemesis $NEMESIS \
    --seed "$3" --base-port "$5" --save-history --out "$out" > "$out/log.txt" 2>&1
  echo "record $1 seed $3 rc=$?"
}

case "${1:-}" in
record)
  WORK=$2 NEW=$3 OLD=$4 NEG=$5
  ( for s in 11 12 13; do rec c4133f6 "$OLD" $s 120 21000 X=1; done
    rec planted "$NEG" 21 120 21000 RKV_BREAK=reads-skip-serve-bounds
    rec fix "$NEW" 31 120 21000 X=1
    rec fix600 "$NEW" 33 600 21000 X=1 ) &
  ( for s in 14 15 16; do rec c4133f6 "$OLD" $s 120 24000 X=1; done
    rec planted "$NEG" 22 120 24000 RKV_BREAK=reads-skip-serve-bounds
    rec fix "$NEW" 32 120 24000 X=1 ) &
  wait
  ;;
recheck)
  WORK=$2 NEW=$3 OUT=$4
  mkdir -p "$OUT"
  for h in "$WORK"/*/*.history; do
    d=$(dirname "$h"); label=$(basename "$d")
    plant=""
    case $label in fix*) plant="--plant 400 --seed 7" ;; esac
    # shellcheck disable=SC2086
    "$NEW/jepsen" --recheck "$h" --reference --segments-out "$d/segments" $plant \
      > "$OUT/$label.json" 2> "$d/recheck.err"
    echo "recheck $label rc=$? sha256=$(shasum -a 256 "$h" | cut -c1-64)"
  done
  ;;
*)
  sed -n '2,13p' "$0"; exit 2 ;;
esac
