#!/bin/bash
# Dispatch and collect the jobs of the larger-than-memory, fsync-on
# head-to-head against RocksDB. It PRINTS the exact command and does nothing
# else, unless --go is given. dispatch.md is the procedure.
#
#   bash dispatch.sh dry                      the unscored dry run
#   bash dispatch.sh job <type> <1|2>         one scored job
#   bash dispatch.sh job <type> <1|2> --replace   the replacement of a failed job
#   bash dispatch.sh collect <run id>         wait, download, copy into this tree
#   bash dispatch.sh cancel <run id>          cancel a run past its stop bound
#   bash dispatch.sh plan                     the 14 scored commands, in order
#
# Types: W L100 L1000 YR100 YR1000 YW100 YW1000. With --go: `dry` and `job`
# call offload -n (dispatch, do not wait) and `job` appends
# "<type> <index> <run id>" to dispatched.txt; `collect` runs `offload wait`,
# then copies the download to runner/<run id>/ (a job in dispatched.txt) or
# dry-run/<run id>/ (anything else) and prints the command's own exit code.
# A job is refused while 2 dispatched jobs are not collected yet, and when it
# is out of turn (job 1 of each type in the order above, then job 2 of each);
# a replacement is refused unless score.py --replace says the stop rule calls
# for it.
#
# A run that ended and left no artifact is collected as a note,
# no-artifact.json, which makes the job void. `cancel` refuses a run younger
# than its stop bound: a run cancelled before it is void and not replaced.
set -u
HERE=$(cd "$(dirname "$0")" && pwd)
OFFLOAD=${OFFLOAD:-$HOME/Projects/bin/offload}
OFFLOAD_DIR=${OFFLOAD_DIR:-$HOME/Projects/.offload}
OFFLOAD_REPO=Savi-Swar/offload
GH=${GH:-gh}
SCORER=${SCORER:-$HERE/score.py}
LIST=${DISPATCHED:-$HERE/dispatched.txt}
REPO=Savi-Swar/storage-engine
PIN=cfdeef5104a1c94de13fb2b12c222fc4e90d0976
IN_FLIGHT=1 T_DRY=260 STOP_JOB=300 STOP_DRY=310
TYPES="W L100 L1000 YR100 YR1000 YW100 YW1000"
minutes() {
  case $1 in
    W) echo 75 ;; L100) echo 220 ;; L1000) echo 180 ;; YR100) echo 120 ;;
    YR1000) echo 120 ;; YW100) echo 140 ;; YW1000) echo 155 ;; *) return 1 ;;
  esac
}

go=0 replace=0
args=()
for a in "$@"; do
  case $a in
    --go) go=1 ;;
    --replace) replace=1 ;;
    *) args+=("$a") ;;
  esac
done
die() { echo "dispatch.sh: $*" >&2; exit 2; }
usage() { sed -n '6,11p' "$0" >&2; exit 2; }

# The scripts travel in the command: gzip, base64, one line each.
unpack() { printf 'echo %s | base64 -d | gunzip > /tmp/%s' "$(gzip -9 -n -c "$HERE/$1" | base64 | tr -d '\n')" "$2"; }
job_command() { printf '%s && PIN=%s JOB=%s IDX=%s bash /tmp/ltm-job.sh' "$(unpack job.sh ltm-job.sh)" "$PIN" "$1" "$2"; }
dry_command() {
  printf '%s && %s && PIN=%s JOBSH=/tmp/ltm-job.sh bash /tmp/ltm-dry.sh' \
    "$(unpack job.sh ltm-job.sh)" "$(unpack dry.sh ltm-dry.sh)" "$PIN"
}
listed() { grep -v '^#' "$LIST" 2>/dev/null | awk 'NF == 3'; }
uncollected() {
  listed | while read -r _ _ id; do
    [ -f "$HERE/runner/$id/offload.json" ] || [ -f "$HERE/runner/$id/no-artifact.json" ] || echo "$id"
  done
}
check_job() {
  local n total turn why
  total=$(listed | wc -l | tr -d ' ')
  if [ "$replace" = 1 ]; then
    why=$(python3 -I -B "$SCORER" --replace "$1" "$2" "$HERE" "$LIST" 2>&1) \
      || die "the stop rule calls for no replacement of $1 $2: ${why:-score.py failed}"
  else
    turn=$(for i in 1 2; do for t in $TYPES; do echo "$t $i"; done; done | sed -n "$((total + 1))p")
    [ -n "$turn" ] || die "all 14 first jobs are dispatched (a failed one is replaced with --replace)"
    [ "$1 $2" = "$turn" ] || die "job $((total + 1)) is $turn, not $1 $2"
  fi
  n=$(uncollected | wc -l | tr -d ' ')
  [ "$n" -lt "$IN_FLIGHT" ] || die "$n jobs are dispatched and not collected: at most $IN_FLIGHT in flight"
}
# run_state <run id>: "<status> <conclusion|-> <created> <ended> <minutes since created>"
run_state() {
  "$GH" run view "$1" --repo "$OFFLOAD_REPO" --json status,conclusion,createdAt,updatedAt \
    | python3 -I -c '
import datetime, json, sys
r = json.load(sys.stdin)
t = lambda x: datetime.datetime.strptime(x, "%Y-%m-%dT%H:%M:%SZ").replace(tzinfo=datetime.timezone.utc)
age = (datetime.datetime.now(datetime.timezone.utc) - t(r["createdAt"])).total_seconds() // 60
print(r["status"], r["conclusion"] or "-", r["createdAt"], r["updatedAt"], int(age))'
}
show() { printf '%s -n -t %s %s %s %s\n' "$OFFLOAD" "$1" "$REPO" "$PIN" "'$2'"; }
send() {  # send <minutes> <command>: prints the run id
  local out id
  out=$("$OFFLOAD" -n -t "$1" "$REPO" "$PIN" "$2") || die "offload did not dispatch (exit $?)"
  id=${out##*/}
  case $id in ''|*[!0-9]*) die "no run id in offload's output: $out" ;; esac
  echo "$id"
}

case ${args[0]:-} in
  dry)
    cmd=$(dry_command)
    if [ "$go" = 1 ]; then
      id=$(send "$T_DRY" "$cmd") || exit 2
      echo "dry run dispatched as $id; next: bash dispatch.sh collect $id --go"
    else
      show "$T_DRY" "$cmd"
    fi
    ;;
  job)
    t=${args[1]:-} i=${args[2]:-}
    tmo=$(minutes "$t") || usage
    case $i in 1 | 2) ;; *) usage ;; esac
    cmd=$(job_command "$t" "$i")
    if [ "$go" = 1 ]; then
      check_job "$t" "$i"
      id=$(send "$tmo" "$cmd") || exit 2
      echo "$t $i $id" >> "$LIST"
      echo "$t $i dispatched as $id and appended to dispatched.txt; next: bash dispatch.sh collect $id --go"
    else
      show "$tmo" "$cmd"
      echo "# then append '$t $i <run id>' to dispatched.txt (--go does both)" >&2
    fi
    ;;
  collect)
    id=${args[1]:-}
    case $id in ''|*[!0-9]*) usage ;; esac
    if listed | awk -v j="$id" '$3 == j { f = 1 } END { exit !f }'; then dest=$HERE/runner/$id; else dest=$HERE/dry-run/$id; fi
    log=${TMPDIR:-/tmp}/ltm-collect-$id.log
    if [ "$go" != 1 ]; then
      echo "$OFFLOAD wait $id > $log 2>&1; echo \"offload wait exit: \$?\""
      echo "cp -R $OFFLOAD_DIR/$id/offload-$id-*/ $dest"
      echo "grep -- '--- rc=' $dest/offload.log; cat $dest/offload.json"
      exit 0
    fi
    [ ! -e "$dest" ] || die "$dest exists already"
    "$OFFLOAD" wait "$id" > "$log" 2>&1
    wait=$?
    echo "offload wait exit: $wait (log: $log)"
    src=$(find "$OFFLOAD_DIR/$id" -mindepth 1 -maxdepth 1 -type d -name "offload-$id-*" 2>/dev/null | sort | sed -n 1p)
    if [ -z "$src" ] || [ ! -f "$src/offload.json" ] || [ ! -f "$src/offload.log" ]; then
      # No artifact: note how the run ended, so the job reads as void.
      st=$(run_state "$id") || die "no downloaded artifact under $OFFLOAD_DIR/$id, and gh could not read run $id"
      read -r status conclusion created ended _ <<< "$st"
      [ "$status" = completed ] \
        || die "no downloaded artifact under $OFFLOAD_DIR/$id, and run $id has not ended ($status): wait, or cancel it past its stop bound"
      mkdir -p "$dest"
      printf '{"run": "%s", "status": "%s", "conclusion": "%s", "created_at": "%s", "ended_at": "%s", "noted_at": "%s", "offload_wait_rc": %d}\n' \
        "$id" "$status" "$conclusion" "$created" "$ended" "$(date -u +%FT%TZ)" "$wait" > "$dest/no-artifact.json"
      echo "no artifact: the run ended $conclusion; noted in $dest/no-artifact.json; the job is void"
      exit 0
    fi
    mkdir -p "$(dirname "$dest")"
    cp -R "$src" "$dest" || die "copy to $dest failed"
    echo "copied to $dest"
    # The offload run is green whatever the command returned: this is the result.
    grep -- '--- rc=' "$dest/offload.log" || echo "NO '--- rc=' LINE: the command did not finish; the job is void"
    cat "$dest/offload.json"
    ;;
  cancel)
    id=${args[1]:-}
    case $id in ''|*[!0-9]*) usage ;; esac
    if listed | awk -v j="$id" '$3 == j { f = 1 } END { exit !f }'; then bound=$STOP_JOB; else bound=$STOP_DRY; fi
    st=$(run_state "$id") || die "gh could not read run $id"
    read -r status _ created _ age <<< "$st"
    [ "$status" != completed ] || die "run $id has ended: collect it"
    [ "$age" -ge "$bound" ] \
      || die "run $id was created $age minutes ago ($created); the stop bound is $bound: a run cancelled before it is void and not replaced"
    if [ "$go" = 1 ]; then
      "$GH" run cancel "$id" --repo "$OFFLOAD_REPO" || die "gh run cancel failed"
      echo "run $id cancelled at $age minutes; next: bash dispatch.sh collect $id --go"
    else
      echo "$GH run cancel $id --repo $OFFLOAD_REPO"
    fi
    ;;
  plan)
    for i in 1 2; do
      for t in $TYPES; do
        echo "# $t $i"
        show "$(minutes "$t")" "$(job_command "$t" "$i")"
      done
    done
    ;;
  *) usage ;;
esac
