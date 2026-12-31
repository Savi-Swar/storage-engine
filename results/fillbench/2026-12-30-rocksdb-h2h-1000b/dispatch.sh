#!/bin/bash
# Dispatch and collect the jobs of the 1000 B fills against RocksDB on main
# 306ff06. It PRINTS the exact command and does nothing else, unless --go is
# given. dispatch.md in this directory is the procedure this implements.
#
#   bash dispatch.sh dry                 the unscored dry run (-t 25)
#   bash dispatch.sh job <slot>          the scored job of slot 1 to 6 (-t 60)
#   bash dispatch.sh job <slot> --replace   the one replacement of a void job
#   bash dispatch.sh collect <run id>    wait, download, copy into this tree
#   bash dispatch.sh cancel <run id>     cancel a run past its stop bound
#   bash dispatch.sh plan                every scored command, in order
#
# With --go: `dry` and `job` call offload -n (dispatch, do not wait) and
# `job` appends "<slot> <run id>" to dispatched.txt; `collect` runs
# `offload wait`, then copies the download to runner/<run id>/ (a job in
# dispatched.txt) or dry-run/<run id>/ (anything else) and prints the
# command's own exit code. A job is refused while 2 dispatched jobs are not
# collected yet (at most 2 in flight) and when its slot already has its job;
# a replacement is refused before all 6 first jobs are collected, when
# both replacements are used, and when score.py --replace says the stopping
# rule does not call for one in that slot.
#
# Addendum (prediction.md): a run that ended and left no artifact is
# collected as a note, no-artifact.json, which makes the job void; a run
# still queued or running STOP_JOB minutes (a dry run: STOP_DRY) after
# GitHub created it is cancelled with `cancel` and then collected. `cancel`
# refuses a run younger than its bound: a run cancelled before it is void
# and is not replaced.
set -u
HERE=$(cd "$(dirname "$0")" && pwd)
OFFLOAD=${OFFLOAD:-$HOME/Projects/bin/offload}
OFFLOAD_DIR=${OFFLOAD_DIR:-$HOME/Projects/.offload}
OFFLOAD_REPO=Savi-Swar/offload
GH=${GH:-gh}
SCORER=${SCORER:-$HERE/score.py}
LIST=${DISPATCHED:-$HERE/dispatched.txt}
REPO=Savi-Swar/storage-engine
PIN=306ff0617a03b187de0c60291451f6931022d04a
SLOTS=6 REPLACEMENTS=2 IN_FLIGHT=2 T_JOB=60 T_DRY=25 STOP_JOB=120 STOP_DRY=50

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
usage() { sed -n '5,11p' "$0" >&2; exit 2; }

# The script travels in the command: gzip, base64, one line.
carried() {
  printf 'echo %s | base64 -d | gunzip > /tmp/h2h-ext.sh && bash /tmp/h2h-ext.sh' \
    "$(gzip -9 -n -c "$HERE/$1" | base64 | tr -d '\n')"
}
listed() { grep -v '^#' "$LIST" 2>/dev/null | awk 'NF == 2'; }
in_slot() { listed | awk -v s="$1" '$1 == s' | wc -l | tr -d ' '; }
uncollected() {
  listed | while read -r _ id; do
    [ -f "$HERE/runner/$id/offload.json" ] || echo "$id"
  done
}
check_job() {
  local slot=$1 n used
  case $slot in [1-9]*) ;; *) die "slot must be 1 to $SLOTS" ;; esac
  [ "$slot" -ge 1 ] && [ "$slot" -le "$SLOTS" ] || die "slot must be 1 to $SLOTS"
  n=$(in_slot "$slot")
  used=$(( $(listed | wc -l) - $(listed | awk '{print $1}' | sort -u | wc -l) ))
  if [ "$replace" = 1 ]; then
    [ "$(listed | wc -l | tr -d ' ')" -ge "$SLOTS" ] || die "replacements go out after all $SLOTS first jobs"
    listed | sed -n "1,${SLOTS}p" | while read -r _ id; do
      [ -f "$HERE/runner/$id/offload.json" ] || { echo "$id"; break; }
    done | grep -q . && die "replacements go out after all $SLOTS first jobs have finished and are collected"
    [ "$n" = 1 ] || die "slot $slot has $n jobs: a replacement needs exactly one (void) job"
    [ "$used" -lt "$REPLACEMENTS" ] || die "both replacements are used"
    why=$(python3 -I -B "$SCORER" --replace "$slot" "$HERE" "$LIST" 2>&1) \
      || die "the stopping rule calls for no replacement in slot $slot: ${why:-score.py failed}"
  else
    [ "$n" = 0 ] || die "slot $slot already has a job (a void one is replaced with --replace)"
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
    cmd=$(carried dry.sh)
    if [ "$go" = 1 ]; then
      id=$(send "$T_DRY" "$cmd") || exit 2
      echo "dry run dispatched as $id; next: bash dispatch.sh collect $id --go"
    else
      show "$T_DRY" "$cmd"
    fi
    ;;
  job)
    slot=${args[1]:-}
    [ -n "$slot" ] || usage
    cmd=$(carried job.sh)
    if [ "$go" = 1 ]; then
      check_job "$slot"
      id=$(send "$T_JOB" "$cmd") || exit 2
      echo "$slot $id" >> "$LIST"
      echo "slot $slot dispatched as $id and appended to dispatched.txt; next: bash dispatch.sh collect $id --go"
    else
      show "$T_JOB" "$cmd"
      echo "# then append '$slot <run id>' to dispatched.txt (--go does both)" >&2
    fi
    ;;
  collect)
    id=${args[1]:-}
    case $id in ''|*[!0-9]*) usage ;; esac
    if listed | awk -v j="$id" '$2 == j { f = 1 } END { exit !f }'; then dest=$HERE/runner/$id; else dest=$HERE/dry-run/$id; fi
    log=${TMPDIR:-/tmp}/h2h-collect-$id.log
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
    if listed | awk -v j="$id" '$2 == j { f = 1 } END { exit !f }'; then bound=$STOP_JOB; else bound=$STOP_DRY; fi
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
    cmd=$(carried job.sh)
    for slot in $(seq 1 "$SLOTS"); do
      echo "# slot $slot"
      show "$T_JOB" "$cmd"
    done
    ;;
  *) usage ;;
esac
