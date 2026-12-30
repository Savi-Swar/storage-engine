#!/bin/bash
# Dispatch and collect the jobs of the 1000 B fills against RocksDB on main
# 306ff06. It PRINTS the exact command and does nothing else, unless --go is
# given. dispatch.md in this directory is the procedure this implements.
#
#   bash dispatch.sh dry                 the unscored dry run (-t 25)
#   bash dispatch.sh job <slot>          the scored job of slot 1 to 6 (-t 60)
#   bash dispatch.sh job <slot> --replace   the one replacement of a void job
#   bash dispatch.sh collect <run id>    wait, download, copy into this tree
#   bash dispatch.sh plan                every scored command, in order
#
# With --go: `dry` and `job` call offload -n (dispatch, do not wait) and
# `job` appends "<slot> <run id>" to dispatched.txt; `collect` runs
# `offload wait`, then copies the download to runner/<run id>/ (a job in
# dispatched.txt) or dry-run/<run id>/ (anything else) and prints the
# command's own exit code. A job is refused while 2 dispatched jobs are not
# collected yet (at most 2 in flight) and when its slot already has its job;
# a replacement is refused before all 6 first jobs are collected and when
# both replacements are used.
set -u
HERE=$(cd "$(dirname "$0")" && pwd)
OFFLOAD=${OFFLOAD:-$HOME/Projects/bin/offload}
OFFLOAD_DIR=${OFFLOAD_DIR:-$HOME/Projects/.offload}
LIST=${DISPATCHED:-$HERE/dispatched.txt}
REPO=Savi-Swar/storage-engine
PIN=306ff0617a03b187de0c60291451f6931022d04a
SLOTS=6 REPLACEMENTS=2 IN_FLIGHT=2 T_JOB=60 T_DRY=25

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
usage() { sed -n '5,9p' "$0" >&2; exit 2; }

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
  else
    [ "$n" = 0 ] || die "slot $slot already has a job (a void one is replaced with --replace)"
  fi
  n=$(uncollected | wc -l | tr -d ' ')
  [ "$n" -lt "$IN_FLIGHT" ] || die "$n jobs are dispatched and not collected: at most $IN_FLIGHT in flight"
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
    echo "offload wait exit: $? (log: $log)"
    src=$(find "$OFFLOAD_DIR/$id" -mindepth 1 -maxdepth 1 -type d -name "offload-$id-*" 2>/dev/null | sort | sed -n 1p)
    [ -n "$src" ] && [ -f "$src/offload.json" ] && [ -f "$src/offload.log" ] \
      || die "no downloaded artifact with offload.json and offload.log under $OFFLOAD_DIR/$id"
    mkdir -p "$(dirname "$dest")"
    cp -R "$src" "$dest" || die "copy to $dest failed"
    echo "copied to $dest"
    # The offload run is green whatever the command returned: this is the result.
    grep -- '--- rc=' "$dest/offload.log" || echo "NO '--- rc=' LINE: the command did not finish; the job is void"
    cat "$dest/offload.json"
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
