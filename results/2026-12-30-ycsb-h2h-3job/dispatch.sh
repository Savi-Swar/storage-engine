#!/bin/bash
# Dispatch and collect the jobs of YCSB A to F against RocksDB, three jobs
# per workload, on main 306ff06. It PRINTS the exact command and does
# nothing else, unless --go is given. dispatch.md is the procedure.
#
#   bash dispatch.sh dry                 the unscored dry run (-t 40)
#   bash dispatch.sh job <A-F>           one scored job of a workload (-t 90)
#   bash dispatch.sh job <A-F> --replace   the replacement of a void job
#   bash dispatch.sh collect <run id>    wait, download, copy into this tree
#   bash dispatch.sh plan                the 18 scored commands, in order
#
# With --go: `dry` and `job` call offload -n (dispatch, do not wait) and
# `job` appends "<workload> <run id>" to dispatched.txt; `collect` runs
# `offload wait`, then copies the download to runner/<run id>/ (a job in
# dispatched.txt) or dry-run/<run id>/ (anything else) and prints the
# command's own exit code. A job is refused while 2 dispatched jobs are not
# collected yet (at most 2 in flight) and when its workload already has its
# 3 first jobs; a replacement is refused before all 18 first jobs are
# collected and when the 4 replacements are used.
set -u
HERE=$(cd "$(dirname "$0")" && pwd)
OFFLOAD=${OFFLOAD:-$HOME/Projects/bin/offload}
OFFLOAD_DIR=${OFFLOAD_DIR:-$HOME/Projects/.offload}
LIST=${DISPATCHED:-$HERE/dispatched.txt}
REPO=Savi-Swar/storage-engine
PIN=306ff0617a03b187de0c60291451f6931022d04a
PER_WORKLOAD=3 REPLACEMENTS=4 IN_FLIGHT=2 T_JOB=90 T_DRY=40
WORKLOADS="A B C D E F"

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

# The script travels in the command: gzip, base64, one line. $2, if given,
# is the workload.
carried() {
  printf 'echo %s | base64 -d | gunzip > /tmp/h2h-ext.sh && %sbash /tmp/h2h-ext.sh' \
    "$(gzip -9 -n -c "$HERE/$1" | base64 | tr -d '\n')" "${2:+W=$2 }"
}
listed() { grep -v '^#' "$LIST" 2>/dev/null | awk 'NF == 2'; }
of() { listed | awk -v w="$1" '$1 == w' | wc -l | tr -d ' '; }
uncollected() {
  listed | while read -r _ id; do
    [ -f "$HERE/runner/$id/offload.json" ] || echo "$id"
  done
}
check_job() {
  local w=$1 n total first
  case $w in A|B|C|D|E|F) ;; *) die "workload must be A to F" ;; esac
  n=$(of "$w")
  total=$(listed | wc -l | tr -d ' ')
  first=$((PER_WORKLOAD * 6))
  if [ "$replace" = 1 ]; then
    [ "$total" -ge "$first" ] || die "replacements go out after all $first first jobs ($total so far)"
    listed | sed -n "1,${first}p" | while read -r _ id; do
      [ -f "$HERE/runner/$id/offload.json" ] || { echo "$id"; break; }
    done | grep -q . && die "replacements go out after all $first first jobs have finished and are collected"
    [ "$((total - first))" -lt "$REPLACEMENTS" ] || die "all $REPLACEMENTS replacements are used"
    [ "$n" -lt "$((2 * PER_WORKLOAD))" ] || die "workload $w has $n jobs: each first job is replaced once at most"
  else
    [ "$n" -lt "$PER_WORKLOAD" ] || die "workload $w already has its $PER_WORKLOAD first jobs (a void one is replaced with --replace)"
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
    w=${args[1]:-}
    case $w in A|B|C|D|E|F) ;; *) usage ;; esac
    cmd=$(carried job.sh "$w")
    if [ "$go" = 1 ]; then
      check_job "$w"
      id=$(send "$T_JOB" "$cmd") || exit 2
      echo "$w $id" >> "$LIST"
      echo "workload $w dispatched as $id and appended to dispatched.txt; next: bash dispatch.sh collect $id --go"
    else
      show "$T_JOB" "$cmd"
      echo "# then append '$w <run id>' to dispatched.txt (--go does both)" >&2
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
    for round in 1 2 3; do
      for w in $WORKLOADS; do
        echo "# round $round, workload $w"
        show "$T_JOB" "$(carried job.sh "$w")"
      done
    done
    ;;
  *) usage ;;
esac
