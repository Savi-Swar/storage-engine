# shellcheck shell=bash
# Sourced by ab.sh and mem.sh. Builds both commits and refuses other ones.
set -u
BASE=899762aa7b5b7296d1f63dbaa61f75477836b836
HEAD_SHA=${HEAD_SHA:?the commit with the fix}
OUT=${OUT:?the folder the runner uploads}
SIZE=${SIZE:-full} # or dry: small data, to try the scripts on a runner
case $SIZE in full | dry) ;; *) echo "void: SIZE=$SIZE"; exit 97 ;; esac
mkdir -p "$OUT/rows" "$OUT/logs"
[ "$(git rev-parse HEAD)" = "$HEAD_SHA" ] || { echo "void: HEAD is not $HEAD_SHA"; exit 97; }
[ "$(nproc)" = 4 ] || { echo "void: $(nproc) vCPUs"; exit 106; }
git worktree add -q /tmp/base "$BASE" || { echo "void: no base"; exit 97; }
mkdir -p /tmp/base/examples && cp examples/memgrowth.rs /tmp/base/examples/
build() { # <dir> <name>: each in its own target directory
  (cd "$1" && CARGO_TARGET_DIR=/tmp/target-$2 cargo build --release --bin ycsb --example memgrowth) > "$OUT/logs/build-$2.log" 2>&1 \
    || { tail -30 "$OUT/logs/build-$2.log"; echo "void: build $2"; exit 100; }
}
build "$PWD" head
build /tmp/base base
{ lscpu; uname -a; free -m; df -h .; uptime; rustc --version; echo "base $BASE head $HEAD_SHA $SIZE"; } > "$OUT/machine.txt"
grep "Model name" "$OUT/machine.txt"
drop() { sync; echo 3 | sudo -n tee /proc/sys/vm/drop_caches > /dev/null; }
