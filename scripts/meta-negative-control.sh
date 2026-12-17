#!/usr/bin/env bash
# Negative control for the map checks of `jepsen --meta` (docs/jepsen.md,
# "Meta mode"): run it against a meta group built with a deliberate bug and
# require that a map check fails, then run the same seed without the bug
# and require that every check passes.
#
# The bug, RKV_BREAK=map-cas-overwrites (feature negative-controls): the
# meta group installs every CAS whatever epoch it expected, so an admin
# that lost a race overwrites the winner's claim.
#
#   scripts/meta-negative-control.sh [seconds per run, default 30] [out dir]
#
# Reports go to the out dir (default results/evidence/jepsen-meta):
# negative-map-cas-overwrites.json and unbroken-map-cas-overwrites.json.
# SEED picks the seed (default 1). The binaries are built into target/nc,
# so target/release keeps the normal ones.
set -euo pipefail
SECS=${1:-30}
OUT=${2:-results/evidence/jepsen-meta}
SEED=${SEED:-1}
BUG=map-cas-overwrites
cargo build --release --features negative-controls --bin rkv --bin jepsen --target-dir target/nc
mkdir -p "$OUT"

# run <name> <expected exit> <env arguments>: one run; its report, with
# the exit code added, becomes $OUT/<name>-$BUG.json.
run() {
  local name=$1 want=$2 tmp rc f
  shift 2
  tmp=$(mktemp -d)
  set +e
  env "$@" target/nc/release/jepsen --meta --nemesis admin-race --duration "$SECS" \
    --clients 2 --keys 5 --seed "$SEED" --out "$tmp" >"$tmp/log.txt" 2>&1
  rc=$?
  set -e
  f=$(find "$tmp" -maxdepth 1 -name '*.json' | head -1)
  if [ -z "$f" ]; then
    echo "FAIL: $name run wrote no report (exit $rc)"; tail -20 "$tmp/log.txt"; exit 1
  fi
  python3 -I - "$f" "$BUG" "$rc" "$want" "$name" "$OUT/$name-$BUG.json" <<'PY'
import json, sys
src, bug, rc, want, name, dst = sys.argv[1:]
rc, want = int(rc), int(want)
d = json.load(open(src))
d["negative_control"] = {"bug": bug, "run": name, "exit_code": rc}
json.dump(d, open(dst, "w"), indent=2)
meta = d.get("meta") or {}
checks = meta.get("map_checks") or {}
failed = sorted(k for k, v in checks.items() if v["result"] == "fail")
other = sorted(k for k, v in checks.items() if v["result"] not in ("pass", "fail"))
fired = (d.get("rkv_break_fired") or {}).get(bug, 0)
admin = meta.get("admin") or {}
races = admin.get("races_different_keys", 0)
what = (f"{name}: exit {rc}, break fired {fired} times, {races} races on different keys, "
        f"{len(checks)} map checks, failed: {failed or 'none'}")
if not checks:
    sys.exit(f"{what}: the report has no map checks")
if name == "negative":
    # Caught means a map check failed (not a timeout, not an undecided
    # check), and the bug did fire.
    if rc != want or not failed:
        sys.exit(f"FAIL: {what}: the map checks did not catch {bug}")
    if fired == 0:
        sys.exit(f"FAIL: {what}: the bug never fired, so this run shows nothing")
    for k in failed:
        print(f"  {k}: {checks[k]['problems'][0][:300]}")
else:
    if rc != want or failed or other or fired:
        sys.exit(f"FAIL: {what}; undecided: {other or 'none'}: the unbroken run of the same seed must pass")
    if d.get("linearizable") is not True:
        sys.exit(f"FAIL: {what}: not linearizable")
print(what)
PY
  rm -rf "$tmp"
}

run negative 1 "RKV_BREAK=$BUG"
# The same binaries and seed without the bug.
run unbroken 0 -u RKV_BREAK
