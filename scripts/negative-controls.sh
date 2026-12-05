#!/usr/bin/env bash
# Negative controls for the Jepsen checkers: run jepsen against servers built
# with deliberate bugs and require that the checker fails each run. Results
# go to results/evidence/jepsen-txn/negative-*.json (transactions) and
# results/evidence/jepsen/negative-*.json (registers, learner nemesis).
#   scripts/negative-controls.sh [seconds per run, default 30]
set -euo pipefail
SECS=${1:-30}
cargo build --release --features negative-controls --bin rkv --bin jepsen
OUT=results/evidence/jepsen-txn
mkdir -p "$OUT"
for bug in ignore-locks no-first-committer-wins; do
  tmp=$(mktemp -d)
  set +e
  RKV_BREAK=$bug target/release/jepsen --txn --duration "$SECS" --clients 4 \
    --nemesis none --seed 1 --out "$tmp" >"$tmp/log.txt" 2>&1
  rc=$?
  set -e
  f=$(ls "$tmp"/*.json | head -1)
  if [ "$rc" -eq 0 ]; then
    echo "FAIL: checker passed a server with bug $bug"; tail -20 "$tmp/log.txt"; exit 1
  fi
  python3 -I - "$f" "$bug" "$rc" "$OUT/negative-$bug.json" <<'PY'
import json, sys
src, bug, rc, dst = sys.argv[1:]
d = json.load(open(src))
d["negative_control"] = {"bug": bug, "exit_code": int(rc)}
json.dump(d, open(dst, "w"), indent=2)
t = d.get("txn") or {}
problems = t.get("problems") or []
si = t.get("si_violation")
if not problems and si is None:
    sys.exit(f"{bug}: exit {rc} but the result records no problem; not a detection")
print(f"{bug}: exit {rc}, {len(problems)} audit problems, final total "
      f"{t.get('final_total')} of {t.get('expected_total')}; SI checker: {str(si)[:160]}")
PY
  rm -rf "$tmp"
done
# The learner nemesis (register mode, check-quorum off) must catch a leader
# that lets a learner's heartbeat reply confirm a read: a stale read.
OUT=results/evidence/jepsen
mkdir -p "$OUT"
for bug in learner-read-quorum; do
  tmp=$(mktemp -d)
  set +e
  RKV_BREAK=$bug target/release/jepsen --nemesis learner --no-check-quorum \
    --duration "$SECS" --clients 4 --seed 1 --out "$tmp" >"$tmp/log.txt" 2>&1
  rc=$?
  set -e
  f=$(ls "$tmp"/*.json | head -1)
  if [ "$rc" -eq 0 ]; then
    echo "FAIL: checker passed a server with bug $bug"; tail -20 "$tmp/log.txt"; exit 1
  fi
  python3 -I - "$f" "$bug" "$rc" "$OUT/negative-$bug.json" <<'PY'
import json, sys
src, bug, rc, dst = sys.argv[1:]
d = json.load(open(src))
d["negative_control"] = {"bug": bug, "exit_code": int(rc)}
json.dump(d, open(dst, "w"), indent=2)
if d.get("linearizable") is not False:
    sys.exit(f"{bug}: exit {rc} but the result is not a linearizability violation")
print(f"{bug}: exit {rc}, not linearizable: {d['violation'].splitlines()[0]}")
PY
  rm -rf "$tmp"
done
# Rebuild the normal binaries so nothing later runs the broken server.
cargo build --release --bin rkv --bin jepsen
