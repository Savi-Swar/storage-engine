#!/usr/bin/env bash
# CI for the client conformance kit: the reference driver passes every case,
# and the kit catches a client that retries writes without a session.
# Usage: scripts/rkv-conformance-ci.sh <target/release dir>
set -euo pipefail
R=${1:-target/release}
here=$(dirname "$0")
python3 -I "$here/rkv_conformance.py" --driver "$R/rkv-client-driver" --rkv "$R/rkv" --port 26100
out=$(mktemp)
if RKV_DRIVER_BREAK=no-session python3 -I "$here/rkv_conformance.py" --driver "$R/rkv-client-driver" \
  --rkv "$R/rkv" --port 26600 --only retry --json "$out"; then
  echo "FAIL: the kit passed a driver that retries puts without a session"
  exit 1
fi
# Caught for the right reason, not an inconclusive run.
grep -q '"code": "retry-applied-twice"' "$out" || { echo "FAIL: negative control failed for another reason:"; cat "$out"; exit 1; }
echo "conformance kit: reference passes, negative control caught"
