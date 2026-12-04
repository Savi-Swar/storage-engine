#!/usr/bin/env bash
# Mutation checks for claims the docs make about specific tests: apply one
# deliberate bug at a time, run the test target that should catch it, and
# record whether it did. Each mutant is reverted with `git checkout` before
# the next. Writes results/evidence/mutants.json.
#   scripts/mutants.sh
# Run from a clean checkout of src/ (the script refuses otherwise).
set -euo pipefail
cd "$(dirname "$0")/.."
if ! git diff --quiet -- src; then
  echo "src/ has uncommitted changes; refusing to mutate it" >&2
  exit 1
fi
OUT=results/evidence/mutants.json
tmp=$(mktemp -d)
trap 'git checkout -- src; rm -rf "$tmp"' EXIT

# name | file | perl substitution | test target | test that must fail
MUTANTS=(
  "no-snapshot-barrier|src/sql/online.rs|s/while db\.oldest_snapshot\(\) < s \{/while false \&\& db.oldest_snapshot() < s {/|sql_schema|online_build_waits_for_transactions_older_than_the_index"
  "cut-output-inside-user-key|src/compaction.rs|s/\&\& out_last_uk\.as_slice\(\) != uk/\&\& true/|compaction_parallel|versions_of_one_key_never_straddle_two_files_of_a_level"
)

run() { # target -> writes $tmp/<target>.log, echoes "rc passed failed failing-tests"
  local target=$1 log="$tmp/$1.log"
  set +e
  cargo test --test "$target" -- --test-threads=2 >"$log" 2>&1
  local rc=$?
  set -e
  local failing
  # grep finds nothing on a passing run; that is not an error here.
  failing=$( (grep -E '^test .* \.\.\. FAILED$' "$log" || true) | sed -E 's/^test (.*) \.\.\. FAILED$/\1/' | sort | tr '\n' ' ')
  echo "$rc ${failing:-}"
}

echo "[" >"$tmp/out.json"
first=1
for m in "${MUTANTS[@]}"; do
  IFS='|' read -r name file subst target must_fail <<<"$m"
  base=$(run "$target")
  base_rc=${base%% *}
  perl -0pi -e "$subst" "$file"
  if git diff --quiet -- "$file"; then
    echo "mutant $name did not apply to $file" >&2
    exit 1
  fi
  mut=$(run "$target")
  mut_rc=${mut%% *}
  failing=${mut#* }
  git checkout -- "$file"
  caught=false
  if [ "$base_rc" -eq 0 ] && [ "$mut_rc" -ne 0 ] && [[ " $failing " == *" $must_fail "* ]]; then
    caught=true
  fi
  echo "$name: baseline rc $base_rc, mutant rc $mut_rc, failing: ${failing:-none}, caught: $caught"
  [ $first -eq 1 ] || echo "," >>"$tmp/out.json"
  first=0
  python3 -I - "$name" "$file" "$target" "$must_fail" "$base_rc" "$mut_rc" "$failing" "$caught" >>"$tmp/out.json" <<'PY'
import json, sys
name, file, target, must_fail, base_rc, mut_rc, failing, caught = sys.argv[1:]
print(json.dumps({
    "mutant": name, "file": file, "test_target": target,
    "must_fail": must_fail, "baseline_exit": int(base_rc),
    "mutant_exit": int(mut_rc), "failing_tests": failing.split(),
    "caught": caught == "true",
}, indent=2))
PY
  [ "$caught" = true ] || { echo "mutant $name was NOT caught" >&2; exit 1; }
done
echo "]" >>"$tmp/out.json"
mkdir -p "$(dirname "$OUT")"
python3 -I -c "import json,sys; json.dump(json.load(open(sys.argv[1])), open(sys.argv[2],'w'), indent=2)" "$tmp/out.json" "$OUT"
echo "wrote $OUT"
