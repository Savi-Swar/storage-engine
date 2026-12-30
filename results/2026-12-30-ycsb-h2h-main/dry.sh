#!/bin/bash
# The unscored dry run before the six scored jobs (prediction.md, addendum
# of Dec 30). One offload job runs each of the three job scripts once,
# W=A (aef), W=B (bd) and C (c), from a copy that differs only in
# ROUNDS=1 and a smaller operation count, into $OUT/dry-<W>. They share
# one build (../tgt). For each it prints one line:
#   RESULT W=<W> rc=<exit> rows=<rows written> runs_failed=<runs.tsv rc != 0> summary=<ok|missing>
# The dry run passes when all three lines read rc=0 rows=4 runs_failed=0
# summary=ok. Its folders are not runner/ folders and are never scored.
set -u
OUT=${OUT:?the folder to keep results in}
HERE=results/2026-12-30-ycsb-h2h-main
tmp=$(mktemp -d)
status=0
for w in A B C; do
  case $w in
    A) src=results/2026-12-17-aef-at-vcpus/job.sh ;;
    B) src=results/2026-12-16-bd-at-vcpus/job.sh ;;
    C) src=results/2026-12-16-c-at-vcpus/job.sh ;;
  esac
  sed -e 's/^ROUNDS=6$/ROUNDS=1/' -e 's/A) OPS=17000000 ;;/A) OPS=1000000 ;;/' -e 's/^OPS=40000000$/OPS=2000000/' "$src" > "$tmp/$w.sh"
  # Exactly the two edits: one ROUNDS line and one OPS line differ.
  n=$(diff "$src" "$tmp/$w.sh" | grep -c '^>')
  [ "$n" = 2 ] || { echo "dry copy of $src has $n changed lines, not 2"; exit 103; }
  d="$OUT/dry-$w"
  if [ "$w" = C ]; then OUT="$d" bash "$tmp/$w.sh"; else OUT="$d" W="$w" bash "$tmp/$w.sh"; fi
  rc=$?
  rows=$(find "$d/rows" -name '*.json' 2>/dev/null | wc -l)
  bad=$(awk -F'\t' 'NR > 1 && $6 != 0' "$d/runs.tsv" 2>/dev/null | wc -l)
  if python3 -I -c 'import json,sys; json.load(open(sys.argv[1]))' "$d/summary.json" 2>/dev/null; then s=ok; else s=missing; fi
  echo "RESULT W=$w rc=$rc rows=$rows runs_failed=$bad summary=$s"
  [ "$rc" = 0 ] && [ "$rows" = 4 ] && [ "$bad" = 0 ] && [ "$s" = ok ] || status=1
done
rm -rf "$tmp" d p
[ -f "$HERE/score.py" ] || status=1
exit "$status"
