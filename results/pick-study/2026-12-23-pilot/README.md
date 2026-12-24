# Pick study v2 pilot (unscored, base arm only, 2026-12-23)

`pilot.sh` ran v2's design with the base arm alone, before v2's
prediction was written, to measure its noise: per seed (1 to 4) and
4-thread configuration, one database loaded and settled with the option
off, then 3 base runs at 1,000,000 operations, each on a fresh copy of
it (`ycsb --existing`). No run used `--score-less-in-flight`, so the
pilot says nothing about the change's effect.

- `a/`: offload 51405803448 (YCSB A), `f/`: offload 51405829787 (YCSB
  F); both rc 0, commit dcdfeff, AMD EPYC 7763. Rows in `*/rows/`, per-run
  rc, time and load in `*/runs.tsv`, machine in `*/machine.txt`, the
  offload log as `*/offload.txt`.
- Two earlier dispatches of the same script (51405595991, 51405621996)
  set OUT in the command, which offload does not upload; they were
  cancelled after a few minutes and kept nothing.

What it found, and the power simulation built on it, is in
`../2026-12-23-v2/prediction.md` (Pilot and power).
