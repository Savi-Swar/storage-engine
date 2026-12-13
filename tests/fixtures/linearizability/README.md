# Recorded histories the linearizability checker must refuse

Files for the tests at the end of `src/linearizability.rs`. They come from
real `jepsen` runs on 2026-12-13, recorded with `--save-history` and cut
out with `jepsen --recheck <history> --segments-out <dir>`. How they were
made, and the full results, are in `results/evidence/checker-validation/`.

## Line format

`key op value invoke respond result`, one event per line, times in
microseconds from the start of the run. `op` is `R` or `W`; `value` is the
value written; `result` is the value read, 0 for "absent"; `-` means none
(a read writes nothing, a write returns nothing, and an event with no
`respond` never got an answer). Lines that start with `#` are headers.

## `*.segment`: 25 segments that do not check

A segment is a stretch of one register's history with nothing in flight
at either end. Each file is the first segment of its key that did not
check. `# starts:` lists the values the register could hold when the
segment began, as the checker worked them out from the history before it.

- `c4133f6-seed<N>-key<K>.segment` (20 files): a server built from
  c4133f6, main before PR 125, under `--nemesis
  split,kill,pause,partition,stall` for 120 s.
- `planted-seed<N>-key<K>.segment` (5 files): the fixed server with
  `RKV_BREAK=reads-skip-serve-bounds`, the campaign's negative control.

`# class:` says what the segment shows on its face:

- **absent read** (22): a read answered "absent" although the register
  could not be empty then. This is the read served after a split by the
  shard that no longer holds the key.
- **lost write** (3): a write was acknowledged, and reads that began after
  the acknowledgement still returned the value from before it; no read in
  the run returned the written value. `# note:` gives the write's times
  and the split it was in flight across: the write was logged behind the
  split and applied by the shard that no longer held its key. All three
  are from c4133f6; none of the planted-bug runs has one, as expected of a
  bug in reads only.

`recorded_bad_segments_are_refused_by_both_searches` runs the checker's
search and the search it replaced on every file and requires a violation
from both, and requires the search-free oracle (`definite_violations`) to
find the named class.

## `*.history`: one key's whole run

- `c4133f6-seed13-key3.history`: every event on key 3 (9,879) of the run
  with the lost write 5475. The test takes it through the whole walk
  (cuts, then a search per segment) and requires a violation in the
  segment that holds that write.
- `fix-seed31-key4.history`: every event on key 4 (4,856) of a run on the
  fixed server. It must check; with one read changed to "absent" it must
  not.

The tests in `src/zone_check.rs` read the same two files: the second
checker must refuse the first, pass the second, and agree with the search
on the second with one read changed, 200 times.
