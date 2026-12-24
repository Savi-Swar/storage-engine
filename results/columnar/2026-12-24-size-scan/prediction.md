# Prediction: the scan under q4, with a size column (Dec 24)

Written before any scored run. The roadmap row "Tick aggregates within
1.5x of DuckDB" is met as the query is asked (q4 is answered from chunk
statistics in 2.0 ms against DuckDB's 445 ms) and missed for the scan
under it: with statistics off q4 took 3006 ms against 364 ms on Dec 4
(8.26x) and 3178 ms against 445 ms on Dec 8 (7.14x). This is one more
attempt at the scan. The earlier results stay as they are, and this one
goes beside them whatever it is.

**The expected result is that the scan under q4 meets 1.5x.**

## The row and its bar (unchanged)

The same 1,000,000,000 synthetic tick rows over 64 symbols (`tsbench load
--rows 1000000000 --symbols 64`, the Dec 4 and Dec 8 rows), q4 = count
and sum of size per symbol over every row, the engine with statistics off
(`tsbench query --no-stats`), DuckDB on the database file loaded on Dec 4
(`bench-data/ticks.duckdb`, the same rows). Each step is five runs after
one warm-up; its figure is the median.

**The scan under q4 is met** if all of these hold, and otherwise it is
not:

1. the larger of the engine's two statistics-off q4 medians is at most
   1.5 times the smaller of DuckDB's two q4 medians (the pairing least
   kind to the engine);
2. every step of both systems returns `[1000000000, 150480122816]`;
3. both of the engine's statistics-off records show
   `rows_decoded` = 1,000,000,000 and `chunks_from_stats` = 0, so every
   size was decoded and no statistic was used.

## The change (C)

Until now a chunk's columns lived in one value, so a query that needed
one column read all of them: 10.5 GB for q4.

C writes each chunk's sizes a second time under their own key (`tz/`,
beside the chunk's `tc/` key and its statistics key `ts/`), and q4 runs
`Query::count_and_size_sum`, which reads those. Three parts:

1. **The size column** (`src/ts/mod.rs`, `src/ts/encode.rs`): the sizes
   of a chunk as varints, counted and summed eight bytes at a time.
2. **A keys-only scan** (`Db::scan_keys_at`, `src/sstable/reader.rs`). With
   statistics off the query still has to find every chunk, including
   chunks an older writer wrote without a size column, so it walks the
   `tc/` keys. The keys-only scan takes a key from the table's index
   when a data block holds exactly that one entry, and does not read the
   block.
3. **The fallback**: a chunk with no size column is loaded and decoded as
   before; a size column with no chunk is a corruption error.

**What it costs.** The sizes are stored twice: 1.58 more bytes per row,
12.08 on disk against 10.49 before (DuckDB's file is 7.57). The load
writes more. Only q4's column has this; a query that filters inside
chunks or aggregates another column runs at the old scan's speed (q1
with statistics off is about 200 ms against DuckDB's 15 ms, and stays
there).

**C** is the head of the PR for branch `claude/columnar-size-scan` that
the verifier clears; its engine source must equal that of the commit
this file is first pushed in. The store is loaded at C before the slot;
the load is not timed for any claim here.

## What was looked at first (exploratory, not scored)

`explore/`, on a laptop other sessions were loading (3 to 10 busy cores
at the starts of the steps). None of these is a result for the row.

- `explore/f7bfbd0/`, before the review fixes in this PR. Load: 82 s and
  26 s of compaction; 12.08 bytes per row on disk, of which the size
  column is 1.58. q4 with statistics off, two passes of five runs:
  medians 175.3 and 175.9 ms (160.0 to 227.6 ms over the ten runs).
  DuckDB q4, one pass: median 567 ms (507 to 838 ms).
- `explore/bfbf1ad/`, the same store read by the code as it is in this
  PR (the keys-only scan now also compares each block's first key with
  the index key). q4 with statistics off: medians 186.7 ms before
  DuckDB's step and 241.8 ms after it (179.0 to 268.6 ms over the ten
  runs). DuckDB q4: median 586 ms (534 to 620 ms). q1 with statistics
  off: 250 and 223 ms. q4 with statistics: 3.6 ms.
- In every statistics-off q4 record: 61,056 size columns read, 0 chunk
  values read, 1,000,000,000 rows decoded.
- Every answer equals Dec 8's.

## How it is scored

`run.sh` in this directory, once, in a quiet slot agreed with the control
session, on AC power with the lid open. Five steps in this order: engine
statistics off (L1), DuckDB (D1), DuckDB (D2), engine statistics off
(L2), engine with statistics (S). Before each step the script waits, for
at most 3 minutes, until `~/Projects/bin/cpubusy` reads 1.5 busy cores or
fewer, then runs and records the reading and `quiet_gate_met`. A reading
that is not a number counts as a gate that was not met. The raw host
records (process names) stay out of the repository; the outcome carries
process categories only.

- Every step counts whether or not its gate was met; a step whose gate
  was not met is named in the outcome with its reading. Nothing is rerun.
- A step that fails is a failed step: if it is one of L1, D1, D2 or L2,
  the scan is not met.
- A pass is void, and the whole set is run again in another slot, only
  if the laptop is on battery at a step's start or its power source
  differs between the before and after records of a step.

## Verdicts

1. **The scan under q4** (primary): as stated above. Expected: **met**.
2. **C merges** if every step returns Dec 8's answers for all five
   queries, the engine's statistics-off q4 median is under 1,589 ms in
   both passes (half of Dec 8's 3178 ms), and CI is green on the merge
   head. Expected: it merges.

There is no secondary claim.

## Predictions

| # | Quantity | Range |
| --- | --- | --- |
| P1 | engine q4, statistics off, median of each pass | 130 to 260 ms |
| P2 | DuckDB q4, median of each pass | 400 to 600 ms |
| P3 | larger engine median / smaller DuckDB median | 0.22 to 0.65 |
| P4 | `chunk_values` and `size_values` in both statistics-off q4 records | 0 and 61,056 |
| P5 | q1 with statistics off (the scan this PR does not change), median of each pass | 170 to 260 ms |
| P6 | q4 with statistics (step S), median | 1.5 to 4.5 ms |

P2 spans Dec 8's 445 ms and today's 567 and 586 ms on a loaded laptop.
DuckDB's shell timer reports whole milliseconds. P1's upper end is above
today's slowest pass (241.8 ms, run with 4 to 5 cores busy elsewhere).

## Guide to a miss

- **P1 above 260 ms with P4 as predicted.** The size columns were not in
  the page cache after the warm-up, or the step ran against other work
  (its `quiet_gate_met` and host record say which).
- **P4's `chunk_values` above 0.** Chunks shared blocks with other
  entries, so the keys-only scan read them; the layout differs from the
  explored store's.
- **P2 below 400 ms.** DuckDB is faster on a quiet laptop than on any day
  it was timed here; the bar is judged against it all the same.

## Addendum, 2026-12-24 22:45Z (after the scored run)

**C is a10120e42cfd9cd18219d4d23e951caaf611cc3f**, the head the verifier
cleared for the scored run at 22:22Z. The run was made there at 22:25Z.

Heads after a10120e add what the verifier and the control session asked
for before merge. In `src/` they differ from a10120e by four comment
lines over `one_entry_fills` in `src/sstable/reader.rs` and nothing else
(the comment said the first-key comparison stops every damaged length;
it stops a damaged value length and not every damaged key length). So
"its engine source must equal that of the commit this file is first
pushed in" holds for every line that is compiled and not for those
comment lines: `tsbench` built after the change is byte for byte the
measured binary (sha256
e936bce2654ec43cddc4e0c455e7500ef2a15ec190c6da71fc4e1d99ea119af0).
`Cargo.toml` and `Cargo.lock` are unchanged. The rest of the difference
is tests, docs and results.

Nothing in the bar, the steps, the verdicts or the predictions changes.

## Addendum, 2026-12-24 22:57Z (a check and a script change after the scored run)

`scripts/duckdb_ticks.py` equals a10120e's in the scored run. After the
run, an unscored check found that the agent environment the scored
DuckDB steps were started from does not change DuckDB's q4 time
(`agent-mode-ab/`, `outcome.md`). In the same commit the script was
changed to start DuckDB without agent variables
(`scripts/baseline_env.py`), for later runs. No scored figure comes from
the changed script.
