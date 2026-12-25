# Outcome: the scan under q4, with a size column (Dec 24)

Scored once, 2026-12-24 22:25:34Z to 22:27:09Z, by `run.sh` as pushed
(the copy used is byte for byte the file in this directory), under a
HARD lock in a quiet window the control session agreed, straight after
the TPC-C pass of the same window. C is
a10120e42cfd9cd18219d4d23e951caaf611cc3f, the head the verifier cleared
for the run; `tsbench` was built there from a clean worktree and the
store was loaded with it before the slot (`scored/build-record.txt`,
`load/`). The prediction is in `prediction.md`.

## Verdicts

1. **The scan under q4: met via a covering count/volume column
   (+1.58 B/row)**, by the three conditions the prediction set. The row
   is not plain "met"; how it reads is below the two verdicts.
   - The larger of the engine's two statistics-off medians is 182.5 ms
     and the smaller of DuckDB's two is 367 ms: 0.50x, against a bar of
     1.5x. The pairing kindest to the engine is 141.6 ms against 413 ms,
     0.34x.
   - Every step of both systems returned `[1000000000, 150480122816]`.
   - Both statistics-off records show `rows_decoded` 1,000,000,000 and
     `chunks_from_stats` 0.
2. **The merge rule: met on the run.** Every step returned Dec 8's
   answers for all five queries, and the statistics-off q4 medians, 182.5
   and 141.6 ms, are under 1,589 ms. CI on the merge head is the part
   still to be read at merge time.

**How the row reads** (the control session's ruling after the
verifier's read, added 2026-12-25 00:10Z): q4 met via a covering count/volume
column (+1.58 B/row): 0.50x of DuckDB, statistics off. No other
benchmark query gains; q1 with statistics off is unchanged at about
200 ms against DuckDB's 13 ms. Torn-write atomicity is pending the WAL
fix. The reason: the copy serves one projection, count plus the sum of
sizes over any symbol and window, and q4 is exactly that projection.
Outside tests, the one caller of the method that reads the copy is
`tsbench`'s q4. This is not a general columnar scan result, and it does
not say the engine scans faster than DuckDB.

What "met" covers and what it costs is the next section; read the two
together.

## What was measured, and what it rests on

q4 with statistics off is answered from a second copy of each chunk's
size column, written under its own key when the chunk is written. No
statistics key is read and every size is decoded (61,056 size columns,
1,000,000,000 varints, 0 chunk values read), so it is a scan of the
sizes, and it is a scan of 1.58 GB where the Dec 8 scan read 10.5 GB.

- **Space.** The copy is 1.58 bytes a row: the store is 12.08 bytes a
  row on disk against 10.49 on Dec 8. DuckDB's file is 7.57.
- **Only the size column has a copy.** q1 with statistics off, which
  needs prices, is unchanged: 196.6 and 200.1 ms here against DuckDB's
  13 and 12 ms (200.2 ms against 15 ms on Dec 8). Of the benchmark's
  five queries only q4 can be answered from sizes alone.
- **It is not keyed to q4.** `Query::count_and_size_sum` takes any symbol
  and any time range; a window query reads the chunks the window cuts
  and answers the rest from their size columns
  (`volume_per_symbol_over_a_window_is_answered_from_size_columns` in
  `tests/ts_sizes.rs`: 10 of 12 chunks from size columns). That query is
  tested and not timed.
- **Crash.** A chunk, its statistics and its size column are one write.
  In the kill test a process killed mid-load leaves every chunk with
  its size column
  (`a_killed_load_leaves_every_chunk_with_its_size_column`); that test
  does not show a kill can never land inside a write. A torn log
  write can leave a size column without its chunk, because the engine's
  log replays every whole record of a write that was cut: that is a
  limit of `Db::write_batch` on main, found while writing these tests,
  and it is not fixed here (the fix is its own change, next after this
  one). The size scan then reports an error for that symbol and never a
  wrong count
  (`a_log_cut_inside_a_write_never_gives_a_wrong_count`).
- **Damage.** The keys-only scan passes over a block on bytes it reads
  without the block's checksum. One flipped bit in a block of two
  entries with keys built for it makes the scan drop a key with no
  error (the verifier's case, pinned by
  `a_flipped_bit_in_a_crafted_block_drops_its_first_key` in
  `tests/scan_keys.rs`). `docs/columnar.md` lists this with the other
  limits.

## Did the agent environment slow DuckDB? (checked after the run, unscored)

The scored DuckDB steps were started from an agent session's shell, with
`CLAUDECODE` set. DuckDB's shell reads such variables: its help says agent
mode is on when an agent's variable is set, the output is not a terminal
and no output mode is given. The timed calls gave `-no-agent` and `-csv`,
so it was off twice over. To check that nothing else in that environment
costs DuckDB time, q4 was timed with and without it at 22:53Z to 22:55Z,
under a HARD lock, quiet gate met (1.0 busy cores), on the same
`ticks.duckdb` and the same DuckDB (v2.0.1): `agent-mode-ab/`.

Each line of the table is a block of groups; a group is four DuckDB
processes in the order first arm, second, second, first, each running q4
six times with the first dropped, as the harness does. 40 processes, every
answer `[1000000000, 150480122816]`.

| Arms | Groups | Median of the process medians | Paired ratio, second / first: median (range) | First arm against itself in a group |
| --- | --- | --- | --- | --- |
| variables unset, then set as in the scored steps; both `duckdb -no-agent -csv` | 6 | 393.5 ms unset, 394 ms set | 1.023 (0.962 to 1.061) | 0.75 to 1.09 |
| variables unset with `-no-agent`, then unset with no agent flag (`duckdb -csv`) | 4 | 394.5 ms and 400 ms | 1.056 (0.956 to 1.099) | 0.97 to 1.17 |

"Unset" removes `CLAUDECODE`, `AI_AGENT`, `DUCKDB_AGENT_MODE` and every
variable whose name starts with `CLAUDE` (34 of them in that shell).

**No difference.** With the variables set DuckDB was 2.3% slower at the
median of six groups, and one arm against itself inside a group differs
by more than that (0.75 to 1.09), so the environment is not shown to
change DuckDB's time in either direction, and it is not faster unset. The
fastest process in the whole check had a median of 366 ms; the scored
run's faster DuckDB pass was 367 ms. The verdict above stands on the
scored figures: 182.5 ms against 367 ms, 0.50x.

Load rose during the check (other sessions' work resumed: 1.8 busy cores
after it), which shows in groups 5 and 6 of the first block; both arms
slowed together there.

From this commit on `scripts/duckdb_ticks.py` starts DuckDB with those
variables removed (`scripts/baseline_env.py`), and
`scripts/test_baseline_env.py` fails if a script starts a baseline
without doing so. The scored run was made before that change, with the
script as it was at a10120e.

## The five steps

In the order they ran. Each is five runs after a warm-up; times in ms.

| Step | System | q4 median | q4 runs | Busy cores before | Waited (s) | Gate met |
| --- | --- | --- | --- | --- | --- | --- |
| L1 | engine, statistics off | 182.5 | 197.2, 170.5, 202.6, 166.5, 182.5 | 0.5 | 1 | yes |
| D1 | DuckDB | 413 | 383, 436, 423, 364, 413 | 0.7 | 67 | yes |
| D2 | DuckDB | 367 | 391, 367, 367, 366, 368 | 1.4 | 2 | yes |
| L2 | engine, statistics off | 141.6 | 143.7, 138.7, 141.6, 144.3, 138.2 | 0.5 | 1 | yes |
| S | engine, with statistics | 2.27 | 2.6, 2.2, 2.3, 2.3, 2.2 | 0.4 | 2 | yes |

Every step: exit code 0, on AC power in its before and after records,
lid open. DuckDB's shell timer reports whole milliseconds.

All five queries, medians in ms (`scored/*/query-*.jsonl`):

| Query | L1 | L2 | S | D1 | D2 |
| --- | --- | --- | --- | --- | --- |
| q1 | 196.6 | 200.1 | 0.127 | 13 | 12 |
| q2 | 0.549 | 0.577 | 0.356 | 4 | 4 |
| q3 | 4.06 | 3.71 | 4.32 | 5 | 5 |
| q4 | 182.5 | 141.6 | 2.27 | 413 | 367 |
| q5 | 7.57 | 6.97 | 4.24 | 8 | 6 |

Against Dec 8's statistics-off q4, 3178 ms, the two passes are 17x and
22x faster.

## Predictions

| # | Quantity | Range | Result | |
| --- | --- | --- | --- | --- |
| P1 | engine q4, statistics off, each pass | 130 to 260 ms | 182.5, 141.6 | held |
| P2 | DuckDB q4, each pass | 400 to 600 ms | 413, 367 | **missed in the second pass, below** |
| P3 | larger engine median / smaller DuckDB median | 0.22 to 0.65 | 0.50 | held |
| P4 | `chunk_values` and `size_values`, both statistics-off records | 0 and 61,056 | 0 and 61,056 | held |
| P5 | q1 with statistics off, each pass | 170 to 260 ms | 196.6, 200.1 | held |
| P6 | q4 with statistics | 1.5 to 4.5 ms | 2.27 | held |

Five of six held. P2's miss is the one the guide named: DuckDB is faster
on a quiet laptop than on any day it was timed here (364 ms on Dec 4,
445 ms on Dec 8, 567 and 586 ms in today's exploration). The bar was
judged against its faster pass.

## Things to know about this run

- **The store was loaded on a busy laptop** (4.6 busy cores before the
  load, 3.1 after; `load/steps.txt`). The load is not timed for any
  claim. It took 72.4 s and 24.8 s of compaction.
- **`scored/inputs.txt` says "duckdb agent mode on".** That line is from
  the `duckdb -version` call that records the version, where the shell
  saw `CLAUDECODE` in the environment. The timed steps go through
  `scripts/duckdb_ticks.py`, which passes `-no-agent -csv` on every
  call, so DuckDB's timed queries ran with agent mode off. Whether the
  agent environment changed DuckDB's time anyway was measured afterwards:
  it did not (next section).
- **Thread counts are as on Dec 8:** the engine's query uses 8 threads
  (`threads` in each record); DuckDB uses its default.
- **Source after the run.** The head that merges differs from a10120e in
  `src/` by four comment lines over `one_entry_fills`
  (`src/sstable/reader.rs`), narrowed at the verifier's request, and
  otherwise only in tests, docs and results. `tsbench` rebuilt after
  that change is byte for byte the binary that was measured (sha256
  e936bce2654ec43cddc4e0c455e7500ef2a15ec190c6da71fc4e1d99ea119af0).
  The prediction's addendum of 22:45Z records this.
- One pass. No step was rerun and no pass was stopped.

## Files

- `scored/`: `steps.tsv`, each step's output and its query records, the
  build record and inputs, `slot.txt` (lock taken and released), and
  each step's host record with process names replaced by categories
  (`scripts/host_categories.py`; the raw records stay off the repo).
- `load/`: the load's record and its before and after readings.
- `slot.sh`: the wrapper that waited for the TPC-C pass to end, took the
  lock, ran `run.sh` and released the lock by deleting the file.
- `agent-mode-ab/`: the check above. `ab.py` and its `slot.sh`, the 40
  records (`ab.jsonl`), `summary.json` from `summary.py`, the lock and
  gate record, and the host record as categories.
