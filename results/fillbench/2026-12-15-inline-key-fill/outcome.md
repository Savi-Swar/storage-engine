# Outcome: the key inside the memtable node, in the fill (Dec 15)

The prediction (`prediction.md`), the job and its summary script were
pushed at 4ceb6d9 before the change was applied. The change, 7c57e6e,
is Dec 14's 0f68800 applied unchanged (`src/memtable.rs` is the same
blob). The three jobs were dispatched at 18:29:35Z at 7c57e6e.

**Result.** The change merges: yes. On all three runners, in both run
orders, this engine's fillrandom is 1.10 to 1.16 times as fast with it
and fillseq 1.09 to 1.15, with the same 16 flushes in every run. Every
gain is larger than its job's fill noise floor (4.6, 6.5 and 8.0%). The
timed runs show where it comes from: the memtable inserts take 0.77 to
0.83 of the time per write they took before, and the time they save is
0.82 to 1.10 of the wall time saved per write. The WAL write and the
gap between groups do not move by more than 8%.

## Jobs

| Job | Offload run | CPU (4 vCPU)                    | Fill noise floor | Job exit code |
| --- | ----------- | ------------------------------- | ---------------- | ------------- |
| 1   | 49615513661 | AMD EPYC 9V74                   | 4.6%             | 1             |
| 2   | 49615537966 | Intel Xeon Platinum 8573C       | 6.5%             | 1             |
| 3   | 49615567687 | Intel Xeon 6975P-C              | 8.0%             | 1             |

Each job built B (38e5fde) and C (7c57e6e) on its runner; C's memtable
and timing tests passed (8 of 8) on all three. Every one of the 24 runs
per job exited 0 and verified its 4M rows.

Each job exited 1 for one reason: its last step, the summary script,
could not import `write_path_split` when run as `python3 -I`, which
leaves the script's folder off the path. The fix (one `sys.path` line in
`scripts/inline_fill_table.py`) was made after the runs; every
`summary.json` here is the fixed script on the job's own rows, and a
test regenerates them. Prediction 7 is about the tests, the runs and
the rows, and is scored on those, not on the job's exit code.

## Figures

C / B, paired within a round, median over the rounds of each order (B
first / C first). R and S are writes/s; mem, WAL and wall are time per
write in the timed fillrandom runs.

| Job | R fillrandom  | S fillseq     | mem           | WAL           | wall          |
| --- | ------------- | ------------- | ------------- | ------------- | ------------- |
| 1   | 1.134 / 1.115 | 1.124 / 1.091 | 0.771 / 0.827 | 1.072 / 1.076 | 0.899 / 0.925 |
| 2   | 1.156 / 1.130 | 1.126 / 1.131 | 0.798 / 0.800 | 0.971 / 1.047 | 0.883 / 0.896 |
| 3   | 1.107 / 1.100 | 1.152 / 1.151 | 0.801 / 0.795 | 1.014 / 1.020 | 0.879 / 0.874 |

Per write in the timed runs, all rounds (B, C): the memtable inserts
2075 to 1614 ns, 2770 to 2209 and 2442 to 1986 on jobs 1 to 3, against
wall 4362 to 3942, 5998 to 5314 and 4484 to 3991. The time the inserts
save is 1.10, 0.82 and 0.93 of the wall time saved.

## Predictions, scored

Each job and order on its own; a test checks every verdict word against
`scored.json`.

| #   | Prediction                                       | Job 1, EPYC 9V74 | Job 2, 8573C | Job 3, 6975P-C |
| --- | ------------------------------------------------ | ---------------- | ------------ | -------------- |
| 1   | R writes/s C / B 1.04 to 1.20                    | Held             | Held         | Held           |
| 2   | Memtable inserts per write C / B 0.70 to 0.95    | Held             | Held         | Held           |
| 3   | WAL write per write C / B 0.90 to 1.10           | Held             | Held         | Held           |
| 4   | S writes/s C / B 1.00 to 1.20                    | Held             | Held         | Held           |
| 5   | B and C flush the same number of times           | Held             | Held         | Held           |
| 6   | Fill noise floor under 8%                        | Held             | Held         | Held           |
| 7   | C's tests pass, every run exits 0 and verifies   | Held             | Held         | Held           |

The closest calls: job 3's noise floor is 7.98% against the 8% line,
set by C's fillrandom in the B-first rounds; its smallest fillrandom
gain, 10.0% (C first), is 2 points above that floor.

## What the result decides

By the rule, the change merges: prediction 7 held on every job, and in
both orders on every job fillrandom's gain is larger than the job's
fill noise floor (job 1: 13.4% and 11.5% against 4.6%; job 2: 15.6% and
13.0% against 6.5%; job 3: 10.7% and 10.0% against 8.0%), and fillseq
is faster, not slower.

The Dec 14 run of the same change did not merge because its noise
floor came from the insert benchmark's single-round processes (15 to
32%); this rule, written before this run, takes the floor from the fill
alone. The change is the same commit; the rule changed, and it was
written before these jobs ran.

## What this does not show

- Why fillseq gains as much as fillrandom (on Dec 14 the change made
  in-order inserts slower in the insert benchmark alone). In the fill
  the memtable inserts are faster in both.
- Memory: each record is still charged its old node size, so a
  memtable holds the same records; the bytes it really takes are not
  measured.
- RocksDB: this run measures this engine against itself.
