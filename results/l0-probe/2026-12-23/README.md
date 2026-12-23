# L0 files left by RocksDB with compaction off (Dec 23)

Why `no_compaction_leaves_rocksdb_with_its_flushes_in_l0` (`src/bin/ycsb.rs`)
failed once, and what its fill size should be.

## What the test checks

It fills RocksDB through the harness twice: with compaction on (L0 must end
below the trigger of 4 and something must be deeper), and with
`--no-compaction`. In the second, nothing may be deeper than L0 and L0 must
hold more than 4 files. The second half is what makes the first meaningful:
the fill must reach the point where compaction on would have run (4 files
in L0), or an empty L1 shows nothing about the flag.

## The failure

On the amp-20 scored jobs (offload run 51262695855, attempt a-4, an Intel
Xeon 6973P-C), the 40,000-record fill left exactly 4 files in L0 (4.85 MB),
and RocksDB's table counted 4 flush jobs and one memtable-limit stop: with
all 3 write buffers full, the next flush took two memtables into one file.
The test passed in the other 12 amp-20 attempts and in all 38 earlier
results logs that ran it (`logs/bench-tests.txt` under `results/`): 1
failure in 51 runs.

## The probe

`probe.sh`, run on offload against main `51a4257` (`offload.json`,
`runner.txt`: an AMD EPYC 9V74, 4 vCPU, release build), prints one line per
run of the test (`probe-lines.txt`) with both fills' L0 and deeper file
counts, RocksDB's L0 flush-job count and its memtable-limit stops; 150 runs
at 40,000 records and 150 at 100,000. At 100,000 the test's own
`verified.rows == 40000` fails after the line is printed, so `rc=101` there
is expected.

| records | runs | L0 files, compaction off | L0 files = flush jobs | runs with memtable stops | deeper files, off | on: L0 below 4 and deeper at least 1 |
| ------- | ---- | ------------------------ | --------------------- | ------------------------ | ----------------- | ------------------------------------ |
| 40,000  | 150  | 5 to 7 (6 in 141)        | 150                   | 3                        | 0 in all          | 150                                  |
| 100,000 | 150  | 15 to 16                 | 150                   | 0                        | 0 in all          | 150                                  |

The 3 runs with stops at 40,000 are the 3 with 5 files, the probe's
nearest to the failure. A flush job takes every immutable memtable
waiting, at most 2 with 3 write buffers, so 15 or 16 flushes cannot fall
below about 8 files even if every flush merged two.

## The change

The RocksDB test fills 100,000 records, keeps `> 4`, and adds that L0
holds exactly RocksDB's flush-job count (as the test of this engine already
requires `files == flushes`). `scripts/test_l0_probe.py` recomputes the
table from `probe-lines.txt`.

## Verification of the change

On offload, at the branch head `3570f57` (`verify/`):

- Run 51284122599 (`verify/clippy-run-summary.txt`, an AMD EPYC 9V45):
  `cargo clippy --all-targets --features rocksdb-bench -- -D warnings`
  rc 0, and the harness tests with RocksDB 26 of 26. Its script then
  stopped (rc 3) on a wrong pattern for the test binary's path.
- Run 51286414823 (`verify/verify.sh`, `verify/summary.txt`, an Intel Xeon
  6975P-C): the harness tests 26 of 26 again, then the RocksDB test alone
  100 times, 100 passed. With `--no-compaction` made to leave auto
  compactions on, the test failed 5 of 5, at the new `files == flush_jobs`
  assertion (line 1949 of the mutated file, one line up from the
  original's 1950).
