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
and RocksDB's table counted 4 flush jobs and one memtable-limit stop
(`results/amp-20/2026-12-23-scored/scored/a-4/logs/tests.log`). Without
stops the same fill made 6 or 7 flushes in 147 of the probe's 150 runs, so
a-4 lost at least 2 files. **Inference, not shown:** while writes were
stopped, 3 memtables waited and one flush job took all of them.

The test's line is in 106 saved runs under `results/` (38
`bench-tests.txt`, 1 fillbench `offload-log.txt`, 25 amp-20 `tests.log`, 14
fillbench, 27 YCSB and 1 larger-than-memory `bench-tests.log`; `offload.log`
copies of the same lines are not counted): 1 failure in 106. 12 of the amp-20 logs are the Dec 24
retry's (`results/amp-20/2026-12-24-retry/scored/`), added after this
study; they ran the changed test and all passed. The 14 fillbench
`bench-tests.log` files are two RocksDB reruns' dry runs and their 6 scored
jobs each (`results/fillbench/2026-12-30-rocksdb-h2h-main/` and
`results/fillbench/2026-12-30-rocksdb-h2h-1000b/`), also added
later; all passed. The 27 YCSB `bench-tests.log` files are the Dec 30 YCSB
rerun's 6 scored jobs (`results/2026-12-30-ycsb-h2h-main/`) and the three-job
run's 18 scored jobs and 3 dry-run cells (`results/2026-12-30-ycsb-h2h-3job/`),
added later; all passed. The larger-than-memory `bench-tests.log` files are
from 1 dry run and 0 scored jobs of `results/2027-01-01-ltm-tuned-h2h/`,
added later; all passed.

## The probe

`probe.sh`, run on offload against main `51a4257` (`offload.json`,
`runner.txt`: an AMD EPYC 9V74, 4 vCPU, release build), prints one line per
run of the test (`probe-lines.txt`) with both fills' L0 and deeper file
counts, RocksDB's L0 flush-job count and its memtable-limit stops; 150 runs
at 40,000 records and 150 at 100,000. At 100,000 the test's own
`verified.rows == 40000` fails after the line is printed, so `rc=101` there
is expected. The 150,000 row is the changed test itself, run 150 times
with the same line printed (`verify-150k/`, an AMD EPYC 7763).

| records | runs | L0 files, compaction off | L0 files = flush jobs | runs with memtable stops | deeper files, off | on: L0 below 4 and deeper at least 1 |
| ------- | ---- | ------------------------ | --------------------- | ------------------------ | ----------------- | ------------------------------------ |
| 40,000  | 150  | 5 to 7 (6 in 141)        | 150                   | 3                        | 0 in all          | 150                                  |
| 100,000 | 150  | 15 to 16                 | 150                   | 0                        | 0 in all          | 150                                  |
| 150,000 | 150  | 22 to 23                 | 150                   | 0                        | 0 in all          | 150                                  |

The 3 runs with stops at 40,000 are the 3 with 5 files, the probe's
nearest to the failure.

## The margin

With compaction off, RocksDB 8.10 stops writes only when 3 immutable
memtables wait (`max_write_buffer_number` 3), and one flush job takes every
memtable waiting, so one L0 file holds at most 3 memtables. (From
RocksDB's source, `column_family.cc` and `PickMemtablesToFlush`, as read by
the verifier; not a run.) Each L0 file holds at least one memtable, so the
22 or 23 files at 150,000 records mean at least 22 memtables. A memtable is
switched when it fills to `write_buffer_size`, so the count follows the
bytes written, not timing (also a reading, not a run). So even if every job
took 3, L0 would hold at least 8 files. By the same count the bound is 5
at 100,000 records, one above the trigger, and 2 at 40,000. The runs
measured files and flush jobs, not memtables per file.

## The change

The RocksDB test fills 150,000 records, keeps `> 4`, and adds that L0
holds exactly RocksDB's flush-job count (as the test of this engine already
requires `files == flushes`). That equality is for an intra-L0 compaction,
which leaves nothing deeper; it is reasoning, and no mutant here shows it
alone (with auto compactions left on, `> 4` and "nothing deeper" fail too).
`scripts/test_l0_probe.py` recomputes the table and the counts above from
the raw lines and logs.

## Verification of the change

On offload:

- Run 51284122599 at `3570f57` (100,000 records;
  `verify/clippy-run-summary.txt`, an AMD EPYC 9V45): `cargo clippy
--all-targets --features rocksdb-bench -- -D warnings` rc 0, and the
  harness tests with RocksDB 26 of 26. Its script then stopped (rc 3) on a
  wrong pattern for the test binary's path.
- Run 51286414823 at `3570f57` (100,000 records; `verify/verify.sh`,
  `verify/summary.txt`, an Intel Xeon 6975P-C): the harness tests 26 of 26,
  then the RocksDB test alone 100 times, 100 passed. With `--no-compaction`
  made to leave auto compactions on, the test failed 5 of 5, at the
  `files == flush_jobs` assertion, the first one it reaches.
- Run 51290821542 at `6e6b4bc` (150,000 records; `verify-150k/`, an AMD
  EPYC 7763): clippy with the feature rc 0, the harness tests 26 of 26, the
  RocksDB test alone 150 times, 150 passed, and the same mutant failed 5 of 5.
