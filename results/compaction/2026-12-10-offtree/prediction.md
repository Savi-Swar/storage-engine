# Bytes outside the tree at the end of a 1M-operation run (prediction, Dec 10, before the run)

In the Dec 10 statistics-off study (`results/compaction/2026-12-10-linux-statsoff/`),
4 of 72 runs, all this engine with 4 compaction threads and round-robin
picking at 1,000,000 operations, ended with 830 to 928 MB in the store's
directory beyond the bytes of the tree's levels (6 to 38 MB in every other
run), and with the operating system counting the process writing 5.3% to
6.5% more than the engine's own count (0.01% to 0.2% elsewhere).

The run phase is measured right after its last operation, without a settle,
and the engine adds a compaction's written bytes to its count only when it
installs the result (`src/compaction.rs`). Table files are deleted when the
last reference to an obsolete one drops (`LiveFile`, `src/version.rs`).

Two explanations:

- **H1, a compaction in flight.** Its outputs are on disk but in no level
  and not yet in the engine's count; with 4 threads, a large one can be
  running when the 4-second run phase ends. Settling finishes it.
- **H2, files kept after they were replaced.** Something holds a reference
  to tables a finished compaction made obsolete, so they stay on disk. A
  settle does not remove them.

This run: the harness's new `--settle-after-run` measures the run phase as
before, then settles (flush, wait until no compaction runs or is picked)
and measures again (`run.after_settle`); both measurements record the
directory's files and bytes by extension (`dir_files`). One runner; YCSB A
and F, 1,000,000 records of 1,000 B, 8 threads, 1,000,000 operations; this
engine's 4 configurations and RocksDB with statistics off; 5 runs each in
rotating order (50 runs).

"Off-tree bytes" below: `disk_bytes` minus the bytes of the tree's levels
(`engine_stats.levels`, read just after the directory at the end of the
run, and with the settled figures after the settle).

| measure | predicted (H1) |
| --- | --- |
| end of run: runs of ours with more than 100 MB off-tree | at least 1 of the 40, most of them with 4 threads and round-robin |
| end of run, in those runs: where the excess is | `.sst` files (table bytes minus the levels' bytes over 100 MB), not `.log` |
| after the settle: off-tree bytes, every run of ours | under 60 MB |
| after the settle: process count over the engine's own count, every run of ours | under 1.005 |
| after the settle: this engine's space amp over RocksDB's (off), medians | inside 20% in all 8 configurations |
| after the settle: this engine's write amp over RocksDB's (off), medians | 1.05x to 1.30x |

H2 is supported instead if any run of ours keeps more than 100 MB off-tree
after the settle. If no run shows more than 100 MB at the end of the run
phase, this run does not test either explanation, and says so.
