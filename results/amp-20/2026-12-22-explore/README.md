# Amplification row: exploratory runs on the laptop (Dec 22) — UNSCORED

UNSCORED. No prediction was written before these runs; they were run to
find where the 1,000,000-operation write gap comes from and to try one
engine change. They are not a result for the row and are not cited by
README.md. The design they feed is `docs/amp-20.md`; the scored protocol
proposed from them is `results/amp-20/PREDICTION-DRAFT.md` (a draft).

Machine: Apple M4 (10 cores), 16 GiB, macOS 27.2.1, on battery, shared
with other sessions' work. `machine.txt` in each directory records
`uptime` at the start and end; `study.log` records the one-minute load
before every run (4.7 to 13.8 in `baseline/`, 4.6 to 13.5 in `aligned/`),
so the machine was not quiet. Amplification is a byte ratio, but how far
compaction falls behind the writers changes it, so these figures carry
that load with them.

Every run: `scripts/amp_study.sh` with `AMP_ROCKSDB_STATS=on` and
`AMP_ARGS=--settle-after-run`; YCSB A and F, 1,000,000 records of
1,000 B, 1,000,000 operations, 8 threads, 3 rounds in rotating order,
this engine's 4 configurations and RocksDB 8.10 with statistics on (its
bytes from its own counters; on macOS its process count lags). Settled
figures are `run.after_settle`.

| Directory   | Binary                                                                              | What                                       |
| ----------- | ----------------------------------------------------------------------------------- | ------------------------------------------ |
| `baseline/` | `1a63176` (main 1cb5472 plus per-level compaction counters, no behaviour change)    | 30 runs                                    |
| `aligned/`  | `add7fcb` with `--align-outputs` (compaction outputs cut at grandparent boundaries) | 30 runs; RocksDB's rows are its own reruns |

`summary.json` in each directory is
`python3 -I amp_decomp.py ycsb.jsonl --json summary.json` (the script is
`amp_decomp.py` here): medians with min and max per configuration, the
ratio of this engine's median to RocksDB's, the bytes split into load
and run phase and into WAL, flush and compaction, and per output level
(this engine: `engine_stats.compaction_by_level`; RocksDB: its
`cfstats` table, printed in GiB to one decimal and converted to GB, so
its per-level figures carry up to 0.054 GB of rounding).
