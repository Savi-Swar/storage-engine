# RocksDB at 0.29x on a runner: the cheap suspects (prediction, Dec 10, before the run)

Offload run 48507091865 (Xeon 6975P-C, 4 vCPUs) measured RocksDB at
132.8k fillseq writes/s against this engine's 461.3k, and 82.6k YCSB A
ops/s with a read p99 of 112 µs against 323k and 33 µs. Every laptop slot
had RocksDB 1.4x to 1.7x faster. A baseline that far off is most likely
misconfigured, and every RocksDB claim depends on it, so this run checks
the cheap suspects before any thread-count or yield arms.

## What is checked, and how

- **Build type.** librocksdb-sys 0.16.0 always defines `NDEBUG`
  (build.rs line 94), and its C++ gets cargo's opt-level (3 in release), so
  it is not a debug or assert build. On x86_64 it adds `-msse4.2` only if
  the Rust target has the feature, which the default target does not: the
  WAL and block checksums may use RocksDB's software crc32c. Arm `n`
  builds with `RUSTFLAGS=-C target-cpu=native` to test that.
- **Statistics timers.** The bench calls `enable_statistics()`, whose
  default level (`kExceptDetailedTimers`) reads the clock around every
  write and get. A cloud VM whose clock source is slow to read would charge
  RocksDB for that on both writes and reads, and not this engine; the
  laptop's clock is cheap. Arms `t` (`ExceptTimers`, counters kept) and `o`
  (statistics off) test that, through the experiment-only knob
  `SE_RDB_STATS` on branch `profile/rocksdb-baseline`. The job records the
  clock source and the cost of one `clock_gettime`.
- **WAL, sync, memtable and compaction parity.** Each RocksDB run keeps
  its database (`--keep`), and the job copies its `OPTIONS-*` file, the
  options RocksDB actually used, into the log.

Arms, in rotating order over 4 rounds, each running fillseq (4M x 100 B, 8
threads) and YCSB A (1M x 1000 B, 1M operations, 8 threads): `r` RocksDB
as before, `t`, `o`, `n`, and `l` this engine (main) as the reference.

## Predictions

| measure | predicted |
| --- | --- |
| OPTIONS of `r` | WAL on (no `disable_wal` in options; sync is a write option, false in the code), `manual_wal_flush=false`, `write_buffer_size=67108864`, `max_write_buffer_number=3`, L0 triggers 4/20/36, `max_bytes_for_level_base=268435456`, `target_file_size_base=67108864`, `max_background_jobs=2`, no compression: all as `docs/fillbench.md` says |
| clock source | `kvm-clock` or `tsc`, with `clock_gettime` under 100 ns: then the timers are not the cause |
| `t` and `o` against `r`, fillseq and YCSB A | within 15% of `r` |
| `n` against `r`, fillseq | +0% to +15% |
| `l` fillseq | about 460k, as in run 48507091865 |

If the clock read costs more than 500 ns, `t` and `o` should run at least
2x `r`, and the statistics timers are the cause. If no arm brings RocksDB
within 0.85x of this engine, the cheap suspects are ruled out and the next
step is RocksDB's write-thread waits on 4 vCPUs (threads and adaptive
yield arms). If any OPTIONS value differs from the table in
`docs/fillbench.md`, that is a configuration error, said so plainly, and
every earlier RocksDB number it touched is re-checked.
