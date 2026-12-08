# Write and space amplification on YCSB A and F

The target is write and space amplification within 20% of RocksDB. The
README's compaction study covered workload A on the laptop. This page adds
workload F, finds where the extra bytes come from, and records what changed.

Everything here was measured by `scripts/amp_study.sh` on one GitHub Actions
Linux runner (the `amp-study` workflow): 1,000,000 records of 1,000-byte
values loaded, then 1,000,000 operations, 8 client threads, three runs per
configuration from a fresh load, in rotating order. The figures are byte
counts (the engines' own counters and the directory size at the end of the
run), not timings, so a shared runner is good enough for them. Its
throughput is not a result.

## Before: no configuration is inside 20% on both workloads

Run 48072710195, commit ae901de
(`results/compaction/2026-12-08-linux/before/ycsb.jsonl`). Medians of three;
the ratio is to RocksDB's median.

| Workload | Configuration          | write amp    | space amp    |
| -------- | ---------------------- | ------------ | ------------ |
| A        | 1 thread, round-robin  | 3.78 (1.12x) | 1.68 (1.40x) |
| A        | 1 thread, min-overlap  | 3.87 (1.15x) | 1.42 (1.18x) |
| A        | 4 threads, round-robin | 4.07 (1.21x) | 1.26 (1.05x) |
| A        | 4 threads, min-overlap | 4.01 (1.19x) | 1.26 (1.05x) |
| A        | RocksDB                | 3.37         | 1.20         |
| F        | 1 thread, round-robin  | 4.12 (1.22x) | 1.55 (1.29x) |
| F        | 1 thread, min-overlap  | 3.87 (1.15x) | 1.50 (1.25x) |
| F        | 4 threads, round-robin | 4.07 (1.21x) | 1.77 (1.47x) |
| F        | 4 threads, min-overlap | 4.07 (1.21x) | 1.26 (1.05x) |
| F        | RocksDB                | 3.37         | 1.20         |

The default (1 thread, round-robin) is outside the target on space on A and
on both figures on F. The best configuration, 4 threads with min-overlap,
is inside on A and 1% outside on F's write amplification; one of its three
F runs ended at a space amplification of 1.77.

## Where the bytes go

Bytes written per byte the client wrote, by where they were written
(medians of three; load and run together):

| Workload | Configuration          | log  | flush | compaction | total |
| -------- | ---------------------- | ---- | ----- | ---------- | ----- |
| A        | 1 thread, round-robin  | 1.02 | 1.00  | 1.76       | 3.78  |
| A        | 4 threads, min-overlap | 1.02 | 1.00  | 1.99       | 4.01  |
| A        | RocksDB                | 1.01 | 0.80  | 1.57       | 3.37  |
| F        | 1 thread, round-robin  | 1.02 | 1.00  | 2.10       | 4.12  |
| F        | 4 threads, min-overlap | 1.02 | 1.00  | 2.04       | 4.07  |
| F        | RocksDB                | 1.01 | 0.80  | 1.57       | 3.37  |

RocksDB's flush writes 0.80 of what the client wrote, and ours writes all of
it. Both workloads update keys drawn from a Zipfian distribution, so one
memtable holds many versions of the popular keys. RocksDB writes the newest
version of each to the table file. Our flush wrote every version and left
the older ones for the first compaction to drop. That is 0.20 of the 0.41 to
0.75 gap; the rest is compaction.

## Flush only what a reader can see: prediction, written before measuring

The change: a flush leaves out a version when a newer version of the same
key is visible to every snapshot (the rule compaction already applies).

- Flush bytes fall from 1.00 to between 0.78 and 0.85 of the client's bytes
  on A and on F.
- Compaction's written bytes do not change beyond the spread between runs
  (about 0.15): compaction already dropped those versions, so its output is
  the same. The bytes it reads fall.
- So write amplification falls by 0.15 to 0.22 in every configuration of
  ours: on A to between 3.56 and 3.63 with the default and 3.79 to 3.86 with
  4 threads and min-overlap; on F to between 3.90 and 3.97 and between 3.85
  and 3.92. Every configuration would then be inside 20% of RocksDB's 3.37
  on write amplification (under 4.05).
- The load phase does not change: it writes each key once.
- Space amplification does not improve by more than the spread between
  runs. It is measured when the run ends and depends on how much compaction
  is still owed. The default would stay outside the target on space.
