# Write and space amplification within 20% of RocksDB: what the row means, and the 1M-operation gap

> Dated working record (written 2026-12-22), not a current claim: its figures describe that date and are not kept current.

Design note for the Mar to May roadmap row "Write and space amplification
measured and within 20% of RocksDB's at the same workload" (README line 77).
Nothing here is a scored result. The laptop runs cited below are exploratory
and UNSCORED (`results/amp-20/2026-12-22-explore/`); the scored protocol this
note proposes is a draft (`results/amp-20/PREDICTION-DRAFT.md`).

## Where the row stands

From the committed data:

- **10,000,000 run-phase operations, end of run:** write amplification is
  1.09x to 1.17x RocksDB's and space amplification 0.95x to 1.03x in all 8
  configurations (A and F, 4 configurations each) on the Dec 10
  statistics-off runner (`results/compaction/2026-12-10-linux-statsoff/`);
  0.96x to 1.09x write on Dec 8 (`docs/amplification.md`, paired-3).
- **1,000,000 operations, after a settle:** space 0.96x to 1.03x, all 8
  inside; write 1.11x to 1.28x by cell median, 5 of 8 outside, the
  defaults at 1.28x on both workloads; single runs reached 1.36x (F, 1
  thread, round-robin: 4.61 against 3.40)
  (`results/compaction/2026-12-10-offtree/outcome.md`).

So the row is open on write amplification at the smaller run phase.

## What the figures are

Read from `src/bin/ycsb.rs`:

- **Write amplification** is cumulative over the load and the run phase:
  the bytes the engine wrote (WAL + flush + compaction; this engine's own
  counters, RocksDB's statistics or the operating system's per-process
  count) over the bytes the client wrote, `(records + updates) x 1,020 B`.
  At 1,000,000 operations on 1,000,000 records the load is 1.02 GB of the
  1.53 GB the client writes (two thirds of the denominator); at 10,000,000
  it is 1.02 of 6.12 GB.
- **Space amplification** is the directory's bytes over the live logical
  bytes (1.02 GB). It leaves out tables that compaction had deleted and this
  engine still held open (the README's Limits).
- **Settle** (`Store::settle`): this engine flushes and waits until no
  compaction runs or is due (`Db::compact_all`: every level's score under
  1); RocksDB flushes and calls `WaitForCompact`, which waits for the same
  condition by its own scores. The load phase always settles; the run phase
  settles only with `--settle-after-run`, and both readings are kept
  (`run` and `run.after_settle`).

## Why the 1M write gap exists

Four causes, largest first. Numbers marked (laptop) are from the
exploratory runs; the rest from committed runner data.

### 1. At 1M operations the reading is a count of a few large compactions

With 64 MiB memtables, a 256 MiB L1 and 1.02 GB of live data, the tree has
three levels. In the laptop baseline (`baseline/summary.json`, 1 thread,
min-overlap, A), the whole run (load, run, settle) did 6 L0-to-L1
compactions writing 2.28 GB (0.38 GB each) and 4 L1-to-L2 compactions
writing 0.73 GB (0.18 GB each). Over 1.53 GB of client bytes, one L0-to-L1
compaction is 0.25 of write amplification, about 7% of RocksDB's 3.67, and
one L1-to-L2 compaction 0.12, about 3%. The 20% target is three to six
such events. At 10M operations the same compaction is a quarter of that
share (the denominator is 4x larger).

Whether the last one lands before the reading depends on timing, and it
changes the figures run to run in steps of exactly that size (laptop): A
with 4 threads and round-robin settled at 3.84 in one run and 4.39 and
4.44 in the other two, the difference one settle compaction of 0.76 GB
(`settle_comp_over_run_user` 0 against 1.49).

### 2. Each engine's figure depends on the machine, RocksDB's included

RocksDB's own settled write amplification at 1M is 3.40 and 3.41 on the
Xeon 6975P-C runner (offtree) and 3.67 on the laptop (laptop, all six
runs 3.670 to 3.672). This engine's with 1 thread and min-overlap is 3.79
on the runner and 3.82 on the laptop. So the same configuration is 1.11x
on one machine and 1.04x on the other, and the move is RocksDB's. On the
laptop RocksDB's settle after the run compacted 0.84 of the run's client
bytes, 0.43 GB, in all six runs (in its `cfstats`, L0-to-L1 written rose
from 1.9 to 2.1 GiB and L1-to-L2 from 0.4 to 0.5 GiB across the settle);
on the runner its settle added 0.28 on A (3.13 at the end of the run,
3.41 settled) and 0.15 on F (3.25, then 3.40).

This engine moves with the machine too, in the load: its load-phase write
amplification was 2.69 in 39 of the 40 runs on the Xeon runner (offtree;
the other, A with 4 threads, min-overlap, seed 4, loaded at 2.22), 2.94 to
3.41 on the EPYC 7763 runner
(`2026-12-10-linux-statsoff/runner/ycsb-1m.jsonl`), and 2.94 to 3.95 on
the laptop, a spread found inside one configuration too (A, 4 threads,
min-overlap: 2.94, 3.95, 2.94). A lower load figure leaves more compaction to
the run phase; settled totals partly cancel it, and the result depends on
which side of a compaction each engine stopped.

On the laptop all 8 configurations were inside 20% after the settle
(1.03x to 1.20x, the widest A with 4 threads and round-robin at 1.197x;
`baseline/summary.json`), where the runner had 5 of 8 outside. A
1M-operation verdict is a verdict on the machine as much as on the engine.

### 3. Round-robin picking writes more at L1 to L2

Laptop baseline, 1 thread, A: round-robin's L1-to-L2 compactions wrote
0.93 GB and read 0.68 GB from L2; min-overlap's wrote 0.73 GB and read
0.48 GB; RocksDB's (min-overlapping-ratio) 0.54 GB and 0.32 GB (its
`cfstats`, to 0.05 GB). On the runner, settled, round-robin was 4.36
against min-overlap's 3.79 with 1 thread (offtree). The Dec 10 pick study
found the same at 1M settled (min-overlap 0.83x round-robin on A and F)
and no difference at 10M at the end of the run (`docs/amplification.md`,
"Round-robin or min-overlap as the default"), so the default stayed
round-robin. Round-robin is the default and one of the two configurations
outside at 1.28x.

(Dec 24: the default is now min-overlap; `docs/amplification.md`, "The
default becomes min-overlap". The text above is as written on Dec 22.)

### 4. A real, smaller structural gap: L1 to L2, and fixed overheads

Matched configuration (1 thread, min-overlap, the one closest to RocksDB's
`max_background_jobs = 2` and `kMinOverlappingRatio`), laptop, A, settled,
level by level (this engine / RocksDB):

| Bytes (GB, whole run)              | this engine | RocksDB                 |
| ---------------------------------- | ----------- | ----------------------- |
| WAL, per client byte               | 1.025       | 1.007                   |
| flush in the load, per client byte | 1.026       | 1.016                   |
| L0 to L1 written                   | 2.28        | 2.255 (cfstats, +-0.05) |
| L1 to L2 written                   | 0.73        | 0.54 (+-0.05)           |
| L1 to L2 read from L2              | 0.48        | 0.32 (+-0.05)           |
| L1 to L2 moved without a rewrite   | 0.63        | 0.64 (+-0.05)           |

L0 to L1 is the same. The difference is L1 to L2: this engine reads
about 1.5x as much of L2 per compaction. RocksDB 8.10 cuts compaction
outputs at the boundaries of the files two levels down
(`level_compaction_dynamic_file_size`, on by default;
`db/compaction/compaction_outputs.cc`, `ShouldStopBefore`), so an L1 file
later pushed into L2 overlaps whole L2 files rather than a partial one at
each edge. This engine cuts only at the 64 MiB target. The WAL record
(+1.7%) and table (+1.0%) overheads together are about 0.05 of write
amplification, under 2% of the ratio.

## What was tried: cutting outputs at grandparent boundaries

`Options::align_compaction_outputs` (commit `add7fcb`, off by default) ports
RocksDB's rule, with one difference: RocksDB lets an output grow past the
target file size to reach a grandparent boundary, and this port keeps the
hard cut at the target, so an output only ever closes earlier. Laptop, 3 rounds of every configuration
(`aligned/summary.json` against `baseline/summary.json`), settled write
amplification, median:

| Configuration          | A, baseline  | A, aligned   | F, baseline  | F, aligned   |
| ---------------------- | ------------ | ------------ | ------------ | ------------ |
| 1 thread, round-robin  | 3.94 (1.07x) | 4.06 (1.11x) | 3.98 (1.09x) | 4.11 (1.12x) |
| 1 thread, min-overlap  | 3.82 (1.04x) | 3.72 (1.01x) | 3.82 (1.04x) | 3.81 (1.04x) |
| 4 threads, round-robin | 4.39 (1.20x) | 3.76 (1.03x) | 4.20 (1.14x) | 3.76 (1.02x) |
| 4 threads, min-overlap | 3.79 (1.03x) | 3.78 (1.03x) | 3.84 (1.05x) | 3.94 (1.07x) |
| RocksDB                | 3.67         | 3.67         | 3.67         | 3.67         |

- It does what it was meant to with min-overlap on A: L1 to L2 wrote 0.57 GB where it wrote 0.73 (RocksDB
  0.54) and read 0.34 GB of L2 where it read 0.48 (RocksDB 0.32).
- The totals did not move beyond the step of one compaction. Medians fell
  in 5 cells and rose in 3 (the third: F, 4 threads, min-overlap, 3.84 to
  3.94); with round-robin and 1 thread they rose (3.94
  to 4.06, 3.98 to 4.11) and the 4-thread round-robin fall (4.39 to 3.76)
  is the presence or absence of one settle compaction, the size of the
  spread inside the baseline's own three runs (3.84 to 4.44).
- Space amplification moved by under 0.03 in 6 cells; with 4 threads and
  round-robin it rose 0.07 on A and 0.05 on F, the same settle compaction
  seen from the other side (inside 20% of RocksDB's either way: 1.07x).

So the change closes most of the matched configuration's L1-to-L2 gap
(about 3% of the ratio) and does not close a 1M gap that is mostly causes
1 to 3. It stays off by default; turning it on would need a scored A/B at
10M operations, where its saving is a steady share rather than one event.
It also makes smaller files (a file closes at 50% to 90% of the target),
which this note did not measure for its effect on reads.

## What could close the 1M gap

- **Nothing in the engine closes it reliably**, because most of it is not
  an engine difference: a single compaction is 3% to 7% of the ratio, and
  which engine has one in flight at the reading varies by machine.
- **Min-overlap as the default** would remove cause 3 for the default
  configuration. The Dec 10 decision rule kept round-robin because the 10M
  pass showed no saving; that decision is unchanged here.
- **A measurement that integrates over many compactions** removes cause 1:
  a 10M-operation run phase, read after a settle. Repeating the 1M run on
  more machines and taking the median across them reduces the machine's
  share (cause 2) but does not remove it.

## Proposed definition of the row

The row is met when, by the protocol in `results/amp-20/PREDICTION-DRAFT.md`:

- **Workloads:** YCSB A and F (zipfian; the two with half their operations
  writes), 1,000,000 records of 1,000 B, 8 client threads, the harness's
  settings for both engines (64 MiB memtables, 256 MiB L1, multiplier 10,
  64 MiB files, no compression, RocksDB 8.10 with static level targets,
  `max_background_jobs = 2`, statistics off).
- **Sizes scored:** both a 1,000,000- and a 10,000,000-operation run phase,
  in the same jobs. At 1M one compaction is 3% to 7% of the ratio (cause
  1), so a miss there is reported as coming from compaction granularity
  where it does, but it is still a miss.
- **Settle rule:** every figure is read after `--settle-after-run` (flush,
  then no compaction running or due in either engine). The end-of-run
  figures are reported as well.
- **Counting:** both engines' written bytes from the operating system's
  per-process count on Linux (`process_bytes_written_total`), checked
  against this engine's own count (it matched to 0.01% after a settle in
  all 40 offtree runs).
- **Configurations:** all four of this engine's (1 or 4 compaction threads,
  round-robin or min-overlap), on both workloads, at both sizes: 16 cells.
- **Within 20%:** in each cell (configuration, workload, size), every run's
  ratio is this engine's settled figure over RocksDB's in the same job, on
  the same runner. The cell passes when every one of those ratios is at
  most 1.20; the median is reported but does not decide. Write and space
  are scored separately; the row is met only when all 16 cells pass on
  both. Every run is reported.

This draft first proposed scoring 10M only, with a median rule. That is
the easier definition, since 10M has been inside on write in every runner
study so far. Control's decision (Dec 22) is the stricter one above: both
sizes, every run at most 1.20. The grandparent-boundary option stays off
in every scored run.

## Limits

- The laptop runs were on a shared, loaded machine (one-minute load 4.6 to
  13.8) on battery, 3 rounds per configuration, one machine. They show
  mechanisms; their ratios are not a result.
- RocksDB's per-level figures come from `cfstats`, rounded to 0.1 GiB.
- The settle is more compaction than a store under steady load would have
  done; settled and end-of-run figures bound the comparison from two sides.
- 10M operations were never measured after a settle; the expected figures
  in the draft protocol carry that uncertainty.
