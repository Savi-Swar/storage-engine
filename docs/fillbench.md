# Write path against RocksDB: fillseq and fillrandom

> **Dec 16 note: RocksDB's build on Linux runners.** Every RocksDB figure in this file from a Linux runner before Dec 16 (the sections from "Group commit without a hand-off" to "Where the fillrandom gap is") came from a RocksDB built for rustc's default x86 target, which computed its write-ahead log's CRC32C in software. Ratios to RocksDB there may flatter this engine. The README's write row has a Dec 16 run with RocksDB's hardware CRC32C. See the [audit](rocksdb-build-audit.md).

Roadmap targets: 500k writes/s on one node, and write and space
amplification within 20% of RocksDB's on the same machine.

## What runs

`ycsb --workload fillseq` and `ycsb --workload fillrandom`
(`src/bin/ycsb.rs`) load every record once into a fresh database, from
8 writer threads. Then they flush and wait until compaction is idle, and
measure. Last, they read everything back. A full scan must count every
record. Then 1,000 point reads spread over the ids must each return the
value written: every value carries its record id and a CRC-32 of the rest of
the value, so a value that is stale, belongs to another record or is
corrupt fails the run, not only a missing one.

- **fillseq:** keys are `user` followed by the record id as 16 hex digits.
  Threads take ids from one shared counter, so keys reach the engine in
  ascending order, out of order only among the writes in flight at once.
- **fillrandom:** keys are `user` followed by 16 hex digits of a 64-bit hash
  of the id, so they arrive in random order. Each id is written once.
  Unlike `db_bench`'s fillrandom, which draws keys with replacement, nothing
  is overwritten, so all the data written is live.
- **Values:** random bytes, except the first 12, which hold the id and the
  checksum. Neither engine can compress them, and compression is off in
  both. Keys are 20 bytes.

`scripts/fillbench.sh` runs the matrix as timed steps under the bench
protocol (`~/Projects/BENCH-PROTOCOL.md`):

| Value size | Records   | User data |
| ---------- | --------- | --------- |
| 100 B      | 8,000,000 | 960 MB    |
| 1000 B     | 1,000,000 | 1,020 MB  |

Each cell runs for both workloads, both engines and 3 reps. The engine
that goes first alternates from cell to cell and rep to rep.

Every step waits for its gate: memory free 20% or more, the compressor at
4 GB or less, no other process over 50% CPU, and the Mac on AC power with
the battery at `MIN_BATTERY` (default 40%) or more. The compressor cap was
raised to 6 GB for one slot on Dec 7, when other projects' idle servers held
it above 4 GB; that slot ran with the compressor at 4.3 to 6.1 GB and swap
near 3.6 GB, and RocksDB ran up to 2x slower in it than in the slot before
(below). The cap is back at 4 GB. On AC power the Mac
runs at full speed whatever the charge.

A gate that is not met releases the lock while it waits, and gives up after
30 minutes. On a busy afternoon that starves the slot: other sessions'
builds and tests start in each gap (an attempt on the afternoon of Dec 7
was stopped for this after its first steps; its runs are not kept). For a window the other sessions
agree to keep clear, `HOLD_LOCK=1` keeps the lock while a gate waits; a gate
still not met after `GATE_WAIT_S` (120 s) runs the step anyway and records
`gate_met: false` with what was over the limit, which the summary flags; and
no step's gate starts later than `CAP_S` (45 minutes) after the first lock, a
stopped slot saying `partial: true` in `slot.json`. A step whose gate starts
just inside the cap can begin up to `GATE_WAIT_S` plus its cooldown later:
in the Dec 7 14:25Z slot the last step began 46 minutes 5 seconds after the
first, so the lock was held about 46 minutes. Losing AC power or a low
battery still stops the slot. Without `HOLD_LOCK` the gate behaves as
before; every slot now writes `slot.json`, and every sidecar has `gate_met`
and `gate_busy`. Each step's sidecar records the
battery level, whether it was charging, and `pmset -g therm` (thermal,
performance and CPU power warning levels) before and after.
`scripts/fillbench_summary.py` writes the medians and ranges to
`summary.json`.

## Settings, matched

| Setting         | This engine                              | RocksDB 8.10.0 (rocksdb crate 0.22.0)                      |
| --------------- | ---------------------------------------- | ---------------------------------------------------------- |
| WAL             | on, one `write(2)` per write group       | on, one write per write group (`manual_wal_flush` off)     |
| Sync            | none (`SyncPolicy::Never`)               | none (`WriteOptions::set_sync(false)`)                     |
| Memtable        | 64 MiB, at most 2 immutable              | 64 MiB write buffer, `max_write_buffer_number` 3           |
| L0 triggers     | compaction 4, slowdown 20, stop 36       | the same                                                   |
| Levels          | base 256 MiB, ×10, 64 MiB files, 7       | the same, static level targets (`dynamic_level_bytes` off) |
| Blocks          | 4 KiB, Bloom 10 bits/key, no compression | the same                                                   |
| Block cache     | 256 MiB                                  | 256 MiB LRU                                                |
| Background work | 1 flush thread, 1 compaction thread      | `max_background_jobs` 2 (1 flush, 1 compaction)            |

Neither engine fsyncs, so both are durable across a process crash only.

## What is reported

- **writes/s:** records divided by the load phase's wall time, as the
  client threads see it. It does not include the flush and compaction
  that follow (`settle_secs`, reported beside it).
- **Write amplification:** bytes the engine wrote (WAL, flushes and
  compaction outputs) up to the end of the settle, divided by user bytes
  (records × (20 + value size)). It comes from the engine's own counters
  and RocksDB's statistics, and it is the figure the README quotes.
  - It includes the settle: the last flush, and every compaction until
    the tree is idle. So each engine pays its full compaction debt for
    the data it was given.
  - `load.write_amplification` stops at the end of the load phase and is
    reported beside it.
  - Beside it, `process_write_amplification` comes from the operating
    system's count of this process's disk writes (macOS
    `proc_pid_rusage`, Linux `/proc/self/io`), taken after a `sync()`.
    It can lag the engine's own count when read: the fill test has seen
    0.80 and 0.86 times it on macOS (Dec 7), so it is a cross-check, and
    the headline write amplification is the engine's own count.
  - `device_write_amplification` counts the whole machine's block-device
    writes (macOS IOBlockStorageDriver, Linux `/proc/diskstats`), so other
    processes add to it. It is a sanity bound, not a result.
- **Space amplification:** bytes in the database directory after the
  settle, divided by user bytes. It leaves out tables that compaction had
  deleted and this engine still held open (the README's Limits).
- **Gaps:** a throughput gap is called only when both engines have at
  least 3 runs, the same number each, and their ranges do not overlap.
  Otherwise the cell says "not called".
- **Flags:** `scripts/fillbench_summary.py` flags a run, and keeps it,
  when any of these apply:
  - its step missed the quiet gate;
  - it ran without the HARD lock;
  - it failed;
  - swap grew more than 1 GB;
  - it has no slot record.

  It also flags duplicate runs, slot records with no run, and a mix of
  commits.

- **Unsteady runs:** a run whose step lost AC power, or whose thermal or
  performance warning state changed, is flagged and also left out of the
  medians, ranges and gap calls, so it is never a headline number. Each
  engine's `excluded` counts them.

## Where the fillseq gap comes from: a profile (Dec 7, 15:33Z)

Data in `results/fillbench/2026-12-07-profile/`. The setup is fillseq, 100 B
values, 8M records and 8 writer threads, on both engines. There are two
builds: `5ab14eb` (main before PR 57) and `5df677f` (main after it).
Everything ran under `guarded` with no slot held. The runs used AC power
and a start load of 2.1 to 3.1, but the memory compressor was at 5.1 to
8.3 GB, above the slot's 4 GB gate. `state.jsonl` records the machine
before and after each run.

macOS `sample` took 12 s of the load phase in each of 8 runs, 2 per build
and engine, in alternating order: 3,836 to 3,900 ticks each for this engine and 4,137 to 4,249 for RocksDB. `sample` keeps
every thread's stack, blocked threads included (inferno's collapser drops
blocked stacks). `scripts/sample_stacks.py` folds the raw call graph and
expands inlined frames with `atos -i` against dSYMs.
`scripts/fillprofile_breakdown.py` sorts each writer thread's samples into
the rows below and writes `breakdown.json`. A test regenerates that file
from the committed stacks. The profiler slows both engines by about 30%:
this engine ran at 260k to 274k writes/s under it, against about 365k
without it. So the shares are shares under the profiler.

Share of the 8 writer threads' time (range over the 4 profiled runs per
engine; the two builds overlap in every row):

| where the writer threads are | this engine | RocksDB |
|---|---|---|
| follower waiting for its group to commit | 75.4 to 76.1% | 53.5 to 55.0% (spin, then yield, in `AwaitState`) |
| waiting for the group's parallel memtable writers | n/a | 32.8 to 34.3% |
| next leader waiting for the writer lock | 8.7 to 9.1% | n/a |
| WAL write(2) | 4.8 to 5.1% | 2.4 to 2.7% |
| memtable insert | 0.8 to 1.1% (leader only, serial) | 7.3 to 7.6% (every thread, in parallel) |
| leader waking followers, one `notify_one` each | 3.4 to 3.8% | none (followers spin) |
| outside the engine (value generation, histogram) | 3.9 to 4.2% | 0.8% |
| write stall | 0 samples, stall counters 0 | 0 samples, `rocksdb.stall.micros` 0 |

As fractions of wall time, this engine's writer lock is held 0.515 to 0.528
of the time. Inside it, write(2) takes about 75% and memtable inserts about
15%. For the other half, nobody holds the lock. In that time the next leader
is woken through the OS, and the old leader wakes its followers one at a
time (0.27 to 0.31 thread-equivalents go to that). Groups average 3.65
records, so 8M records make about 2.2M write(2) calls, one every ~10 µs.
Neither engine fsyncs. These are inferences from one profile method, so the
fix below is measured, not assumed.

## The 1% at 100 B: did not reproduce (Dec 7, 15:33Z)

The 14:25Z slot measured fillseq 100 B 1% lower after PR 57, on a machine
over the compressor gate. The rerun was an unprofiled paired A/B with the
same two builds: 6 rounds, b and a in alternating order, and RocksDB in
every round as the drift control (`ab.jsonl`, `ab-summary.json`, from
`scripts/fillprofile_ab.py`). A run is flagged if it starts at load above
3.0 or with a foreign process over 50% CPU, or (a rule added afterwards) on
battery. Round 6 is flagged (start loads 5.92 and 4.42; its third run started at 2.94 and is flagged for battery), and so is round 5's RocksDB
run (a system network process). The machine left AC power at 15:51Z, so those same runs,
and no others, also ran on battery. The profiled runs all ran on AC.

In the 5 clean pairs, main after PR 57 was faster in all 5. The median was
366.7k against 359.1k writes/s (+2.1%), with paired differences of +0.4% to
+3.1% (mean 1.7%, sd 1.0). The ranges overlap (360.7k to 369.0k against
353.1k to 363.2k), so this is not called a gain. The clean RocksDB runs
spread 1.5%. The −1% did not reproduce, and nothing here says PR 57 cost
throughput. Unprofiled, this engine wrote at 0.70x RocksDB (366.7k against
526.2k, the clean medians).

## Group-commit hand-off: prediction, written before measuring

The profile above puts most of the gap in hand-off, not in the commit itself. Two changes:

- **Spin, then park.** A follower polls its own `done` flag, first in a busy spin of 200 checks, then with `yield_now` for up to 100 µs, and only then parks on a condition variable. A writer about to lead polls the writer lock the same way. RocksDB's `AwaitState` does the same.
- **One broadcast.** The leader stores every follower's result and sets its flag, then wakes all parked writers with one `notify_all`, skipped when none is parked. Before, it took each follower's mutex and called `notify_one` on each, one at a time.

Memtable inserts by the followers themselves (RocksDB's parallel memtable write) are left out unless these two leave a gap.

Prediction, from the profile: a group holds the writer lock for about half of each ~10 µs cycle, and write(2) is three quarters of that. If most of the other half (the OS wake-ups) goes away, a cycle shrinks to 6 to 8 µs.

| measure                              | before (main)                | predicted after                                                                                         |
| ------------------------------------ | ---------------------------- | ------------------------------------------------------------------------------------------------------- |
| fillseq 100 B, this engine, writes/s | ~365k unprofiled (Dec 7 A/B) | +15% to +40% (420k to 510k)                                                                             |
| fillseq 100 B, ratio to RocksDB      | 0.70                         | 0.80 to 0.95                                                                                            |
| fillrandom 100 B, writes/s           |                              | +10% to +30%; random inserts make the serialized memtable work larger, so less of the cycle is hand-off |
| YCSB read p99 (A, B, C, D, F)        |                              | unchanged within run-to-run spread; spinning writers could cost readers CPU on A and F                  |
| write amplification                  |                              | unchanged (same bytes)                                                                                  |

The prediction is wrong if:

- fillseq gains less than 10%;
- or a YCSB read p99 moves beyond its run-to-run spread;
- or group size falls enough that more write(2) calls cancel the gain. Groups were 3.65 records each.

## Group-commit hand-off: results (Dec 7 and 8). Faster writes, slower read tails, not shipped

Three versions of the hand-off were measured against main's (`5df677f`). All three write a third faster in fillseq on the laptop. None of them is the default, and main's hand-off is unchanged:

- on a 4-vCPU runner with 8 client threads, v3 and every setting of it that spins raise the YCSB read p999 on A and F, by 14% to 118%;
- on the laptop, YCSB F lost about a third of its throughput in some rounds (4 of 5 for one version, 1 of 5 for another);
- the last experiment showed that the write gain comes only from the spin and the yield. The single broadcast, taken alone, changes nothing that was measured.

The versions:

- **v1** (`d6426ba`): the change the prediction describes. Spin 200 checks, yield for up to 100 µs, park. One `notify_all` on a condition variable all writers share.
- **v2** (`7ad8033`): v1 with RocksDB's rule for the yield phase. It stops after 3 yields that took 3 µs or more, and a credit skips it while yielding has mostly not paid off.
- **v3** (`4c2d318`): v2 with a wait object for each commit group, so a broadcast wakes only the group that just committed.

### Laptop, v1 and v2 against main (Dec 8, 06:42Z to 07:56Z)

Data in `results/fillbench/2026-12-08-groupcommit-threeway/`. 8 fill rounds and 5 YCSB rounds with the three builds in rotating order, RocksDB in every fill round as the drift control. Every run was on AC power with no sleep. The RocksDB runs spread 3.6% (fillseq) and 2.3% (fillrandom). The first runs, on Dec 7 (`2026-12-07-groupcommit/`), were on battery, so they have no clean pair and this run replaces them.

| measure | main | v2 | v1 |
| --- | --- | --- | --- |
| fillseq 100 B, writes/s, clean pairs | 367k | 499k, +36.1% (7 pairs, +32.2% to +39.3%) | 498k, +35.9% (7 pairs, +35.0% to +39.7%) |
| fillrandom 100 B, writes/s, clean pairs | 302k | 359k, +18.8% (8 pairs) | 370k, +22.5% (7 pairs) |
| YCSB A read p99, µs (median of 5) | 18.0 | 13.8 | 11.8 |
| YCSB B read p99 | 12.4 | 10.1 | 10.1 |
| YCSB C read p99 | 9.6 | 9.8 (one round 29.5) | 10.0 (one round 23.8) |
| YCSB D read p99 | 11.8 | 10.1 | 10.3 |
| YCSB F read p99 | 17.3 | 13.3 | 11.9 |
| YCSB F ops/s, rounds 1 to 5 | 413k, 394k, 422k, 408k, 406k | 431k, 271k, 273k, 270k, 260k | 279k, 480k, 471k, 465k, 494k |

In every fill row the two builds' ranges do not overlap. One of main's 5 YCSB rounds is flagged and its medians include it. RocksDB's median was 524k writes/s in fillseq, so v1 and v2 ran at 0.95 of it and main at 0.70.

Against the prediction: the fillseq gain (+36%) and the fillrandom gain (+19%, +22%) are inside the predicted ranges, and so is the ratio to RocksDB. The read p99s moved, but down, on A, B, D and F. What the prediction did not have is YCSB F: its throughput has two levels, about 270k and about 470k, and v2 sat at the low one in 4 rounds of 5, v1 in 1 of 5, main in none. Why is not known.

### Laptop, v3 against main (Dec 8, 13:33Z to 16:10Z): not a quiet machine

Data in `results/fillbench/2026-12-08-groupcommit-v3/laptop/`. 14 fill rounds and 5 YCSB rounds. The task asked for 5 clean pairs and this run has 3, so it confirms nothing. Other sessions were working on the machine, the RocksDB control spread 32.5% over its unflagged runs, and the laptop was off AC power in round 10 and from 16:00Z to 16:03Z.

- fillseq: v3 was faster in all 14 pairs, median 461k against 344k (+34.2%). The 3 clean pairs give +36.7%, +24.3% and +21.8%; in the 6 pairs with no foreign CPU the medians differ by +30.2% and the median of the six paired differences is +28.3%.
- fillrandom: +3.4% over the 14 pairs, v3 faster in 9, ranges overlapping. No gain shown.
- YCSB A read p99, rounds 1 to 5: v3 88, 125, 412, 174 and 19 µs, main 22, 20, 20, 20 and 20. Rounds 1 and 5 are unflagged for both builds. On a busy machine v3's read p99 was 4 to 21 times main's in 4 rounds of 5.
- YCSB F read p99: over all 5 rounds, medians 20.0 (v3) and 23.7 (main), ranges overlapping. Over the 2 clean rounds that `ycsb-summary.json` uses, 17.65 against 22.13, ranges apart. Two rounds are too few to say v3 lowers it.
- The run also had v2 (`7ad8033`) as a third arm in fill rounds 1 to 8 and in all 5 YCSB rounds (the `y*-c` files). It is not reported here.

### A 4-vCPU runner, 8 client threads

Run 48093417932 (`runner/ab-48093417932.txt`), v3 against main, 5 rounds in alternating order on one GitHub runner (x86_64, 4 vCPUs): fillseq with 4M records of 100 B, YCSB A and F with 1M records of 1,000 B.

| measure | main | v3 |
| --- | --- | --- |
| fillseq, writes/s (range) | 466k (453k to 480k) | 519k (498k to 520k), +11.4% |
| YCSB A read p99, µs | 34.1 | 34.5 |
| YCSB A read p999, µs (range) | 106 (95 to 116) | 141 (125 to 196), +33% |
| YCSB F read p99, µs | 36.8 | 37.3 |
| YCSB F read p999, µs (range) | 126 (103 to 139) | 192 (178 to 242), +52% |

With twice as many client threads as CPUs the write gain is a third of the laptop's, the read p99 is unchanged and the read p999 is a third to a half higher, with ranges that do not overlap.

### Which part costs the reads

Two more runs on the same kind of runner used a build with knobs: v3 with the spin count, the yield budget and the number of yielders set from the environment (`0d9b88f`, the variants run), and the same plus the way of waking (`30305cf`, its child, the wake run). The predictions (`runner/prediction-variants.md`, `runner/prediction-wake.md`) carry the minutes the runs were dispatched (15:42Z and 16:20Z), but they were first committed in 7f627a0 at 16:26Z, after the variants run had finished and five minutes into the wake run, so the repository cannot show that they came first.

Run 48096916727 (`runner/variants-48096916727.txt`, 6 rounds) asked whether the yield phase is the cost:

| arm | A read p999, µs | F read p999, µs | fillseq against main |
| --- | --- | --- | --- |
| main | 97 | 109 | |
| v3 | 133 | 173 | +10.0% |
| v3, no yield phase | 137 | 217 | −0.7% |
| v3, one yielder at most | 150 | 220 | +1.4% |
| v3, yield for 20 µs at most | 144 | 188 | +7.7% |

It is not: with no yield phase the read tails are worse and the write gain is gone.

Run 48104832053 (`runner/wake-48104832053.txt`, 6 rounds, 7 arms in rotating order) asked whether the broadcast is the cost. Medians, with the p999 ranges:

| arm | A read p99 | A read p999 | F read p99 | F read p999 | fillseq | involuntary context switches, A |
| --- | --- | --- | --- | --- | --- | --- |
| main | 30.4 | 88 (81 to 106) | 33.5 | 98 (92 to 129) | 513k | 389k |
| no spin, no yield, each writer woken on its own | 30.7 | 89 (83 to 96) | 33.9 | 98 (93 to 120) | −1.0% | 403k |
| no spin, no yield, one broadcast | 30.6 | 92 (85 to 105) | 35.0 | 97 (91 to 121) | −0.8% | 229k |
| spin, each writer woken on its own | 34.6 | 120 (113 to 146) | 43.2 | 213 (194 to 244) | +2.2% | 315k |
| spin, one broadcast | 36.4 | 123 (117 to 154) | 44.3 | 213 (204 to 261) | +7.3% | 200k |
| spin and yield, each writer woken on its own | 26.3 | 107 (97 to 125) | 31.2 | 174 (136 to 190) | +12.0% | 5,452k |
| spin and yield, one broadcast (v3) | 25.0 | 101 (91 to 122) | 29.9 | 140 (124 to 198) | +15.0% | 5,673k |

Against the five predictions written before the run:

1. Held. The knob build with no spin, no yield and one wake-up per writer is main again: p999 89 against 88 on A and 98 against 98 on F, fillseq 1.0% lower.
2. Wrong. The broadcast alone leaves the read p999 within 5% of main's (92 against 88, 97 against 98). It takes the involuntary context switches from 389k to 229k and changes neither reads nor writes.
3. Wrong. Spin with one wake-up per writer has a p999 36% higher on A and 118% higher on F.
4. Wrong. Spin and yield with one wake-up per writer: 22% and 78% higher.
5. Wrong. The two arms with the highest p999 (spin, no yield) have fewer involuntary context switches than main. The yield arms count 14 to 15 times main's, since a yield that gives up the CPU is counted as one.

So the write gain is in the spin and the yield, and every arm that spins has a higher read p999. Why 200 checks of a flag cost a reader its tail on this runner is not established: the hypothesis for each of the two runs was wrong.

### Decision

The rule was written before the last run: ship the arm with the largest fillseq gain among those whose read p999 medians on A and F are within 15% of main's and not higher than main's in every round. The two arms without a spin qualify and neither has a gain (−1.0%, −0.8%). v3 does not: on A its median is 14.35% over main's (from the raw values; 14.8% from the rounded table) and it is higher than main's in all 6 rounds, and on F it is 43.6% over. Nothing ships, and `src/db.rs` is as it was. The third step in the task, memtable inserts by the followers themselves, was to follow the first two if they left a gap; they did not ship, so it was not tried.

What this work leaves in the tree: the profile and the A/B above, the scripts that made them (`scripts/fillprofile.sh`, `fillprofile_ab.py`, `fillprofile_ycsb.py`, with the rules that flag a run on battery or across a sleep), and two tests of the hand-off main has: the simulator's group-commit stress and a crash-recovery test that no acknowledged write is lost (`tests/sim.rs`, `tests/crash_recovery.rs`).

Open:

- On the laptop with idle cores, spin and yield are worth +36% in fillseq and +19% to +22% in fillrandom, and the read p99s fall. RocksDB as measured here spins and yields too: in the profile above its followers spend 53.5% to 55.0% of their time in `AwaitState`. An option that is off by default would let fillbench compare the two engines with the same kind of wait. It is not built.
- The two levels of YCSB F throughput on the laptop.
- Why a spin raises the read p999 on a runner with fewer CPUs than client threads.

Limits of these runs: the runner arms ran 8 client threads on 4 vCPUs and nothing else; the laptop runs are the only ones with more cores than threads; v1 and v2 were not run on the runner; a p999 over a run of 1M operations rests on the slowest thousandth of its reads, a thousand at most; and the v3 laptop run has 3 clean pairs. The only measured noise floor is the wake run's arm with no spin, no yield and one wake-up per writer, which is main's behaviour from another binary: p999 +0.7% on A and +0.1% on F, fillseq −1.0%. No other comparison has a same-binary floor.

## Group commit without a hand-off (Dec 10): not shipped

A leader that had committed its group went on committing whatever queued
behind it, up to 8 groups, still holding the writer lock, and woke only
each group's first follower; nothing spun. The prediction
(`results/fillbench/2026-12-10-combining/prediction.md`) was committed
before the code and the run. One GitHub runner job (Intel Xeon 6975P-C,
4 vCPUs, run 48507091865) ran main, this change and RocksDB, 6 rounds in
rotating order:

- fillseq 100 B: 461.3k against 458.9k writes/s (-0.5%, ranges overlap).
  The predicted +5% to +20% did not happen. Groups shrank from 2.70 to 1.77
  puts.
- fillrandom 100 B: 218.6k against 267.9k (+22.5%, ranges apart).
- YCSB read p999: A 103.8 to 180.1 µs (+73.5%), F 108.7 to 225.7 µs
  (+107.7%), higher in all 6 rounds, with A and F completing 21% and 14%
  more operations.

The decision rule fixed beforehand (read p999 within 15% of main's, and a
fillseq gain of 5% with the ranges apart) fails on both counts, so
`src/db.rs` is unchanged; the code is kept on branch
`claude/group-commit-combining`. RocksDB in the same job ran at 0.29x this
engine's fillseq rate, the reverse of the laptop, for reasons not found;
those numbers are recorded in the outcome and not used. Details:
`results/fillbench/2026-12-10-combining/outcome.md`.

### RocksDB's 0.29x on the runner: the bench's statistics (Dec 10)

That number was a configuration error in this benchmark. `src/bin/ycsb.rs`
runs RocksDB with statistics on, to count its bytes. On the runner (run
48518439895, Intel Xeon 6975P-C, clock source `tsc` at 21 ns), RocksDB with
statistics off wrote 370.1k/s in fillseq against 131.2k with them on
(2.82x), and served YCSB A at 287.6k against 79.3k ops/s, with a read p99
of 17.3 against 115.3 µs. Dropping only the timers, or building with the
runner's CPU features, changed nothing. The OPTIONS file RocksDB wrote
matches the settings table above. No RocksDB throughput or latency from a
runner has been published; the Linux amplification study's RocksDB byte
counts came from the same statistics and are not re-checked yet, and
whether statistics cost RocksDB anything on the laptop, where all the
README's RocksDB figures come from, is not measured yet. Prediction,
results and what they touch:
`results/fillbench/2026-12-10-rocksdb-runner/`.

Dec 16 note: the arm built with the runner's CPU features ran with statistics on, whose cost (2.82x) would hide a checksum's. With statistics off, the rebuild that gave RocksDB hardware CRC32C changed its rates by +1.4% to +19.1% on Dec 16, each inside its job's noise. Runner throughput figures have also been published since: the next two sections, from the software-CRC build, and the README's write row, from the hardware-CRC build.

Counting only RocksDB's bytes does not avoid the cost. In a second run
(48530280920, AMD EPYC 9V45), statistics at `ExceptHistogramOrTimers`, which
keeps the byte counters and drops the histograms, left RocksDB 2.34x slower
in fillseq than with statistics off and 1.87x slower on YCSB A. The
operating system's per-process write count read 1.008 times RocksDB's own
count there, so the bench can now run RocksDB with `--rocksdb-stats off`
and read that count (`process_write_amplification`, now also in the YCSB
workloads); it records the statistics level in every row (`rocksdb_stats`).
The default and every script still use `on`, as in every earlier run. The process count can lag
on macOS. `outcome-counters.md` in the same directory has the numbers.

### With RocksDB's statistics off, on a runner (Dec 10)

One runner (run 48542473646, Intel Xeon 6975P-C), both engines from main
822c692, RocksDB with `--rocksdb-stats off`, 6 rounds in alternating order,
medians: RocksDB wrote 1.41x this engine's rate in fillrandom (319.6k
against 226.5k/s) and 0.79x in fillseq (379.6k against 478.2k/s); on YCSB A
and F the two were within each other's run-to-run range. This engine's
write amplification was 1.14x RocksDB's in fillseq and 1.54x in fillrandom,
by the operating system's count for both. The laptop has not been rerun.
Prediction, outcome and data: `results/fillbench/2026-12-10-rocksdb-statsoff/`.

Dec 16 note: RocksDB here had software CRC32C (see the note at the top). On the same CPU model on Dec 16, with main's code and RocksDB's hardware CRC32C, this engine wrote 100 B random keys at 1.29x to 1.30x RocksDB's rate ([outcome](../results/fillbench/2026-12-16-rocksdb-h2h-hwcrc/outcome.md)).

### Where the fillrandom gap is: the write path, not compaction (Dec 14)

Three cells on both engines (fillrandom, fillrandom with `--no-compaction`,
fillseq; 4M records of 100 B, 8 threads, RocksDB's statistics off), 6
rounds with the run order alternating, on two runner jobs. The prediction
was pushed before the jobs were dispatched. The jobs landed on two CPU
types:

- **Intel Xeon 6975P-C** (run 49312449275): RocksDB wrote random keys
  1.40x as fast as this engine (312.8k against 223.6k/s), as on Dec 10.
  With compaction off in both engines the gap was 1.48x, so none of it
  is compaction's.
- **AMD EPYC 9V45** (run 49309774822): this engine was the faster one in
  every round, 214.8k against 143.1k/s in fillrandom.

Both run orders agree on both machines. What the two machines agree on
about this engine: turning compaction off changes its fillrandom rate by
-2% and +3%, inside the noise; its stall time is 0; and random keys add
1.9 and 2.4 µs to each write's time in the serial section (4.5 µs a write
against 2.6 and 2.1 µs with keys in order) while 1.6 to 1.7 of the 4 CPUs
are idle. That points at the memtable insert, which the group's leader
does for every record of its group. It is inferred from wall and CPU
time, not profiled. The write-amplification gap (5.46 against 3.54) is
real and is not what limits the write rate.

The rule written beforehand picks a change only if both jobs agree on the
ratio to RocksDB, and they do not, so no change was picked. Prediction,
outcome (9 predictions scored for each job) and data:
`results/fillbench/2026-12-14-gap-split/`. The bench gained
`--no-compaction` and the load's CPU split (`load.cpu`) for this.

Dec 16 note: RocksDB here had software CRC32C on both CPUs (see the note at the top).

### The memtable insert on its own (Dec 14)

`src/bin/membench.rs` fills fresh 64 MiB memtables with the fill's keys
and times each insert, then looks every key up again. On three Intel
runners (two Xeon Platinum 8573C, one Xeon 6975P-C), random keys make an
insert 0.65 to 1.22 µs slower than keys in order, and by the run's
measure (which reads high by an unmeasured amount) the search is most of
that; the allocations are 5 to 6% of a random insert. On the 6975P-C
that is about 0.31 of what random keys add to a write in the fill, an
estimate across two machines that could be 0.17 to 0.57. By the rule
written beforehand, the change picked is to keep the key's bytes inside
the skiplist node. Prediction, outcome and data:
`results/fillbench/2026-12-14-memtable-insert/`.

### The key's bytes inside the node: faster fills, not merged (Dec 14)

The change the insert run picked (one 64-byte aligned allocation per
memtable node, the key before the next pointers) was tested and timed
only after its prediction was public (its code was written while that
push went through), and A/B tested against the engine before it on three runners
(one EPYC 9V74, two Xeon 6975P-C). This engine's fill was 7 to 18%
faster with it in all three cells, both run orders and all three jobs,
with the same flushes. In isolation it made in-order inserts 10 to 13%
slower and random ones between 0.2% slower and 19% faster, so the fill's
gain is not explained by the mechanism it was picked for. The merge rule written
beforehand required fillrandom's gain to beat each job's noise floor;
the floors (15 to 32%, set by the insert benchmark's single-round
processes) were wider than the gains (9 to 16%), so the change was
reverted and is not in the engine. Prediction, outcome and data:
`results/fillbench/2026-12-14-inline-key/`.

### Where the serial write path spends its time (Dec 15)

Opt-in timers (`Db::time_write_path`, ycsb `--time-write-path`) split
each write group's time under the writer lock into the WAL write, the
memtable inserts, stalls and the rest, and the time between groups. On
three AMD runners (EPYC 9V74, 7763, 9V45), fillrandom with 8 threads
spends 4.2 to 5.8 µs per write; the memtable inserts are the largest
part (2.1 to 3.0 µs), then the gap between groups (1.1 to 1.6 µs) and
the WAL `write` call (0.6 to 1.0 µs). Against fillseq on the same
runner, the memtable inserts are 0.83 to 0.90 of what random keys add
per write. The plan's guard on the timers' own cost does not name its
cell: read in fillrandom it picks the memtable insert, read over every
cell it picks nothing. Plan, outcome and data:
`results/fillbench/2026-12-15-write-path-split/`.

### The key inside the memtable node, in the fill: merged (Dec 15)

The change the write-path split's memtable insert pointed at is Dec 14's
inline-key node, applied unchanged, and A/B tested again with the
write-path timers in both arms and a merge rule whose noise floor comes
from the fill alone, written before the run. On three runners (EPYC
9V74, Xeon Platinum 8573C, Xeon 6975P-C), in both run orders, this
engine's fillrandom is 1.10 to 1.16 times as fast with it and fillseq
1.09 to 1.15, with the same flushes; every gain is above its job's fill
noise floor (4.6 to 8.0%). The memtable inserts take 0.77 to 0.83 of
their time per write before, and that saving is 0.82 to 1.10 of the wall
time saved. By its rule it merges. Prediction, outcome and data:
`results/fillbench/2026-12-15-inline-key-fill/`.

### Pipelined commit, inserts outside the writer lock: slower, not merged (Dec 16)

The next step after the inline-key node was to take the memtable inserts
out of the writer lock. The lock kept the WAL write and sequence
numbers. Groups inserted into a lock-free skiplist concurrently, then
published the visible sequence in order.

Before the A/B, the change passed on the Mac:

- loom models of the insert CAS and the ordered publish;
- a reader/writer stress test; its negative control (a publish out of
  order) was caught in 4 of 8 runs;
- a crash test that the recovered state is a WAL prefix.

Alongside the A/B, at the same commit:

- the tests passed on all three A/B runners;
- loom passed on a runner;
- a 1 h linearizability campaign with kills and partitions found no
  anomaly and caught its negative control.

Two runner checks failed, both from my own test and script errors:

- Miri reported no undefined behaviour or data race, but failed one
  of my tests, a height-distribution check too tight for its 4,000
  draws, so that gate is scored as failed;
- the stress test's negative control never ran on the runner, because
  the job script called a shell function through `timeout`.

It made the fill slower. On three runners (two Xeon Platinum 8370C, one
Xeon 6975P-C), in both run orders, this engine's fillrandom ran at 0.42
to 0.71 of the build before it and fillseq at 0.26 to 0.44 (medians per
order).

The lock was held 0.38 to 0.51 as long per write, as predicted. But
groups shrank from 3.03 to 3.73 records per run to 1.17 to 1.28, and
the gap between groups grew 3.5 to 6.4 times per write, with 1.4 to 2.1
times the CPU per write. One explanation, not separated by any run, is
that each group waits for the one before it to publish. The code is
reverted. Prediction, outcome and data:
`results/fillbench/2026-12-16-pipelined-commit/`.

### Spin, then park, in the group-commit handoff: merged (Dec 16)

The handoff between write groups parked every waiter at once: the next
leader on the writer lock, each follower on its result. After releasing
the lock, the leader woke its followers one futex at a time. Now both
waits spin first, yielding the core between checks, for up to 50 µs,
then park as before. A follower checks a flag that the leader sets once
the result is stored. The simulator skips the spin.

On three runners (AMD EPYC 9V45, Xeon 6975P-C, AMD EPYC 7763), in both
run orders, this engine's fillrandom ran at 1.45 to 1.67 times the
build before it and fillseq at 1.47 to 1.94 (medians per order); every
gain is above its job's fill noise floor (1.7 to 14.1%).

Almost no wait parked: in each order's median run, 99.6% or more of
followers saw their result while spinning (99.52% or more in every
run). The leader's wake step fell to 0.02 to 0.04 of its time
per write, and the gap between groups to 0.37 to 0.51.

Groups grew from 2.83 to 3.19 records per run to 4.27 to 4.64, so the
lock was held 0.65 to 0.80 as long per write. CPU per write stayed at
0.87 to 1.03 of before, but the process kept 0.93 to 0.96 of the 4
vCPUs busy, against 0.57 to 0.64.

Because the change sets a default, YCSB A and B and a synced fill
gated the merge (second prediction, three more runners). Reads did not
pay for the busy cores (medians of 3 rounds per run order): YCSB A ran at 1.12 to 1.29 times the build
before it with read p99 at 0.71 to 0.77, and YCSB B at 1.01 to 1.11 with
read p99 at 0.53 to 0.94. Synced writes kept their writes/s (0.99 to
1.26). All but at most 0.023% of synced followers spun the whole 50
µs and then parked (medians per order; 0.044% in the highest single run),
so CPU per write rose to 3.03 to 3.26 times.

Only 8 client threads on 4 vCPUs were measured. It merges by both
rules. Predictions, outcomes and data:
`results/fillbench/2026-12-16-spin-handoff/`.

### Synced followers skip the spin: merged, with a cost on one CPU (Dec 16)

With synced writes a group holds the writer lock through its fsync, so a
follower spun out its 50 µs and parked anyway. Now a synced follower
checks once and parks; the next leader still spins for the writer lock.
On three runners (EPYC 7763, Xeon 6975P-C, Xeon 6973P-C), 6 rounds in
every order of this build (C), main (B) and the build before the spin (P):

- CPU per synced write, C/B: 0.460 to 0.605; C/P: 1.268 to 1.438. The
  leader's spin keeps part of the cost.
- Synced writes/s: on the EPYC 7763 and the Xeon 6973P-C, C/B 0.979 to
  1.014. On the Xeon 6975P-C, C was slower than B in all 6 rounds (0.806
  to 0.940): B's synced gain over P there (1.083 to 1.263 per round) came
  mostly from the followers' spin, and C gives most of it back (C/P 1.027
  and 1.046 by order).
- Unsynced fillrandom and fillseq of 1,000,000 records of 1000 B:
  unchanged. The published 4,000,000-record fill of 100 B was not rerun.

The merge rule, fixed before the run, holds on every job and in both
orders; it missed the Xeon 6975P-C's synced loss because that job's ops
floor (38.8%) came from unsynced fillseq outliers. Later predictions gate
each cell on its own floor. Prediction, outcome and data:
`results/fillbench/2026-12-16-sync-skip/`.

## Results (Dec 7, full slot): a loss on every cell

Slot `results/fillbench/2026-12-07T1300Z/` (harness `5ab14eb`, engine code
as merged at `69cfffe`), M4 laptop on AC power, 3 runs per engine in each
cell, run with `HOLD_LOCK=1` in a window the other sessions kept clear (see
Method). Medians, with the range over runs:

| Workload, value | this engine writes/s | RocksDB writes/s | ratio | write amp (this / RocksDB) | space amp (this / RocksDB) | runs each |
|---|---|---|---|---|---|---|
| fillseq, 100 B (8M records) | 358k (358k to 363k) | 515k (514k to 519k) | 0.69x | 3.34 / 2.02 | 1.11 / 0.97 | 3 |
| fillseq, 1000 B (1M) | 257k (254k to 260k) | 436k (390k to 438k) | 0.59x | 3.00 / 2.02 | 1.03 / 1.01 | 3 |
| fillrandom, 100 B (8M) | 296k (295k to 299k) | 456k (412k to 465k) | 0.65x | 6.03 / 3.91 | 1.11 / 1.05 | 3 |
| fillrandom, 1000 B (1M) | 231k (230k to 236k) | 342k (316k to 342k) | 0.68x | 4.17 / 3.94 | 1.03 / 1.02 | 3 |

The summary script calls RocksDB faster in all four cells: 3 runs each and
no overlap between the engines' throughput ranges. Every step started at a
1-minute load of 2.49 or less with no background work, no swap growth, and
no change of power or thermal state. 13 of the 24 steps ran with the gate
not met. In all 13 the memory compressor held 4,132 to 5,152 MB against the
gate's 4,096 MB, with 51% or more of memory free; in 12 that was the only
reason, and in one (`fillrandom-100-rocksdb-r3`) two system processes
were also over 50% CPU. They are flagged, not dropped.
In every cell each unflagged RocksDB run (4 of 12) is faster than every run
of this engine, so the result does not rest on the flagged runs. (Several
medians are flagged runs; neither of the two runs the sampler saw
contended, below, is a median.) A separate sampler
(`sampler.jsonl`: load, processes over 50% CPU and over 1 GB resident,
every 15 s) took at least one sample in 15 of the 24 steps; the 1000 B
steps last 3 to 5 s, so 9 steps have none and could have been contended
unseen. Of the 15 it saw, it found another process at about 100% CPU in two,
both RocksDB runs: a browser process in `fillseq-1000-rocksdb-r2` and
a system indexing process in `fillrandom-100-rocksdb-r3`. Those are the two
slowest RocksDB runs in their cells (390k and 412k), so if anything they
narrow the gap. This engine's write and space amplification match the first
slot's to two decimals.

Do the 13 runs with the gate not met differ from the 11 others? Measured
as each run's writes/s against the median of its engine's runs in its cell,
the flagged runs sit at -0.1% on average (median +0.2%, range -9.5% to
+2.1%) and the others at -1.8% (median 0.0%, range -10.6% to +0.9%). The
noise floor, the spread of one engine's 3 runs in a cell, is 2.5% at the
median and 11.5% at most. So the flagged runs do not differ beyond the
noise. The three runs more than 3% off their cell's median are all RocksDB
runs below it (412k, 390k and 316k): one flagged, two not, and two of them
the steps where the sampler saw another process at about 100% CPU.

## After PR 57 (Dec 7, 14:25Z): write amplification down, throughput not up

Slot `results/fillbench/2026-12-07T1425Z/` (harness `56103a5`: the engine
of main `21b23b7`, which includes PR 57's L0 trivial move, and the
`HOLD_LOCK` harness), same settings as the full slot above. It stopped at
its 45-minute cap after 19 of 24 steps (`slot.json`: `partial: true`), so it
is a partial slot. The 5 steps not run are fillseq 1000 B RocksDB rep 3,
and rep 3 of both engines on fillrandom 100 B and on fillrandom 1000 B.
Both fillseq cells have 3 runs of this engine; the other cells have 2. This
engine's numbers, before (full slot, 3 runs) and after:

| Cell | write amp before | write amp after | compaction writes / user bytes, after (before) | trivial moves, after (before) | writes/s before | writes/s after |
|---|---|---|---|---|---|---|
| fillseq, 100 B | 3.34 (3.335 to 3.344) | 2.50 (2.463 to 2.608) | 0.15 to 0.29 (1.02 to 1.03) | 40 to 44 (14 to 16) | 358k (358k to 363k) | 354k (351k to 358k) |
| fillseq, 1000 B | 3.00 (3.003 to 3.080) | 2.29 (2.288 to 2.348) | 0.24 to 0.30 (0.95 to 1.03) | 24 (12) | 257k (254k to 260k) | 256k (247k to 267k) |
| fillrandom, 100 B | 6.03 | 6.07 (6.03 and 6.10) | 3.71 and 3.79 (3.71) | 6 (6) | 296k | 273k (252k and 294k) |
| fillrandom, 1000 B | 4.17 | 4.17 | 2.12 (2.05 to 2.18) | 9 (9) | 231k | 224k |

- Write amplification on fillseq fell by 0.84 (100 B) and 0.71 (1000 B),
  against this engine's fillseq run-to-run spread of 0.009 to 0.145 within a slot; the
  before and after ranges do not overlap. Compaction now rewrites 0.15 to
  0.30 of the user bytes, not about 1.0. It is not 0. By the counters
  (there is no overlap counter), the likely cause is that with 8 writer
  threads some flushed L0 files' key ranges still overlap, and those merge. Fillrandom, whose L0 files overlap, did not change, as predicted.
- Throughput did not improve, a negative result. This engine writes at
  0.68x (100 B) and 0.62x (1000 B, 2 RocksDB runs) RocksDB's fillseq rate,
  against 0.69x and 0.59x before. At 1000 B its own range overlaps the
  before range. At 100 B it measured 358k to 354k writes/s, 1% lower; the
  ranges do not overlap, but they miss by only 80 writes/s. 17 of 19 steps ran over the 4,096 MB
  compressor gate (4,139 to 5,854 MB when the gate last read it), so this
  slot can neither call the 1% a regression nor rule one out. This slot gives no sign that the
  write-amplification gap was what limited this engine's write rate.
- 17 of 19 steps ran with the gate not met, which leaves 2 unflagged runs:
  too few for a flagged-against-unflagged comparison. Write amplification
  comes from the engine's own counters and does not depend on the machine
  being quiet; the fillrandom cells, which PR 57 does not change, repeat
  the full slot's medians to within 0.072.

## First slot (Dec 7, 00:27Z): cut short

Slot `results/fillbench/2026-12-07T0027Z/` (harness `f0a8396`, the engine
code as merged in PR 51), M4 laptop on AC power, every step at a start load
of 2.5 or less with no background work recorded. Medians, with the range
over runs:

| Workload, value             | this engine writes/s | RocksDB writes/s    | ratio | write amp (this / RocksDB) | space amp (this / RocksDB) | runs each |
| --------------------------- | -------------------- | ------------------- | ----- | -------------------------- | -------------------------- | --------- |
| fillseq, 100 B (8M records) | 347k (343k to 351k)  | 488k (468k to 507k) | 0.71x | 3.34 / 2.13                | 1.11 / 0.97                | 2         |
| fillseq, 1000 B (1M)        | 265k (257k to 273k)  | 420k (398k to 441k) | 0.63x | 3.00 / 2.02                | 1.03 / 1.01                | 2         |
| fillrandom, 100 B (8M)      | 288k (285k to 290k)  | 416k (400k to 432k) | 0.69x | 6.03 / 3.90                | 1.11 / 1.05                | 2         |
| fillrandom, 1000 B (1M)     | 222k                 | 316k                | 0.70x | 4.17 / 3.94                | 1.03 / 1.02                | 1         |

This engine writes at 0.63x to 0.71x RocksDB's rate, and its write
amplification is 1.06x to 1.57x RocksDB's. Where both engines have 2 runs,
the throughput ranges do not overlap. The slot was cut short: the Mac went
off AC power during the 15th step, and the gate before the 16th gave up
after 30 minutes, so each cell has 2 runs, not 3, and fillrandom at 1000 B has 1 (its second
RocksDB run lost AC power during the step and is flagged and left out).
With 2 runs the summary script does not call a gap, so "no overlap" here is
a reading of the ranges, not the script's verdict.

A second slot (`results/fillbench/2026-12-07T0336Z/`, harness `c8eae81`)
ran 6 steps, one run per engine on three cells, with the compressor cap
raised to 6 GB, at 4.3 to 6.1 GB compressed and 3.6 GB of swap. RocksDB's
numbers swung there while this engine's stayed close to the first slot's:
fillseq 100 B 336k against RocksDB's 441k (0.76x), fillseq 1000 B 252k
against 195k (1.29x, RocksDB at under half its first-slot median), and
fillrandom 100 B 275k against 248k (1.11x). Two of the three cells reverse
the first slot's result, which is why a slot under memory pressure is not
used: it is committed as recorded and left out above.

Where the extra writes come from, in bytes written per user byte (WAL,
flush, compaction; from each run's `engine_stats`):

- fillseq: compaction rewrites 1.02x (100 B) and 0.95x (1000 B) of the
  data here, against 0.00x to 0.22x (100 B) and 0.00x (1000 B) for RocksDB.
  By the code and the counters (there is no per-level byte counter):
  `src/compaction.rs` moves a file down without rewriting it (a trivial
  move) only from level 1 and below, so every L0 to L1 compaction merges,
  even when the L0 files overlap nothing; at 100 B, 16 trivial moves match
  the 16 files on L2, and 7 compactions wrote every byte once.
  Since PR 57, an L0 compaction whose files overlap neither one another
  nor any L1 file moves them down unchanged (`tests/trivial_move.rs`).
  Prediction, written before any measurement: fillseq write amplification
  falls from 3.34 to about 2.3 (100 B) and from 3.00 to about 2.05
  (1000 B), and fillrandom barely changes (its L0 files overlap).
  Measured (below, "After PR 57"): 2.50 and 2.29, so the prediction
  missed by about 0.2. It assumed every L0 file would move; by the counters
  (there is no overlap counter), with 8 writer threads some flushed L0
  files' key ranges overlap, and those still merge.
  fillrandom did not change.
- 100 B values: the WAL writes 1.21x the user bytes (RocksDB 1.05x) and
  flushed tables are 1.11x (RocksDB 0.97x on fillseq, 1.05x on
  fillrandom): per-record overhead.
- fillrandom, 100 B: compaction writes 3.71x the user bytes against
  RocksDB's 1.81x. Not explained yet.

Neither engine stalled writes in any run (stall time 0).

## Limits

- AC power and the thermal state are sampled before and after each step,
  so a dropout that recovers within a step is not seen.

- One laptop SSD with the page cache warm. Neither engine fsyncs, so
  writes/s measures the engine and the page cache more than the device.
- Results from one machine are relative, not absolute.
- One thread count (8) and two value sizes.
- The load's wall time includes the client building each value (random
  bytes and a CRC-32 of them), the same work for both engines.
- `fillrandom` never overwrites, so it has no garbage for compaction to
  drop, and space amplification shows only table overhead and levels
  waiting to merge.
- If `scripts/fillbench.sh` is killed with SIGKILL, it leaves its HARD lock
  line behind, and nothing expires it. It removes the line on any other
  exit.
