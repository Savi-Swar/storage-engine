# Outcome: the key's bytes inside the memtable node (Dec 14)

> **Dec 16 note: RocksDB's build.** This run had no RocksDB arm. The EPYC 9V45 result it names, this engine ahead of RocksDB, comes from `fillbench/2026-12-14-gap-split`, which built RocksDB for rustc's default x86 target, so its CRC32C ran in software; the EPYC 9V45 was not in the Dec 16 rerun. See the [audit](../../../docs/rocksdb-build-audit.md).

The prediction (`prediction.md`) and the A/B job were pushed at bd84abe,
and GitHub had them (16:43:13Z) before the change was public (16:45:17Z)
and before any runner ran it. The three jobs ran at 0f68800, dispatched
at 16:45Z.

What existed of the change when bd84abe was pushed, since the commit
times (bd84abe at 16:41:54Z, 0f68800 at 16:43:56Z) leave it open. From
my session's log:

- The design existed: the layout in the prediction's table is the one
  built. No code of the change existed when bd84abe was committed.
- bd84abe's push started at 16:41:57Z and reached GitHub at 16:43:13Z,
  after the pre-push hook. In that window the code was written and
  applied (16:42:53Z) and passed clippy (16:43:00Z). So the code was
  written and compiled before GitHub had the prediction, and after it
  was committed.
- Its memtable tests ran at 16:43:05 to 16:43:22Z, about when GitHub got
  bd84abe. The first timing of the change on any machine came after:
  one membench smoke run on the Mac at 16:43:28 to 16:43:46Z (Apple M4,
  on battery, 2 rounds, not committed): seq 165 and 138 ns per insert,
  rand 448 and 485 ns, seek seq 131 and 130 ns, seek rand 570 and 593
  ns. Against the smoke run before the change that the insert run's
  prediction states (seq 147 and 124, rand 554 and 685), that is slower
  in order and faster at random. The prediction and the job were
  already pushed and did not change.
- "Written and pushed before the change is built", the prediction's
  first line, holds for the change's tests and timing, and not for its
  writing and compiling, which overlapped the push.

**Result.** The change does not merge: by the rule written beforehand,
fillrandom's gain had to be larger than each job's noise floor in both
run orders, and on every job it was smaller (gains of 9 to 16% against
floors of 15 to 32%). The engine change is reverted on this branch; the
data and the outcome are kept. What the jobs measured is still worth
reading: this engine's fill was faster with the change in all 18 cells of
the three jobs (7 to 18%), with the same 16 flushes in every run, but the
benchmark built to explain it says the change made in-order inserts 10 to
13% slower and random ones between 0.2% slower and 19% faster. So the fill's gain is not explained by the mechanism the change was picked for, and what explains it was not measured.

A correction to the prediction, which stays as pushed: it says the insert
benchmark found "the insert's search is all of that". PR 131's review
narrowed this: by that run's measure the search is most of what random
keys add, and the measure reads high by an amount not measured (a sweep
of the memtable's size would settle it; none was run). This outcome does
not rest on the share: the merge rule reads the fill.

## Jobs

| Job | Offload run | CPU (4 vCPU)       | Noise floor | rc  |
| --- | ----------- | ------------------ | ----------- | --- |
| 1   | 49338869689 | AMD EPYC 9V74      | 19.3%       | 0   |
| 2   | 49338901733 | Intel Xeon 6975P-C | 15.3%       | 0   |
| 3   | 49338933402 | Intel Xeon 6975P-C | 32.2%       | 0   |

Each job built B (the engine at 12e93e0) and C (0f68800) on the same
runner; C's memtable tests, both benches' tests, and the memtable's tests
under Miri passed on all three. Every run exited 0 and every fill
verified its 4M rows. Job 1's CPU is an EPYC 9V74, not the 9V45 of the
gap split. Each runner folder holds `machine.txt`, the job's log
`offload-log.txt`, `runs.tsv`, every run's output under `logs/`, the
membench rows under `mem/`, the fill rows under `rows/`, and
`summary.json` (`scripts/inline_ab_table.py` on them; a test regenerates
it). `score.py` writes `scored.json`.

## Figures

C / B, paired within a round, median over the rounds of each order (B
first / C first):

| Job          | membench rand insert | rand seek     | seq insert    | seq seek      | Fill R        | Fill N        | Fill S        |
| ------------ | -------------------- | ------------- | ------------- | ------------- | ------------- | ------------- | ------------- |
| 1, EPYC 9V74 | 1.002 / 0.942        | 0.924 / 0.844 | 1.125 / 1.132 | 1.281 / 1.278 | 1.089 / 1.157 | 1.149 / 1.144 | 1.067 / 1.083 |
| 2, 6975P-C   | 0.857 / 0.817        | 0.878 / 0.796 | 1.110 / 1.103 | 1.428 / 1.435 | 1.151 / 1.102 | 1.100 / 1.091 | 1.154 / 1.150 |
| 3, 6975P-C   | 0.806 / 0.809        | 0.843 / 0.782 | 1.100 / 1.120 | 1.464 / 1.474 | 1.129 / 1.109 | 1.074 / 1.124 | 1.183 / 1.181 |

- **Random keys in isolation: faster on Intel, not on AMD.** 0.81 to 0.86
  on the 6975P-C, 0.94 to 1.00 on the EPYC.
- **Keys in order: slower everywhere.** The insert 10 to 13%, the search
  28 to 47%. A likely reason, read from the code and not measured: a
  search step now loads the node's key length before it can find the next
  pointer, so each step of the pointer chase waits on one more load.
- **The fill: faster in every cell, order and job**, fillseq included
  (7 to 18%). The fill's gain in fillseq cannot come from the search, which
  the change made slower for keys in order.
- **What the noise floor is.** Each job's floor comes from membench, not
  the fill: its widest arm is rand on job 1 (19.3%), rand on job 2
  (15.3%) and alloc on job 3 (32.2%). Every membench run is a fresh
  process filling memtables once, so each is a first round, which the
  insert benchmark found is the slow one. The fill's own widest spread
  is 4.5%, 4.5% and 10.3%. The rule was written with the floor over both,
  and it is scored as written.
- **membench's alloc arm doubled** (C / B 1.88 to 2.20) although its code
  is the same in both binaries. The arm runs after the memtables of the
  round are freed, so it measures the allocator after C's 64-byte aligned
  nodes: the stand-in is not independent of the change.
- **Flushes 16 in every run of both binaries**, as the fixed size charge
  meant. Write amplification is within 1.1% between B and C except in job
  3's fillseq (2.318 against 2.463 and 2.581). Fillseq's write
  amplification depends on whether a compaction starts before the fill
  ends: on job 3, C's fillseq had compactions in two of its four runs
  (rounds 1 and 2) and B's in none.

## Predictions, scored

Each job and order was scored on its own; where the orders differ the
cell gives both (B first / C first). A test checks every verdict word
against `scored.json`.

| #   | Prediction                                          | Job 1, EPYC 9V74            | Job 2, 6975P-C              | Job 3, 6975P-C                   |
| --- | --------------------------------------------------- | --------------------------- | --------------------------- | -------------------------------- |
| 1   | membench rand insert C / B 0.55 to 0.90             | Missed: 1.002 and 0.942     | Held                        | Held                             |
| 2   | membench rand seek C / B 0.50 to 0.90               | Missed / held: 0.924, 0.844 | Held                        | Held                             |
| 3   | membench seq insert C / B 0.70 to 1.05              | Missed: 1.125 and 1.132     | Missed: 1.110 and 1.103     | Missed: 1.100 and 1.120          |
| 4   | Fill R C / B 1.02 to 1.15                           | Held / missed: 1.089, 1.157 | Missed / held: 1.151, 1.102 | Held                             |
| 5   | Fill N C / B 1.02 to 1.15                           | Held                        | Held                        | Held                             |
| 6   | Fill S C / B 0.97 to 1.10                           | Held                        | Missed: 1.154 and 1.150     | Missed: 1.183 and 1.181          |
| 7   | B and C flush the same number of times              | Held                        | Held                        | Held                             |
| 8   | Write amplification within 2% in every cell         | Held                        | Held                        | Missed: 6.3% and 11.4% (fillseq) |
| 9   | Tests and Miri pass, every run exits 0 and verifies | Held                        | Held                        | Held                             |

What I got wrong:

- **The mechanism.** I predicted the change would make random inserts
  faster by touching fewer cache lines and leave in-order ones as they
  were. In-order inserts got slower, random ones gained less than
  predicted on AMD, and the fill gained in fillseq, where the search
  story says it should have lost.
- **The noise floor in the rule.** I wrote it over membench and the fill
  together without checking that membench's single-round processes are
  each a warm-up round. That makes the floor wider than any gain the fill
  could show, so the rule could not have merged a change of this size.
  That is a fault in the rule, found after the result; the result is
  scored by the rule as written.

## What the result decides

The change merges: no. Prediction 9 held on every job, but fill R's
gain was smaller than the noise floor in both orders on every job (job 1:
8.9% and 15.7% against 19.3%; job 2: 15.1% and 10.2% against 15.3%; job
3: 12.9% and 10.9% against 32.2%). The engine change is reverted on this
branch, so merging the branch adds the outcome and the data but changes
no engine code.

## What this does not show

- Why the fill is faster with the change, in every cell. Candidates, none
  measured: one allocation and one free per record instead of three in
  the leader's serial part and when the flushed memtable is dropped; the
  allocator's behaviour with 64-byte aligned blocks.
- Whether the gain holds with a noise floor taken from the fill alone,
  which would need its own prediction and rule written before a new run.
- The EPYC 9V45, where the gap split found this engine ahead of RocksDB.
