# Prediction: TPC-C on the laptop with a shared cache flush (Dec 24)

Written before any scored run. The roadmap row "TPC-C-style 10k
tpmC-equivalent on 5 nodes" is met on a GitHub runner (24,035 with the
Raft log fsynced) and missed on the laptop: 356, 377 and 418 in the Dec 4
slot, 626 to 669 after the Dec 8 compaction fix. This is one more attempt
at the laptop figure. The earlier results stay as they are, and this one
goes beside them whatever it is.

**The expected result is a miss of 10k**, with a gain of several times
over main.

## The row and its bar (unchanged)

The Dec 4 slot's workload: 5 `rkv` processes on this laptop, 10
warehouses in 6 shards of 3 replicas each, 32 terminals with no think
time, a 10 s warmup and 60 s measured, the Raft log synced on every
write (`--no-sync` is not passed), seeds 1, 2 and 3. The figure is
`tpmc_equivalent`, New-Order commits per minute.

**The row is met on the laptop** if the median of C's three runs is at
least 10,000 and every one of C's runs passes the consistency check with
0 violations and 0 unknown outcomes. Otherwise it is not met.

## Why the laptop is slow, and the change (C)

On macOS a sync that survives power loss is `F_FULLFSYNC`, which asks the
drive to flush its whole cache. This laptop's drive completes about 260
of them a second, however many files ask (`explore/shared-flush-probe.txt`:
one log 261 syncs/s; 18 logs, each flushing for itself, 482 to 583 in
all, with a median wait of 18 to 19 ms). The cluster has 18 Raft logs in
5 processes, and each syncs for itself.

C makes three changes.

1. **A shared flush** (`src/shared_flush.rs`, `rkv server --shared-flush
   <path>`, `tpcc --shared-flush`). A log that needs a sync first calls
   plain `fsync` on its own file, which hands its data to the drive
   (17 µs at the median), then takes a file lock on a small file shared
   by every process, and either finds that a full flush which started
   after its `fsync` has already finished, or runs one itself. One full
   flush then covers every log that was waiting. In the probe, 18 logs
   sharing complete 3,412 to 3,749 syncs a second at a median of 4.1 ms,
   on 268 full flushes a second. Off Apple targets the option changes
   nothing.
2. **The commit index is written without a sync of its own**
   (`FileStorage::set_hard_state`). Raft needs the term and the vote on
   stable storage; the commit index is volatile state. A restart whose
   stored commit index is behind what its state machine applied raises
   it (`RawNode::set_applied`). This applies with or without the shared
   flush, on every platform.
3. **One commit request per shard** in a transaction's second phase
   (`client.rs`), where the primary's group was committed twice.

**What the shared flush assumes.** That a full flush asked for on one
file makes durable everything already handed to the same drive by
`fsync` on other files. That is what Apple documents `F_FULLFSYNC` to do
("asks the drive to flush all buffered data to permanent storage"), and
it is not tested here: no power was cut. The option is off by default
and is for processes that share one drive.

**C** is the head of the PR for branch `claude/tpcc-shared-flush` that
the verifier clears; its engine source must equal that of the commit
this file is first pushed in. **B** is main
a70ddcdd0a77807340b192a0465fbd395a40b035. Both are built with `cargo
build --release --bin tpcc --bin rkv`. B runs as on Dec 4; C adds only
`--shared-flush`.

## What was looked at first (exploratory, not scored)

All on a laptop that other sessions were loading (one-minute load 6 to
17), 30 s measured, seed 1. None of these is a result for the row.

- `explore/diag1/` (C's changes 1 and 3 only): main's behaviour 676 and
  900; with the shared flush 2,292 and 3,154.
- `explore/diag2/` (one build with the negative controls compiled in, so
  change 2 can be switched off): neither change 530 and 794; change 2
  alone 1,122 and 1,636; the shared flush alone 1,844 and 2,852; both
  2,070 and 3,448. The first run of each arm was the lower one in every
  arm, and two back-to-back runs of the same arm differed by 1.67x, so
  these runs size the effect and do not rank the arms.

Every run passed the consistency check with 0 violations and 0 unknown
outcomes.

## How it is scored

`run.sh` in this directory, once, in a slot agreed with the control
session, on AC power with the lid open, given the two builds' full
SHAs (it writes them to `builds.txt`). Six runs: seeds 1 and 3 run B
then C, seed 2 runs C then B. Before each run the script waits for the
one-minute load to be at or under 2.5 (the Dec 4 gate) and records
uptime, the power source and the top 10 processes by CPU before and
after.

- Every run counts. A run that fails, or fails the consistency check,
  is a failed run of its build: if it is C's, the row is not met and C
  does not merge. Nothing is rerun.
- If the load never comes under 2.5 within 20 minutes, the script stops
  and the whole set is run again in another slot; a set is scored only
  if all six runs were made in one pass of the script. Any stopped
  pass is named in the outcome with what it had recorded.

## Verdicts

1. **The row on the laptop** (primary): as stated above. Expected:
   **not met**.
2. **C merges** if C's `tpmc_equivalent` is at least 1.5 times B's in
   each of the three seeds, every run passes the consistency check, and
   CI is green on the merge head. Expected: it merges.

There is no secondary claim.

## Predictions

| # | Quantity | Range |
| --- | --- | --- |
| P1 | C's median over the three seeds | 2,000 to 4,500 tpmC-equivalent |
| P2 | B's median over the three seeds | 550 to 950 |
| P3 | C / B, per seed | 2.5 to 6.5 |
| P4 | C's full flushes per second in the measured window (`shared_flushes_in_window / duration_secs`), per run | 200 to 330 |
| P5 | consistency violations and unknown outcomes, all six runs | 0 |

P2's range covers Dec 8's 626 to 669 on a quiet laptop and today's 530
to 900 on a loaded one. P1 is today's 2,070 to 3,448 widened upward,
since a quiet laptop may do better; it did not for B.

## Guide to a miss of the predictions

- **P1 above 4,500.** The diagnostics' load cost C more than it cost B.
  The row is still judged against 10,000.
- **P1 below 2,000 with P4 inside.** The flushes are shared and the
  transactions still wait: the limit has moved to lock waits on the
  rows every terminal of a warehouse shares (the Dec 4 reading), which
  each flush cycle stretches.
- **P4 below 200.** Syncs are not arriving fast enough to keep a flush
  in flight, or the drive is slower than in the probe.

## Addendum, 2026-12-24 21:13Z (before any scored run and before the verifier's read)

The quiet gate named above, "the one-minute load at or under 2.5 (the
Dec 4 gate)" with a stop after 20 minutes, is replaced by the machine's
current rule (`~/Projects/BENCH-PROTOCOL.md`, Dec 8). Before each run
`run.sh` now waits until `~/Projects/bin/cpubusy` reads 1.5 busy cores
or fewer, for at most 3 minutes, then runs whatever it reads and writes
the reading and `quiet_gate_met` to `steps.tsv`. The load average is
still recorded.

Why: the load average was retired as this Mac's gate on Dec 8, because
it stays high with little CPU in use. A pass that stopped at the old gate
would have spent a quiet window set aside for this run.

What it changes in the scoring: all six runs are made in one pass and
**every run counts whether or not its gate was met**; a run whose gate
was not met is named in the outcome with its reading. The rule about a
pass stopped by the load no longer applies. A pass is void, and the
whole set is run again in another slot, only if the laptop is on battery
at any run's start or its power source differs between the before and
after records of any run.

Nothing else changes: the bar, the builds, the workload, the seeds, the
order, the verdicts and the predictions.

## Addendum, 2026-12-24 21:43Z (before any scored run)

**C is 3bd379d0c5072f07e4ead817a2497640a3141416**, the head the verifier
cleared for the scored run at 21:39Z. The scored binaries were built
there, from a clean worktree, and set aside with their checksums before
this commit was made.

Heads after 3bd379d add tests the verifier asked for before merge. Their
`src/` differs from the first push (3af615e) only inside the
`#[cfg(test)]` module of `src/shared_flush.rs` (one test added), so the
sentence above, "its engine source must equal that of the commit this
file is first pushed in", holds for everything that is compiled into
`tpcc` and `rkv`, and is not true of the test module. `Cargo.toml` and
`Cargo.lock` are unchanged.

For the outcome, from the verifier's read: a C run whose
`shared_flushes_in_window` is 0 was not a run with shared flushes, and a
B run must show 0; either is named in the outcome if it happens, and such
a C run does not count toward the 1.5x rule.
