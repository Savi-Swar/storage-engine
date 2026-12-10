# Outcome: the leader's appends sent before its own fsync

Two A/B runs, both with the Raft log fsynced. Before is main `05ba4e5`
and after is `a7b2fc1` (the change plus its prediction); the code is
the same in `9d4b2df`, which adds only result files.

## On a runner (Actions run 48471892388, `ab-48471892388/`)

Prediction: `prediction-parallel-append.md`, in `a7b2fc1`, pushed at
04:24:31Z on Dec 10, before the run's branch `profile/ab-parallel-append-sync`
(9f1f79e) at 04:25:52Z. One 4-vCPU runner, 5 nodes, 10 warehouses, seed
1, 10 s warmup, 60 s measured, the two builds alternating.

| terminals | before | after |
| --- | --- | --- |
| 32 | 20,759, 18,413, 21,870 (median 20,759) | 21,848, 17,835, 22,592 (median 21,848) |
| 1 | 4,309 | 4,858 |

1. **Wrong.** 32 terminals: +5.2% on the medians, with the ranges
   overlapping (the slowest after, 17,835, is below the fastest before),
   not 15% to 80%.
2. **Wrong.** 1 terminal: +12.7%, not 20% to 90% (one run each).
3. **Wrong.** A New-Order's time in timestamp calls at 1 terminal fell
   from 2.0 to 1.6 ms per commit, 20%, not 25% or more.
4. **Held.** All 8 runs: 0 consistency violations, 0 unknown outcomes,
   0 transactions given up.

That runner's disk completes an fsync in about 0.26 ms
(`baseline-48469969385/fsync-probe.txt`), so overlapping the leader's
with a follower's saves little; the change showed no gain there beyond
run-to-run noise.

## On the laptop (`laptop-ab-2026-12-10/`)

Prediction: `prediction-parallel-append-laptop.md`, in `9d4b2df`, pushed
at 04:58:12Z, before the first run started at 04:58:56Z (each run's
`before.txt`). The script is `laptop-ab.sh` in the same directory: 30 s
measured with 1 terminal, 60 s with 32, two runs each, alternating.

| run | tpmC-equivalent | New-Order ms | 1-min load at start | top other process at start |
| --- | --- | --- | --- | --- |
| before-t1-r1 | 278 | 101.8 | 3.09 | Python 46.7% |
| after-t1-r1 | 300 | 97.1 | 2.68 | Python 78.7% |
| after-t1-r2 | 270 | 103.9 | 2.32 | python 48.4% |
| before-t1-r2 | 272 | 103.0 | 2.76 | fseventsd 25.6% |
| after-t32-r1 | 769 | 1,095.3 | 2.76 | Python 93.0% |
| before-t32-r1 | 577 | 1,577.3 | 3.18 | find 51.7% |
| before-t32-r2 | 583 | 1,432.5 | 6.02 | Google Chrome 88.1% |
| after-t32-r2 | 740 | 1,200.9 | 5.39 | BackgroundShortcutRunner 59.1% |

Not a quiet slot: the one-minute load was 2.3 to 6.0, other sessions'
processes ran throughout (the top ten by CPU are in each run's
`before.txt` and `after.txt`), and the laptop was on battery. A check
at 04:57Z, before the first build, found no process 1 GB or more
resident; the runs themselves record only the top ten by CPU.

1. **Wrong.** 1 terminal: 270 and 300 after against 272 and 278 before,
   no gain, where at least 1.3x was predicted.
2. **Wrong, the other way.** 32 terminals: 740 and 769 after against 577
   and 583 before, about 30% higher on the medians (754.5 and 580), with
   both after runs above both before runs. The prediction was no change
   beyond 15%.
3. **Held.** All 8 runs: 0 consistency violations, 0 unknown outcomes, 0
   transactions given up.

Neither laptop result is explained: the prediction's reasoning (one full
sync removed from each round's critical path at 1 terminal; a disk
bounded by full syncs a second at 32) is contradicted both ways, and two
runs per cell on a loaded laptop cannot separate an effect from drift.
The 1-terminal runs are also far below the 448 of Dec 8, which ran on the
same build of main with less load.

## Decision

`prediction-parallel-append.md` set the rule before any run: if the
runner showed no gain with overlapping ranges, the change stays only if
it costs nothing and the write-up says it did not show. It removes no
check: a quorum still counts only durable copies, now enforced in the
Raft core rather than by the owner's ordering. Its cost is that a lone
leader commits one Ready later (no extra fsync). The runner showed no
loss (after at or above before on the medians), and the laptop at 32
terminals showed a gain that two runs cannot establish. So it stays,
with the claim limited to that.
