# Outcome: TPC-C on the laptop with a shared cache flush (Dec 24)

Scored once, 2026-12-24 22:17:16Z to 22:25:33Z, by `run.sh` as pushed
(the copy used is byte for byte the file in this directory), under a
HARD lock in a quiet window the control session agreed. B is main
a70ddcdd0a77807340b192a0465fbd395a40b035; C is
3bd379d0c5072f07e4ead817a2497640a3141416, the head the verifier cleared
for the run. Both were built from clean worktrees at 21:40Z and set
aside with their checksums (`scored/worktrees.txt`, `scored/binaries.txt`).
The prediction and its two addenda are in `prediction.md`, unchanged.

## Verdicts

1. **The row on the laptop: not met.** C's median over the three seeds
   is 3,618 tpmC-equivalent against a bar of 10,000. Every C run passed
   the consistency check with 0 violations and 0 unknown outcomes.
   Expected: not met.
2. **The merge rule: met on the run.** C is 6.76, 6.53 and 9.23 times B
   in seeds 1, 2 and 3 (the rule asks for 1.5 in each), and all six runs
   passed the consistency check. CI on the merge head is the part still
   to be read at merge time.

## The six runs

In the order they ran. `tpmC-eq` is `tpmc_equivalent`, New-Order commits
per minute in the 60 s window.

| Run | Build | Seed | tpmC-eq | Full flushes in window | per second | New-Order p50, p99 (ms) | Busy cores before | Gate met |
| --- | --- | --- | --- | --- | --- | --- | --- | --- |
| b-seed1 | B | 1 | 533 | field absent | | 1,415, 4,037 | 1.5 | yes |
| c-seed1 | C | 1 | 3,604 | 15,669 | 261 | 214, 606 | 0.4 | yes |
| c-seed2 | C | 2 | 3,618 | 15,647 | 261 | 215, 593 | 0.3 | yes |
| b-seed2 | B | 2 | 554 | field absent | | 1,367, 2,986 | 0.3 | yes |
| b-seed3 | B | 3 | 696 | field absent | | 1,143, 3,774 | 1.5 | yes |
| c-seed3 | C | 3 | 6,424 | 26,440 | 441 | 121, 406 | 0.9 | yes |

Medians: B 554, C 3,618. Every run: exit code 0, 0 consistency
violations, 0 unknown outcomes, 0 transactions given up, no workload
error. Every run's gate was met within 1 or 2 seconds of waiting
(`scored/steps.tsv`). The laptop was on AC power with the lid open in
every before and after record (`scored/*.host-categories.txt`), and the
measured processes ran at nice 0 (`terminal_nice` 0 in each result, and
`slot.sh` refuses to start unless its own nice value is 0).

**The flush counts.** Every C run shows shared flushes above 0. B's
result files have no `shared_flush` and no `shared_flushes_in_window`
field at all: main's `tpcc` predates the option, so "a B run must show
0" is read here as the field being absent, not as a recorded 0. B's
binary cannot share a flush.

## Predictions

| # | Quantity | Range | Result | |
| --- | --- | --- | --- | --- |
| P1 | C's median | 2,000 to 4,500 | 3,618 | held |
| P2 | B's median | 550 to 950 | 554 | held, by 4 |
| P3 | C / B per seed | 2.5 to 6.5 | 6.76, 6.53, 9.23 | **missed, above, in all three seeds** |
| P4 | C's full flushes per second, per run | 200 to 330 | 261, 261, 441 | **missed in seed 3, above** |
| P5 | violations and unknown outcomes | 0 | 0 | held |

Three of five held. Both misses are in the favourable direction and both
say the same thing: the prediction was sized from runs on a loaded
laptop, and on a quiet one the load had been costing C more than B.

**Seed 3 is not explained.** In c-seed3 the drive completed 441 full
flushes a second. The other two C runs show 261. The probes
(`explore/shared-flush-probe.txt` before the run,
`explore/shared-flush-probe-after.txt` four minutes after it) show 257
to 309 for one flusher at a time, except the first probe's two shared
rows with 4 logs, which show 131 and 144 on a laptop at load 9. No row
with one flusher at a time shows 441. The same run loaded its data in 1.3 s against 3.2 s in the other
two C runs, so the drive was faster for that whole run, not only in the
window. B's seed 3, the run just before it, was also B's highest (696
against 533 and 554). The host records show one difference in those
minutes (corrected 2026-12-24 22:59Z; this paragraph first said they
show none): a system process is at 29% of a core in the record after
b-seed2 (22:22:48Z), 34% before b-seed3 and 37% before c-seed3. The
committed records hold categories only, so they cannot say which system
process that is, and earlier records have other system processes on top
(54% before b-seed1). What follows rests on the raw records, kept off
the repo: from 22:22:48Z the busy ones are display and desktop UI
processes, which are in none of the seven records before that. That fits
the display waking. Whether a lit display makes this drive finish
flushes faster was not tested, and the probe four minutes after the run
read 261 to 309 for one flusher, as before the run, so this is a
recorded difference and not an explanation. (Reworded 2026-12-25 00:08Z: this
paragraph named processes from the raw records and said more than the
records show.) So C's
three runs are two at about 3,600 and one at 6,424, and the median, 3,618, is the figure to quote; 6,424 is one run on a drive
that was briefly faster for a reason this run did not record.

## A pass that was stopped before it produced anything

The prediction says any stopped pass is named with what it had
recorded. One was. I started the pass at 22:15:44Z and stopped it at
22:16:58Z. By its records that was about 51 s into the first run's 60 s
measured window, before the run wrote or printed any result: the run's
before-record is at 22:15:49Z, the load took 7.4 s and the warmup is
10 s. (Corrected 2026-12-25 00:08Z: this first said "during the first run's
warmup".) I stopped it because `ps` showed every measured process at
nice 5, because I had started the wrapper as a background job
from zsh, which lowers the priority of background jobs. It had recorded
no run: `stopped-pass/steps.tsv` holds the header line only, there is no
result file, and `stopped-pass/b-seed1.stdout.txt` holds the two lines printed
before the workload starts. The restart differs only in how the wrapper
is launched (`slot.sh` refuses to start unless its own nice value is 0).
No run was repeated and no figure was seen before the restart. Whether
that is within "nothing is rerun" is for the verifier to judge; the
records are in `stopped-pass/`.

## What this result does not show

- **No power was cut.** The shared flush relies on a full flush asked
  for on one file making durable what `fsync` already handed to the same
  drive from other files, which includes each log's new length and
  extents. That is Apple's documented behaviour for `F_FULLFSYNC` and it
  is not tested here. Any laptop figure for C carries that caveat.
- Nothing checks that the flush file is on the same volume as the logs.
  The option is off by default.
- One pass of three seeds. Seed 3's drive behaviour shows how much one
  run can move.
- The row's bar is 10,000 and the gap is 2.8x at the median. At 261
  flushes a second, a New-Order commit waits through several flush
  cycles (timestamps, prewrite, commit: 74.8, 29.7 and 29.2 ms of the
  239 ms per commit in c-seed1), so the drive's flush rate still sets
  the figure.

## Files

- `scored/`: `steps.tsv`, the six result files, each run's output
  (`*.stdout.txt`), the build and binary records, `slot.txt` (lock taken and released), and
  each run's host record with process names replaced by categories
  (`scripts/host_categories.py`; the raw records stay off the repo).
- `stopped-pass/`: the same records for the pass that was stopped.
- `slot.sh`: the wrapper that took the lock, ran `run.sh` and released
  the lock by deleting the file.
- `explore/shared-flush-probe-after.txt`: the probe run again after the
  pass, unscored, on a laptop other sessions were using again.
