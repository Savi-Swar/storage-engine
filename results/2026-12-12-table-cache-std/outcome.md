# std's Mutex on the table cache: a merge run against main (outcome)

**std's Mutex on the table cache cut that cache's lock waits of 32 us or
more from 3.74 to 0.56 per thousand operations, but the block cache's
`parking_lot` waits rose from 2.73 to 3.25 (0.99 to 1.65 at 512 us or
more), and the C read p99 did not move (1.05x main's, timed).** The wait
counts come from one profile run per arm, placed in the run phase, and
are not timed against anything. The reading: the block cache's long waits are enough to keep
the tail. One profile run per arm cannot show that one change caused the
other, and the totals do not look like a simple move: all long waits
together fell to 0.59x, and the profile runs' own read p99 was 86.2 us
against main's 105.9.

**The candidate is not merged: the merge rule failed on the first
scored dispatch.** On a Xeon 6975P-C, main's C read p99 at 8 threads
(median 133.7 us) was not cut: 1.05x, 1.07x and 1.03x by order, against
0.3x or less. Everything else held: E scan p99 0.99x, throughput 0.98x to
1.04x on A to F, every other per-operation p99 0.69x to 1.07x, in both
orders. By the rule fixed before the run, no further dispatch was made.

Provenance: the candidate (b7ed538, kept on `claude/table-cache-std`),
the prediction, the merge rule and the runner were pushed at 8e776a4
before any run. The runner checks that the dispatched checkout's engine
code is the candidate's and fetches main by SHA. `analyse.py` checks every
row's commit, size, thread count and settle flag, and that both arms ran
every workload in every round in the fixed ABBA order, and writes
`summary.json`.

| offload run | runner model       | class                    | what happened                                              |
| ----------- | ------------------ | ------------------------ | ---------------------------------------------------------- |
| 49018374749 | AMD EPYC 7763      | (smoke, 100,000 records) | COMPLETE, every window placed: `smoke/`                    |
| 49019905044 | AMD EPYC 7763      | no tail (main 17.7 us)   | stopped after round 1's C: `stopped/`                      |
| 49031413719 | AMD EPYC 7763      | no tail (main 23.4 us)   | stopped: `stopped/`                                        |
| 49032434158 | Intel Xeon 6975P-C | tail (main 133.9 us)     | **scored**; main's 8-round median 133.7 us: `runner-tail/` |

## Against the prediction (49032434158; candidate over main, ratio of medians over 8 rounds, then main first, then the candidate first)

| prediction                                     | predicted     | measured                     | verdict |
| ---------------------------------------------- | ------------- | ---------------------------- | ------- |
| 1. C read p99                                  | 0.3x or less  | 1.05x (1.07x, 1.03x)         | missed  |
| 2. E scan p99                                  | 0.8x to 1.25x | 0.99x (1.00x, 0.99x)         | held    |
| 3. throughput, A to F                          | 0.95x or more | 0.98x to 1.04x in every cell | held    |
| 4. every other per-operation p99               | 1.10x or less | 0.69x to 1.07x in every cell | held    |
| 5. waits of 32 us or more per kop              | 0.5x or less  | 0.59x (3.82 against 6.47)    | missed  |
| 5. table-cache waits std, main's `parking_lot` | as stated     | as stated                    | held    |

Medians: C read p99 main 133.7, candidate 140.2 us; E scan p99 476.8 and
473.2 us; C throughput 1,034,452 and 1,038,185 operations a second. One
large move outside the rule: B's read p99 fell to 0.69x (52.1 to 35.9
us, 0.69x in both orders).

## What it says

- **On this runner model the C tail is not the table cache's alone.** In
  the profile run (C at 8 threads, 10 traced seconds placed 2.2 to
  12.4 s into the run phase, no fsync, no write), long waits split
  between the two caches:

  | waits per thousand operations | main: table | main: block | candidate: table | candidate: block |
  | ----------------------------- | ----------- | ----------- | ---------------- | ---------------- |
  | 32 us or more                 | 3.74        | 2.73        | 0.56             | 3.25             |
  | 512 us or more                | 1.49        | 0.99        | 0.27             | 1.65             |

  std's Mutex removed most of the table cache's long waits, as the lock
  split's smoke run suggested; the block cache's `parking_lot` waits
  rose, and the read p99 stayed. In the lock split's arms the block cache was the CLOCK cache, which may be why std on the table cache looked sufficient there.

- **Nothing else got worse.** The other 9 per-operation p99s and all 6 throughputs stayed inside the rule in both orders.

## Limits

One scored dispatch, on one runner model; the rule's failure on it ends
the run, so the Xeon Platinum 8573C was not reached. The profile is one
run per arm, with uretprobes on, and is not timed against anything; a
wait is keyed by the function its slow path returns to, which inlining
could hide.
