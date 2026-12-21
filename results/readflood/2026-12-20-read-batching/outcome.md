# Outcome: one read-index round per server pass (Dec 20)

Scored against `prediction.md`, which was pushed first, at 699a89c.

## The scored run

Offload run 50664973250, on one 4-vCPU `ubuntu-latest` runner:

- **Before:** main `e02e64c`'s `rkv`.
- **After:** this branch's `rkv`, at 013a003. The server code is that of
  2a975f3; later commits change only the bench and the test.
- **Bench:** `readflood`, built from this branch for both arms. 100,000
  gets on one connection, 2,000 single gets.
- **Order:** before, after, after, before, after, before, before, after.

Raw rows: `ab-50664973250.jsonl`.

| Round | Arm    | Flood (s) | Leader msgs a get | Leader probes answered / failed | Slowest answer (ms) | Leader answers again after (s) | Gets not answered with the value | Single get p50 / p99 (µs) |
| ----- | ------ | --------- | ----------------- | ------------------------------- | ------------------- | ------------------------------ | -------------------------------- | ------------------------- |
| 1     | main   | 12.502    | 2.086             | 2 / 6                           | 425                 | 29.89                          | 89,231                           | 122 / 150                 |
| 2     | branch | 1.195     | 0.300             | 19 / 0                          | 41                  | 0.01                           | 0                                | 126 / 151                 |
| 3     | branch | 1.178     | 0.331             | 20 / 0                          | 15                  | 0.00                           | 0                                | 126 / 154                 |
| 4     | main   | 12.874    | 2.085             | 2 / 6                           | 474                 | 29.05                          | 89,417                           | 126 / 153                 |
| 5     | branch | 1.158     | 0.328             | 20 / 0                          | 20                  | 0.00                           | 0                                | 126 / 156                 |
| 6     | main   | 12.487    | 2.068             | 2 / 6                           | 137                 | 20.99                          | 83,034                           | 123 / 151                 |
| 7     | main   | 12.358    | 2.087             | 2 / 6                           | 322                 | 30.43                          | 86,714                           | 125 / 160                 |
| 8     | branch | 1.172     | 0.304             | 20 / 0                          | 18                  | 0.00                           | 0                                | 124 / 154                 |

**How to read the columns:**

- A leader probe "failed" when no status answer came within 2 s.
- "Leader answers again after" runs from the last flood response to the
  first status answer.
- Message counts run from the flood's start until the leader answers again,
  so main's include its backlog.

**Main's wrong answers:** in main's rounds, 83% to 89% of the gets got an
answer other than the value. Two more main rounds with a bench that names each answer
(offload 50676446835, `main-answers-50676446835.jsonl`) found every one
was `Timeout`: 91,698 and 89,951 of 100,000. The reads waited in the
replica past their request timeout (400 ticks, 4 s) and expired. In those
rounds the leader answered again 46.1 and 50.0 s after the flood, and sent
2.12 and 2.13 Raft messages a get.

## Scoring

1. **Flood time, main, 8 to 60 s (point guess 15 s): held.** 12.36 to
   12.87 s.
2. **Branch at least 5x shorter in every pair (point guess 10x): held.**
   The pairs are rounds 1-2, 3-4, 5-6 and 7-8: 10.46x, 10.93x, 10.79x and
   10.54x.
3. **Leader messages a get, main at least 1.9: held (2.07 to 2.09).
   Branch at most 0.1: missed (0.30 to 0.33).**
   - On this runner the server loop keeps up with the connection's reader
     thread, so a pass finds only a few gets queued: about 6 a round.
   - On a Mac the same flood batched 0.005 a get (one smoke run, not
     scored).
   - The cost per get still fell 6.3x to 7.0x.
4. **Leader status during the flood, branch no timeouts and slowest under
   2 s (point guess 0.5 s): held.** No failures, slowest 41 ms. **Main at
   least half its probes time out: held**, 6 of 8 in every round.
5. **Single gets, branch median within 15% of main in both orders: held.**
   Branch over main, by pair: 1.029, 0.998, 1.024, 0.994.
6. **Correctness: held for the branch. As written, the first line did not
   hold.**
   - The prediction says every flood get "in every round" answers the
     value. It was meant of the branch, but main's rounds are rounds too,
     and they answered it for only 11% to 17% of their gets (the rest
     `Timeout`). That part of main's behaviour is the limit this branch
     narrows, not a regression; the sentence still claimed more than held.
   - Every branch flood get answered the value.
   - Full suite at 2a975f3 on Linux (offload 50659530324): 498 passed,
     0 failed.
   - jepsen plain seeds 1 to 5, `--meta` seeds 2 to 4 and `--txn` seed 1
     passed there.

## Other runs

- **Offload 50659516645, at 2a975f3:** every main round panicked in the
  single-get phase. Its leader still answered nothing after the flood, the
  limit itself, so those rows were lost; the branch rounds flooded in 0.975
  to 0.982 s. The bench now waits for the leader before the single gets.
- **Offload 50664035572, at e3eb12c:** the same order and the same server
  code. Main 11.90 to 13.19 s, branch 1.17 to 1.23 s, pairs 9.87x to
  11.28x. The branch sent 0.265 to 0.392 leader messages a get, a wider
  spread than the scored run's 0.30 to 0.33; its slowest leader probe
  answer was 32 ms. Main's message counts read 0 there, because the bench
  fetched them while main's leader answered nothing. Raw rows:
  `ab-50664035572.jsonl`.

Across both full runs: main 11.90 to 13.19 s, branch 1.16 to 1.23 s,
pairs 9.87x to 11.28x, branch 0.26 to 0.39 leader messages a get, main
2.07 to 2.09 (the scored run only; the other run's main counts read 0).
The two naming rounds, not full A/B runs, flooded in 10.31 and 11.82 s
at 2.12 and 2.13 messages a get.

## At the final head: serving stops at the next tick

PR 163's macOS CI found a cost the scored run did not measure. One pass
could serve up to 1,024 batched reads with no clock bound, and under a
flood the leader ran only 36% of its due ticks (`slow_disk.rs`'s flood
test, floor 60%). `serve_reads` now stops once the next tick is due, past
a floor of 64 reads a call. The scored run predates that change, so the
same A/B ran again at a931ba3 (offload 50697518307, same order, raw rows
`ab-50697518307-final-head.jsonl`):

- Main 10.82 to 14.36 s, branch 1.20 to 1.23 s; pairs 9.45x, 9.13x,
  8.80x and 11.73x.
- Branch: 0.31 to 0.35 leader messages a get, every leader probe
  answered (slowest 42 ms), every get answered the value.
- Main: 5 to 7 of 7 to 9 leader probes failed; every other answer was
  `Timeout` (86,020 to 88,341 of 100,000).
- Single-get median, branch over main by pair: 0.951, 0.992, 1.022,
  0.970.

The flood test now reads 16 KiB values, so serving a get costs real
time. Tick share at that size, 10 runs each on Linux (offload
50697493438) and 3 on a Mac:

| Version | Linux | Mac |
|---|---|---|
| Final head | passed 10 of 10, 1.000 to 1.001 | passed 3 of 3, 0.998 to 1.005 |
| Serving with no clock bound | failed 10 of 10, 0.511 to 0.597 | failed 3 of 3, 0.306 to 0.323 |
| Drain bounded by count only (PR 162's mutant) | passed 10 of 10, 0.992 to 1.001 | passed 3 of 3, 0.995 to 1.002 |

With 1-byte values the unbounded-serving mutant passed on Linux (10 of
10, 0.896 to 0.978) and on a Mac. The count-only drain no longer costs
ticks once gets share rounds, so this test no longer guards it; nothing
else does either.

## What it changes

Reads no longer cost one round each. Read bursts finish about 10x faster
on this runner, and the leader stays responsive through them.

The named limit (no backpressure) stays for writes and any other request
that does real work per request; admission control is the next step for
it.
