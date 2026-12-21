# Second addendum (Dec 21), after the first A/B and before the second

The first A/B ran at d5da975 (offload runs 50787078149 and 50787101856,
4 pairs). It is scored against `prediction.md` and the first addendum in
the outcome, as run. This addendum records a change made after it, and
predictions for a second A/B at the new head, written before that A/B.

## What the first A/B showed that led to a change

On runner a, the branch answered `Ok` to only 3,793 and 3,968 puts a
second, against main's 20,025 and 19,047. On runner b, 40,803 and 46,580
against 29,670 and 32,427. Reading the code: past the pending-write
bound, every client write that reached the server loop was refused
there, so under a 200,000-put burst the loop spent its passes writing
refusals. Its drain stops at the next tick, and applying stops at the
tick past a floor of 1, so on a slow runner a pass applied little more
than one entry.

## The change

The loop publishes its pending-write count (`Admission::pending_writes`)
after each pass and each proposal. A connection's reader refuses a client
write itself while that count is at the bound, so those refusals never
reach the loop. The loop's own check before proposing stays, and is the
one that holds the bound exactly. On a Mac, in the partition test, the
readers now refuse 5,000 to 5,903 of the 5,904 refusals.

## Predictions for the second A/B

Same harness, same settings, same order (two runners: A,B,B,A and
B,A,A,B), main `c9e5494` against the new head.

- 4'. **In every pair, the branch's `Ok` puts per second is at least
  0.7x main's.** No upper bound: main's figure counts until its leader is
  deposed, which happened in every main round of the first A/B. Point
  guess: 1.3x.
- Predictions 2, 3, 5, 7, 8, 9, 10 as in `prediction.md` and the first
  addendum, at the new head.
- 11'. **Main loses its leader in at least 3 of 4 rounds; the branch
  keeps it in all 4.** In the first A/B, main lost it in 4 of 4.
