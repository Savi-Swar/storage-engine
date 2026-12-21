# Third addendum (Dec 21): does the apply bound earn its cost?

Written after the verifier's A/B at a1b5319 (offload runs 50800616785 and
50800637876) and before the run it predicts. Their rows are committed
beside this file as `verifier-*.jsonl`.

## What the verifier's run showed

Three arms on two runners, 2 rounds each per runner: A main, B the head,
C the head with applying not bounded (the admission bounds only).

- B lost its leader in 1 of 4 rounds, with 2,225 `Timeout` answers in
  that round; my second A/B had it kept in 4 of 4.
- On the normal runner C accepted 1.07x to 1.17x of main's writes a
  second and kept its leader in 2 of 2, and B accepted 0.72x of C's.
- On the slow runner C lost its leader in 2 of 2 and B in 1 of 2.

So the apply bound is most of the throughput cost, and two rounds a
runner cannot say what it buys at production settings. In-process (5 ms
tick, no fsync) it is what lets the leader run its ticks: 0.95 to 1.00
with it, 0.17 to 0.21 without it, on Linux.

## The run

The same harness and settings. Head 74a715a (the same `rkv` source as
279ea38 and a1b5319), main c9e5494, and C built from the head with the
one-line edit the verifier used. 4 runners, 6 rounds each, in the orders
A B C C B A, A C B B C A, B C A A C B and C B A A B C: 8 rounds an arm,
and 8 B-C pairs of adjacent rounds, 4 with B first and 4 with C first.

## Predictions

12. **Leader kept: B in at least 7 of 8 rounds, C in at most 6 of 8.**
    Point guess: B 7, C 5.
13. **Throughput: C's `Ok` puts a second is at least 1.2x B's in at
    least 6 of the 8 B-C pairs.** Point guess 1.35x.
14. **Status: B's slowest leader status answer is at most C's in at
    least 5 of the 8 pairs.**
15. As before, a requirement: no `Ok` put missing or wrong, no
    `Overloaded` put applied, in every round of every arm.

## The decision, fixed before the run

- If C keeps its leader in at least as many rounds as B, and C's `Ok`
  puts a second is above B's in at least 6 of the 8 pairs, the apply
  bound comes out of this PR. The burst test then asserts what the
  admission bounds do (queue and pending peaks, leader kept, status
  answered) instead of the tick share, and the README says applying is
  still unbounded.
- Otherwise the apply bound stays, and the README states its throughput
  cost and the rounds in which B lost its leader.

Every round of the head at production settings counts toward the
ranges the outcome and README state: my 8 at d5da975 and 279ea38, the
verifier's 4, and these 8.
