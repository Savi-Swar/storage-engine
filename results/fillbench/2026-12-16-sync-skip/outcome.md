# Outcome: synced followers skip the handoff spin (Dec 16)

`prediction.md` and `job.sh` were pushed at 8b13253, at 11:36:04Z
(GitHub's push time). The three jobs were created at 11:36:29Z, 11:36:41Z
and 11:36:54Z. Every row is at 8b13253. Each job exited 0, every run exited
0, and C's 6 `handoff` tests passed on each runner. Scores: `scored.json`,
from `score.py`. Each job's `summary.json` regenerates from its rows with
`scripts/sync_skip_table.py`.

| Job         | CPU                     | ops floor | CPU floor |
| ----------- | ----------------------- | --------- | --------- |
| 49787421897 | AMD EPYC 7763           | 14.5%     | 3.2%      |
| 49787459011 | Intel Xeon 6975P-C      | 38.8%     | 7.8%      |
| 49787494943 | Intel Xeon 6973P-C      | 20.1%     | 10.9%     |

## In short

The merge rule holds on all three jobs, in both orders. Synced CPU per
write fell to 0.460 to 0.605 times main's. It did not fall back to the
build before the spin handoff: it is 1.268 to 1.438 times that build's,
because the next leader still spins for the writer lock.

The cost is synced writes/s on the Xeon 6975P-C, where C was slower than
main in all 6 rounds (0.806 to 0.940 per round; medians per order 0.908 and
0.828). That job's ops floor is 38.8%, set by the unsynced fillseq cell, so
the rule does not see it. On that CPU the spin handoff had made synced
writes faster than the build before it (main over P, 1.083 to 1.263 per
round here, as in the earlier A/B), and this change gives most of that
gain back: C over P is 1.027 and 1.046 by order, against main over P 1.167
and 1.260. On the EPYC 7763 and the Xeon 6973P-C, main was no faster than
P on synced writes (main over P 0.997 and 1.042 by order on the EPYC, 1.002
and 0.984 on the Xeon 6973P-C), and C is no slower than main (0.979 to
1.014 by order).

So the gain on the Xeon 6975P-C came from the followers' spin, not the
leader's, which is the risk the prediction named under Q3. Unsynced fills
of 1,000,000 records of 1000 B are unchanged, as predicted. The published
fill of 4,000,000 records of 100 B was not rerun (next section).

## What R and S ran (correction to the prediction's description)

The prediction's table describes R as fillrandom "as published (4M
records of 100 B)" and S as fillseq "as published". `job.sh`, pushed with
it, passes neither `--records` nor `--value-size` for R and S, so all 72 R
and S rows ran the harness defaults: 1,000,000 records of 1000 B. The run
is what `job.sh` registered; the description was wrong. The published fill
(4,000,000 records of 100 B, as the spin handoff's job ran it) was not
rerun with this change. B and C run the same code when unsynced, so no
change is expected there, but that is a reading of the code, not a
measurement. `scripts/test_sync_skip_committed.py` pins the shapes the rows
ran.

## Medians per order

C/B is this branch over main, C/P this branch over the build before the
spin handoff. The order is which of the pair ran first.

| Job (CPU)          | Order    | Y CPU/write C/B | Y CPU/write C/P | Y writes/s C/B | Y writes/s C/P | R C/B | S C/B |
| ------------------ | -------- | --------------- | --------------- | -------------- | -------------- | ----- | ----- |
| EPYC 7763          | B first  | 0.604           | 1.268           | 0.979          | 1.016          | 0.983 | 0.998 |
| EPYC 7763          | C first  | 0.605           | 1.268           | 1.009          | 1.004          | 0.959 | 0.999 |
| Xeon 6975P-C       | B first  | 0.460           | 1.438           | 0.908          | 1.027          | 0.988 | 0.984 |
| Xeon 6975P-C       | C first  | 0.465           | 1.435           | 0.828          | 1.046          | 1.028 | 1.043 |
| Xeon 6973P-C       | B first  | 0.465           | 1.384           | 1.002          | 0.999          | 1.041 | 0.987 |
| Xeon 6973P-C       | C first  | 0.479           | 1.360           | 1.014          | 1.006          | 1.013 | 1.056 |

The C/P columns' order is C first or P first, as in `job.sh`.

Spin shares in Y, C: followers 0.000 on every job (none saw its result at
its one check), leaders 0.348 to 0.463. Main's leaders: 0.356 to 0.448.

## Synced writes/s per round, C/B

| Job (CPU)    | Round 1 | 2     | 3     | 4     | 5     | 6     |
| ------------ | ------- | ----- | ----- | ----- | ----- | ----- |
| EPYC 7763    | 1.046   | 1.041 | 0.979 | 0.975 | 0.972 | 1.009 |
| Xeon 6975P-C | 0.940   | 0.828 | 0.815 | 0.806 | 0.908 | 0.916 |
| Xeon 6973P-C | 1.102   | 1.021 | 1.002 | 0.997 | 0.976 | 1.014 |

## Against the prediction

| #   | Predicted                          | Measured (both orders, all jobs)                        | Held                                     |
| --- | ---------------------------------- | ------------------------------------------------------- | ---------------------------------------- |
| Q1  | Y CPU per write C/B 0.35 to 0.55   | 0.460 to 0.605                                          | no: the EPYC 7763 at 0.604 and 0.605     |
| Q2  | Y CPU per write C/P 1.10 to 1.70   | 1.268 to 1.438                                          | yes                                      |
| Q3  | Y writes/s C/B 0.85 to 1.05        | 0.828 to 1.014                                          | no: the Xeon 6975P-C's 0.828 (C first)   |
| Q4  | Y writes/s C/P 0.95 to 1.30        | 0.999 to 1.046                                          | yes                                      |
| Q5  | C's follower spin share 0 to 0.001 | 0.000                                                   | yes                                      |
| Q6  | C's leader spin share 0.30 to 0.55 | 0.348 to 0.463                                          | yes                                      |
| Q7  | R and S C/B 0.95 to 1.05           | 0.959 to 1.056                                          | no: the Xeon 6973P-C's S at 1.056        |
| Q8  | ops floor under 20%                | 14.5%, 38.8%, 20.1%                                     | no, on two jobs                          |
| Q9  | CPU floor under 10%                | 3.2%, 7.8%, 10.9%                                       | no, on the Xeon 6973P-C                  |

Control's expectation before the run was synced CPU per write back to
about 1.0 times the build before the spin handoff. It is 1.27 to 1.44
times.

## Merge rule

Every condition holds on every job and in both orders:

- Y CPU per write, C/B, at most 1 − the job's CPU floor: the highest is
  0.605, against 0.968.
- Y, R and S writes/s, C/B, at least 1 − the job's ops floor: the lowest
  is 0.828, against 0.612 (the Xeon 6975P-C), and 0.959 against 0.855
  (the EPYC 7763).
- Every run exited 0, and C's tests passed.

The Xeon 6975P-C's synced writes/s loss is inside its floor, but it is in
every round, so it is reported here rather than read as noise.

## Protocol note for later predictions

A gate that takes one floor for the whole job, its widest spread, lets a
noisy cell hide a real change in a quiet one: here unsynced fillseq set
the 38.8% floor that the synced cell's loss sat inside. From now on, gate
each cell on its own noise floor, the widest spread of that cell's runs
within one order, not the job's widest.

## Limits

- One job per CPU model, and 3 rounds per order.
- The Xeon 6975P-C's 38.8% ops floor comes from the unsynced fillseq cell
  (single runs at 174k and 205k to 216k writes/s against about 280k). The
  synced cell's own widest spread there is 19.9% (main's runs), so even a
  floor from that cell alone would hold C/B's lowest rounds (0.806 and
  0.815) just inside it.
- Why spinning followers speed up synced writes on the Xeon 6975P-C and
  not on the other two CPUs is not measured. A likely cause is that an
  idle vCPU is slower to wake, but nothing here tests that.
- Process CPU is read in hundredths of a second, over 0.62 to 2.63 s per
  synced run (1.21 to 2.63 s on the EPYC 7763, 0.62 to 2.03 s on the Xeon
  6975P-C, 0.71 to 2.21 s on the Xeon 6973P-C).
