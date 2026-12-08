# Prediction: group-commit read tails under oversubscription (written 2026-12-08 15:42Z, before the run)

Observed so far (runner run 48093417932, 4 vCPU, 8 threads, v3 4c2d318 against main 5df677f):
read p99 on A and F unchanged; read p999 higher for v3 in every round (A 125-196 vs 95-116 us,
F 178-242 vs 103-139 us); fillseq +10%.

Hypothesis: with more runnable threads than CPUs, followers in the yield phase (up to 100 us of
`yield_now`) stay runnable where main's followers sleep, so a reader waits for a CPU more often.

Arms (one runner, alternating order, 6 rounds): b = main; a = v3; then one binary K = v3 plus
env knobs, as d = no yield phase (`SE_GC_YIELD_US=0`), e = at most one follower in the yield
phase (`SE_GC_YIELDERS=1`), f = yield for 20 us at most (`SE_GC_YIELD_US=20`).
Per arm and round: A and F at 8 threads, A at 4 threads, fillseq at 8 threads.

Predictions:

1. A at 4 threads (not oversubscribed): v3's read p999 is inside main's range. If it is still
   higher in every round, the hypothesis is wrong.
2. d (no yield): read p999 on A and F at 8 threads back inside main's range; fillseq gain over
   main falls from +10% to between 0% and +5%.
3. e (one yielder): read p999 between main's and v3's, medians at most 25% over main's;
   fillseq gain +5% to +10%.
4. f (20 us): read p999 at most 25% over main's medians; fillseq gain +5% to +10%.
5. Read p99 unchanged in every arm (within +-10% of main's median).

Decision rule, fixed now: ship the arm with the largest fillseq gain among those whose A and F
read p999 medians are within 15% of main's and whose p999 is not higher than main's in every
round. If none qualifies besides d, ship d (spin, then park) and report what it keeps.
Then confirm the chosen arm on the laptop in a HARD window (A, F, fillseq, fillrandom).
