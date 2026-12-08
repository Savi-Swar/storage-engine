# Prediction: is the read-tail cost in the broadcast? (written 2026-12-08 16:20Z, before the run)

Run 48096916727 (4 vCPU runner, 8 threads unless said, 6 rounds, medians):

| arm | A read p999 | F read p999 | A at 4 threads p999 | fillseq vs main |
| --- | --- | --- | --- | --- |
| main 5df677f | 97 us | 109 | 80 | |
| v3 4c2d318 | 133 | 173 | 86 | +10.0% |
| v3, no yield phase | 137 | 217 | 142 | -0.7% |
| v3, one yielder at most | 150 | 220 | 118 | +1.4% |
| v3, yield 20 us at most | 144 | 188 | 92 | +7.7% |

The earlier hypothesis (writers in the yield phase stay runnable and take CPU from readers) is
wrong: with no yield phase the read tails are worse, also at 4 threads on 4 CPUs. By the rule
written before that run no arm qualifies, d included.

New hypothesis: the cost is in how parked writers are woken. v3 parks a group's writers on one
wait object and wakes them with one broadcast, which makes all of them runnable at once and then
passes them through the wait object's one mutex. main parks each writer on its own condition
variable and wakes them one by one. The more writers park, the more it costs, and v3's yield
phase hides part of it because fewer writers reach the park.

Arms, one knob binary K (v3 plus knobs) except a and b; A and F at 8 threads, fillseq at 8
threads, 6 rounds in rotating order, context switches of each run from /usr/bin/time:

- b = main, a = v3
- g = K, no spin, no yield, broadcast (v3's wake-up alone)
- d = K, spin, no yield, broadcast (repeats the last run's d)
- i = K, no spin, no yield, each parked writer woken on its own (should be main again)
- k = K, spin, no yield, wake each
- j = K, spin and yield, wake each

Predictions:

1. i is main again: A and F read p999 medians within 15% of main's, fillseq within 5%. If not,
   K differs from main in something besides the knobs and the other arms cannot be read.
2. g: read p999 on A and F at least 25% over main's medians. If g is within 15% of main, the
   broadcast is not the cost and the spin is.
3. k: read p999 within 15% of main's on A and F; fillseq gain 0% to +5%.
4. j: read p999 within 15% of main's on A and F; fillseq gain +5% to +10%.
5. Involuntary context switches per run are higher in the arms whose p999 is higher.

Decision rule, unchanged: ship the arm with the largest fillseq gain among those whose A and F
read p999 medians are within 15% of main's and whose p999 is not higher than main's in every
round. If that is j or k, the change becomes: spin, then yield, then park on the writer's own
condition variable; the leader wakes only the writers that parked. That keeps point (1) of the
task and drops the single broadcast of point (2), for the measured reason. If no arm qualifies,
nothing ships: main's hand-off stays and the write-up says what was tried. Either way the
chosen arm is confirmed on the laptop in a HARD window before a PR.
