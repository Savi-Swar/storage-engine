# Group commit without a hand-off: prediction (Dec 10), written before any code or run

## Why

The Dec 7 profile (`docs/fillbench.md`) found this engine's writer lock idle
for about half of each ~10 µs group cycle. Most of that idle time is the
hand-off: the next leader, parked on the writer mutex, has to be woken by the
OS before it can write. The Dec 8 runs closed that gap by spinning and
yielding (fillseq +36% on the laptop). On a 4-vCPU runner with 8 client
threads, though, every arm that spun raised the YCSB read p999 by 14% to
118%, so nothing shipped. One broadcast instead of a wake per follower,
without a spin, changed nothing: the next leader's wake was still on the
critical path.

## The change

The hand-off goes, and nothing spins:

- **Combining.** A leader that has committed its group looks at the queue
  under the queue lock. If writers are waiting, it commits them too, still
  holding the writer lock, for up to 8 groups. No thread is woken between
  groups.
- **Explicit hand-off after the cap.** After 8 groups, if writers are still
  waiting, the leader makes the first of them leader and wakes it (one
  wake, as on main), so no call commits others' writes for ever.
- **One wake per group on the leader.** The leader marks every follower in
  a group done, then wakes only the first; that follower wakes the rest.
  So the leader's next commit waits for one wake, not one per follower.

Reads do not touch the queue. Nothing busy-waits.

## Predictions

Arms: main (`d3c7654`) and this change. On a GitHub runner (4 vCPUs,
x86_64), at least 5 rounds in alternating order, the same commands as run
48093417932: fillseq 4M x 100 B with 8 threads, and YCSB A and F, 1M x
1000 B, 8 threads. fillrandom 4M x 100 B is added.

| measure | main | predicted |
| --- | --- | --- |
| runner fillseq, writes/s | ~466k to 513k (Dec 8) | +5% to +20% |
| runner fillrandom, writes/s | not measured on a runner | +0% to +15% |
| runner YCSB A and F read p999 | 88 to 126 µs (Dec 8) | within 15% of main, not above main in every round |
| runner YCSB A and F read p99 | ~30 to 37 µs | within 10% of main |
| mean group size (puts / group commits) | | lower: fewer writers wait for each group |
| laptop fillseq 100 B (8 threads, 10 cores) | 367k (Dec 8) | +10% to +35%, only on a quiet slot |

The idea is wrong if:

- runner fillseq gains less than 5% with overlapping ranges, and the laptop
  (if a quiet slot is found) gains less than 10%: then the next leader's
  wake was not what kept the lock idle;
- or a read p999 on A or F is more than 15% above main's median, or above
  main's in every round: then any faster hand-off costs the reads, spin or
  not.

## Decision rule, fixed now

The same rule as Dec 8. Ship as the default only if, on the runner, the
read p999 medians on A and F are within 15% of main's and not higher than
main's in every round, and fillseq gains at least 5% with the two arms'
ranges apart (on the runner, or on a quiet laptop slot). Otherwise it does
not ship, and the result is recorded as it falls.

Correctness first, before any run: the simulator's group-commit seeds,
`kill_mid_group_commit_keeps_every_acknowledged_write`, and the
`group-commit-lost-wakeup` negative control must still catch a lost wake.

## Addendum (Dec 10, before any run): RocksDB in the same job

The first runner job (offload run 48503298577, two arms) was cancelled
before it finished and nothing from it is used: control asked for both
engines in one job, with the CPU model recorded. The run that decides is
now one job on one runner with three arms, main, this change and RocksDB
(the same `ycsb` binary built with `rocksdb-bench`, settings as in
`docs/fillbench.md`), in rotating order over 6 rounds, with `lscpu`
recorded. The predictions and the decision rule above are unchanged.
Added for RocksDB:

| measure | predicted |
| --- | --- |
| runner fillseq 100 B, main / RocksDB | 0.60 to 0.85 (laptop 0.70) |
| runner fillrandom 100 B, main / RocksDB | 0.55 to 0.85 (laptop 0.65) |
| the same ratios for this change | main's ratio times its own gain over main |

On the runner, 8 client threads share 4 vCPUs. RocksDB's followers spin and
yield, so on this runner its lead may be smaller than on the laptop's 10
cores; a ratio above 0.85 for main would say so.
